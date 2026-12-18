use std::{
    panic::{AssertUnwindSafe, resume_unwind},
    sync::Arc,
    time::Duration,
};

use tokio_util::sync::CancellationToken;

mod copy;
mod monitor;

use copy::{TableCopyAttempt, TableCopyResult, table_copy};
use etl_config::shared::PipelineConfig;
use etl_postgres::slots::EtlReplicationSlot;
#[cfg(feature = "failpoints")]
use fail::fail_point;
use futures::FutureExt;
use tokio_postgres::types::PgLsn;
use tracing::{debug, info, warn};

#[cfg(feature = "failpoints")]
use crate::failpoints::{
    TABLE_SYNC_AFTER_FINISHED_COPY_FP, TABLE_SYNC_BEFORE_SLOT_CREATION_FP, etl_fail_point,
};
use crate::{
    activity::{ActivityKind, ActivityRegistration},
    bail,
    destination::{
        Destination, DestinationTableMetadata, DestinationWriteStatus, DropTableForCopyResult,
        PipelineDestination, TableCopyAttemptId, UpdateRowRequirement, WriteTableRowsResult,
    },
    error::{ErrorKind, EtlResult},
    etl_error,
    pipeline::PipelineId,
    postgres::client::{PgReplicationClient, PgReplicationTransaction},
    replication::{
        ReplicationLagMonitor,
        state::{TableState, TableStateType},
    },
    runtime::{
        BatchMemoryGovernor, MemoryMonitor, TableSyncWorkerState,
        concurrency::{ShutdownResult, with_shutdown},
    },
    schema::{ReplicatedTableSchema, ReplicationMask, SchemaError, TableId},
    store::{PipelineStore, SchemaStore, StateStore},
};

/// Result type for table synchronization operations.
///
/// [`TableSyncResult`] indicates the outcome of a table sync operation,
/// providing context for how the table sync worker should proceed with the
/// table.
#[derive(Debug)]
pub(crate) enum TableSyncResult {
    /// Synchronization was stopped due to shutdown or external signal.
    Stopped,
    /// Synchronization was not required (table already synchronized).
    NotRequired,
    /// Synchronization completed successfully with the starting LSN for
    /// replication.
    Completed {
        /// LSN position where continuous replication should begin for this
        /// table.
        start_lsn: PgLsn,
        /// Initial row-decoding state captured by the consistent copy
        /// transaction.
        replicated_table_schema: ReplicatedTableSchema,
    },
}

/// Returns existing destination metadata and schema if they exist.
///
/// A [`ReplicatedTableSchema`] could be there when starting a table copy
/// because it was either interrupted or the state was reset.
async fn get_existing_replicated_table_schema<S>(
    store: &S,
    table_id: TableId,
) -> EtlResult<Option<(DestinationTableMetadata, ReplicatedTableSchema)>>
where
    S: StateStore + SchemaStore,
{
    let Some(current_metadata) = store.get_destination_table_metadata(table_id).await? else {
        return Ok(None);
    };

    let Some(table_schema) =
        store.get_table_schema(&table_id, current_metadata.snapshot_id()).await?
    else {
        bail!(
            ErrorKind::InvalidState,
            "Destination table metadata found, but no corresponding table schema exists"
        );
    };

    let existing_replicated_table_schema =
        ReplicatedTableSchema::from_mask(table_schema, current_metadata.replication_mask().clone());

    Ok(Some((current_metadata, existing_replicated_table_schema)))
}

/// Waits for the destination to finish dropping the old copy before the
/// caller removes the mapping needed to retry it.
async fn drop_previous_copy<D: PipelineDestination>(
    destination: &D,
    metadata: &DestinationTableMetadata,
    schema: &ReplicatedTableSchema,
    shutdown_token: &CancellationToken,
) -> EtlResult<ShutdownResult<(), ()>> {
    warn!(
        table_id = schema.id().0,
        destination_table_id = %metadata.table_id(),
        snapshot_id = %metadata.snapshot_id(),
        "dropping pre-existing destination table before table copy"
    );

    let (result, pending) = DropTableForCopyResult::new(());
    destination.drop_table_for_copy(schema, result).await?;
    let ShutdownResult::Ok(completed) = with_shutdown!(pending, shutdown_token) else {
        return Ok(ShutdownResult::Shutdown(()));
    };
    completed.into_result()?;

    Ok(ShutdownResult::Ok(()))
}

/// Retires a previous incarnation only after the new relation is locked
/// and its publication membership is known in the copy snapshot.
async fn retire_detached_table<S: PipelineStore, D: PipelineDestination>(
    store: &S,
    destination: &D,
    transaction: &PgReplicationTransaction<'_>,
    schema: &ReplicatedTableSchema,
    shutdown_token: &CancellationToken,
) -> EtlResult<ShutdownResult<(), ()>> {
    let Some(old_id) = destination.detached_table_for_copy(schema.name()).await? else {
        return Ok(ShutdownResult::Ok(()));
    };
    let Some((metadata, previous)) = get_existing_replicated_table_schema(store, old_id).await?
    else {
        bail!(ErrorKind::InvalidState, "Detached table has no destination mapping");
    };
    if old_id == schema.id()
        || previous.inner().snapshot_id != metadata.snapshot_id()
        || previous.name() != schema.name()
        || store.get_table_state(old_id).await?.is_some()
        || transaction.relation_exists(old_id).await?
    {
        bail!(
            ErrorKind::InvalidState,
            "Cannot retire a destination mapping for a live or mismatched source table",
            format!("Previous table ID {old_id}, new table ID {}", schema.id())
        );
    }

    if drop_previous_copy(destination, &metadata, &previous, shutdown_token)
        .await?
        .should_shutdown()
    {
        return Ok(ShutdownResult::Shutdown(()));
    }
    store.delete_table_state(old_id).await?;

    Ok(ShutdownResult::Ok(()))
}

/// Warns when `D` rejects partial update rows and the table can emit them.
///
/// Warning before the copy lets operators change the replica identity before
/// the first such update stops replication. Once that update is in the WAL,
/// recovering requires resynchronizing the table.
fn warn_if_partial_updates_rejected<D>(replicated_table_schema: &ReplicatedTableSchema)
where
    D: Destination,
{
    match D::update_row_requirement() {
        UpdateRowRequirement::AcceptsPartialRows => return,
        UpdateRowRequirement::RequiresFullRows => {}
    }

    let column_names: Vec<&str> = replicated_table_schema
        .partial_update_column_schemas()
        .map(|column_schema| column_schema.name.as_str())
        .collect();
    if column_names.is_empty() {
        return;
    }

    warn!(
        table_id = replicated_table_schema.id().0,
        table_name = %replicated_table_schema.name(),
        column_names = %column_names.join(", "),
        remediation_sql = %replicated_table_schema.name().replica_identity_full_sql(),
        "destination rejects updates that omit unchanged toasted values; run remediation_sql on \
         the source database, and on each partition of a partitioned table, before such an \
         update stops replication"
    );
}

/// Starts table synchronization for a specific table.
///
/// This function performs the initial data copy for a table from the source
/// Postgres database to the destination. It handles the complete sync process
/// including data copying, state management, and coordination with the apply
/// worker.
#[expect(clippy::too_many_arguments)]
pub(crate) async fn start_table_sync<S, D>(
    pipeline_id: PipelineId,
    config: Arc<PipelineConfig>,
    replication_client: &mut PgReplicationClient,
    table_id: TableId,
    table_sync_worker_state: TableSyncWorkerState,
    store: S,
    destination: D,
    replication_lag_monitor: ReplicationLagMonitor,
    shutdown_token: CancellationToken,
    memory_monitor: MemoryMonitor,
    batch_memory_governor: BatchMemoryGovernor,
) -> EtlResult<TableSyncResult>
where
    S: PipelineStore,
    D: PipelineDestination,
{
    info!(table_id = table_id.0, "starting initial table sync");

    let state_type = table_sync_worker_state.lock().await.table_state().as_type();

    // Even FinishedCopy needs a fresh snapshot after a crash. Until SyncDone
    // we lack the durable decoder needed to resume without a new RELATION.
    let (start_lsn, replicated_table_schema, _copy_lag) = match state_type {
        TableStateType::Init | TableStateType::DataSync | TableStateType::FinishedCopy => {
            let slot_name: String =
                EtlReplicationSlot::for_table_sync_worker(pipeline_id, table_id).try_into()?;

            // A fresh snapshot omits rows deleted since the previous attempt.
            // Leaving the partial copy in place would resurrect those rows.
            let existing = get_existing_replicated_table_schema(&store, table_id).await?;
            if let Some((metadata, schema)) = &existing
                && drop_previous_copy(&destination, metadata, schema, &shutdown_token)
                    .await?
                    .should_shutdown()
            {
                return Ok(TableSyncResult::Stopped);
            }

            replication_client.delete_slot_if_exists(&slot_name).await?;

            // Prepare durable table-copy state only after the destination drop
            // succeeds.
            store.prepare_table_state_for_copy(table_id).await?;
            debug!(table_id = table_id.0, "prepared table state before copy");

            {
                let mut inner = table_sync_worker_state.lock().await;
                inner.set_and_store(TableState::DataSync, &store).await?;
            }

            #[cfg(feature = "failpoints")]
            etl_fail_point(TABLE_SYNC_BEFORE_SLOT_CREATION_FP)?;

            // Lock the table before the slot establishes its snapshot. A data
            // snapshot does not freeze the relation metadata used by COPY.
            // Keep the parent transaction's locks until all copy workers
            // finish.
            //
            // If a slot already exists at this point, we could delete it and
            // try to recover, but it means that the state was somehow reset
            // without the slot being deleted, and we want to surface this.
            // Slot creation can wait for an unrelated source transaction. The
            // persisted DataSync state makes cancellation restart the copy.
            let ShutdownResult::Ok(created) = with_shutdown!(
                replication_client.create_table_copy_slot(
                    &slot_name,
                    table_id,
                    &config.replication_slot
                ),
                shutdown_token,
            ) else {
                return Ok(TableSyncResult::Stopped);
            };
            let (replication_transaction, slot) = created?;
            let _copy_lag = replication_lag_monitor.register_copy(table_id, slot.consistent_point);

            let activity_registration =
                ActivityRegistration::register(ActivityKind::InitialTableCopy);
            let activity_handle = activity_registration.handle();

            info!(%table_id, "fetching table schema");
            let (table_schema, identity) =
                replication_transaction.get_table_schema_with_identity(table_id).await?;

            // Catch-up and replay need the schema that decoded this snapshot.
            let table_schema = store.store_table_schema(table_schema).await?;

            // Read publication column lists from the slot's MVCC snapshot.
            // ACCESS SHARE permits column-list changes, so current catalog
            // caches cannot define the copy's bootstrap decoding mask.
            let replicated_column_names = replication_transaction
                .get_replicated_column_names(table_id, &table_schema, &config.publication_name)
                .await?;

            // The fresh schema must match the publication filter.
            let replication_mask =
                ReplicationMask::try_build(&table_schema, &replicated_column_names).map_err(
                    |err: SchemaError| {
                        etl_error!(
                            ErrorKind::InvalidState,
                            "Schema mismatch during table sync",
                            format!("{}", err)
                        )
                    },
                )?;
            let identity_mask = identity.build_identity_mask(&table_schema, &replication_mask)?;

            // Create the replicated table schema with the exact runtime
            // identity metadata so catchup and apply can continue decoding row
            // events without waiting for a fresh relation message after
            // restarts.
            let replicated_table_schema =
                ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask);
            warn_if_partial_updates_rejected::<D>(&replicated_table_schema);

            if existing.is_none()
                && retire_detached_table(
                    &store,
                    &destination,
                    &replication_transaction,
                    &replicated_table_schema,
                    &shutdown_token,
                )
                .await?
                .should_shutdown()
            {
                return Ok(TableSyncResult::Stopped);
            }

            let copy_attempt = Arc::new(TableCopyAttempt::new(TableCopyAttemptId::generate()));
            let copy_result = AssertUnwindSafe(async {
                let mut total_table_copy_rows = 0_u64;
                let mut total_table_copy_duration_secs = 0.0;
                let mut table_copy_barrier_required = false;

                if config.table_sync_copy.should_copy_table(table_id.into_inner()) {
                    let result = table_copy(
                        &activity_handle,
                        &replication_transaction,
                        table_id,
                        replicated_table_schema.clone(),
                        Some(&config.publication_name),
                        slot_name.clone(),
                        config.max_copy_connections_per_table,
                        replication_lag_monitor.clone(),
                        Duration::from_millis(config.table_sync_monitor_refresh_interval_ms.get()),
                        config.batch.clone(),
                        shutdown_token.clone(),
                        destination.clone(),
                        memory_monitor.clone(),
                        batch_memory_governor.clone(),
                        Arc::clone(&copy_attempt),
                        config.emit_egress_metrics,
                    )
                    .await?;

                    match result {
                        TableCopyResult::Completed {
                            total_rows,
                            total_duration_secs,
                            barrier_required,
                        } => {
                            total_table_copy_rows = total_rows;
                            total_table_copy_duration_secs = total_duration_secs;
                            table_copy_barrier_required = barrier_required;
                        }
                        TableCopyResult::Shutdown => {
                            info!(
                                table_id = table_id.0,
                                "table copy interrupted by shutdown, terminating table sync"
                            );

                            return Ok(None);
                        }
                    }
                } else {
                    info!(table_id = table_id.0, "skipping table copy");
                }

                // Postgres cannot start replication inside the copy
                // transaction.
                replication_transaction.commit().await?;

                // An empty write creates empty tables and confirms durability
                // for any previously accepted batches.
                if total_table_copy_rows == 0 || table_copy_barrier_required {
                    let (flush_result, pending_flush_result) = WriteTableRowsResult::new(());
                    // The copy is still incomplete, so both the method call and
                    // its result wait can be interrupted. Restart drops the
                    // partial destination table and copies
                    // it again from a fresh snapshot.
                    let ShutdownResult::Ok(write_status) = with_shutdown!(
                        async {
                            destination
                                .write_table_rows(
                                    &replicated_table_schema,
                                    None,
                                    Vec::new(),
                                    flush_result,
                                )
                                .await?;
                            pending_flush_result.await.into_result()
                        },
                        shutdown_token,
                    ) else {
                        return Ok(None);
                    };

                    match write_status? {
                        DestinationWriteStatus::Durable => activity_handle.ping(),
                        DestinationWriteStatus::Accepted => bail!(
                            ErrorKind::DestinationError,
                            "Table copy durability barrier did not confirm durability"
                        ),
                    }
                }

                Ok(Some((total_table_copy_rows, total_table_copy_duration_secs)))
            })
            .catch_unwind()
            .await;

            if !matches!(copy_result, Ok(Ok(Some(_)))) {
                copy_attempt.abort(&destination, table_id).await;
            }

            let Some((total_table_copy_rows, total_table_copy_duration_secs)) =
                copy_result.unwrap_or_else(|payload| resume_unwind(payload))?
            else {
                return Ok(TableSyncResult::Stopped);
            };

            info!(
                table_id = table_id.0,
                total_table_copy_rows, total_table_copy_duration_secs, "completed table copy"
            );

            {
                let mut inner = table_sync_worker_state.lock().await;
                inner.set_and_store(TableState::FinishedCopy, &store).await?;
            }

            #[cfg(feature = "failpoints")]
            fail_point!(TABLE_SYNC_AFTER_FINISHED_COPY_FP);

            (slot.consistent_point, replicated_table_schema, _copy_lag)
        }
        TableStateType::SyncDone | TableStateType::Ready | TableStateType::Errored => {
            warn!(
                table_id = table_id.0,
                table_state_type = %state_type,
                "initial table sync not required"
            );

            return Ok(TableSyncResult::NotRequired);
        }
        TableStateType::SyncWait | TableStateType::Catchup => {
            warn!(
                table_id = table_id.0,
                table_state_type = %state_type,
                "invalid table state for table sync"
            );

            bail!(
                ErrorKind::InvalidState,
                "Invalid table state",
                format!(
                    "Invalid table state '{:?}': expected 'Init', 'DataSync', or 'FinishedCopy'",
                    state_type
                )
            );
        }
    };

    // Apply uses the snapshot LSN as the lower bound for its catchup target.
    let mut state = table_sync_worker_state.lock().await;
    state.set_and_store(TableState::SyncWait { lsn: start_lsn }, &store).await?;

    if state.wait_for_catchup_start(&shutdown_token).await.should_shutdown() {
        info!(table_id = table_id.0, "shutting down table sync while waiting for catchup");

        return Ok(TableSyncResult::Stopped);
    }

    info!(table_id = table_id.0, "table copy completed, starting table sync catchup stream");

    Ok(TableSyncResult::Completed { start_lsn, replicated_table_schema })
}
