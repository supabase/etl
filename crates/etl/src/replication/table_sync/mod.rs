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
    START_TABLE_SYNC_AFTER_FINISHED_COPY_FP, START_TABLE_SYNC_BEFORE_DATA_SYNC_SLOT_CREATION_FP,
    etl_fail_point,
};
use crate::{
    activity::{ActivityKind, ActivityRegistration},
    bail,
    destination::{
        Destination, DestinationTableMetadata, DestinationWriteStatus, DropTableForCopyResult,
        PipelineDestination, TableCopyAttemptId, UpdateRowRequirement, WriteTableRowsResult,
    },
    error::{ErrorKind, EtlError, EtlResult},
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
    schema::{ReplicatedTableSchema, ReplicationMask, SchemaError, TableId, TableName},
    store::{PipelineStore, SchemaStore, StateStore},
};

/// Maximum number of leaf partitions named in a partitioned root rejection.
const MAX_REPORTED_LEAVES: usize = 5;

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

/// Builds the table-scoped error for a partitioned root without identity.
///
/// The detail names the root and up to [`MAX_REPORTED_LEAVES`] leaves so the
/// message stays bounded for tables with thousands of partitions.
fn partitioned_root_identity_error(table_name: &TableName, leaves: &[TableName]) -> EtlError {
    let mut leaf_names = leaves
        .iter()
        .take(MAX_REPORTED_LEAVES)
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    if leaves.len() > MAX_REPORTED_LEAVES {
        leaf_names.push_str(&format!(" and {} more", leaves.len() - MAX_REPORTED_LEAVES));
    }

    etl_error!(
        ErrorKind::SourceReplicaIdentityError,
        "Partitioned table has no replica identity at the published root",
        format!(
            "Table '{table_name}' is published through its root and has no replica identity, but \
             {} leaf partition(s) have one ({leaf_names}), so updates and deletes would arrive as \
             key images that cannot be decoded. Give the root a primary key or REPLICA IDENTITY \
             USING INDEX on a root unique index. Or set the root and every leaf to REPLICA \
             IDENTITY FULL. Or publish with publish_via_partition_root = false. Or set the \
             leaves' identity to NOTHING. Then resynchronize the table. If the table was copied \
             before, its destination table was dropped for this resynchronization and its table \
             sync replication slot keeps retaining WAL until the table is resynchronized or \
             removed from the publication.",
            leaves.len()
        )
    )
}

/// Rejects a partitioned root that has no identity while a leaf has one.
///
/// Postgres enforces the leaf's identity when it writes a change, but a
/// publication via the root decodes with the root's identity. A keyless root
/// then receives key images it cannot map, which stops the apply worker on the
/// first update or delete. Failing here keeps the failure on this table and
/// before that first update stops the pipeline. The cheap in-memory and
/// catalog checks run first so ordinary tables add no query.
async fn reject_partitioned_root_without_identity(
    replication_transaction: &PgReplicationTransaction<'_>,
    replicated_table_schema: &ReplicatedTableSchema,
    publication_name: &str,
) -> EtlResult<()> {
    if replicated_table_schema.identity_column_schemas().next().is_some() {
        return Ok(());
    }

    let table_id = replicated_table_schema.id();
    if !replication_transaction.is_partitioned_table(table_id).await? {
        return Ok(());
    }

    if !replication_transaction.publication_publishes_row_changes(publication_name).await? {
        return Ok(());
    }

    let leaves = replication_transaction.get_leaf_partitions_with_row_identity(table_id).await?;
    if leaves.is_empty() {
        return Ok(());
    }

    Err(partitioned_root_identity_error(replicated_table_schema.name(), &leaves))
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

    // There are three states from which table sync can start:
    // - `Init` -> the table sync was never done or the table was reset, so we
    //   perform it.
    // - `DataSync` -> a previous copy did not complete, so we restart the copy
    //   from a clean snapshot.
    // - `FinishedCopy` -> the copy completed, but the table sync worker did not
    //   finish the ownership handoff. This is a narrow crash window, so we
    //   intentionally restart the copy instead of trying to resume catchup.
    //   Resuming soundly would require persisting the exact runtime relation
    //   decoding state, including identity masks, and making handoff safe when
    //   no further `RELATION` message arrives.
    let (start_lsn, replicated_table_schema, _copy_lag) = match state_type {
        TableStateType::Init | TableStateType::DataSync | TableStateType::FinishedCopy => {
            let slot_name: String =
                EtlReplicationSlot::for_table_sync_worker(pipeline_id, table_id).try_into()?;

            // We must drop the destination table before starting a copy to
            // avoid data inconsistencies when there is a previous table.
            //
            // Example scenario:
            // 1. The source table has a single row (id = 1) that is copied to
            //    the destination during the initial copy.
            // 2. Before the table's state is set to `FinishedCopy`, the process
            //    crashes.
            // 3. While down, the source deletes row id = 1 and inserts row id =
            //    2.
            // 4. When restarted, the process sees the table in the `DataSync`
            //    state, deletes the slot, and copies again.
            // 5. This time, only row id = 2 is copied, but row id = 1 still
            //    exists in the destination.
            //
            // Result: the destination has two rows (id = 1 and id = 2) instead
            // of only one (id = 2).
            //
            // Fix: Always drop the destination table before starting a copy.
            if let Some((current_metadata, current_replication_table_schema)) =
                get_existing_replicated_table_schema(&store, table_id).await?
            {
                warn!(
                    table_id = table_id.0,
                    destination_table_id = %current_metadata.table_id(),
                    snapshot_id = %current_metadata.snapshot_id(),
                    "dropping pre-existing destination table before table copy"
                );

                let (drop_result, pending_drop_result) = DropTableForCopyResult::new(());
                destination
                    .drop_table_for_copy(&current_replication_table_schema, drop_result)
                    .await?;
                let ShutdownResult::Ok(completed_drop_result) =
                    with_shutdown!(pending_drop_result, shutdown_token)
                else {
                    return Ok(TableSyncResult::Stopped);
                };
                completed_drop_result.into_result()?;
            }

            // We try to delete the slot if it already exists, since we might be
            // starting a table copy after a previous one was reset or didn't
            // complete successfully.
            replication_client.delete_slot_if_exists(&slot_name).await?;

            // Prepare durable table-copy state only after the destination drop
            // succeeds.
            store.prepare_table_state_for_copy(table_id).await?;
            debug!(table_id = table_id.0, "prepared table state before copy");

            // We are ready to start copying table data, and we update the state
            // accordingly.
            {
                let mut inner = table_sync_worker_state.lock().await;
                inner.set_and_store(TableState::DataSync, &store).await?;
            }

            // Fail point to test when the table sync fails before copying data.
            #[cfg(feature = "failpoints")]
            etl_fail_point(START_TABLE_SYNC_BEFORE_DATA_SYNC_SLOT_CREATION_FP)?;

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

            // We copy the table schema and write it both to the state store and
            // destination.
            //
            // Note that we write the schema in both places:
            // - State store -> we write here because the table schema is used
            //   across table copying and cdc
            //  for correct decoding, thus we rely on our own state store to
            // preserve this information.
            // - Destination -> we write here because some consumers might want
            //   to have the schema of incoming
            //  data.
            info!(%table_id, "fetching table schema");
            let (table_schema, identity) =
                replication_transaction.get_table_schema_with_identity(table_id).await?;

            // We store the table schema in the schema store to be able to
            // retrieve it even when the pipeline is restarted, since it's
            // outside the lifecycle of the pipeline.
            let table_schema = store.store_table_schema(table_schema).await?;

            // Read publication column lists from the slot's MVCC snapshot.
            // ACCESS SHARE permits column-list changes, so current catalog
            // caches cannot define the copy's bootstrap decoding mask.
            let replicated_column_names = replication_transaction
                .get_replicated_column_names(table_id, &table_schema, &config.publication_name)
                .await?;

            // Build and store the per-table protocol state for use during CDC.
            // We use `try_build` here because the schema was just loaded and
            // should match the publication's column filter. Any mismatch
            // indicates a schema inconsistency.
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

            // Fail on this table before the first update or delete stops the
            // apply worker for every table.
            reject_partitioned_root_without_identity(
                &replication_transaction,
                &replicated_table_schema,
                &config.publication_name,
            )
            .await?;
            warn_if_partial_updates_rejected::<D>(&replicated_table_schema);

            let copy_attempt = Arc::new(TableCopyAttempt::new(TableCopyAttemptId::generate()));
            let copy_result = AssertUnwindSafe(async {
                let mut total_table_copy_rows = 0_u64;
                let mut total_table_copy_duration_secs = 0.0;
                let mut table_copy_barrier_required = false;

                // We check if the table should be copied, or we can skip it.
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

                // We commit the transaction before starting the apply loop,
                // otherwise it will fail since no transactions can be running
                // while replication is started.
                replication_transaction.commit().await?;

                // If no table rows were written, call the method nonetheless to
                // kickstart table creation. Additionally, if any copy write was
                // only accepted (and not durably committed), the empty write is
                // also the terminal table-wide durability barrier.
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

            // We mark that we finished the copy of the table schema and data.
            {
                let mut inner = table_sync_worker_state.lock().await;
                inner.set_and_store(TableState::FinishedCopy, &store).await?;
            }

            #[cfg(feature = "failpoints")]
            fail_point!(START_TABLE_SYNC_AFTER_FINISHED_COPY_FP);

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

    // We mark this worker as `SyncWait` (in memory only) to signal the apply
    // worker that we are ready to start catchup. We pass the snapshot LSN so
    // the apply worker can use max(snapshot_lsn, current_lsn) when setting the
    // Catchup LSN. Then we wait to be signaled to catch up with the main apply
    // worker up to a specific lsn; the wait releases the state lock so the
    // apply worker can make that transition.
    let mut inner = table_sync_worker_state.lock().await;
    inner.set_and_store(TableState::SyncWait { lsn: start_lsn }, &store).await?;

    let result =
        inner.wait_for_state_type(&[TableStateType::Catchup], shutdown_token.clone()).await;

    // If we are told to shut down while waiting for a state change, we will
    // signal this to the caller.
    if result.should_shutdown() {
        info!(table_id = table_id.0, "shutting down table sync while waiting for catchup");

        return Ok(TableSyncResult::Stopped);
    }

    info!(table_id = table_id.0, "table copy completed, starting table sync catchup stream");

    Ok(TableSyncResult::Completed { start_lsn, replicated_table_schema })
}

#[cfg(test)]
mod tests {
    use super::partitioned_root_identity_error;
    use crate::{error::ErrorKind, schema::TableName};

    #[test]
    fn partitioned_root_identity_error_names_table_and_caps_leaves() {
        let root = TableName::new("public".to_owned(), "part_root".to_owned());
        let leaves = (0..7)
            .map(|i| TableName::new("public".to_owned(), format!("part_leaf_{i}")))
            .collect::<Vec<_>>();

        let error = partitioned_root_identity_error(&root, &leaves);

        assert_eq!(error.kind(), ErrorKind::SourceReplicaIdentityError);
        assert!(error.description().unwrap().starts_with(char::is_uppercase));
        let detail = error.detail().unwrap();
        assert!(detail.contains("public.part_root"));
        for i in 0..5 {
            assert!(detail.contains(&format!("public.part_leaf_{i}")));
        }
        assert!(!detail.contains("public.part_leaf_5"));
        assert!(detail.contains("and 2 more"));
        assert!(detail.contains("Then resynchronize"));
        assert!(detail.contains("retaining WAL"));
    }
}
