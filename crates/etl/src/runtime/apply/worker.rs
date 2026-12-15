use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use etl_config::shared::{
    InvalidatedSlotBehavior, PipelineConfig, ReplicationSlotConfig, ReplicationSlotPersistence,
};
use etl_postgres::slots::EtlReplicationSlot;
use metrics::counter;
use tokio::sync::{Semaphore, watch};
use tokio_postgres::types::PgLsn;
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tracing::{Instrument, error, info, warn};

use crate::{
    bail,
    destination::{ApplySlotPolicy, PipelineDestination, verify_slot_progress},
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
    observability::{
        ERROR_TYPE_LABEL, ETL_SLOT_INVALIDATIONS_TOTAL, ETL_WORKER_ERRORS_TOTAL, WORKER_TYPE_LABEL,
    },
    pipeline::PipelineId,
    postgres::client::{
        GetOrCreateSlotResult, PgReplicationClient, SlotCreationMonitor, SlotState,
    },
    replication::{
        ApplyLoop, ApplyLoopResult, ApplyWorkerContext, DurabilityMonitor, ReplicationLagMonitor,
        WorkerContext, WorkerType,
    },
    runtime::{
        BatchMemoryGovernor, MemoryMonitor, TableSyncWorkerPool,
        concurrency::{ShutdownResult, with_shutdown},
        error_policy::{RetryDirective, build_error_handling_policy},
    },
    store::{PipelineStore, StateStore, TableStateLifecycleStore},
};

/// Handle for monitoring and controlling the apply worker.
///
/// [`ApplyWorkerHandle`] provides control over the apply worker that processes
/// replication stream events and coordinates with table sync workers. The
/// handle enables waiting for worker completion and checking final results.
#[derive(Debug)]
pub(crate) struct ApplyWorkerHandle {
    handle: AbortOnDropHandle<EtlResult<()>>,
}

impl ApplyWorkerHandle {
    /// Waits for the apply worker to complete execution.
    ///
    /// This method blocks until the apply worker finishes processing, either
    /// due to successful completion, shutdown signal, or error. It properly
    /// handles panics that might occur within the worker task.
    ///
    /// The owner's force-stop token escalates a graceful drain to cancellation.
    /// Requested cancellation succeeds only after the worker has been joined;
    /// completed errors and panics still propagate.
    pub(crate) async fn wait(mut self, force_stop: &CancellationToken) -> EtlResult<()> {
        let result = tokio::select! {
            biased;

            result = &mut self.handle => result,

            () = force_stop.cancelled() => {
                self.handle.abort();
                match self.handle.await {
                    Err(error) if error.is_cancelled() => return Ok(()),
                    result => result,
                }
            }
        };
        result.map_err(|err| {
            if err.is_cancelled() {
                etl_error!(ErrorKind::ApplyWorkerCancelled, "Apply worker was cancelled", source: err)
            } else {
                etl_error!(ErrorKind::ApplyWorkerPanic, "Apply worker panicked", source: err)
            }
        })?
    }
}

/// Worker that applies replication stream events to destinations.
///
/// [`ApplyWorker`] is the core worker responsible for processing Postgres
/// logical replication events and applying them to the configured destination.
/// It coordinates with table sync workers during initial synchronization and
/// handles the continuous replication stream during normal operation.
///
/// The worker manages transaction boundaries, coordinates table
/// synchronization, and ensures data consistency throughout the replication
/// process.
#[derive(Debug)]
pub(crate) struct ApplyWorker<S, D> {
    pipeline_id: PipelineId,
    config: Arc<PipelineConfig>,
    pool: Arc<TableSyncWorkerPool>,
    source_network_failures: watch::Sender<()>,
    store: S,
    destination: D,
    /// Shared sampler and worker progress registrations.
    replication_lag_monitor: ReplicationLagMonitor,
    /// Outstanding durability survives individual apply-loop attempts.
    durability_monitor: DurabilityMonitor,
    /// Slot creation observations shared with all table-sync workers.
    slot_creation_monitor: SlotCreationMonitor,
    shutdown_token: CancellationToken,
    table_sync_worker_permits: Arc<Semaphore>,
    memory_monitor: MemoryMonitor,
    batch_memory_governor: BatchMemoryGovernor,
}

impl<S, D> ApplyWorker<S, D> {
    /// Creates a new apply worker with the given configuration and
    /// dependencies.
    ///
    /// The worker creates a fresh replication connection for each run attempt
    /// and coordinates with the table sync worker pool for initial
    /// synchronization operations.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        pipeline_id: PipelineId,
        config: Arc<PipelineConfig>,
        pool: Arc<TableSyncWorkerPool>,
        source_network_failures: watch::Sender<()>,
        store: S,
        destination: D,
        replication_lag_monitor: ReplicationLagMonitor,
        durability_monitor: DurabilityMonitor,
        slot_creation_monitor: SlotCreationMonitor,
        shutdown_token: CancellationToken,
        table_sync_worker_permits: Arc<Semaphore>,
        memory_monitor: MemoryMonitor,
    ) -> Self {
        let batch_memory_governor = BatchMemoryGovernor::new(
            pipeline_id.clone(),
            memory_monitor.clone(),
            config.batch.memory_budget_ratio,
            NonZeroUsize::try_from(config.batch.max_bytes).unwrap_or(NonZeroUsize::MAX),
        );

        Self {
            pipeline_id,
            config,
            pool,
            source_network_failures,
            store,
            destination,
            replication_lag_monitor,
            durability_monitor,
            slot_creation_monitor,
            shutdown_token,
            table_sync_worker_permits,
            memory_monitor,
            batch_memory_governor,
        }
    }
}

impl<S, D> ApplyWorker<S, D>
where
    S: PipelineStore,
    D: PipelineDestination,
{
    /// Handles apply worker errors using policy-based retry and backoff.
    ///
    /// Returns `Ok(true)` if shutdown was requested while waiting to retry,
    /// `Ok(false)` if execution should continue retrying, or `Err` when the
    /// failure should be propagated.
    ///
    /// Errors that happen while handling the worker error in this function are
    /// immediately propagated.
    async fn handle_apply_worker_error(
        config: &PipelineConfig,
        shutdown_token: &CancellationToken,
        retry_attempts: &mut u16,
        err: EtlError,
    ) -> EtlResult<bool> {
        error!(error = %err, "apply worker failed");

        let policy = build_error_handling_policy(&err);
        let error_type = match policy.retry_directive() {
            RetryDirective::Timed
                if *retry_attempts >= config.table_error_retry_max_attempts.get() =>
            {
                "no_retry"
            }
            RetryDirective::Timed => "timed",
            RetryDirective::Manual => "manual",
            RetryDirective::NoRetry => "no_retry",
        };
        counter!(
            ETL_WORKER_ERRORS_TOTAL,
            WORKER_TYPE_LABEL => "apply",
            ERROR_TYPE_LABEL => error_type,
        )
        .increment(1);

        // If the error is not retriable, we should just propagate it.
        if !policy.should_retry() {
            return Err(err);
        }

        // If we reached the max attempts, we propagate the last known error.
        if *retry_attempts >= config.table_error_retry_max_attempts.get() {
            warn!(
                max_attempts = config.table_error_retry_max_attempts.get(),
                "apply worker timed retry limit reached, stopping worker",
            );

            return Err(err);
        }

        *retry_attempts = retry_attempts.saturating_add(1);
        let sleep_duration = Duration::from_millis(config.table_error_retry_delay_ms);

        info!(
            retry_attempt = *retry_attempts,
            max_attempts = config.table_error_retry_max_attempts.get(),
            sleep_duration_ms = sleep_duration.as_millis(),
            "retrying apply worker after timed-retriable error",
        );

        if with_shutdown!(tokio::time::sleep(sleep_duration), shutdown_token).should_shutdown() {
            info!("shutting down apply worker while waiting to retry");

            return Ok(true);
        }

        Ok(false)
    }

    /// Spawns the apply worker and returns a handle for monitoring.
    ///
    /// Starts the worker's retry loop in a background task. Each attempt
    /// determines its starting LSN and runs the apply loop with the shared
    /// shutdown token. The returned handle tracks the task's completion.
    pub(crate) fn spawn(self) -> ApplyWorkerHandle {
        info!("starting apply worker");

        let apply_worker_span = tracing::info_span!(
            "apply_worker",
            pipeline_id = %self.pipeline_id,
            publication_name = self.config.publication_name
        );
        let apply_worker =
            self.guarded_run_apply_worker().instrument(apply_worker_span.or_current());

        let handle = AbortOnDropHandle::new(tokio::spawn(apply_worker));

        ApplyWorkerHandle { handle }
    }

    /// Runs the apply worker with retry handling for timed-retriable errors.
    ///
    /// Timed retry scheduling intentionally reuses the same settings used by
    /// table sync workers (`table_error_retry_delay_ms` and
    /// `table_error_retry_max_attempts`) so retry behavior is coherent across
    /// worker types.
    ///
    /// The attempt limit counts consecutive attempts without progress. An
    /// attempt that persisted a replication checkpoint before failing restarts
    /// the count, so each later outage gets the full retry window. Attempts
    /// that persist nothing keep counting, so retries stay bounded.
    async fn guarded_run_apply_worker(self) -> EtlResult<()> {
        let mut retry_attempts: u16 = 0;
        let mut entered_apply_loop = false;

        loop {
            let checkpoint_before = self.durability_monitor.persisted_checkpoint();
            let result = self.run_apply_worker(&mut entered_apply_loop).await;
            match result {
                Ok(()) => return Ok(()),
                Err(err) => {
                    if self.durability_monitor.persisted_checkpoint() > checkpoint_before {
                        retry_attempts = 0;
                    }

                    if err.is_postgres_dial_failure() {
                        let _ = self.source_network_failures.send(());
                    }

                    let should_shutdown = Self::handle_apply_worker_error(
                        self.config.as_ref(),
                        &self.shutdown_token,
                        &mut retry_attempts,
                        err,
                    )
                    .await?;

                    if should_shutdown {
                        return Ok(());
                    }
                }
            }
        }
    }

    /// Runs a single apply worker attempt.
    async fn run_apply_worker(&self, entered_apply_loop: &mut bool) -> EtlResult<()> {
        // Slot creation can wait indefinitely for source transactions. No apply
        // work has been accepted yet, so cancellation can close this
        // connection.
        let ShutdownResult::Ok(initialized) = with_shutdown!(
            async {
                let mut replication_client = PgReplicationClient::connect_for_apply_worker(
                    self.config.pg_connection.clone(),
                    self.pipeline_id.clone(),
                )
                .await?;
                self.destination
                    .verify_source(&self.pipeline_id, replication_client.source())
                    .await?;
                replication_client.set_slot_creation_monitor(self.slot_creation_monitor.clone());
                let start_lsn = get_start_lsn(
                    self.pipeline_id.clone(),
                    &mut replication_client,
                    &self.store,
                    self.destination.apply_slot_policy(),
                    &self.config.invalidated_slot_behavior,
                    &self.config.replication_slot,
                    *entered_apply_loop,
                )
                .await?;
                Ok::<_, EtlError>((replication_client, start_lsn))
            },
            self.shutdown_token,
        ) else {
            return Ok(());
        };
        let (replication_client, start_lsn) = initialized?;

        let worker_context = WorkerContext::Apply(Box::new(ApplyWorkerContext {
            pipeline_id: self.pipeline_id.clone(),
            config: Arc::clone(&self.config),
            pool: Arc::clone(&self.pool),
            source_network_failures: self.source_network_failures.clone(),
            store: self.store.clone(),
            destination: self.destination.clone(),
            replication_lag_monitor: self.replication_lag_monitor.clone(),
            durability_monitor: self.durability_monitor.clone(),
            slot_creation_monitor: self.slot_creation_monitor.clone(),
            shutdown_token: self.shutdown_token.clone(),
            table_sync_worker_permits: Arc::clone(&self.table_sync_worker_permits),
            memory_monitor: self.memory_monitor.clone(),
            batch_memory_governor: self.batch_memory_governor.clone(),
        }));

        // Once table-sync workers can exist, resetting their persisted state
        // would race with the state they still hold in memory.
        *entered_apply_loop = true;
        let apply_loop_result = ApplyLoop::start(
            self.pipeline_id.clone(),
            start_lsn,
            Arc::clone(&self.config),
            &replication_client,
            self.store.clone(),
            self.destination.clone(),
            self.replication_lag_monitor.clone(),
            worker_context,
            self.shutdown_token.clone(),
            self.memory_monitor.clone(),
            self.batch_memory_governor.clone(),
            None,
        )
        .await?;

        // The apply loop when used via the apply worker, should never complete
        // since it's always streaming indefinitely.
        debug_assert!(!matches!(apply_loop_result, ApplyLoopResult::Completed));

        match apply_loop_result {
            ApplyLoopResult::Completed => {
                error!("apply worker apply loop completed, but it should never complete");
            }
            ApplyLoopResult::Paused => {
                info!("apply worker apply loop paused for shutdown");
            }
        }

        Ok(())
    }
}

/// Determines the position from which the apply worker should start reading the
/// replication stream.
///
/// For an existing slot, returns the greater of its `confirmed_flush_lsn` and
/// the optional durable store checkpoint. A new slot starts at its consistent
/// point after the previous slot lineage's checkpoint has been cleared.
///
/// This is a logical replay threshold: PostgreSQL can emit transactions whose
/// COMMIT record starts at or after it, including their earlier WAL changes.
/// It need not be a commit end LSN, since slot feedback can advance to a
/// received WAL position while the apply loop is quiescent. Schema bootstrap
/// therefore selects snapshots with a commit LSN strictly below this value.
/// The slot retains the earlier `restart_lsn` needed to reconstruct replay.
///
/// When an existing slot is found, this function checks if it's been
/// invalidated. If so, it handles the situation according to the configured
/// [`InvalidatedSlotBehavior`]:
/// - [`InvalidatedSlotBehavior::Error`]: Returns an error requiring manual
///   intervention
/// - [`InvalidatedSlotBehavior::Recreate`]: Deletes the slot, resets all tables
///   to Init, clears the stale apply checkpoint, and creates a new slot
///
/// Destinations may reject a missing or advanced permanent slot.
/// When creating a new slot, this function warns if any tables already depend
/// on the apply worker for replication. Those tables can miss changes between
/// the previous slot stopping and the new slot being created.
/// Temporary slots reset tables before the first apply attempt. After the
/// apply loop has started, a new connection requires a new pipeline run so
/// active table-sync workers cannot overwrite reset state.
async fn get_start_lsn<S: StateStore + TableStateLifecycleStore>(
    pipeline_id: PipelineId,
    replication_client: &mut PgReplicationClient,
    store: &S,
    slot_policy: ApplySlotPolicy,
    invalidated_slot_behavior: &InvalidatedSlotBehavior,
    replication_slot: &ReplicationSlotConfig,
    entered_apply_loop: bool,
) -> EtlResult<PgLsn> {
    let slot_name: String = EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into()?;
    let worker_type = WorkerType::Apply;

    if replication_slot.persistence == ReplicationSlotPersistence::Temporary {
        if entered_apply_loop {
            bail!(
                ErrorKind::ReplicationSlotInvalidated,
                "Temporary apply slot cannot be resumed on a new connection",
                "Restart the pipeline to resynchronize its tables".to_owned()
            );
        }

        match replication_client.get_slot_persistence(&slot_name).await? {
            Some(ReplicationSlotPersistence::Temporary) => {
                // This connection is new, so an existing temporary slot belongs
                // to another session. Wait for that session to release it.
                bail!(
                    ErrorKind::ReplicationSlotInUse,
                    "Temporary apply slot belongs to another session",
                    format!("Waiting for replication slot '{slot_name}' to be released")
                );
            }
            Some(ReplicationSlotPersistence::Permanent) => {
                bail!(
                    ErrorKind::ConfigError,
                    "Permanent apply slot conflicts with temporary persistence",
                    format!("Drop replication slot '{slot_name}' or use permanent persistence")
                );
            }
            None => {}
        }

        // Reset before creating the new slot so it cannot be paired with a
        // checkpoint or table state from the previous session's WAL history.
        store.reset_table_states_for_resync().await?;
        let slot = replication_client.create_slot(&slot_name, replication_slot).await?;
        info!(
            slot_name,
            consistent_point = %slot.consistent_point,
            "created temporary apply slot after resetting tables for resync"
        );
        return Ok(slot.consistent_point);
    }

    // Inspect the slot before creating it so a stale checkpoint from the
    // previous lineage can be deleted first. Creating the slot before cleanup
    // would leave a crash window where a later restart could pair the new slot
    // with old persisted checkpoint.
    let slot = match replication_client.get_slot(&slot_name).await {
        Ok(slot) => GetOrCreateSlotResult::GetSlot(slot),
        Err(err) if err.kind() == ErrorKind::ReplicationSlotNotFound => {
            validate_new_apply_slot_state(store, slot_policy != ApplySlotPolicy::Independent)
                .await?;
            store.delete_replication_checkpoint(worker_type).await?;

            let slot = replication_client.create_slot(&slot_name, replication_slot).await?;
            GetOrCreateSlotResult::CreateSlot(slot)
        }
        Err(err) => return Err(err),
    };

    let slot_start_lsn = slot.get_start_lsn();

    match &slot {
        GetOrCreateSlotResult::GetSlot(result) => {
            info!(
                slot_name,
                %slot_start_lsn,
                confirmed_flush_lsn = %result.confirmed_flush_lsn,
                "apply worker replication position selected from existing replication slot"
            );
        }
        GetOrCreateSlotResult::CreateSlot(result) => {
            info!(
                slot_name,
                %slot_start_lsn,
                consistent_point = %result.consistent_point,
                "apply worker replication position selected from new replication slot"
            );
        }
    }

    if let GetOrCreateSlotResult::GetSlot(_) = &slot {
        let slot_state = replication_client.get_slot_state(&slot_name).await?;

        // If the slot was invalidated, we need to handle its invalidation based
        // on the configured rules.
        if slot_state == SlotState::Invalidated {
            return handle_invalidated_slot(
                pipeline_id,
                replication_client,
                store,
                &slot_name,
                invalidated_slot_behavior,
                replication_slot,
            )
            .await;
        }

        if slot_policy != ApplySlotPolicy::Independent {
            let checkpoint = store.get_replication_checkpoint(worker_type).await?;
            let states = store.get_table_states().await?;
            let progress = states
                .values()
                .try_for_each(|state| verify_slot_progress(state, checkpoint, slot_start_lsn));

            if let Err(error) = progress {
                if slot_policy != ApplySlotPolicy::Prepare || entered_apply_loop {
                    return Err(error);
                }

                // Legacy writers acknowledged idle WAL without storing it.
                // Keep their existing start position only during the
                // preparatory rollout. Never manufacture a
                // checkpoint from the slot.
                replication_client
                    .source()
                    .verify_legacy_feedback(&pipeline_id, checkpoint, &states, slot_start_lsn)
                    .await?;
                info!(%pipeline_id, %slot_start_lsn, "preparing legacy apply slot for durable idle feedback");
            }
        }

        // An apply slot may predate this setting. Reconcile a valid slot before
        // reuse so enabling failover does not leave it ineligible for standby
        // synchronization. Invalidated slots are handled above instead of
        // altered.
        if replication_slot.failover {
            replication_client.ensure_slot_failover(&slot_name).await?;
        }
    }

    // If the slot was created, we don't need an invalidation check. The
    // previous lineage's persisted checkpoint was deleted before creation, so
    // replication can start directly from the new slot's consistent point.
    if matches!(slot, GetOrCreateSlotResult::CreateSlot(_)) {
        return Ok(slot_start_lsn);
    }

    // A persisted checkpoint is an independent durable resume frontier. If none
    // exists, the replication slot remains the only available frontier.
    let persisted_checkpoint_lsn = store.get_replication_checkpoint(worker_type).await?;
    let Some(persisted_checkpoint_lsn) = persisted_checkpoint_lsn else {
        return Ok(slot_start_lsn);
    };

    // PostgreSQL also takes this maximum, but ETL needs the resolved frontier
    // for schema bootstrap before streaming. Using only the checkpoint could
    // select an older schema whose DDL PostgreSQL will no longer replay.
    let start_lsn = persisted_checkpoint_lsn.max(slot_start_lsn);

    if persisted_checkpoint_lsn > slot_start_lsn {
        info!(
            slot_name,
            %persisted_checkpoint_lsn,
            %slot_start_lsn,
            %start_lsn,
            "apply worker replication position was overridden by the persisted checkpoint because it was ahead"
        );
    }

    Ok(start_lsn)
}

/// Handles the case when the apply worker slot is found to be invalidated.
///
/// Depending on the configured behavior:
/// - [`InvalidatedSlotBehavior::Error`]: Returns an error with details about
///   the invalidation
/// - [`InvalidatedSlotBehavior::Recreate`]: Deletes the slot, resets all table
///   states to Init, deletes the stale apply checkpoint, and creates a new
///   slot, returning its consistent point LSN
async fn handle_invalidated_slot<S: TableStateLifecycleStore>(
    pipeline_id: PipelineId,
    replication_client: &mut PgReplicationClient,
    store: &S,
    slot_name: &str,
    behavior: &InvalidatedSlotBehavior,
    replication_slot: &ReplicationSlotConfig,
) -> EtlResult<PgLsn> {
    counter!(ETL_SLOT_INVALIDATIONS_TOTAL).increment(1);

    match behavior {
        InvalidatedSlotBehavior::Error => {
            bail!(
                ErrorKind::ReplicationSlotInvalidated,
                "Replication slot has been invalidated",
                format!(
                    "The replication slot '{}' for pipeline {} has been invalidated. This \
                     typically happens when PostgreSQL removes WAL segments the slot still needed \
                     to protect against unbounded WAL growth. Consider increasing \
                     max_slot_wal_keep_size, then reset the pipeline's table states and restart \
                     the pipeline.",
                    slot_name, pipeline_id
                )
            );
        }
        InvalidatedSlotBehavior::Recreate => {
            warn!(
                slot_name,
                %pipeline_id,
                "replication slot is invalidated, resetting all table states and recreating slot"
            );

            store.reset_table_states_for_resync().await?;

            info!(
                "reset table states to init and deleted the apply worker checkpoint for \
                 invalidated slot recovery"
            );

            replication_client.delete_slot_if_exists(slot_name).await?;
            let create_result = replication_client.create_slot(slot_name, replication_slot).await?;

            info!(
                slot_name,
                consistent_point = %create_result.consistent_point,
                "created new apply worker replication slot after invalidation recovery"
            );

            Ok(create_result.consistent_point)
        }
    }
}

/// Rejects or warns about a missing slot for synchronized tables.
async fn validate_new_apply_slot_state<S: StateStore>(
    store: &S,
    checkpointed_slot: bool,
) -> EtlResult<()> {
    let table_states = store.get_table_states().await?;

    let tables_at_risk: Vec<_> = table_states
        .iter()
        .filter(|(_, state)| state.as_type().has_completed_table_sync())
        .map(|(table_id, state)| (*table_id, state.as_type()))
        .collect();

    if tables_at_risk.is_empty() {
        return Ok(());
    }

    if checkpointed_slot {
        bail!(
            ErrorKind::InvalidState,
            "Apply slot is missing for synchronized tables",
            "Reset all table states and the apply checkpoint for a full resync".to_owned()
        );
    }

    let table_ids =
        tables_at_risk.iter().map(|(id, _)| id.to_string()).collect::<Vec<_>>().join(",");
    let table_state_types = tables_at_risk
        .iter()
        .map(|(_, state)| <&'static str>::from(*state))
        .collect::<Vec<_>>()
        .join(",");

    warn!(
        table_count = tables_at_risk.len(),
        %table_ids,
        %table_state_types,
        "creating a new apply worker replication slot for tables already in the apply phase; \
         destination data may be inconsistent if replicated table data changed after the \
         previous slot stopped and before the new slot was created"
    );

    Ok(())
}

#[cfg(test)]
mod tests {
    use etl_postgres::slots::EtlReplicationSlot;

    use crate::{
        destination::{ApplySlotPolicy, verify_slot_progress},
        error::ErrorKind,
        pipeline::PipelineId,
        postgres::client::PgReplicationClient,
        runtime::apply::worker::get_start_lsn,
        schema::{PgLsn, TableId},
        store::{StateStore, TableState, WorkerType},
        test_utils::{
            database::spawn_source_database, pipeline::random_pipeline_id, store::TestStore,
        },
    };

    /// Model a legacy acknowledgement past a transaction that produced no
    /// published rows. Only the preparatory writer may accept the old policy.
    #[tokio::test(flavor = "multi_thread")]
    async fn exclusive_legacy_idle_feedback_is_only_accepted_during_preparation() {
        let db = spawn_source_database().await;
        let mut client = PgReplicationClient::connect(db.config.clone()).await.unwrap();
        let id = PipelineId::from(random_pipeline_id());
        let slot: String = EtlReplicationSlot::for_apply_worker(&id).try_into().unwrap();
        let sql = db.client.as_ref().unwrap();
        // Model the checkpoint of the last published write. The legacy
        // decoder may have discarded even its restart position since then.
        let checkpoint: PgLsn =
            sql.query_one("select pg_current_wal_lsn()", &[]).await.unwrap().get(0);
        db.run_sql("create table before_feedback (id integer)").await.unwrap();
        client.create_slot(&slot, &Default::default()).await.unwrap();
        let restart: PgLsn = sql
            .query_one(
                "select restart_lsn from pg_replication_slots where slot_name = $1",
                &[&slot],
            )
            .await
            .unwrap()
            .get(0);
        assert!(restart > checkpoint);
        let store = TestStore::new();
        store.update_table_state(TableId::new(1), TableState::Ready).await.unwrap();
        store.upsert_replication_checkpoint(WorkerType::Apply, checkpoint).await.unwrap();

        db.run_sql("create table unrelated (id integer)").await.unwrap();
        let confirmed: PgLsn = sql
            .query_one(
                "select end_lsn from pg_replication_slot_advance($1, pg_current_wal_flush_lsn())",
                &[&slot],
            )
            .await
            .unwrap()
            .get(0);
        assert!(confirmed > checkpoint);

        for (policy, reconnect) in [
            (ApplySlotPolicy::Strict, false),
            (ApplySlotPolicy::Prepare, true),
            (ApplySlotPolicy::Strict, true),
        ] {
            let error = get_start_lsn(
                id.clone(),
                &mut client,
                &store,
                policy,
                &Default::default(),
                &Default::default(),
                reconnect,
            )
            .await
            .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidState);
        }

        let start = get_start_lsn(
            id.clone(),
            &mut client,
            &store,
            ApplySlotPolicy::Prepare,
            &Default::default(),
            &Default::default(),
            false,
        )
        .await
        .unwrap();
        assert_eq!(start, confirmed);
        assert_eq!(
            store.get_replication_checkpoint(WorkerType::Apply).await.unwrap(),
            Some(checkpoint)
        );

        // The exception only applies to an existing, unchanged slot with
        // durable progress for every Ready table.
        let states = store.get_table_states().await.unwrap();
        let changed = client
            .source()
            .verify_legacy_feedback(&id, Some(checkpoint), &states, checkpoint)
            .await
            .unwrap_err();
        assert_eq!(changed.kind(), ErrorKind::InvalidState);

        store.delete_replication_checkpoint(WorkerType::Apply).await.unwrap();
        let missing = get_start_lsn(
            id.clone(),
            &mut client,
            &store,
            ApplySlotPolicy::Prepare,
            &Default::default(),
            &Default::default(),
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(missing.kind(), ErrorKind::InvalidState);

        store.upsert_replication_checkpoint(WorkerType::Apply, checkpoint).await.unwrap();
        sql.execute("select pg_drop_replication_slot($1)", &[&slot]).await.unwrap();
        let dropped = get_start_lsn(
            id,
            &mut client,
            &store,
            ApplySlotPolicy::Prepare,
            &Default::default(),
            &Default::default(),
            false,
        )
        .await
        .unwrap_err();
        assert_eq!(dropped.kind(), ErrorKind::InvalidState);
        assert_eq!(
            store.get_replication_checkpoint(WorkerType::Apply).await.unwrap(),
            Some(checkpoint)
        );
    }

    #[test]
    fn ready_requires_a_checkpoint_covering_slot_feedback() {
        let state = TableState::Ready;
        assert!(verify_slot_progress(&state, None, 100.into()).is_err());
        assert!(verify_slot_progress(&state, Some(99.into()), 100.into()).is_err());
        verify_slot_progress(&state, Some(100.into()), 100.into()).unwrap();
        verify_slot_progress(&state, Some(101.into()), 100.into()).unwrap();
    }

    #[test]
    fn sync_handoff_covers_progress_before_first_apply_checkpoint() {
        let state = TableState::SyncDone { lsn: 100.into(), table_decoding_state: None };
        verify_slot_progress(&state, None, 100.into()).unwrap();
        verify_slot_progress(&state, Some(90.into()), 100.into()).unwrap();
        verify_slot_progress(&state, Some(110.into()), 110.into()).unwrap();
        assert!(verify_slot_progress(&state, None, 101.into()).is_err());
        assert!(verify_slot_progress(&state, Some(110.into()), 111.into()).is_err());
    }

    #[test]
    fn fresh_copy_does_not_depend_on_the_old_apply_slot() {
        verify_slot_progress(&TableState::Init, None, 100.into()).unwrap();
    }
}
