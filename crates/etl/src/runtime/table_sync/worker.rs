use std::{
    any::Any,
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use etl_config::shared::PipelineConfig;
use etl_postgres::slots::EtlReplicationSlot;
use futures::FutureExt;
use metrics::counter;
use tokio::{
    sync::{Mutex, MutexGuard, Notify, Semaphore, futures::Notified, watch},
    task::AbortHandle,
    time::Instant,
};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{Instrument, debug, error, info, warn};

#[cfg(feature = "failpoints")]
use crate::failpoints::{
    TABLE_SYNC_AFTER_SYNC_DONE_WRITE_FP, TABLE_SYNC_BEFORE_CATCHUP_STREAM_FP,
    TABLE_SYNC_BEFORE_CLEANUP_FP, etl_fail_point,
};
use crate::{
    bail,
    destination::PipelineDestination,
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
    observability::{ERROR_TYPE_LABEL, ETL_WORKER_ERRORS_TOTAL, WORKER_TYPE_LABEL},
    pipeline::PipelineId,
    postgres::client::{PgReplicationClient, SlotCreationMonitor},
    replication::{
        ApplyLoop, ApplyLoopResult, ReplicationLagMonitor, TableSyncResult, TableSyncWorkerContext,
        WorkerContext, WorkerType, start_table_sync,
        state::{TableRetryPolicy, TableState, TableStateType},
    },
    runtime::{
        BatchMemoryGovernor, MemoryMonitor, TableSyncWorkerPool,
        concurrency::{ShutdownResult, with_shutdown},
        error_policy::{RetryDirective, build_error_handling_policy},
        table_sync::TableSyncWorkerId,
    },
    schema::TableId,
    store::{PipelineStore, StateStore},
};

/// Result for a table sync worker task.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum TableSyncWorkerResult {
    /// The worker completed the sync flow successfully.
    Completed,
    /// The worker stopped because shutdown was requested.
    Shutdown,
    /// The worker stopped after persisting the table error state.
    Errored,
}

/// Builds an error from a panic caught inside the table sync worker.
fn table_sync_worker_panic_error(payload: Box<dyn Any + Send>) -> EtlError {
    let detail = if let Some(message) = payload.downcast_ref::<&'static str>() {
        message.to_string()
    } else if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else {
        "Table sync worker panicked with non-string payload".to_owned()
    };

    etl_error!(ErrorKind::TableSyncWorkerPanic, "Table sync worker panicked", detail)
}

/// Constructs a timed retry without overflowing the duration or timestamp.
fn timed_retry_policy(delay: Duration, now: DateTime<Utc>) -> EtlResult<TableRetryPolicy> {
    let delay = ChronoDuration::from_std(delay).map_err(
        |err| etl_error!(ErrorKind::ConfigError, "Table retry delay is out of range", source: err),
    )?;
    let next_retry = now.checked_add_signed(delay).ok_or_else(|| {
        etl_error!(ErrorKind::ConfigError, "Table retry timestamp is out of range")
    })?;

    Ok(TableRetryPolicy::TimedRetry { next_retry })
}

/// The table state and the signals used during one worker task.
#[derive(Debug)]
struct TableSyncWorkerStateInner {
    /// Source table assigned to this task.
    table_id: TableId,
    /// Current replication phase shared by Apply and the table-sync worker.
    table_state: Mutex<TableState>,
    /// Wakes waiters after the phase changes under the state mutex.
    changed: Notify,
    /// Set once this task publishes `SyncDone`. Apply can replace that state
    /// afterwards, for example with `Errored`, but the handoff stays done.
    /// Only accessed while holding `table_state`, so `Relaxed` is enough.
    handed_off: AtomicBool,
    /// Cancelled when the task's exit guard drops, even if the task exits
    /// before publishing a final phase.
    exited: CancellationToken,
}

/// State shared by Apply and all attempts of one table-sync task.
#[derive(Debug, Clone)]
pub(crate) struct TableSyncWorkerState {
    /// Shared across handles for this task, including its retry attempts.
    inner: Arc<TableSyncWorkerStateInner>,
}

impl TableSyncWorkerState {
    fn new(table_id: TableId, table_state: TableState) -> Self {
        Self {
            inner: Arc::new(TableSyncWorkerStateInner {
                table_id,
                table_state: Mutex::new(table_state),
                changed: Notify::new(),
                handed_off: AtomicBool::new(false),
                exited: CancellationToken::new(),
            }),
        }
    }

    /// Creates a worker state outside the pool for handoff tests.
    #[cfg(test)]
    pub(crate) fn new_for_test(table_id: TableId, table_state: TableState) -> Self {
        Self::new(table_id, table_state)
    }

    /// Locks the state for reading or changing it.
    pub(crate) async fn lock(&self) -> TableSyncWorkerStateGuard<'_> {
        TableSyncWorkerStateGuard { state: self, table_state: self.inner.table_state.lock().await }
    }

    /// Returns the task-owned guard that signals exit when dropped.
    pub(crate) fn exit_guard(&self) -> DropGuard {
        self.inner.exited.clone().drop_guard()
    }
}

/// Exclusive access to one table's synchronization state.
///
/// The catchup waits consume the guard so the other worker can make its
/// transition.
#[derive(Debug)]
pub(crate) struct TableSyncWorkerStateGuard<'a> {
    /// Provides access to the signals and lets the wait reacquire the lock.
    state: &'a TableSyncWorkerState,
    /// Holds exclusive access to the replication phase until released.
    table_state: MutexGuard<'a, TableState>,
}

impl<'a> TableSyncWorkerStateGuard<'a> {
    /// Returns the current table state.
    pub(crate) fn table_state(&self) -> TableState {
        self.table_state.clone()
    }

    /// Publishes a transition only after any required durable write succeeds.
    pub(crate) async fn set_and_store<S: StateStore>(
        &mut self,
        state: TableState,
        state_store: &S,
    ) -> EtlResult<()> {
        if state.as_type().should_store() {
            state_store.update_table_state(self.state.inner.table_id, state.clone()).await?;

            #[cfg(feature = "failpoints")]
            if matches!(state, TableState::SyncDone { .. }) {
                etl_fail_point(TABLE_SYNC_AFTER_SYNC_DONE_WRITE_FP)?;
            }
        }

        let handed_off = matches!(state, TableState::SyncDone { .. });
        self.set(state);
        if handed_off {
            self.state.inner.handed_off.store(true, Ordering::Relaxed);
        }

        Ok(())
    }

    /// Returns whether this task has published `SyncDone`, whatever the
    /// current state is.
    pub(crate) fn has_handed_off(&self) -> bool {
        self.state.inner.handed_off.load(Ordering::Relaxed)
    }

    /// Waits for Apply to assign a catchup target or request shutdown.
    pub(crate) async fn wait_for_catchup_start(
        mut self,
        shutdown_token: &CancellationToken,
    ) -> ShutdownResult<(), ()> {
        while !matches!(*self.table_state, TableState::Catchup { .. }) {
            let (state, changed) = self.subscribe_and_unlock();

            let ShutdownResult::Ok(guard) = with_shutdown!(
                async {
                    changed.await;
                    state.lock().await
                },
                shutdown_token,
            ) else {
                return ShutdownResult::Shutdown(());
            };

            self = guard;
        }

        ShutdownResult::Ok(())
    }

    /// Waits for the current attempt to leave `Catchup` or for shutdown.
    ///
    /// A retry can pass through several states while Apply is waiting. Only
    /// Apply can put the next attempt in `Catchup`. After the task signals
    /// exit, the wait checks the state under the lock before deciding whether
    /// the handoff is incomplete.
    ///
    /// Returns [`ErrorKind::InvalidState`] if the task exits while the table
    /// remains in `Catchup`.
    ///
    /// # Panics
    ///
    /// In debug builds, panics if the table is outside `Catchup` on entry.
    pub(crate) async fn wait_for_catchup_end(
        mut self,
        shutdown_token: &CancellationToken,
    ) -> EtlResult<ShutdownResult<(), ()>> {
        debug_assert!(
            matches!(*self.table_state, TableState::Catchup { .. }),
            "Apply must enter catchup before waiting for it to end",
        );

        while let TableState::Catchup { lsn } = *self.table_state {
            if self.state.inner.exited.is_cancelled() {
                if shutdown_token.is_cancelled() {
                    return Ok(ShutdownResult::Shutdown(()));
                }

                let table_id = self.state.inner.table_id;

                bail!(
                    ErrorKind::InvalidState,
                    "Table sync worker exited during catchup",
                    format!("Table {table_id} was still in catchup at LSN {lsn}")
                );
            }

            let (state, changed) = self.subscribe_and_unlock();

            tokio::select! {
                biased;

                () = shutdown_token.cancelled() => return Ok(ShutdownResult::Shutdown(())),

                () = changed => {}

                () = state.inner.exited.cancelled() => {}
            }

            let ShutdownResult::Ok(guard) = with_shutdown!(state.lock(), shutdown_token) else {
                return Ok(ShutdownResult::Shutdown(()));
            };

            self = guard;
        }

        Ok(ShutdownResult::Ok(()))
    }

    /// Updates the in-memory state and notifies waiters under the same lock.
    fn set(&mut self, state: TableState) {
        info!(
            table_id = self.state.inner.table_id.0,
            from_state = %*self.table_state,
            to_state = %state,
            "table state changing",
        );

        *self.table_state = state;
        self.state.inner.changed.notify_waiters();
    }

    /// Subscribes before unlocking so a transition cannot slip between the
    /// predicate check and subscription.
    fn subscribe_and_unlock(self) -> (&'a TableSyncWorkerState, Notified<'a>) {
        let state = self.state;

        // notify_waiters() also reaches a Notified that has yet to be polled.
        let changed = state.inner.changed.notified();
        drop(self);

        (state, changed)
    }
}

/// Handle for monitoring and controlling table sync workers.
///
/// [`TableSyncWorkerHandle`] provides control and observability for table
/// synchronization workers. It exposes both the worker's state and completion
/// status, enabling coordination with other parts of the system.
#[derive(Debug)]
pub(crate) struct TableSyncWorkerHandle {
    worker_id: TableSyncWorkerId,
    state: TableSyncWorkerState,
    abort_handle: AbortHandle,
}

impl TableSyncWorkerHandle {
    /// Creates a new handle with the given worker ID, state, and abort handle.
    pub(crate) fn new(
        worker_id: TableSyncWorkerId,
        state: TableSyncWorkerState,
        abort_handle: AbortHandle,
    ) -> Self {
        Self { worker_id, state, abort_handle }
    }

    /// Returns the unique identifier for this worker run.
    pub(crate) fn worker_id(&self) -> TableSyncWorkerId {
        self.worker_id
    }

    /// Returns the worker's state.
    pub(crate) fn state(&self) -> TableSyncWorkerState {
        self.state.clone()
    }

    /// Checks if the worker task has finished.
    pub(crate) fn is_finished(&self) -> bool {
        self.abort_handle.is_finished()
    }
}

/// Worker responsible for synchronizing individual tables from Postgres to
/// destinations.
///
/// [`TableSyncWorker`] handles the complete lifecycle of table synchronization,
/// including initial data copying, incremental catchup, and coordination with
/// apply workers. Each worker is responsible for a single table and manages its
/// own replication slot.
///
/// The worker coordinates with the apply worker through shared state and
/// implements sophisticated retry and error handling logic to ensure robust
/// operation.
#[derive(Debug)]
pub(crate) struct TableSyncWorker<S, D> {
    source_network_failures: watch::Sender<()>,
    pipeline_id: PipelineId,
    config: Arc<PipelineConfig>,
    table_id: TableId,
    store: S,
    destination: D,
    replication_lag_monitor: ReplicationLagMonitor,
    /// Shared observations aggregate concurrent slot creation attempts.
    slot_creation_monitor: SlotCreationMonitor,
    shutdown_token: CancellationToken,
    run_permit: Arc<Semaphore>,
    memory_monitor: MemoryMonitor,
    batch_memory_governor: BatchMemoryGovernor,
}

impl<S, D> TableSyncWorker<S, D> {
    /// Creates a new table sync worker with the given configuration and
    /// dependencies.
    ///
    /// This constructor initializes all necessary components for table
    /// synchronization, including coordination channels, resource permits, and
    /// storage interfaces. The worker is ready to start synchronization upon
    /// creation.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn new(
        pipeline_id: PipelineId,
        config: Arc<PipelineConfig>,
        source_network_failures: watch::Sender<()>,
        table_id: TableId,
        store: S,
        destination: D,
        replication_lag_monitor: ReplicationLagMonitor,
        slot_creation_monitor: SlotCreationMonitor,
        shutdown_token: CancellationToken,
        run_permit: Arc<Semaphore>,
        memory_monitor: MemoryMonitor,
        batch_memory_governor: BatchMemoryGovernor,
    ) -> Self {
        Self {
            pipeline_id,
            config,
            source_network_failures,
            table_id,
            store,
            destination,
            replication_lag_monitor,
            slot_creation_monitor,
            shutdown_token,
            run_permit,
            memory_monitor,
            batch_memory_governor,
        }
    }
}

impl<S, D> TableSyncWorker<S, D>
where
    S: PipelineStore,
    D: PipelineDestination,
{
    /// Loads the table's initial state and spawns its sync task.
    pub(crate) async fn spawn_into_pool(self, pool: &TableSyncWorkerPool) -> EtlResult<()> {
        debug!(table_id = self.table_id.0, "starting table sync worker");

        let Some(table_state) = self.store.get_table_state(self.table_id).await? else {
            bail!(
                ErrorKind::InvalidState,
                "Table state not found",
                format!("Table state missing for table {}", self.table_id)
            );
        };

        info!(
            table_id = self.table_id.0,
            %table_state,
            "loaded table sync worker state",
        );

        let state = TableSyncWorkerState::new(self.table_id, table_state);
        let table_id = self.table_id;

        let table_sync_worker_span = tracing::info_span!(
            "table_sync_worker",
            pipeline_id = %self.pipeline_id,
            publication_name = self.config.publication_name,
            table_id = self.table_id.0,
        );

        let task_state = state.clone();
        let future = async move {
            let result = self.run_table_sync_worker_task(task_state).await;

            // Preserve the task error if Apply reports the interrupted handoff
            // first.
            if let Err(error) = &result {
                error!(error = %error, "table sync worker exited with error");
            }

            result
        }
        .instrument(table_sync_worker_span);

        pool.spawn(table_id, state, future).await;

        Ok(())
    }

    /// Records a table failure and prepares a retry when the policy permits.
    ///
    /// Returns `Ok(None)` once the next attempt is ready, or the worker's exit
    /// result if it should stop. Store failures propagate to the caller.
    async fn handle_table_sync_worker_error(
        &self,
        state: &TableSyncWorkerState,
        retry_attempts: u16,
        error: EtlError,
    ) -> EtlResult<Option<TableSyncWorkerResult>> {
        let table_id = self.table_id;
        error!(table_id = table_id.0, error = %error, "table sync worker failed");

        let mut state_guard = state.lock().await;
        let table_state_type = state_guard.table_state.as_type();

        // Preserve a completed handoff, including a SyncDone write that
        // committed before the store returned an error to this worker.
        if !table_state_type.would_perform_table_sync()
            || (table_state_type == TableStateType::Catchup
                && self
                    .store
                    .get_table_state(table_id)
                    .await?
                    .is_some_and(|state| state.as_type().has_completed_table_sync()))
        {
            return Err(error);
        }

        let policy = build_error_handling_policy(&error);
        let retry_delay = Duration::from_millis(self.config.table_error_retry_delay_ms);
        let retry_scheduled_at = Instant::now();
        let max_attempts = self.config.table_error_retry_max_attempts.get();
        let retry_policy = match policy.retry_directive() {
            RetryDirective::Timed if retry_attempts < max_attempts => {
                timed_retry_policy(retry_delay, Utc::now())?
            }
            RetryDirective::Timed => {
                warn!(
                    table_id = table_id.0,
                    max_attempts, "max automatic retry attempts reached, switching to manual retry"
                );

                TableRetryPolicy::ManualRetry
            }
            RetryDirective::Manual => TableRetryPolicy::ManualRetry,
            RetryDirective::NoRetry => TableRetryPolicy::NoRetry,
        };
        let errored = TableState::Errored {
            reason: error.to_string(),
            solution: policy.solution().map(str::to_owned),
            retry_policy: retry_policy.clone(),
            source_err: error,
        };
        let error_type = match retry_policy {
            TableRetryPolicy::TimedRetry { .. } => "timed",
            TableRetryPolicy::ManualRetry => "manual",
            TableRetryPolicy::NoRetry => "no_retry",
        };

        counter!(
            ETL_WORKER_ERRORS_TOTAL,
            WORKER_TYPE_LABEL => "table_sync",
            ERROR_TYPE_LABEL => error_type,
        )
        .increment(1);

        // Keep the failure and next retry time visible during backoff.
        state_guard.set_and_store(errored, &self.store).await?;
        drop(state_guard);

        let TableRetryPolicy::TimedRetry { .. } = retry_policy else {
            info!(
                table_id = table_id.0,
                "table sync worker stopped after persisting terminal error state"
            );

            return Ok(Some(TableSyncWorkerResult::Errored));
        };

        let remaining = retry_delay.saturating_sub(retry_scheduled_at.elapsed());
        info!(
            table_id = table_id.0,
            sleep_duration_ms = remaining.as_millis(),
            "retrying table sync worker",
        );

        let ShutdownResult::Ok(mut state_guard) = with_shutdown!(
            async {
                if !remaining.is_zero() {
                    tokio::time::sleep(remaining).await;
                }

                state.lock().await
            },
            self.shutdown_token,
        ) else {
            info!(table_id = table_id.0, "shutting down table sync worker while waiting to retry");

            return Ok(Some(TableSyncWorkerResult::Shutdown));
        };

        if self.shutdown_token.is_cancelled() {
            return Ok(Some(TableSyncWorkerResult::Shutdown));
        }

        // Init starts a fresh snapshot. The copy path needs the saved schema
        // and destination metadata until it has dropped the previous table.
        state_guard.set_and_store(TableState::Init, &self.store).await?;

        Ok(None)
    }

    /// Runs the table sync worker task and converts panics to table errors.
    async fn run_table_sync_worker_task(
        self,
        state: TableSyncWorkerState,
    ) -> EtlResult<TableSyncWorkerResult> {
        let mut retry_attempts = 0;
        let result =
            AssertUnwindSafe(self.guarded_run_table_sync_worker(&state, &mut retry_attempts))
                .catch_unwind()
                .await;

        match result {
            Ok(result) => result,
            Err(payload) => {
                let error = table_sync_worker_panic_error(payload);
                self.handle_table_sync_worker_error(&state, retry_attempts, error)
                    .await?
                    .ok_or_else(|| {
                        etl_error!(
                            ErrorKind::InvalidState,
                            "Table sync worker panic requested retry after unwinding"
                        )
                    })
            }
        }
    }

    /// Runs table synchronization with a retry budget owned by this task.
    async fn guarded_run_table_sync_worker(
        &self,
        state: &TableSyncWorkerState,
        retry_attempts: &mut u16,
    ) -> EtlResult<TableSyncWorkerResult> {
        loop {
            let error = match self.run_table_sync_worker(state.clone()).await {
                Ok(result) => return Ok(result),
                Err(error) => error,
            };

            if error.is_postgres_dial_failure() {
                let _ = self.source_network_failures.send(());
            }

            if let Some(result) =
                self.handle_table_sync_worker_error(state, *retry_attempts, error).await?
            {
                return Ok(result);
            }

            *retry_attempts += 1;
        }
    }

    /// Executes the core table synchronization process.
    ///
    /// This method orchestrates the complete table sync workflow: acquiring run
    /// permits, establishing replication connections, performing initial data
    /// sync, running catchup replication, and cleaning up resources. It handles
    /// both the bulk data copy state and the incremental table state.
    async fn run_table_sync_worker(
        &self,
        state: TableSyncWorkerState,
    ) -> EtlResult<TableSyncWorkerResult> {
        debug!(
            table_id = self.table_id.0,
            "waiting to acquire a running permit for table sync worker"
        );

        // Acquire the permit before connecting to bound source connections.
        let ShutdownResult::Ok(permit) =
            with_shutdown!(Arc::clone(&self.run_permit).acquire_owned(), self.shutdown_token)
        else {
            info!(
                table_id = self.table_id.0,
                "shutting down table sync worker while waiting for a run permit"
            );

            return Ok(TableSyncWorkerResult::Shutdown);
        };
        let _permit = permit.map_err(|err| {
            etl_error!(
                ErrorKind::InvalidState,
                "Table sync worker semaphore closed while acquiring run permit",
                err
            )
        })?;

        info!(table_id = self.table_id.0, "acquired running permit for table sync worker");

        // Keep the owned permit alive for the full worker run so concurrency
        // stays bounded until the worker fully exits.

        // The connection must exit with its worker to release the slot.
        let ShutdownResult::Ok(replication_client) = with_shutdown!(
            PgReplicationClient::connect_for_table_sync_worker(
                self.config.pg_connection.clone(),
                self.pipeline_id.clone(),
                self.table_id,
            ),
            self.shutdown_token,
        ) else {
            return Ok(TableSyncWorkerResult::Shutdown);
        };
        let mut replication_client = replication_client?;
        replication_client.set_slot_creation_monitor(self.slot_creation_monitor.clone());

        let table_sync_result = start_table_sync(
            self.pipeline_id.clone(),
            Arc::clone(&self.config),
            &mut replication_client,
            self.table_id,
            state.clone(),
            self.store.clone(),
            self.destination.clone(),
            self.replication_lag_monitor.clone(),
            self.shutdown_token.clone(),
            self.memory_monitor.clone(),
            self.batch_memory_governor.clone(),
        )
        .await;

        let (start_lsn, replicated_table_schema) = match table_sync_result {
            Ok(TableSyncResult::Completed { start_lsn, replicated_table_schema }) => {
                (start_lsn, replicated_table_schema)
            }
            Ok(TableSyncResult::Stopped) => {
                info!(table_id = self.table_id.0, "table sync was stopped");

                return Ok(TableSyncWorkerResult::Shutdown);
            }
            Ok(TableSyncResult::NotRequired) => {
                info!(table_id = self.table_id.0, "table sync was not required");

                return Ok(TableSyncWorkerResult::Completed);
            }
            Err(err) => {
                return Err(err);
            }
        };

        // Let tests fail after the apply worker has entered `Catchup`, so they
        // cover the apply worker unblocking on `Errored`.
        #[cfg(feature = "failpoints")]
        etl_fail_point(TABLE_SYNC_BEFORE_CATCHUP_STREAM_FP)?;

        let worker_context = WorkerContext::TableSync(TableSyncWorkerContext {
            table_id: self.table_id,
            table_sync_worker_state: state.clone(),
            state_store: self.store.clone(),
        });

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
            Some(replicated_table_schema),
        )
        .await?;

        match apply_loop_result {
            ApplyLoopResult::Completed => {
                // Let tests change the shared state between the handoff and
                // the cleanup check.
                #[cfg(feature = "failpoints")]
                etl_fail_point(TABLE_SYNC_BEFORE_CLEANUP_FP)?;

                // The terminal commit requests `Complete` before its
                // destination write has finished. That intent must not become
                // `ApplyLoopResult::Completed` until the write reports
                // `Durable` and `SyncDone` has been stored. Check the state
                // again at the cleanup boundary so a future ordering regression
                // cannot delete its persisted checkpoint and replication slot
                // prematurely.
                //
                // The apply worker may already have observed the durable
                // handover and moved the shared state to `Ready`, or to
                // `Errored` if a later row failed to decode, before this
                // worker reaches cleanup. Check the handoff itself rather
                // than the current state.
                let state_guard = state.lock().await;
                let table_state = state_guard.table_state.as_type();
                let handed_off = state_guard.has_handed_off();
                drop(state_guard);
                if !handed_off {
                    bail!(
                        ErrorKind::InvalidState,
                        "Table sync apply loop completed before reaching the expected state",
                        format!(
                            "Expected SyncDone or Ready before resource cleanup, found \
                             {table_state}"
                        )
                    );
                }

                info!(
                    table_id = self.table_id.0,
                    "table sync apply loop completed successfully, deleting slot"
                );

                // Catchup has completed, so cleanup failures should not turn a
                // completed table sync into a replication failure.
                if let Err(err) =
                    self.cleanup_resources(&replication_client, self.store.clone()).await
                {
                    warn!(
                        table_id = self.table_id.0,
                        error = %err,
                        "failed to clean up table sync resources after completion"
                    );
                }

                Ok(TableSyncWorkerResult::Completed)
            }
            ApplyLoopResult::Paused => {
                info!(table_id = self.table_id.0, "table sync apply loop paused for shutdown");

                Ok(TableSyncWorkerResult::Shutdown)
            }
        }
    }

    /// Attempts to clean up resources after the durable handoff.
    ///
    /// Cleanup is best effort. A worker exit or source outage can leave an
    /// unused slot retaining WAL. Drop the slot first so a checkpoint
    /// deletion error cannot leave it behind.
    /// A fresh copy clears any old checkpoint before creating a new slot.
    async fn cleanup_resources(
        &self,
        replication_client: &PgReplicationClient,
        store: S,
    ) -> EtlResult<()> {
        let slot_name: String =
            EtlReplicationSlot::for_table_sync_worker(&self.pipeline_id, self.table_id)
                .try_into()?;
        replication_client.delete_slot_if_exists(&slot_name).await?;

        store.delete_replication_checkpoint(WorkerType::TableSync { table_id: self.table_id }).await
    }
}

#[cfg(test)]
mod tests {
    use std::{
        pin::pin,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        task::{Context, Poll},
        time::Duration,
    };

    use chrono::{DateTime, Utc};
    use futures::{
        FutureExt,
        task::{ArcWake, waker_ref},
    };
    use tokio_postgres::types::PgLsn;
    use tokio_util::sync::CancellationToken;

    use super::timed_retry_policy;
    use crate::{
        error::ErrorKind,
        replication::state::{TableRetryPolicy, TableState},
        runtime::{concurrency::ShutdownResult, table_sync::TableSyncWorkerState},
        schema::TableId,
    };

    /// Records whether the waiter's registered waker was called.
    #[derive(Default)]
    struct WaiterWake(AtomicBool);

    impl ArcWake for WaiterWake {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            arc_self.0.store(true, Ordering::Relaxed);
        }
    }

    #[tokio::test]
    async fn state_change_before_first_poll_reaches_waiter() {
        let lsn = PgLsn::from(10);
        let state = TableSyncWorkerState::new(TableId::new(1), TableState::SyncWait { lsn });

        let (_, changed) = state.lock().await.subscribe_and_unlock();

        let mut apply = state.lock().now_or_never().expect("subscription retained the lock");
        apply.set(TableState::Catchup { lsn });
        drop(apply);

        assert_eq!(changed.now_or_never(), Some(()));
    }

    #[tokio::test]
    async fn catchup_start_shutdown_interrupts_lock_reacquisition() {
        let lsn = PgLsn::from(10);
        let state = TableSyncWorkerState::new(TableId::new(1), TableState::SyncWait { lsn });
        let shutdown_token = CancellationToken::new();

        let mut wait = pin!(state.lock().await.wait_for_catchup_start(&shutdown_token));
        assert!(wait.as_mut().now_or_never().is_none());

        let mut apply = state.lock().now_or_never().expect("waiter retained the lock");
        apply.set(TableState::Catchup { lsn });

        assert!(wait.as_mut().now_or_never().is_none());

        shutdown_token.cancel();

        assert!(matches!(wait.as_mut().now_or_never(), Some(ShutdownResult::Shutdown(()))));
        drop(apply);
    }

    #[tokio::test]
    async fn catchup_worker_exit_wakes_parked_and_late_waiters() {
        let state = TableSyncWorkerState::new(
            TableId::new(1),
            TableState::Catchup { lsn: PgLsn::from(10) },
        );
        let shutdown_token = CancellationToken::new();
        let exit_guard = state.exit_guard();

        let guard = state.lock().await;
        let mut wait = pin!(guard.wait_for_catchup_end(&shutdown_token));

        let wake = Arc::new(WaiterWake::default());
        let waker = waker_ref(&wake);
        let mut context = Context::from_waker(&waker);

        assert!(wait.as_mut().poll(&mut context).is_pending());
        assert!(!wake.0.load(Ordering::Relaxed));

        let guard = state.lock().now_or_never().expect("parked waiter retained the lock");
        drop(exit_guard);

        assert!(wake.0.load(Ordering::Relaxed));
        drop(guard);

        let Poll::Ready(Err(error)) = wait.as_mut().poll(&mut context) else {
            panic!("Expected an interrupted handoff error");
        };
        assert_eq!(error.kind(), ErrorKind::InvalidState);

        shutdown_token.cancel();

        assert!(matches!(
            state.lock().await.wait_for_catchup_end(&shutdown_token).now_or_never(),
            Some(Ok(ShutdownResult::Shutdown(()))),
        ));
    }

    /// Checked retry construction preserves the requested delay at both bounds.
    #[test]
    fn timed_retry_policy_preserves_delay() {
        let now = DateTime::from_timestamp(0, 0).unwrap();
        for delay_ms in [1_000, 86_400_000] {
            let policy = timed_retry_policy(Duration::from_millis(delay_ms), now).unwrap();
            let TableRetryPolicy::TimedRetry { next_retry } = policy else {
                panic!("Expected timed retry policy");
            };
            assert_eq!((next_retry - now).to_std().unwrap(), Duration::from_millis(delay_ms));
        }
    }

    /// Oversized durations and overflowing deadlines are typed failures, not
    /// panics.
    #[test]
    fn timed_retry_policy_rejects_overflow() {
        let now = DateTime::from_timestamp(0, 0).unwrap();
        for (delay, now) in [
            (Duration::from_millis(u64::MAX), now),
            (Duration::from_millis(u64::try_from(i64::MAX).unwrap()), now),
            (Duration::from_secs(1), DateTime::<Utc>::MAX_UTC),
        ] {
            let err = timed_retry_policy(delay, now).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::ConfigError);
        }
    }
}
