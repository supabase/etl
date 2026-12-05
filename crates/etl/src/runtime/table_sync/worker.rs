use std::{
    any::Any,
    ops::{Deref, DerefMut},
    panic::AssertUnwindSafe,
    sync::Arc,
    time::Duration,
};

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use etl_config::shared::PipelineConfig;
use etl_postgres::slots::EtlReplicationSlot;
use futures::FutureExt;
use metrics::counter;
use tokio::{
    sync::{Mutex, MutexGuard, Notify, Semaphore, watch},
    task::AbortHandle,
};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{Instrument, debug, error, info, warn};

#[cfg(feature = "failpoints")]
use crate::failpoints::{TABLE_SYNC_WORKER_BEFORE_STREAMING_FP, etl_fail_point};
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
        state::{TableError, TableRetryPolicy, TableState, TableStateType},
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

/// Formats state types without using debug output.
fn format_state_types(state_types: &[TableStateType]) -> String {
    state_types.iter().copied().map(Into::into).collect::<Vec<&'static str>>().join(",")
}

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

/// Outcome of waiting for a table-sync worker to reach a table state.
///
/// Returned by
/// [`TableSyncWorkerStateGuard::wait_for_state_type_or_worker_exit`].
#[derive(Debug)]
pub(crate) enum WorkerStateWait<G> {
    /// The table reached a requested state; the guard holds the state lock.
    Reached(G),
    /// The worker task exited without reaching a requested state, so the
    /// state can no longer change.
    WorkerExited,
    /// Shutdown was requested before the table reached a requested state.
    Shutdown,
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

/// Internal state of [`TableSyncWorkerState`].
#[derive(Debug)]
pub(crate) struct TableSyncWorkerStateInner {
    /// Unique identifier for the table whose state this structure tracks.
    table_id: TableId,
    /// Current table state, this is the authoritative in-memory state.
    table_state: TableState,
    /// Notification mechanism for notifying state changes to waiting workers.
    state_change: Arc<Notify>,
    /// Number of consecutive automatic retry attempts.
    retry_attempts: u16,
}

impl TableSyncWorkerStateInner {
    /// Updates the table's table state and notifies all waiting workers.
    ///
    /// This method provides the core state transition mechanism for table
    /// synchronization. It atomically updates the in-memory state and
    /// broadcasts the change to any workers that may be waiting for state
    /// transitions.
    pub(crate) fn set(&mut self, state: TableState) {
        info!(
            table_id = self.table_id.0,
            from_state = %self.table_state,
            to_state = %state,
            "table state changing",
        );

        self.table_state = state;

        // Broadcast notification to all active waiters.
        //
        // Note that this notify will not wake up waiters that will be coming in
        // the future since no permit is stored, only active listeners will be
        // notified.
        self.state_change.notify_waiters();
    }

    /// Returns the number of consecutive automatic retry attempts.
    pub(crate) fn retry_attempts(&self) -> u16 {
        self.retry_attempts
    }

    /// Increments the retry attempt counter and returns the updated value.
    pub(crate) fn increment_retry_attempts(&mut self) -> u16 {
        self.retry_attempts = self.retry_attempts.saturating_add(1);
        self.retry_attempts
    }

    /// Resets the automatic retry attempt counter to zero.
    pub(crate) fn reset_retry_attempts(&mut self) {
        self.retry_attempts = 0;
    }

    /// Persists the table state when required, then updates it in memory.
    ///
    /// Persisted transitions are not visible to waiting workers until storage
    /// succeeds. In-memory-only transitions are applied immediately.
    pub(crate) async fn set_and_store<S: StateStore>(
        &mut self,
        state: TableState,
        state_store: &S,
    ) -> EtlResult<()> {
        if state.as_type().should_store() {
            state_store.update_table_state(self.table_id, state.clone()).await?;
        }

        self.set(state);

        Ok(())
    }

    /// Rolls back the table's table state to the previous version.
    ///
    /// This method coordinates rollback operations between persistent storage
    /// and in-memory state. It first queries the state store to retrieve the
    /// previous state, then applies that state to the in-memory representation
    /// and notifies any waiting workers of the change.
    pub(crate) async fn rollback<S: StateStore>(&mut self, state_store: &S) -> EtlResult<()> {
        // We rollback the state in the store and then also set the rolled back
        // state in memory.
        let previous_state = state_store.rollback_table_state(self.table_id).await?;
        self.set(previous_state);

        Ok(())
    }

    /// Returns the current table state for this table.
    ///
    /// This method provides access to the authoritative in-memory state without
    /// requiring coordination with external storage. The returned state
    /// represents the most current state as seen by the local worker.
    pub(crate) fn table_state(&self) -> TableState {
        self.table_state.clone()
    }
}

/// Thread-safe handle for table synchronization worker state management.
///
/// [`TableSyncWorkerState`] provides a thread-safe wrapper around table
/// synchronization state, enabling multiple workers to coordinate and react to
/// state changes. It serves as the primary coordination mechanism between table
/// sync workers and apply workers.
///
/// The state handle supports atomic updates, notifications, and blocking waits
/// for specific state transitions, making it suitable for complex multi-worker
/// scenarios.
#[derive(Debug, Clone)]
pub(crate) struct TableSyncWorkerState {
    inner: Arc<Mutex<TableSyncWorkerStateInner>>,
    /// Cancelled once the worker task owning this state has exited.
    ///
    /// Kept outside the mutex so a [`Drop`] can signal it without locking,
    /// and level-triggered so a waiter that subscribes after the exit still
    /// observes it.
    exited: CancellationToken,
}

impl TableSyncWorkerState {
    /// Creates a new table sync worker state with the given initial state.
    ///
    /// This constructor initializes the state management structure with the
    /// specified table ID and table state. It sets up the notification
    /// mechanism for coordinating state changes between workers.
    fn new(table_id: TableId, table_state: TableState) -> Self {
        let inner = TableSyncWorkerStateInner {
            table_id,
            table_state,
            state_change: Arc::new(Notify::new()),
            retry_attempts: 0,
        };

        Self { inner: Arc::new(Mutex::new(inner)), exited: CancellationToken::new() }
    }

    /// Creates a worker state outside the pool for apply handoff tests.
    #[cfg(test)]
    pub(crate) fn new_for_test(table_id: TableId, table_state: TableState) -> Self {
        Self::new(table_id, table_state)
    }

    /// Locks the state for reading or changing it.
    ///
    /// Waiting for another worker's transition goes through
    /// [`TableSyncWorkerStateGuard::wait_for_state_type`], which consumes the
    /// guard.
    pub(crate) async fn lock(&self) -> TableSyncWorkerStateGuard<'_> {
        TableSyncWorkerStateGuard { state: self, inner: self.inner.lock().await }
    }

    /// Returns a guard that marks the owning worker as exited when dropped.
    ///
    /// The task running the worker holds it for its whole lifetime, so every
    /// exit path, including abort, wakes waiters observing worker exit.
    pub(crate) fn exit_guard(&self) -> DropGuard {
        self.exited.clone().drop_guard()
    }
}

/// Exclusive access to one table's synchronization state.
///
/// The apply worker and the table sync worker hand a table back and forth by
/// waiting for each other's transitions on this state, and each needs the lock
/// to make its transition. Waiting therefore consumes the guard: a task cannot
/// keep the lock while it waits for a transition that the other task needs
/// the lock to make.
#[derive(Debug)]
pub(crate) struct TableSyncWorkerStateGuard<'a> {
    /// Handle used to lock the state again after a wait.
    state: &'a TableSyncWorkerState,
    /// Held lock on the state.
    inner: MutexGuard<'a, TableSyncWorkerStateInner>,
}

impl TableSyncWorkerStateGuard<'_> {
    /// Releases the lock until the table reaches one of `target_state_types`
    /// or shutdown is requested, then returns a guard for the reached state.
    ///
    /// Returns without waiting when the current state already matches. The
    /// table-sync worker uses this to wait for the apply worker, so it does not
    /// observe worker exit: a worker cannot outlive its own wait.
    pub(crate) async fn wait_for_state_type(
        self,
        target_state_types: &[TableStateType],
        shutdown_token: CancellationToken,
    ) -> ShutdownResult<Self, ()> {
        match self.wait_until(target_state_types, shutdown_token, false).await {
            WorkerStateWait::Reached(guard) => ShutdownResult::Ok(guard),
            WorkerStateWait::Shutdown => ShutdownResult::Shutdown(()),
            WorkerStateWait::WorkerExited => {
                unreachable!("worker exit is reported only when observed")
            }
        }
    }

    /// Releases the lock until the table reaches one of `target_state_types`,
    /// the table-sync worker exits, or shutdown is requested.
    ///
    /// For waiters other than the table-sync worker itself. A worker that
    /// exits without storing a requested state can no longer change it, so
    /// waiting on would never end. Outcomes take precedence in the order
    /// reached, shutdown, exit: a worker that stores a requested state and
    /// then exits returns [`WorkerStateWait::Reached`], and one that exits
    /// because shutdown was requested returns [`WorkerStateWait::Shutdown`].
    pub(crate) async fn wait_for_state_type_or_worker_exit(
        self,
        target_state_types: &[TableStateType],
        shutdown_token: CancellationToken,
    ) -> WorkerStateWait<Self> {
        self.wait_until(target_state_types, shutdown_token, true).await
    }

    /// Waits for a requested state, shutdown, and, when `observe_worker_exit`
    /// is set, worker exit.
    async fn wait_until(
        mut self,
        target_state_types: &[TableStateType],
        shutdown_token: CancellationToken,
        observe_worker_exit: bool,
    ) -> WorkerStateWait<Self> {
        loop {
            let current_state = self.inner.table_state.as_type();
            if target_state_types.contains(&current_state) {
                info!(
                    table_id = self.inner.table_id.0,
                    current_table_state_type = %current_state,
                    "table state reached",
                );

                return WorkerStateWait::Reached(self);
            }

            // Checked after the state so that a final state stored just before
            // exit still counts as reached. Workers also exit when shutdown is
            // requested, so shutdown takes precedence over exit here as it does
            // in the wait below.
            if observe_worker_exit && self.state.exited.is_cancelled() {
                if shutdown_token.is_cancelled() {
                    info!(
                        target_table_state_types = %format_state_types(target_state_types),
                        "shutdown signal received, cancelling wait for state",
                    );

                    return WorkerStateWait::Shutdown;
                }

                warn!(
                    table_id = self.inner.table_id.0,
                    current_table_state_type = %current_state,
                    target_table_state_types = %format_state_types(target_state_types),
                    "table sync worker exited before reaching table state",
                );

                return WorkerStateWait::WorkerExited;
            }

            info!(
                table_id = self.inner.table_id.0,
                current_table_state_type = %current_state,
                target_table_state_types = %format_state_types(target_state_types),
                "waiting for table state",
            );

            // Subscribe while holding the lock: a change between releasing the
            // lock and subscribing would otherwise be missed and stall the
            // wait.
            let state_change = Arc::clone(&self.inner.state_change);
            let state_change_notified = state_change.notified();

            // Release the lock so the other worker can make the transition.
            let state = self.state;
            drop(self);

            // Exit needs no subscription under the lock: the token stays
            // cancelled, so an exit at any point ends the next wait.
            tokio::select! {
                biased;

                () = shutdown_token.cancelled() => {
                    info!(
                        target_table_state_types = %format_state_types(target_state_types),
                        "shutdown signal received, cancelling wait for state",
                    );

                    return WorkerStateWait::Shutdown;
                }

                () = state.exited.cancelled(), if observe_worker_exit => {}

                () = state_change_notified => {}
            }

            self = state.lock().await;
        }
    }
}

impl Deref for TableSyncWorkerStateGuard<'_> {
    type Target = TableSyncWorkerStateInner;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl DerefMut for TableSyncWorkerStateGuard<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.inner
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
    /// Handles a table sync worker failure using the configured retry policy.
    ///
    /// Returns `Some(TableSyncWorkerResult)` when error handling terminates the
    /// worker, [`None`] when the worker should retry, or [`Err`] when the
    /// failure cannot be handled and must be propagated.
    ///
    /// Any errors encountered while persisting error state or preparing a retry
    /// are propagated immediately.
    async fn handle_table_sync_worker_error(
        table_id: TableId,
        config: &PipelineConfig,
        state: &TableSyncWorkerState,
        store: &S,
        shutdown_token: &CancellationToken,
        err: EtlError,
    ) -> EtlResult<Option<TableSyncWorkerResult>> {
        error!(table_id = table_id.0, error = %err, "table sync worker failed");

        // Build a retry policy from the shared classifier. The concrete retry
        // timestamp is computed in the worker from config so both table sync
        // and apply worker use the same retry timing settings.
        let policy = build_error_handling_policy(&err);
        let mut retry_policy = match policy.retry_directive() {
            RetryDirective::Timed => timed_retry_policy(
                Duration::from_millis(config.table_error_retry_delay_ms),
                Utc::now(),
            )?,
            RetryDirective::Manual => TableRetryPolicy::ManualRetry,
            RetryDirective::NoRetry => TableRetryPolicy::NoRetry,
        };
        let mut table_error = TableError::from_error_policy(&err, &policy, retry_policy.clone());

        let mut state_guard = state.lock().await;

        // If we should retry this error, we want to see if we reached the
        // maximum number of attempts before trying again. If we did, we switch
        // to a manual retry policy.
        if policy.should_retry()
            && state_guard.retry_attempts() >= config.table_error_retry_max_attempts.get()
        {
            warn!(
                table_id = table_id.0,
                max_attempts = config.table_error_retry_max_attempts.get(),
                "max automatic retry attempts reached, switching to manual retry"
            );

            table_error = table_error.with_retry_policy(TableRetryPolicy::ManualRetry);
            retry_policy = table_error.retry_policy().clone();
        }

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

        // Update the state and store with the error. This way the user is
        // notified about the current error state.
        //
        // Errors from persisting this state must still propagate: a table sync
        // error is only considered handled once it has been durably reflected
        // in the state store.
        state_guard.set_and_store(table_error.into(), store).await?;

        match retry_policy {
            TableRetryPolicy::TimedRetry { next_retry } => {
                let now = Utc::now();
                let mut should_shutdown = false;

                if now < next_retry {
                    let sleep_duration =
                        (next_retry - now).to_std().unwrap_or(Duration::from_secs(0));

                    info!(
                        table_id = table_id.0,
                        sleep_duration_ms = sleep_duration.as_millis(),
                        "retrying table sync worker",
                    );

                    // We drop the state guard lock before sleeping to avoid
                    // stalling the apply worker while the worker is waiting to
                    // retry.
                    drop(state_guard);

                    // Stop retrying immediately on shutdown instead of sleeping
                    // through it.
                    should_shutdown =
                        with_shutdown!(tokio::time::sleep(sleep_duration), shutdown_token)
                            .should_shutdown();
                    if should_shutdown {
                        info!(
                            table_id = table_id.0,
                            "shutting down table sync worker while waiting to retry"
                        );
                    }

                    // We lock the state again after sleeping.
                    state_guard = state.lock().await;
                } else {
                    info!(table_id = table_id.0, "retrying table sync worker");
                }

                // If we should shutdown because we got a shutdown request
                // during retry we just want to immediately return.
                if should_shutdown {
                    state_guard.reset_retry_attempts();

                    return Ok(Some(TableSyncWorkerResult::Shutdown));
                }

                // We mark that we attempted a retry.
                state_guard.increment_retry_attempts();

                // After sleeping, we rollback to the previous state and retry.
                // Rollback failures must propagate because they leave retry
                // state inconsistent.
                //
                // Note that this rollback is one state before which works only
                // if we are in a table sync worker, this is why it's not in the
                // apply worker:
                // - Errored -> Init: okay since it will restart from scratch.
                // - Errored -> DataSync: okay since it will restart the copy
                //   from a new slot.
                // - Errored -> FinishedCopy: okay since table sync startup
                //   treats it as a clean copy restart.
                // - Errored -> SyncDone: okay since the table sync will
                //   immediately stop.
                // - Errored -> Ready: same as SyncDone.
                //
                // The in-memory states like SyncWait and Catchup won't ever be
                // in a rollback since they are just states used for
                // synchronization and never saved in the state store.
                state_guard.rollback(store).await?;

                Ok(None)
            }
            TableRetryPolicy::NoRetry | TableRetryPolicy::ManualRetry => {
                state_guard.reset_retry_attempts();

                info!(
                    table_id = table_id.0,
                    "table sync worker stopped after persisting terminal error state"
                );

                Ok(Some(TableSyncWorkerResult::Errored))
            }
        }
    }

    /// Spawns the table sync worker into the pool.
    ///
    /// This method initializes the worker by loading its table state from
    /// storage, creating the state management structure, and spawning the
    /// synchronization process into the pool.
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

        let fut = self.run_table_sync_worker_task(state.clone(), table_sync_worker_span);

        pool.spawn(table_id, state, fut).await;

        Ok(())
    }

    /// Runs the table sync worker task and converts panics to table errors.
    async fn run_table_sync_worker_task(
        self,
        state: TableSyncWorkerState,
        table_sync_worker_span: tracing::Span,
    ) -> EtlResult<TableSyncWorkerResult> {
        let result = AssertUnwindSafe(
            self.guarded_run_table_sync_worker(state.clone()).instrument(table_sync_worker_span),
        )
        .catch_unwind()
        .await;

        match result {
            Ok(result) => result,
            Err(payload) => {
                let err = table_sync_worker_panic_error(payload);
                Self::handle_table_sync_worker_error(
                    self.table_id,
                    self.config.as_ref(),
                    &state,
                    &self.store,
                    &self.shutdown_token,
                    err,
                )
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

    /// Runs the table sync worker with retry logic and error handling.
    ///
    /// This method implements the retry loop for table synchronization,
    /// handling different error scenarios according to their retry policies. It
    /// manages worker lifecycle, state transitions, and cleanup operations
    /// while providing robust error recovery capabilities.
    async fn guarded_run_table_sync_worker(
        &self,
        state: TableSyncWorkerState,
    ) -> EtlResult<TableSyncWorkerResult> {
        loop {
            let result = self.run_table_sync_worker(state.clone()).await;

            match result {
                Ok(result) => {
                    let mut state_guard = state.lock().await;
                    state_guard.reset_retry_attempts();

                    return Ok(result);
                }
                Err(err) => {
                    if err.is_postgres_dial_failure() {
                        let _ = self.source_network_failures.send(());
                    }
                    let result = Self::handle_table_sync_worker_error(
                        self.table_id,
                        self.config.as_ref(),
                        &state,
                        &self.store,
                        &self.shutdown_token,
                        err,
                    )
                    .await?;

                    if let Some(result) = result {
                        return Ok(result);
                    }
                }
            }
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

        // We acquire a permit to run the table sync worker. This helps us limit
        // the number of table sync workers running in parallel which in turn
        // helps limit the max number of concurrent connections to the source
        // database.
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

        // We create a new replication connection specifically for this table
        // sync worker.
        //
        // Note that this connection must be tied to the lifetime of this
        // worker, otherwise there will be problems when cleaning up the
        // replication slot.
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
        etl_fail_point(TABLE_SYNC_WORKER_BEFORE_STREAMING_FP)?;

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
                // The terminal commit requests `Complete` before its
                // destination write has finished. That intent must not become
                // `ApplyLoopResult::Completed` until the write reports
                // `Durable` and `SyncDone` has been stored. Check the state
                // again at the cleanup boundary so a future ordering regression
                // cannot delete its persisted checkpoint and replication slot
                // prematurely.
                //
                // The apply worker may already have observed the durable
                // handover and moved the shared state to `Ready` before this
                // worker reaches cleanup.
                let table_state = state.lock().await.table_state().as_type();
                if !matches!(table_state, TableStateType::SyncDone | TableStateType::Ready) {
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

    /// Cleans up resources owned by this table sync worker.
    ///
    /// Once the table sync apply loop completes, its persisted checkpoint is no
    /// longer needed for resume and its replication slot should be removed so
    /// it stops retaining WAL.
    ///
    /// The checkpoint is deleted first so a slot deletion failure leaves only a
    /// stale slot behind. That can retain WAL and may require manual cleanup,
    /// but it does not leave a stale replay frontier for a completed worker.
    async fn cleanup_resources(
        &self,
        replication_client: &PgReplicationClient,
        store: S,
    ) -> EtlResult<()> {
        store
            .delete_replication_checkpoint(WorkerType::TableSync { table_id: self.table_id })
            .await?;

        let slot_name: String =
            EtlReplicationSlot::for_table_sync_worker(&self.pipeline_id, self.table_id)
                .try_into()?;
        replication_client.delete_slot_if_exists(&slot_name).await?;

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{pin::pin, time::Duration};

    use chrono::{DateTime, Utc};
    use futures::FutureExt;
    use tokio_postgres::types::PgLsn;
    use tokio_util::sync::CancellationToken;

    use crate::{
        error::ErrorKind,
        replication::state::{TableRetryPolicy, TableState, TableStateType},
        runtime::{
            concurrency::ShutdownResult,
            table_sync::{TableSyncWorkerState, WorkerStateWait, worker::timed_retry_policy},
        },
        schema::TableId,
    };

    /// States the apply worker waits for during catchup.
    const TARGET_STATE_TYPES: [TableStateType; 2] =
        [TableStateType::SyncDone, TableStateType::Errored];

    /// Creates worker state for a table waiting in `Catchup`.
    fn catchup_state() -> TableSyncWorkerState {
        TableSyncWorkerState::new(TableId::new(1), TableState::Catchup { lsn: PgLsn::from(10) })
    }

    /// Returns the `SyncDone` state a worker stores after catchup.
    fn sync_done() -> TableState {
        TableState::SyncDone { lsn: PgLsn::from(10), table_decoding_state: None }
    }

    /// A waiter blocked on the state wakes when the worker task exits.
    #[tokio::test]
    async fn exit_wait_returns_worker_exited_when_exit_guard_drops() {
        let state = catchup_state();
        let exit_guard = state.exit_guard();
        let mut wait = pin!(
            state
                .lock()
                .await
                .wait_for_state_type_or_worker_exit(&TARGET_STATE_TYPES, CancellationToken::new())
        );

        assert!(wait.as_mut().now_or_never().is_none());

        drop(exit_guard);

        assert!(matches!(wait.await, WorkerStateWait::WorkerExited));
    }

    /// Exit is level-triggered, so a waiter that subscribes after the worker
    /// has exited returns immediately.
    #[tokio::test]
    async fn exit_wait_returns_worker_exited_after_exit() {
        let state = catchup_state();
        drop(state.exit_guard());

        let wait = state
            .lock()
            .await
            .wait_for_state_type_or_worker_exit(&TARGET_STATE_TYPES, CancellationToken::new())
            .now_or_never();

        assert!(matches!(wait, Some(WorkerStateWait::WorkerExited)));
    }

    /// A worker that stores a requested state and then exits has reached it.
    #[tokio::test]
    async fn exit_wait_reports_state_stored_before_exit() {
        let state = catchup_state();
        let exit_guard = state.exit_guard();
        let mut wait = pin!(
            state
                .lock()
                .await
                .wait_for_state_type_or_worker_exit(&TARGET_STATE_TYPES, CancellationToken::new())
        );

        assert!(wait.as_mut().now_or_never().is_none());

        state.lock().await.set(sync_done());
        drop(exit_guard);

        let WorkerStateWait::Reached(guard) = wait.await else {
            panic!("a stored requested state must take precedence over exit");
        };
        assert_eq!(guard.table_state(), sync_done());
    }

    /// A worker that exits because shutdown was requested ends the wait as
    /// shutdown, not as an unexpected exit.
    #[tokio::test]
    async fn exit_wait_reports_shutdown_when_worker_exits_for_shutdown() {
        let state = catchup_state();
        let shutdown_token = CancellationToken::new();
        shutdown_token.cancel();
        drop(state.exit_guard());

        let wait = state
            .lock()
            .await
            .wait_for_state_type_or_worker_exit(&TARGET_STATE_TYPES, shutdown_token)
            .now_or_never();

        assert!(matches!(wait, Some(WorkerStateWait::Shutdown)));
    }

    /// The worker-side wait does not observe exit, so its behavior is
    /// unchanged.
    #[tokio::test]
    async fn state_wait_ignores_worker_exit() {
        let state = catchup_state();
        drop(state.exit_guard());
        let mut wait = pin!(
            state.lock().await.wait_for_state_type(&TARGET_STATE_TYPES, CancellationToken::new())
        );

        assert!(wait.as_mut().now_or_never().is_none());

        state.lock().await.set(sync_done());

        assert!(matches!(wait.await, ShutdownResult::Ok(_)));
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
