//! Destination acknowledgements during initial table copy. Copy writes and
//! destination resets must remain cancellable, and accepted batches must
//! cross the terminal durability barrier before table sync advances.

use std::{num::NonZeroU64, sync::Arc};

use etl::{
    activity::{self, ActivityKind},
    data::TableRow,
    destination::{
        Destination, DestinationWriteStatus, DropTableForCopyResult, PipelineDestination,
        TableCopyBatchId, WriteEventsDurability, WriteEventsResult, WriteTableRowsResult,
    },
    error::{ErrorKind, EtlResult},
    etl_error,
    event::Event,
    schema::ReplicatedTableSchema,
    store::{StateStore, TableState, TableStateType},
    test_utils::{
        database::spawn_source_database,
        destination::write_table_rows_with_batch_id,
        memory_destination::MemoryDestination,
        notify::TimedNotify,
        pipeline::{PipelineBuilder, create_pipeline, random_pipeline_id},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{TableSelection, insert_users_data, setup_test_database_schema},
    },
};
use etl_config::shared::BatchConfig;
use etl_telemetry::tracing::init_test_tracing;
use tokio::sync::{Mutex, Notify};

/// State used by [`DeferredCopyDestination`] to control copy durability.
#[derive(Default)]
struct DeferredCopyDestinationState {
    /// Number of nonempty copy writes received.
    nonempty_writes: usize,
    /// Batch retained after the first copy write is accepted.
    accepted_batch: Option<(TableCopyBatchId, Vec<TableRow>)>,
    /// Held terminal durability barrier result.
    barrier_result: Option<WriteTableRowsResult>,
}

/// Destination test double that defers the first copy write's durability.
#[derive(Clone)]
struct DeferredCopyDestination<D> {
    /// Immediate destination used for writes after the first copy batch.
    inner: D,
    /// Shared durability-control state.
    state: Arc<Mutex<DeferredCopyDestinationState>>,
    /// Notification emitted after the terminal barrier is held.
    barrier_reached_notify: Arc<Notify>,
}

impl<D> DeferredCopyDestination<D> {
    /// Wraps an immediate destination with deferred copy durability behavior.
    fn wrap(inner: D) -> Self {
        Self {
            inner,
            state: Arc::new(Mutex::new(DeferredCopyDestinationState::default())),
            barrier_reached_notify: Arc::new(Notify::new()),
        }
    }

    /// Returns a notification for the next terminal durability barrier.
    fn notify_on_barrier(&self) -> TimedNotify {
        TimedNotify::new(Arc::clone(&self.barrier_reached_notify))
    }

    /// Returns the number of nonempty copy writes received.
    async fn nonempty_writes(&self) -> usize {
        self.state.lock().await.nonempty_writes
    }

    /// Completes the held terminal durability barrier with `status`.
    async fn complete_barrier(&self, status: DestinationWriteStatus) {
        let barrier_result = self
            .state
            .lock()
            .await
            .barrier_result
            .take()
            .expect("terminal copy durability barrier should be held");
        barrier_result.send(Ok(status));
    }
}

impl<D> Destination for DeferredCopyDestination<D>
where
    D: PipelineDestination,
{
    fn name() -> &'static str {
        "deferred_copy"
    }

    async fn startup(&self) -> EtlResult<()> {
        self.inner.startup().await
    }

    async fn shutdown(&self) -> EtlResult<()> {
        self.inner.shutdown().await
    }

    async fn drop_table_for_copy(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        self.inner.drop_table_for_copy(replicated_table_schema, async_result).await
    }

    async fn write_table_rows(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        batch_id: Option<TableCopyBatchId>,
        table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        if table_rows.is_empty() {
            debug_assert!(batch_id.is_none());
            // Hold the terminal empty write so the test can inspect table state
            // before durability is confirmed.
            let mut state = self.state.lock().await;
            assert!(
                state.barrier_result.is_none(),
                "only one terminal copy durability barrier should be pending"
            );
            state.barrier_result = Some(async_result);
            drop(state);

            self.barrier_reached_notify.notify_one();

            return Ok(());
        }

        let accepted_batch = {
            let mut state = self.state.lock().await;
            state.nonempty_writes += 1;

            if state.nonempty_writes == 1 {
                // Take ownership of the first batch without making it durable.
                let batch_id = batch_id.expect("nonempty copy batches should have an ID");
                state.accepted_batch = Some((batch_id, table_rows));
                async_result.send(Ok(DestinationWriteStatus::Accepted));

                return Ok(());
            }

            state.accepted_batch.take()
        };

        if let Some((accepted_batch_id, accepted_table_rows)) = accepted_batch {
            // Make the accepted batch durable before the later batch. ETL must
            // still remember that the terminal barrier is required.
            let status = write_table_rows_with_batch_id(
                &self.inner,
                replicated_table_schema,
                accepted_batch_id,
                accepted_table_rows,
            )
            .await?;
            if status != DestinationWriteStatus::Durable {
                return Err(etl_error!(
                    ErrorKind::InvalidState,
                    "Deferred copy test destination requires an immediate inner destination"
                ));
            }
        }

        self.inner
            .write_table_rows(replicated_table_schema, batch_id, table_rows, async_result)
            .await
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        self.inner.write_events(events, durability, async_result).await
    }
}

/// Destination copy operation whose async result is stalled.
#[derive(Clone, Copy)]
enum StallTarget {
    /// A destination drop before a fresh table copy.
    DropTableForCopy,
    /// A nonempty table-copy row write.
    WriteTableRows,
}

/// Behavior applied to the selected async result.
#[derive(Clone, Copy)]
enum StallMode {
    /// Drops the result without completing it.
    DropResult,
    /// Retains the result without completing it.
    HoldResult,
}

/// Destination test double that stalls a copy result after dispatch succeeds.
///
/// The destination method returns `Ok` while ETL waits separately for its
/// async completion handle. See also
/// [`etl::test_utils::faults::FaultAction::HoldResponse`].
#[derive(Clone)]
struct StalledCopyResultDestination<D> {
    /// Destination used for operations other than the selected target.
    inner: D,
    /// Destination operation whose result is stalled.
    target: StallTarget,
    /// Behavior applied to the selected result.
    mode: StallMode,
    /// Held destination-drop result.
    pending_drop_result: Arc<Mutex<Option<DropTableForCopyResult<()>>>>,
    /// Held table-copy-write result.
    pending_write_result: Arc<Mutex<Option<WriteTableRowsResult>>>,
    /// Notification emitted after the result is dropped or held.
    stall_reached_notify: Arc<Notify>,
}

impl<D> StalledCopyResultDestination<D> {
    /// Wraps a destination with the selected result behavior.
    fn wrap(inner: D, target: StallTarget, mode: StallMode) -> Self {
        Self {
            inner,
            target,
            mode,
            pending_drop_result: Arc::new(Mutex::new(None)),
            pending_write_result: Arc::new(Mutex::new(None)),
            stall_reached_notify: Arc::new(Notify::new()),
        }
    }

    /// Returns a notification for the next stalled result.
    fn notify_on_stall(&self) -> TimedNotify {
        TimedNotify::new(Arc::clone(&self.stall_reached_notify))
    }
}

impl<D> Destination for StalledCopyResultDestination<D>
where
    D: PipelineDestination,
{
    fn name() -> &'static str {
        "stalled_copy"
    }

    async fn startup(&self) -> EtlResult<()> {
        self.inner.startup().await
    }

    async fn shutdown(&self) -> EtlResult<()> {
        self.inner.shutdown().await
    }

    async fn drop_table_for_copy(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        if !matches!(self.target, StallTarget::DropTableForCopy) {
            return self.inner.drop_table_for_copy(replicated_table_schema, async_result).await;
        }

        match self.mode {
            StallMode::DropResult => drop(async_result),
            StallMode::HoldResult => {
                let mut pending_result = self.pending_drop_result.lock().await;
                assert!(pending_result.is_none());
                *pending_result = Some(async_result);
            }
        }
        self.stall_reached_notify.notify_one();

        Ok(())
    }

    async fn write_table_rows(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        batch_id: Option<TableCopyBatchId>,
        table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        if !matches!(self.target, StallTarget::WriteTableRows) {
            return self
                .inner
                .write_table_rows(replicated_table_schema, batch_id, table_rows, async_result)
                .await;
        }

        match self.mode {
            StallMode::DropResult => drop(async_result),
            StallMode::HoldResult => {
                let mut pending_result = self.pending_write_result.lock().await;
                assert!(pending_result.is_none());
                *pending_result = Some(async_result);
            }
        }
        self.stall_reached_notify.notify_one();

        Ok(())
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        self.inner.write_events(events, durability, async_result).await
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_errors_when_async_result_is_dropped() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;
    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=1).await;

    let store = TestStore::new();
    let immediate_destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let destination = StalledCopyResultDestination::wrap(
        immediate_destination,
        StallTarget::WriteTableRows,
        StallMode::DropResult,
    );

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination,
    );

    let table_errored_notify =
        store.notify_on_table_state_type(table_id, TableStateType::Errored).await;

    pipeline.start().await.unwrap();

    table_errored_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_state = store.get_table_state(table_id).await.unwrap().unwrap();
    let TableState::Errored { source_err, .. } = table_state else {
        panic!("dropped async result should put the table in an errored state");
    };
    assert_eq!(source_err.kind(), ErrorKind::DestinationError);
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_shutdown_interrupts_pending_result_wait() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;
    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=1).await;

    let store = TestStore::new();
    let immediate_destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let destination = StalledCopyResultDestination::wrap(
        immediate_destination,
        StallTarget::WriteTableRows,
        StallMode::HoldResult,
    );

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let write_reached_notify = destination.notify_on_stall();

    pipeline.start().await.unwrap();

    write_reached_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_state = store.get_table_state(table_id).await.unwrap().unwrap();
    assert!(matches!(table_state, TableState::DataSync));
}

#[tokio::test(flavor = "multi_thread")]
async fn drop_table_for_copy_errors_when_async_result_is_dropped() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;
    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=1).await;

    let store = TestStore::new();
    let immediate_destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        immediate_destination.clone(),
    );

    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    store.reset_table_state(table_id).await.unwrap();

    let destination = StalledCopyResultDestination::wrap(
        immediate_destination,
        StallTarget::DropTableForCopy,
        StallMode::DropResult,
    );
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination,
    );

    let table_errored_notify =
        store.notify_on_table_state_type(table_id, TableStateType::Errored).await;

    pipeline.start().await.unwrap();

    table_errored_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_state = store.get_table_state(table_id).await.unwrap().unwrap();
    let TableState::Errored { source_err, .. } = table_state else {
        panic!("dropped destination-drop result should put the table in an errored state");
    };
    assert_eq!(source_err.kind(), ErrorKind::DestinationError);
    assert!(store.get_destination_table_metadata(table_id).await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn drop_table_for_copy_shutdown_interrupts_pending_result_wait() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;
    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=1).await;

    let store = TestStore::new();
    let immediate_destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        immediate_destination.clone(),
    );

    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;
    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    store.reset_table_state(table_id).await.unwrap();

    let destination = StalledCopyResultDestination::wrap(
        immediate_destination,
        StallTarget::DropTableForCopy,
        StallMode::HoldResult,
    );
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let drop_reached_notify = destination.notify_on_stall();

    pipeline.start().await.unwrap();

    drop_reached_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_state = store.get_table_state(table_id).await.unwrap().unwrap();
    assert!(matches!(table_state, TableState::Init));
    assert!(store.get_destination_table_metadata(table_id).await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_waits_for_durable_terminal_barrier_after_accepted_write() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;
    let table_name = database_schema.users_schema().name.clone();

    // Force at least two copy batches so the first can return Accepted and a
    // later batch Durable. The terminal barrier must still be required.
    insert_users_data(&mut database, &table_name, 0..=2).await;

    let store = TestStore::new();
    let immediate_destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let destination = DeferredCopyDestination::wrap(immediate_destination);

    let pipeline_id = random_pipeline_id();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    )
    .with_max_copy_connections_per_table(1)
    .with_batch_config(BatchConfig {
        max_fill_ms: 1000,
        memory_budget_ratio: 0.2,
        max_bytes: NonZeroU64::MIN,
    })
    .build();

    // Arm notifications before starting because they only observe future
    // transitions.
    let barrier_reached_notify = destination.notify_on_barrier();
    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    barrier_reached_notify.notified().await;

    // Copy observation must outlive source commit and include the durability
    // barrier.
    assert!(
        activity::snapshot().iter().any(|entry| { entry.kind() == ActivityKind::InitialTableCopy })
    );

    // A later Durable batch must not advance the table while the terminal
    // barrier remains pending.
    assert!(destination.nonempty_writes().await >= 2);
    let table_states = store.table_states().await;
    assert_eq!(
        table_states.get(&table_id).map(TableState::as_type),
        Some(TableStateType::DataSync)
    );

    destination.complete_barrier(DestinationWriteStatus::Durable).await;

    table_sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();
}
