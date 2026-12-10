#![cfg(all(feature = "test-utils", feature = "failpoints"))]

use std::{
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use chrono::{DateTime, Utc};
use etl::{
    activity,
    data::{Cell, TableRow},
    destination::{
        Destination, DestinationWriteStatus, DropTableForCopyResult, TableCopyBatchId,
        WriteEventsDurability, WriteEventsResult, WriteTableRowsResult,
    },
    error::{ErrorKind, EtlResult},
    event::{Event, EventType, InsertEvent},
    failpoints::{
        APPLY_LOOP_EXPIRE_DURABILITY_FP, APPLY_LOOP_FAIL_AFTER_BATCH_DISPATCH_FP,
        APPLY_LOOP_PAUSE_INTAKE_FP, APPLY_LOOP_SKIP_CHECKPOINT_FP, FEEDBACK_SKIP_STATUS_UPDATE_FP,
        STORE_AFTER_TABLE_STATE_DELETE_COMMIT_FP,
        STORE_AFTER_TABLE_SYNC_CHECKPOINT_DELETE_COMMIT_FP, TABLE_SYNC_AFTER_COPY_BATCH_FP,
        TABLE_SYNC_AFTER_FINISHED_COPY_FP, TABLE_SYNC_BEFORE_CATCHUP_STREAM_FP,
        TABLE_SYNC_BEFORE_SLOT_CREATION_FP, table_state_commit_failpoint,
    },
    pipeline::{Pipeline, PipelineId},
    schema::{ReplicatedTableSchema, SnapshotId, TableId, TableName, TableSchema},
    store::{PostgresStore, StateStore, TableRetryPolicy, TableState, TableStateType, WorkerType},
    test_utils::{
        cdc_workload::notify_on_commit,
        database::{
            current_xid, replication_slot_state, spawn_source_database, test_table_name,
            wait_for_replication_slot_flush_lsn,
        },
        event::{EventCondition, group_events_by_type_and_table_id},
        faults::{FaultAction, FaultyOp, HoldGate},
        memory_destination::MemoryDestination,
        notify::DEFAULT_NOTIFY_TIMEOUT,
        notifying_store::NotifyingStore,
        pipeline::{
            PipelineBuilder, create_database_and_sync_done_pipeline_with_table, create_pipeline,
            random_pipeline_id, wait_for_pipeline_error,
        },
        schema::{
            assert_columns_names_types, assert_replicated_schema_column_names_types,
            assert_schema_snapshots_ordering, assert_table_schema_column_names_types,
        },
        store::{wait_for_table_state_type, wait_for_table_sync_complete},
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{
            TableSelection, assert_events_equal, assert_table_rows_equal_ignoring_size,
            build_expected_users_inserts, insert_orders_data, insert_users_data,
            setup_test_database_schema,
        },
    },
};
use etl_config::shared::{BatchConfig, PipelineConfig, TableSyncCopyConfig};
use etl_postgres::{
    application_name::{apply_worker_application_name, table_sync_worker_application_name},
    below_version,
    slots::EtlReplicationSlot,
    tokio::test_utils::{PgDatabase, ReplicationSlotState, TableModification},
    version::POSTGRES_15,
};
use etl_telemetry::tracing::init_test_tracing;
use fail::FailScenario;
use pg_escape::quote_identifier;
use rand::random;
use tokio::sync::mpsc;
use tokio_postgres::{
    Client,
    types::{PgLsn, Type},
};

/// PostgreSQL inactivity timeout used by the suspended-feedback tests.
const FEEDBACK_TEST_WAL_SENDER_TIMEOUT: Duration = Duration::from_secs(2);

/// Longest wait for an idle durability test's next destination write.
///
/// Keepalives arrive every few seconds, so a missing write fails the test
/// instead of hanging it until the CI job times out.
const IDLE_DURABILITY_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// Suspends every task reaching `name` until the returned sender is dropped.
///
/// `fail`'s `pause` action blocks a Tokio worker thread together with its LIFO
/// slot, which other workers cannot steal. A task woken just before the
/// failpoint, such as one waiting on state the paused task just stored, would
/// starve until release. [`tokio::task::block_in_place`] first hands the
/// worker's queued tasks to another thread.
fn pause_failpoint(name: &str) -> std::sync::mpsc::Sender<()> {
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    fail::cfg_callback(name, move || {
        tokio::task::block_in_place(|| {
            // Disconnection releases this and every later hit.
            let _ = release_rx.lock().unwrap().recv();
        });
    })
    .unwrap();

    release_tx
}

/// Reads a single main apply-worker durability age from exported metrics.
fn durability_age(rendered: &str, pipeline_id: PipelineId) -> f64 {
    rendered
        .lines()
        .find(|line| {
            line.starts_with("etl_destination_durability_age_seconds{")
                && line.contains(&format!("pipeline_id=\"{pipeline_id}\""))
                && line.contains("worker_type=\"apply\"")
        })
        .unwrap()
        .split_whitespace()
        .last()
        .unwrap()
        .parse()
        .unwrap()
}

/// Relevant streaming write observed by [`DeferredEventsDestination`].
enum DeferredEventsWrite {
    /// Target-table event batch held before reporting its write status,
    /// including a commit-only batch that completes a split target
    /// transaction.
    Batch { commit_end_lsn: PgLsn, durability: WriteEventsDurability, result: WriteEventsResult },
    /// Target-table changes sent before their transaction commit was decoded.
    PartialBatch { durability: WriteEventsDurability, result: WriteEventsResult },
    /// Empty required-durability write whose result remains held by the test.
    DurabilityBarrier { result: WriteEventsResult },
}

/// Destination test double that exposes target-table writes and empty barriers
/// so tests control their completion.
///
/// Other non-empty batches are acknowledged as durable at once. PostgreSQL 14
/// sends catalog-only transactions, such as autovacuum's `ANALYZE`, as empty
/// `Begin`/`Commit` pairs, so the apply checkpoint may move past a test's own
/// commit. Such an acknowledgement also settles any accepted write before it,
/// so tests using this destination analyze their database before producing
/// held writes to reduce catalog autoanalyze during that window.
#[derive(Clone)]
struct DeferredEventsDestination {
    /// Table whose insert batches should be held.
    table_id: TableId,
    /// Channel used to expose event batches and empty barriers to the test.
    writes_tx: mpsc::UnboundedSender<DeferredEventsWrite>,
    /// Highest commit end LSN received in any batch.
    received_end_lsn: Arc<Mutex<Option<PgLsn>>>,
    /// Commit LSN of a target transaction whose commit has not been written.
    ///
    /// A split transaction's final batch can hold only its commit, so the
    /// destination must recognize that batch without a target-table insert.
    open_target_commit_lsn: Arc<Mutex<Option<PgLsn>>>,
    /// Optional table-specific copy hold for mixed copy/CDC tests.
    copy_gate: Arc<Mutex<Option<(TableId, HoldGate)>>>,
}

impl DeferredEventsDestination {
    /// Creates a destination and its ordered streaming-write observer.
    fn new(table_id: TableId) -> (Self, mpsc::UnboundedReceiver<DeferredEventsWrite>) {
        let (writes_tx, writes_rx) = mpsc::unbounded_channel();

        (
            Self {
                table_id,
                writes_tx,
                received_end_lsn: Arc::default(),
                open_target_commit_lsn: Arc::default(),
                copy_gate: Arc::default(),
            },
            writes_rx,
        )
    }

    /// Returns the shared highest commit end LSN received so far.
    fn received_end_lsn(&self) -> Arc<Mutex<Option<PgLsn>>> {
        Arc::clone(&self.received_end_lsn)
    }
}

impl Destination for DeferredEventsDestination {
    fn name() -> &'static str {
        "deferred_events"
    }

    async fn drop_table_for_copy(
        &self,
        _replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        async_result.send(Ok(()));

        Ok(())
    }

    async fn write_table_rows(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        _batch_id: Option<TableCopyBatchId>,
        _table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        let gate = {
            let mut gate = self.copy_gate.lock().unwrap();
            if gate.as_ref().is_some_and(|(table_id, _)| *table_id == replicated_table_schema.id())
            {
                gate.take().map(|(_, gate)| gate)
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            gate.apply(Ok(())).await?;
        }
        async_result.send(Ok(DestinationWriteStatus::Durable));

        Ok(())
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        let batch_end_lsn = events
            .iter()
            .filter_map(|event| match event {
                Event::Commit(commit) => Some(commit.end_lsn),
                _ => None,
            })
            .max();
        {
            let mut received_end_lsn = self.received_end_lsn.lock().unwrap();
            *received_end_lsn = (*received_end_lsn).max(batch_end_lsn);
        }

        let mut open_target_commit_lsn = self.open_target_commit_lsn.lock().unwrap();
        let target_commit_lsn = events
            .iter()
            .rev()
            .find_map(|event| match event {
                Event::Insert(insert) if insert.replicated_table_schema.id() == self.table_id => {
                    Some(insert.commit_lsn)
                }
                _ => None,
            })
            .or_else(|| {
                open_target_commit_lsn.filter(|open_commit_lsn| {
                    events.iter().any(|event| {
                        matches!(event, Event::Commit(commit) if commit.commit_lsn == *open_commit_lsn)
                    })
                })
            });

        if let Some(target_commit_lsn) = target_commit_lsn {
            // A batch may also hold unrelated transactions, so report the
            // target transaction's own commit.
            let commit_end_lsn = events.iter().find_map(|event| match event {
                Event::Commit(commit) if commit.commit_lsn == target_commit_lsn => {
                    Some(commit.end_lsn)
                }
                _ => None,
            });
            let write = match commit_end_lsn {
                Some(commit_end_lsn) => {
                    *open_target_commit_lsn = None;
                    DeferredEventsWrite::Batch { commit_end_lsn, durability, result: async_result }
                }
                None => {
                    *open_target_commit_lsn = Some(target_commit_lsn);
                    DeferredEventsWrite::PartialBatch { durability, result: async_result }
                }
            };
            assert!(self.writes_tx.send(write).is_ok());

            return Ok(());
        }
        drop(open_target_commit_lsn);

        if events.is_empty() {
            assert_eq!(durability, WriteEventsDurability::RequireDurable);
            // Hold the empty barrier so the test can prove completion waits for
            // it.
            assert!(
                self.writes_tx
                    .send(DeferredEventsWrite::DurabilityBarrier { result: async_result })
                    .is_ok(),
                "streaming write observer should remain available"
            );

            return Ok(());
        }

        async_result.send(Ok(DestinationWriteStatus::Durable));

        Ok(())
    }
}

/// Waits until the apply worker confirms the provided WAL target and returns
/// the confirmed position.
async fn wait_for_apply_worker_to_reach(
    database: &PgDatabase<Client>,
    pipeline_id: PipelineId,
    target_lsn: PgLsn,
) -> PgLsn {
    let apply_slot_name: String =
        EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
    let client = database.client.as_ref().unwrap();

    wait_for_replication_slot_flush_lsn(client, &apply_slot_name, target_lsn).await
}

enum ExpectedReplicatedEvent<'a> {
    Relation(&'a [(&'static str, Type)]),
    Insert(&'a [(&'static str, Type)]),
}

fn collect_table_events(events: &[Event], table_id: TableId) -> Vec<Event> {
    events.iter().filter(|event| event.has_table_id(&table_id)).cloned().collect()
}

fn assert_table_event_sequence(
    events: &[Event],
    table_id: TableId,
    expected: &[ExpectedReplicatedEvent<'_>],
) {
    let table_events = collect_table_events(events, table_id);
    let expected_types = expected
        .iter()
        .map(|event| match event {
            ExpectedReplicatedEvent::Relation(_) => EventType::Relation,
            ExpectedReplicatedEvent::Insert(_) => EventType::Insert,
        })
        .collect::<Vec<_>>();

    assert_eq!(table_events.iter().map(Event::event_type).collect::<Vec<_>>(), expected_types);

    for (actual_event, expected_event) in table_events.iter().zip(expected) {
        match (actual_event, expected_event) {
            (Event::Relation(relation), ExpectedReplicatedEvent::Relation(expected_columns)) => {
                assert_replicated_schema_column_names_types(
                    &relation.replicated_table_schema,
                    expected_columns,
                );
            }
            (Event::Insert(insert), ExpectedReplicatedEvent::Insert(expected_columns)) => {
                assert_replicated_schema_column_names_types(
                    &insert.replicated_table_schema,
                    expected_columns,
                );
            }
            (unexpected_event, ExpectedReplicatedEvent::Relation(_)) => {
                panic!("expected relation event, got {unexpected_event:?}");
            }
            (unexpected_event, ExpectedReplicatedEvent::Insert(_)) => {
                panic!("expected insert event, got {unexpected_event:?}");
            }
        }
    }
}

/// Asserts one filtered relation followed by one insert for a table.
fn assert_filtered_table_events(
    events: &[Event],
    table_id: TableId,
    expected_columns: &[(&str, Type)],
    expected_mask: &[u8],
    expected_snapshot_id: SnapshotId,
    expected_values: &[Cell],
) {
    let table_events = collect_table_events(events, table_id);
    assert_eq!(
        table_events.iter().map(Event::event_type).collect::<Vec<_>>(),
        vec![EventType::Relation, EventType::Insert]
    );

    for event in table_events {
        let replicated_table_schema = match event {
            Event::Relation(relation) => relation.replicated_table_schema,
            Event::Insert(insert) => {
                assert_eq!(insert.table_row.values(), expected_values);
                insert.replicated_table_schema
            }
            unexpected => panic!("expected relation or insert, got {unexpected:?}"),
        };

        assert_columns_names_types(replicated_table_schema.column_schemas(), expected_columns);
        assert_eq!(replicated_table_schema.replication_mask().as_slice(), expected_mask);
        assert_eq!(replicated_table_schema.inner().snapshot_id, expected_snapshot_id);
    }
}

/// Asserts that each relation and its following insert use the same schema
/// snapshot and masks.
fn assert_relation_insert_schema_pairs(
    events: &[Event],
    table_id: TableId,
    expected_snapshot_ids: &[SnapshotId],
) {
    let table_events = collect_table_events(events, table_id);
    let relations = table_events
        .iter()
        .filter_map(|event| match event {
            Event::Relation(relation) => Some(&relation.replicated_table_schema),
            _ => None,
        })
        .collect::<Vec<_>>();
    let inserts = table_events
        .iter()
        .filter_map(|event| match event {
            Event::Insert(insert) => Some(&insert.replicated_table_schema),
            _ => None,
        })
        .collect::<Vec<_>>();

    assert_eq!(relations.len(), inserts.len());
    assert_eq!(relations.len(), expected_snapshot_ids.len());

    for ((relation_schema, insert_schema), expected_snapshot_id) in
        relations.into_iter().zip(inserts).zip(expected_snapshot_ids)
    {
        assert_eq!(relation_schema.inner().snapshot_id, *expected_snapshot_id);
        assert_eq!(relation_schema.inner().snapshot_id, insert_schema.inner().snapshot_id);
        assert_eq!(relation_schema.replication_mask(), insert_schema.replication_mask());
        assert_eq!(relation_schema.identity_mask(), insert_schema.identity_mask());
    }
}

fn assert_table_schema_snapshots(
    snapshots: &[(SnapshotId, TableSchema)],
    expected_schemas: &[&[(&'static str, Type)]],
) {
    assert_eq!(snapshots.len(), expected_schemas.len());
    assert_schema_snapshots_ordering(snapshots, true);

    for ((_, schema), expected_columns) in snapshots.iter().zip(expected_schemas) {
        assert_table_schema_column_names_types(schema, expected_columns);
    }
}

fn assert_restarted_schema_snapshot_pairs(
    restarted_snapshots: &[(SnapshotId, TableSchema)],
    initial_snapshots: &[(SnapshotId, TableSchema)],
) {
    assert!(initial_snapshots.len() >= 2);
    assert_eq!(restarted_snapshots, initial_snapshots);
}

/// Verifies copied rows and stored schema after a table-sync error is retried.
async fn run_table_copy_timed_retry_scenario(failpoint: &str) {
    let _scenario = FailScenario::setup();
    fail::cfg(failpoint, "1*return(timed_retry)").unwrap();

    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;

    // Insert initial test data.
    let rows_inserted = 10;
    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=rows_inserted).await;

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    // We start the pipeline from scratch.
    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    // Wait for the retried table sync to complete.
    let users_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;

    pipeline.start().await.unwrap();

    users_sync_complete_notify.notified().await;

    // We expect no errors, since the same table sync worker task is retried.
    pipeline.shutdown_and_wait().await.unwrap();

    // Verify copied data.
    let table_rows = destination.get_table_rows().await;
    let users_table_rows = table_rows.get(&database_schema.users_schema().id).unwrap();
    assert_eq!(users_table_rows.len(), rows_inserted);

    // Verify table schemas were correctly stored.
    let table_schemas = store.get_latest_table_schemas().await;
    let mut expected_users_schema = database_schema.users_schema();
    expected_users_schema.column_schemas[0].default_expression =
        Some("nextval('test.users_id_seq'::regclass)".to_owned());
    assert_eq!(table_schemas.len(), 1);
    assert_eq!(
        *table_schemas.get(&database_schema.users_schema().id).unwrap(),
        expected_users_schema
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_worker_panic_marks_table_errored() {
    let _scenario = FailScenario::setup();
    fail::cfg(TABLE_SYNC_BEFORE_SLOT_CREATION_FP, "1*panic").unwrap();

    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;

    // Insert initial test data.
    let rows_inserted = 10;
    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=rows_inserted).await;

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    // We start the pipeline from scratch.
    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    // Register notifications for table sync states.
    let users_ready_notify = store
        .notify_on_table_state_type(database_schema.users_schema().id, TableStateType::Errored)
        .await;

    pipeline.start().await.unwrap();

    users_ready_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_state =
        store.get_table_state(database_schema.users_schema().id).await.unwrap().unwrap();
    assert!(matches!(
        table_state,
        TableState::Errored { retry_policy: TableRetryPolicy::ManualRetry, .. }
    ));

    // Verify no data is there.
    let table_rows = destination.get_table_rows().await;
    assert!(table_rows.is_empty());

    // Verify table schemas were correctly stored.
    let table_schemas = store.get_latest_table_schemas().await;
    assert!(table_schemas.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_fails_after_data_sync_threw_an_error_with_no_retry() {
    let _scenario = FailScenario::setup();
    fail::cfg(TABLE_SYNC_BEFORE_SLOT_CREATION_FP, "1*return(no_retry)").unwrap();

    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;

    // Insert initial test data.
    let rows_inserted = 10;
    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=rows_inserted).await;

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    // We start the pipeline from scratch.
    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    // Register notifications for table sync states.
    let users_ready_notify = store
        .notify_on_table_state_type(database_schema.users_schema().id, TableStateType::Errored)
        .await;

    pipeline.start().await.unwrap();

    users_ready_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_state =
        store.get_table_state(database_schema.users_schema().id).await.unwrap().unwrap();
    assert!(matches!(
        table_state,
        TableState::Errored { retry_policy: TableRetryPolicy::NoRetry, .. }
    ));

    // Verify no data is there.
    let table_rows = destination.get_table_rows().await;
    assert!(table_rows.is_empty());

    // Verify table schemas were correctly stored.
    let table_schemas = store.get_latest_table_schemas().await;
    assert!(table_schemas.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_fails_after_timed_retry_exceeded_max_attempts() {
    let _scenario = FailScenario::setup();
    fail::cfg(TABLE_SYNC_BEFORE_SLOT_CREATION_FP, "3*return(timed_retry)").unwrap();
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users = database_schema.users_schema();
    insert_users_data(&mut database, &users.name, 1..=10).await;

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        random_pipeline_id().as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    )
    .with_retry_config(PipelineConfig::MIN_TABLE_ERROR_RETRY_DELAY_MS, 2)
    .build();

    let terminal_error = store
        .notify_on_table_state(users.id, |state| {
            matches!(state, TableState::Errored { retry_policy: TableRetryPolicy::ManualRetry, .. })
        })
        .await;

    pipeline.start().await.unwrap();

    terminal_error.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let history = store.get_table_state_history(users.id).await;
    assert!(matches!(
        history.as_slice(),
        [
            TableState::Init,
            TableState::DataSync,
            TableState::Errored { retry_policy: TableRetryPolicy::TimedRetry { .. }, .. },
            TableState::Init,
            TableState::DataSync,
            TableState::Errored { retry_policy: TableRetryPolicy::TimedRetry { .. }, .. },
            TableState::Init,
            TableState::DataSync,
        ],
    ));
    assert!(matches!(
        store.get_table_state(users.id).await.unwrap(),
        Some(TableState::Errored { retry_policy: TableRetryPolicy::ManualRetry, .. })
    ));
    assert!(destination.get_table_rows().await.is_empty());
    assert!(store.get_latest_table_schemas().await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_is_consistent_after_data_sync_threw_an_error_with_timed_retry() {
    run_table_copy_timed_retry_scenario(TABLE_SYNC_BEFORE_SLOT_CREATION_FP).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_is_consistent_during_data_sync_threw_an_error_with_timed_retry() {
    run_table_copy_timed_retry_scenario(TABLE_SYNC_AFTER_COPY_BATCH_FP).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_handover_preserves_decoder_across_post_handoff_noop_ddl() {
    let _scenario = FailScenario::setup();
    let finished_copy_pause = pause_failpoint(TABLE_SYNC_AFTER_FINISHED_COPY_FP);

    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users_schema = database_schema.users_schema();
    let table_id = users_schema.id;

    let copied_rows = 3;
    let catchup_rows = 2;
    insert_users_data(&mut database, &users_schema.name, 1..=copied_rows).await;

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let finished_copy_notify =
        store.notify_on_table_state_type(table_id, TableStateType::FinishedCopy).await;

    pipeline.start().await.unwrap();

    finished_copy_notify.notified().await;

    // Rows inserted while the worker is paused after copy must be replayed by
    // table-sync streaming. Both replication connections receive these WAL
    // records: table sync processes its Relation and rows, while apply skips
    // the table-owned messages but still writes each transaction's commit.
    // Acknowledging the apply commits proves that its pgoutput connection has
    // already sent and cached the table's Relation before handoff. Wait for
    // these transactions by xid: PostgreSQL 14 also streams empty transactions
    // such as autovacuum's catalog ANALYZE, so a global commit count can skip
    // past its target within one batch.
    let mut catchup_commit_notifies = Vec::with_capacity(catchup_rows);
    for i in copied_rows + 1..=copied_rows + catchup_rows {
        let transaction = database.begin_transaction().await;
        transaction
            .insert_values(
                users_schema.name.clone(),
                &["name", "age"],
                &[&format!("user_{i}"), &i32::try_from(i).unwrap()],
            )
            .await
            .unwrap();
        let xid = current_xid(transaction.client.as_ref().unwrap()).await.unwrap();
        catchup_commit_notifies.push(notify_on_commit(&destination, xid).await);
        transaction.commit_transaction().await;
    }

    for catchup_commit_notify in catchup_commit_notifies {
        catchup_commit_notify.notified().await;
    }

    let all_rows_notify = destination
        .wait_for_all_events(vec![EventCondition::TableCount(
            EventType::Insert,
            table_id,
            (copied_rows + catchup_rows) as u64,
        )])
        .await;

    let sync_done_notify =
        store.notify_on_table_state_type(table_id, TableStateType::SyncDone).await;
    let ready_notify = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;

    drop(finished_copy_pause);

    all_rows_notify.notified().await;
    sync_done_notify.notified().await;

    // Make the first apply-owned table event a no-op DDL. ETL stores a new
    // schema snapshot for its transactional DDL message, but pgoutput keeps the
    // warmed relation cache and therefore emits no protocol relation.
    let schema_stored_notify = store.notify_on_table_schema_count(table_id, 2).await;

    database
        .run_sql(&format!(
            "alter table {} owner to current_user",
            users_schema.name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    schema_stored_notify.notified().await;

    // The apply connection already saw and skipped its copy of the relation
    // used by table sync. Because the no-op DDL does not invalidate that
    // connection's relation cache, pgoutput sends no protocol relation. Apply
    // still emits a destination schema barrier before decoding the row with the
    // SyncDone masks and the pending schema snapshot.
    let post_handover_notify = destination
        .wait_for_all_events(vec![EventCondition::TableCount(
            EventType::Insert,
            table_id,
            (copied_rows + catchup_rows + 1) as u64,
        )])
        .await;

    insert_users_data(
        &mut database,
        &users_schema.name,
        copied_rows + catchup_rows + 1..=copied_rows + catchup_rows + 1,
    )
    .await;

    post_handover_notify.notified().await;
    ready_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_rows = destination.get_table_rows().await;
    let copied_table_rows = table_rows.get(&table_id).unwrap();
    assert_eq!(copied_table_rows.len(), copied_rows);

    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);

    // Table-sync streaming emitted the first relation event. pgoutput did not
    // send another after the no-op DDL, so apply emits a destination schema
    // barrier before the first apply-owned row at the new snapshot.
    let relation_events = grouped_events.get(&(EventType::Relation, table_id)).unwrap();
    assert_eq!(relation_events.len(), 2);

    let catchup_events = grouped_events.get(&(EventType::Insert, table_id)).unwrap();
    let expected_catchup_events = build_expected_users_inserts(
        (copied_rows + 1) as i64,
        &users_schema,
        vec![("user_4", 4), ("user_5", 5), ("user_6", 6)],
    );
    assert_events_equal(catchup_events, &expected_catchup_events);

    let Event::Relation(table_sync_relation) = &relation_events[0] else {
        unreachable!("grouped relation event should be a relation");
    };
    let Event::Relation(pending_relation) = &relation_events[1] else {
        unreachable!("grouped relation event should be a relation");
    };
    let Event::Insert(post_handoff_insert) = catchup_events.last().unwrap() else {
        unreachable!("grouped insert event should be an insert");
    };

    // The row after the no-op DDL must use the new schema snapshot stored for
    // that DDL, and the destination-visible relation barrier must carry the
    // same snapshot before that row.
    let latest_table_schemas = store.get_latest_table_schemas().await;
    assert_eq!(
        post_handoff_insert.replicated_table_schema.inner(),
        latest_table_schemas.get(&table_id).unwrap()
    );
    assert_eq!(
        post_handoff_insert.replicated_table_schema.inner().snapshot_id,
        pending_relation.replicated_table_schema.inner().snapshot_id
    );
    assert!(
        post_handoff_insert.replicated_table_schema.inner().snapshot_id
            > table_sync_relation.replicated_table_schema.inner().snapshot_id
    );

    // Only the snapshot changed. Since pgoutput sent no replacement protocol
    // relation, both positional masks must come from the decoder persisted in
    // SyncDone, which was built from the table-sync relation above.
    assert_eq!(
        post_handoff_insert.replicated_table_schema.replication_mask(),
        pending_relation.replicated_table_schema.replication_mask()
    );
    assert_eq!(
        post_handoff_insert.replicated_table_schema.identity_mask(),
        pending_relation.replicated_table_schema.identity_mask()
    );
    assert_eq!(
        pending_relation.replicated_table_schema.replication_mask(),
        table_sync_relation.replicated_table_schema.replication_mask()
    );
    assert_eq!(
        pending_relation.replicated_table_schema.identity_mask(),
        table_sync_relation.replicated_table_schema.identity_mask()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn tx_ordinals_follow_wal_order_across_table_sync_and_apply_workers() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::Both).await;
    let users_schema = database_schema.users_schema();
    let orders_schema = database_schema.orders_schema();
    let users_table_id = users_schema.id;
    let orders_table_id = orders_schema.id;

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let assert_insert_ordinals = |events: &[Event], occurrence| {
        let insert_for = |table_id| {
            events
                .iter()
                .filter_map(|event| match event {
                    Event::Insert(insert) if insert.replicated_table_schema.id() == table_id => {
                        Some(insert)
                    }
                    _ => None,
                })
                .nth(occurrence)
                .unwrap()
        };
        let users_insert = insert_for(users_table_id);
        let orders_insert = insert_for(orders_table_id);

        assert_eq!(users_insert.commit_lsn, orders_insert.commit_lsn);
        assert_eq!(users_insert.tx_ordinal, 1);
        assert_eq!(orders_insert.tx_ordinal, 2);
    };

    let pipeline_id = random_pipeline_id();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    )
    .with_max_table_sync_workers(2)
    .build();

    // Holding row writes lets both copy workers establish their snapshots
    // before the two-table transaction is committed.
    let first_copy = destination.hold_next(FaultyOp::WriteTableRows).await;
    let second_copy = destination.hold_next(FaultyOp::WriteTableRows).await;

    let users_finished_copy_notify =
        store.notify_on_table_state_type(users_table_id, TableStateType::FinishedCopy).await;
    let orders_finished_copy_notify =
        store.notify_on_table_state_type(orders_table_id, TableStateType::FinishedCopy).await;

    pipeline.start().await.unwrap();

    tokio::join!(first_copy.wait_reached(), second_copy.wait_reached());

    let mut write_two_table_transaction = async |suffix: &str| {
        let transaction = database.client.as_mut().unwrap().transaction().await.unwrap();
        transaction
            .execute(
                &format!(
                    "insert into {} (name, age) values ('user-{suffix}', 1)",
                    users_schema.name.as_quoted_identifier()
                ),
                &[],
            )
            .await
            .unwrap();
        transaction
            .execute(
                &format!(
                    "insert into {} (description) values ('order-{suffix}')",
                    orders_schema.name.as_quoted_identifier()
                ),
                &[],
            )
            .await
            .unwrap();
        transaction.commit().await.unwrap();
    };

    // Each table-sync worker skips the other table but must still reserve its
    // row ordinal before the ownership filter. Relation messages must not
    // consume ordinals.
    write_two_table_transaction("table-sync").await;

    let table_sync_events_notify = destination
        .wait_for_all_events(vec![
            EventCondition::TableCount(EventType::Insert, users_table_id, 1),
            EventCondition::TableCount(EventType::Insert, orders_table_id, 1),
        ])
        .await;

    first_copy.release_ok();
    second_copy.release_ok();

    users_finished_copy_notify.notified().await;
    orders_finished_copy_notify.notified().await;
    table_sync_events_notify.notified().await;

    assert_insert_ordinals(&destination.get_events().await, 0);

    // The main apply worker must assign the same ordinals after taking
    // ownership of both tables.
    let apply_events_notify = destination
        .wait_for_all_events(vec![
            EventCondition::TableCount(EventType::Insert, users_table_id, 2),
            EventCondition::TableCount(EventType::Insert, orders_table_id, 2),
        ])
        .await;

    write_two_table_transaction("apply").await;

    apply_events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    assert_insert_ordinals(&destination.get_events().await, 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_ddl_without_relation_fails_before_persisting_sync_done() {
    let _scenario = FailScenario::setup();
    let finished_copy_pause = pause_failpoint(TABLE_SYNC_AFTER_FINISHED_COPY_FP);

    init_test_tracing();

    let database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users_schema = database_schema.users_schema();
    let table_id = users_schema.id;

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let finished_copy_notify =
        store.notify_on_table_state_type(table_id, TableStateType::FinishedCopy).await;
    pipeline.start().await.unwrap();
    finished_copy_notify.notified().await;

    // Advance the physical schema while both logical connections are alive, but
    // emit no DML that would make pgoutput send a new Relation. The DDL event
    // trigger emits a transactional logical message. Keep the table-sync pause
    // armed until the apply slot confirms a WAL frontier after that
    // transaction, so the later catchup target must include the DDL.
    database
        .run_sql(&format!(
            "alter table {} add column handover_value integer not null default 0",
            users_schema.name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    let target_lsn = database.current_wal_flush_lsn().await.unwrap();
    wait_for_apply_worker_to_reach(&database, pipeline_id.as_str().into(), target_lsn).await;

    let errored_notify = store.notify_on_table_state_type(table_id, TableStateType::Errored).await;
    drop(finished_copy_pause);

    errored_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_state = store.get_table_state(table_id).await.unwrap().unwrap();
    let TableState::Errored { retry_policy, source_err, .. } = table_state else {
        panic!("an incomplete row-decoding state must not be persisted as SyncDone");
    };
    assert!(matches!(retry_policy, TableRetryPolicy::ManualRetry));
    assert_eq!(source_err.kind(), ErrorKind::InvalidState);
    assert_eq!(source_err.description(), Some("Table-sync decoding state is incomplete"));

    let state_history = store.get_table_state_history(table_id).await;
    assert!(state_history.iter().all(|state| !matches!(state, TableState::SyncDone { .. })));

    let table_schemas = store.get_table_schemas().await;
    assert_table_schema_snapshots(
        table_schemas.get(&table_id).unwrap(),
        &[
            &[("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4)],
            &[
                ("id", Type::INT8),
                ("name", Type::TEXT),
                ("age", Type::INT4),
                ("handover_value", Type::INT4),
            ],
        ],
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_quiescent_handover_does_not_persist_received_progress() {
    let _scenario = FailScenario::setup();
    let finished_copy_pause = pause_failpoint(TABLE_SYNC_AFTER_FINISHED_COPY_FP);

    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users_schema = database_schema.users_schema();
    let table_id = users_schema.id;

    // Analyze fresh catalogs before the copy snapshot to reduce PostgreSQL 14
    // background transactions during the keepalive-only handover.
    database.run_sql("analyze").await.unwrap();

    let other_database = spawn_source_database().await;
    let other_database_table = test_table_name("table_sync_keepalive_wal");
    other_database
        .create_table(other_database_table.clone(), true, &[("value", "int4 not null")])
        .await
        .unwrap();

    let store = NotifyingStore::new();
    let (destination, mut writes_rx) = DeferredEventsDestination::new(table_id);

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let finished_copy_notify =
        store.notify_on_table_state_type(table_id, TableStateType::FinishedCopy).await;

    pipeline.start().await.unwrap();

    finished_copy_notify.notified().await;

    // Drop apply checkpoint writes before generating the WAL that will become
    // the handover boundary. The apply loop continues running, but the durable
    // checkpoint cannot reach that future boundary.
    fail::cfg(APPLY_LOOP_SKIP_CHECKPOINT_FP, "return(apply)").unwrap();

    // Commit one published row at A while the table-sync worker is paused.
    insert_users_data(&mut database, &users_schema.name, 1..=1).await;

    other_database
        .insert_values(other_database_table.clone(), &["value"], &[&1_i32])
        .await
        .unwrap();

    // The sender's next idle keepalive must advertise at least this post-commit
    // cluster WAL frontier even though the transaction emitted no event batch.
    let target_lsn = database.current_wal_flush_lsn().await.unwrap();
    wait_for_apply_worker_to_reach(&database, pipeline_id.as_str().into(), target_lsn).await;

    let table_sync_done_notify =
        store.notify_on_table_state_type(table_id, TableStateType::SyncDone).await;

    drop(finished_copy_pause);

    // Accepted(A) must be followed by the empty barrier because no event batch
    // exists at the later catchup target T to settle A's durability debt.
    let (accepted_commit_end_lsn, barrier_result) =
        tokio::time::timeout(Duration::from_secs(30), async {
            let Some(DeferredEventsWrite::Batch { commit_end_lsn, result, .. }) =
                writes_rx.recv().await
            else {
                panic!("expected accepted target-table event batch");
            };
            result.send(Ok(DestinationWriteStatus::Accepted));
            let Some(DeferredEventsWrite::DurabilityBarrier { result }) = writes_rx.recv().await
            else {
                panic!("expected empty required-durability barrier");
            };

            (commit_end_lsn, result)
        })
        .await
        .expect("timed out waiting for accepted batch and durability barrier");

    // This strict gap distinguishes keepalive-only completion from a terminal
    // event batch, which the existing RequireDurable path already covers.
    assert!(accepted_commit_end_lsn < target_lsn);

    // Catchup and SyncWait are in-memory states. The last persisted state must
    // remain FinishedCopy until the required barrier confirms durability.
    let table_states = store.get_table_states().await;
    assert_eq!(
        table_states.get(&table_id).map(TableState::as_type),
        Some(TableStateType::FinishedCopy)
    );

    barrier_result.send(Ok(DestinationWriteStatus::Durable));

    table_sync_done_notify.notified().await;

    let TableState::SyncDone { lsn: sync_done_lsn, table_decoding_state: Some(_) } =
        store.get_table_state(table_id).await.unwrap().unwrap()
    else {
        panic!("a durable terminal barrier must persist SyncDone with its decoder");
    };
    let checkpoint_before_unpause =
        store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
    assert!(checkpoint_before_unpause.is_none_or(|checkpoint| checkpoint < sync_done_lsn));

    fail::remove(APPLY_LOOP_SKIP_CHECKPOINT_FP);

    // Generate fresh unrelated WAL after restoring checkpoint writes and wait
    // until the apply worker reports that received progress to PostgreSQL.
    // Since no destination flush occurred, quiescent coordination must not
    // persist that received LSN as an apply checkpoint.
    other_database.insert_values(other_database_table, &["value"], &[&2_i32]).await.unwrap();
    let target_lsn = database.current_wal_flush_lsn().await.unwrap();
    wait_for_apply_worker_to_reach(&database, pipeline_id.as_str().into(), target_lsn).await;

    let persisted_checkpoint_lsn =
        store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
    assert_eq!(persisted_checkpoint_lsn, checkpoint_before_unpause);
    assert!(matches!(
        store.get_table_state(table_id).await.unwrap(),
        Some(TableState::SyncDone { .. })
    ));

    pipeline.shutdown_and_wait().await.unwrap();
}

/// `Ready` waits for a persisted apply checkpoint that covers `SyncDone`.
///
/// Apply checkpoint writes are dropped across the handover. The apply
/// connection still crosses `SyncDone` and materializes the table decoder
/// from a post-handover row, so only the missing durable checkpoint can keep
/// the table in `SyncDone`. Restoring checkpoint writes lets a later
/// evaluation store `Ready`.
#[tokio::test(flavor = "multi_thread")]
async fn ready_waits_for_persisted_apply_checkpoint() {
    let _scenario = FailScenario::setup();
    fail::cfg(APPLY_LOOP_SKIP_CHECKPOINT_FP, "return(apply)").unwrap();

    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users_schema = database_schema.users_schema();
    let table_id = users_schema.id;

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let sync_done_notify =
        store.notify_on_table_state_type(table_id, TableStateType::SyncDone).await;

    pipeline.start().await.unwrap();

    sync_done_notify.notified().await;

    // An apply-owned row materializes the decoder on the apply connection.
    // Confirmed WAL past the row proves its flush and the readiness
    // evaluation that follows the flush completed.
    let apply_row_notify = destination
        .wait_for_all_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    insert_users_data(&mut database, &users_schema.name, 1..=1).await;

    apply_row_notify.notified().await;
    let target_lsn = database.current_wal_flush_lsn().await.unwrap();
    wait_for_apply_worker_to_reach(&database, pipeline_id.as_str().into(), target_lsn).await;

    let Some(TableState::SyncDone { lsn: sync_done_lsn, .. }) =
        store.get_table_state(table_id).await.unwrap()
    else {
        panic!("table must stay in SyncDone without a durable checkpoint at its boundary");
    };
    let persisted_checkpoint_lsn =
        store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
    assert!(persisted_checkpoint_lsn.is_none_or(|checkpoint| checkpoint < sync_done_lsn));

    // Once checkpoint writes resume, a flush persists a checkpoint past
    // `SyncDone`, and a later evaluation stores `Ready`.
    let ready_notify = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;

    fail::remove(APPLY_LOOP_SKIP_CHECKPOINT_FP);

    insert_users_data(&mut database, &users_schema.name, 2..=2).await;
    let target_lsn = database.current_wal_flush_lsn().await.unwrap();
    wait_for_apply_worker_to_reach(&database, pipeline_id.as_str().into(), target_lsn).await;
    insert_users_data(&mut database, &users_schema.name, 3..=3).await;

    ready_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();
}

/// Holds the first dispatch containing a data modification (DML) event.
///
/// Holding dispatch proves feedback continues while the apply loop awaits the
/// destination method, before it can poll an asynchronous write result.
/// Inserts, updates, deletes, and truncates qualify; transaction markers and
/// schema-only batches pass through.
#[derive(Clone)]
struct HoldingDmlDispatchDestination {
    /// Existing in-memory destination supplies normal schema and event
    /// behavior.
    inner: MemoryDestination<NotifyingStore>,
    /// One test-controlled dispatch hold, taken without holding a lock across
    /// await.
    gate: Arc<Mutex<Option<HoldGate>>>,
    /// Transaction commit LSN carried by the first DML event in the held batch.
    /// Feedback must stay below this LSN while dispatch is held, including when
    /// the batch spans multiple transactions.
    first_held_dml_commit_lsn: Arc<Mutex<Option<PgLsn>>>,
}

impl Destination for HoldingDmlDispatchDestination {
    fn name() -> &'static str {
        "holding_dml_dispatch"
    }

    async fn drop_table_for_copy(
        &self,
        schema: &ReplicatedTableSchema,
        result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        self.inner.drop_table_for_copy(schema, result).await
    }

    async fn write_table_rows(
        &self,
        schema: &ReplicatedTableSchema,
        batch_id: Option<TableCopyBatchId>,
        rows: Vec<TableRow>,
        result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        self.inner.write_table_rows(schema, batch_id, rows, result).await
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        durability: WriteEventsDurability,
        result: WriteEventsResult,
    ) -> EtlResult<()> {
        if let Some(first_dml_commit_lsn) = events.iter().find_map(|event| match event {
            Event::Insert(insert) => Some(insert.commit_lsn),
            Event::Update(update) => Some(update.commit_lsn),
            Event::Delete(delete) => Some(delete.commit_lsn),
            Event::Truncate(truncate) => Some(truncate.commit_lsn),
            Event::Begin(_) | Event::Commit(_) | Event::Relation(_) => None,
        }) {
            let gate = self.gate.lock().unwrap().take();
            if let Some(gate) = gate {
                *self.first_held_dml_commit_lsn.lock().unwrap() = Some(first_dml_commit_lsn);
                // Hold before forwarding the batch or its result handle, so the
                // inner destination cannot write or acknowledge it until
                // release.
                gate.apply(Ok(())).await?;
            }
        }
        self.inner.write_events(events, durability, result).await
    }
}

/// Observes fresh feedback on the same WAL sender throughout a suspension.
///
/// Ignore the initial reply timestamp and observe fresh replies across three
/// PostgreSQL timeout periods. Poll at PostgreSQL's half-timeout keepalive
/// cadence, allowing two full timeouts to observe each reply. A missing or
/// replaced WAL sender fails the assertion, so reconnecting cannot satisfy it.
/// When DML dispatch is held, every observed slot checkpoint must remain below
/// the first held DML event's transaction commit LSN.
async fn assert_apply_feedback_during_stall(
    database: &PgDatabase<Client>,
    pipeline_id: PipelineId,
    first_held_dml_commit_lsn: Option<PgLsn>,
) {
    let slot_name: String = EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
    let client = database.client.as_ref().unwrap();
    let statement = client
        .prepare(
            "select r.pid, r.reply_time, s.confirmed_flush_lsn from pg_stat_replication r join \
             pg_replication_slots s on s.active_pid = r.pid where s.slot_name = $1",
        )
        .await
        .unwrap();

    let row = client.query_one(&statement, &[&slot_name]).await.unwrap();
    let backend_pid = row.get::<_, i32>(0);
    let mut last_reply_time = row.get::<_, Option<DateTime<Utc>>>(1);
    let started = tokio::time::Instant::now();

    while started.elapsed() < FEEDBACK_TEST_WAL_SENDER_TIMEOUT * 3 {
        last_reply_time = tokio::time::timeout(FEEDBACK_TEST_WAL_SENDER_TIMEOUT * 2, async {
            loop {
                tokio::time::sleep(FEEDBACK_TEST_WAL_SENDER_TIMEOUT / 2).await;

                let row = client.query_one(&statement, &[&slot_name]).await.unwrap();
                assert_eq!(row.get::<_, i32>(0), backend_pid);
                if let Some(first_dml_commit_lsn) = first_held_dml_commit_lsn {
                    assert!(row.get::<_, PgLsn>(2) < first_dml_commit_lsn);
                }

                let reply_time = row.get::<_, Option<DateTime<Utc>>>(1);
                if reply_time.is_some() && reply_time != last_reply_time {
                    return reply_time;
                }
            }
        })
        .await
        .expect("timed out waiting for fresh apply feedback while processing was suspended");
    }
}

/// Feedback continues without acknowledging the first held DML transaction
/// while destination dispatch is suspended.
#[tokio::test(flavor = "multi_thread")]
async fn feedback_continues_during_destination_dispatch() {
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let mut database = spawn_source_database().await;
    database
        .run_sql(&format!(
            "alter database {} set wal_sender_timeout = '{}ms'",
            quote_identifier(&database.config.name),
            FEEDBACK_TEST_WAL_SENDER_TIMEOUT.as_millis(),
        ))
        .await
        .unwrap();
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = schema.users_schema().id;

    let store = NotifyingStore::new();
    let inner = MemoryDestination::new(store.clone());
    let (fault, hold) = FaultAction::hold();
    let FaultAction::HoldResponse(gate) = fault else {
        panic!("FaultAction::hold must produce a hold gate");
    };
    let first_held_dml_commit_lsn = Arc::new(Mutex::new(None));
    let destination = TestDestinationWrapper::wrap(HoldingDmlDispatchDestination {
        inner: inner.clone(),
        gate: Arc::new(Mutex::new(Some(gate))),
        first_held_dml_commit_lsn: Arc::clone(&first_held_dml_commit_lsn),
    });

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let synced = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    synced.notified().await;

    let applied = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    insert_users_data(&mut database, &schema.users_schema().name, 1..=1).await;

    hold.wait_reached().await;

    // Independent feedback must not refresh a blocked worker's observation.
    let activities = activity::snapshot();
    assert_eq!(activities.len(), 1);
    let observed_at = activities[0].last_observed_at();

    let first_held_dml_commit_lsn = first_held_dml_commit_lsn.lock().unwrap().unwrap();
    assert_apply_feedback_during_stall(
        &database,
        pipeline_id.as_str().into(),
        Some(first_held_dml_commit_lsn),
    )
    .await;

    assert_eq!(activity::snapshot()[0].last_observed_at(), observed_at);
    assert!(durability_age(&metrics.render(), pipeline_id.as_str().into()) > 1.0);

    assert!(!inner.events().await.iter().any(|event| matches!(event, Event::Insert(_))));

    hold.release_ok();

    applied.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    assert_eq!(events.iter().filter(|event| matches!(event, Event::Insert(_))).count(), 1);
}

/// Apply feedback continues across multiple PostgreSQL timeout periods while
/// table-sync catchup is suspended.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn apply_feedback_continues_during_table_sync_catchup() {
    let _scenario = FailScenario::setup();
    let catchup_entered = Arc::new(tokio::sync::Notify::new());
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let entered = Arc::clone(&catchup_entered);
    fail::cfg_callback(TABLE_SYNC_BEFORE_CATCHUP_STREAM_FP, move || {
        entered.notify_one();
        // Let Tokio run other tasks while this synchronous failpoint waits.
        tokio::task::block_in_place(|| {
            // The sender also drops on assertion failure, releasing the worker.
            let _ = release_rx.lock().unwrap().recv();
        });
    })
    .unwrap();

    let database = spawn_source_database().await;
    database
        .run_sql(&format!(
            "alter database {} set wal_sender_timeout = '{}ms'",
            quote_identifier(&database.config.name),
            FEEDBACK_TEST_WAL_SENDER_TIMEOUT.as_millis(),
        ))
        .await
        .unwrap();
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;

    let store = NotifyingStore::new();
    let destination = MemoryDestination::new(store.clone());

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination,
    );

    let sync_done = store.notify_on_table_state_type(table_id, TableStateType::SyncDone).await;

    pipeline.start().await.unwrap();

    tokio::time::timeout(DEFAULT_NOTIFY_TIMEOUT, catchup_entered.notified()).await.unwrap();

    // The failpoint is reached only after apply requests catchup and waits for
    // this worker. Keep it suspended across multiple PostgreSQL timeouts.
    assert_apply_feedback_during_stall(&database, pipeline_id.as_str().into(), None).await;

    release_tx.send(()).unwrap();

    sync_done.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_catchup_error_does_not_block_apply_worker() {
    let _scenario = FailScenario::setup();
    fail::cfg(TABLE_SYNC_BEFORE_CATCHUP_STREAM_FP, "1*return(no_retry)").unwrap();

    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::Both).await;
    let users_schema = database_schema.users_schema();
    let orders_schema = database_schema.orders_schema();
    let users_table_id = users_schema.id;
    let orders_table_id = orders_schema.id;

    let copied_rows = 3;
    insert_users_data(&mut database, &users_schema.name, 1..=copied_rows).await;
    insert_orders_data(&mut database, &orders_schema.name, 1..=copied_rows).await;

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let users_errored_notify =
        store.notify_on_table_state_type(users_table_id, TableStateType::Errored).await;
    let orders_errored_notify =
        store.notify_on_table_state_type(orders_table_id, TableStateType::Errored).await;
    let users_sync_done_notify =
        store.notify_on_table_state_type(users_table_id, TableStateType::SyncDone).await;
    let orders_sync_done_notify =
        store.notify_on_table_state_type(orders_table_id, TableStateType::SyncDone).await;
    let users_ready_notify =
        store.notify_on_table_state_type(users_table_id, TableStateType::Ready).await;
    let orders_ready_notify =
        store.notify_on_table_state_type(orders_table_id, TableStateType::Ready).await;
    pipeline.start().await.unwrap();

    let (errored_table_id, healthy_table_id, healthy_table_name, sync_done_notify, ready_notify) = tokio::select! {
            () = users_errored_notify.notified() => (
                users_table_id,
                orders_table_id,
                orders_schema.name.clone(),
                orders_sync_done_notify,
                orders_ready_notify,
            ),

            () = orders_errored_notify.notified() => (
                orders_table_id,
                users_table_id,
                users_schema.name.clone(),
                users_sync_done_notify,
                users_ready_notify,
            ),
    };

    sync_done_notify.notified().await;
    let update_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Update, healthy_table_id, 1)])
        .await;
    database
        .run_sql(&format!(
            "update {} set id = id where id = 1",
            healthy_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // Prove the apply worker still processes the healthy table after the other
    // table's catchup failure.
    update_notify.notified().await;
    ready_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_state = store.get_table_state(errored_table_id).await.unwrap().unwrap();
    assert!(matches!(
        table_state,
        TableState::Errored { retry_policy: TableRetryPolicy::NoRetry, .. }
    ));

    let table_rows = destination.get_table_rows().await;
    let copied_users_table_rows = table_rows.get(&users_table_id).unwrap();
    assert_eq!(copied_users_table_rows.len(), copied_rows);
    let copied_orders_table_rows = table_rows.get(&orders_table_id).unwrap();
    assert_eq!(copied_orders_table_rows.len(), copied_rows);
}

/// A task signals exit even after an earlier retry in the same task.
#[tokio::test(flavor = "multi_thread")]
async fn table_sync_catchup_exit_without_final_state_fails_pipeline() {
    let _scenario = FailScenario::setup();
    fail::cfg(TABLE_SYNC_BEFORE_CATCHUP_STREAM_FP, "1*return(timed_retry)->1*return(no_retry)")
        .unwrap();
    init_test_tracing();

    let database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;
    let pipeline_id = random_pipeline_id();
    let store = PostgresStore::new(pipeline_id.as_str(), database.config.clone()).await.unwrap();

    // Let the first attempt record a timed retry and reject the later error.
    database
        .run_sql(
            "alter table etl.replication_state add constraint reject_terminal_error
             check (
                 state <> 'errored'
                 or (metadata -> 'retry_policy' ->> 'type' is not distinct from 'timed_retry')
             )",
        )
        .await
        .unwrap();

    let destination = MemoryDestination::new(store.clone());
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination,
    );

    pipeline.start().await.unwrap();

    let error = wait_for_pipeline_error(&pipeline).await;

    assert_eq!(error.kind(), ErrorKind::InvalidState);
    assert_eq!(error.description(), Some("Table sync worker exited during catchup"));
    assert_eq!(store.get_table_state(table_id).await.unwrap(), Some(TableState::FinishedCopy));
}

/// Shutdown during backoff preserves the error and ends the pending attempt.
#[tokio::test(flavor = "multi_thread")]
async fn table_sync_shutdown_cancels_pending_retry() {
    let _scenario = FailScenario::setup();
    fail::cfg(TABLE_SYNC_BEFORE_CATCHUP_STREAM_FP, "return(timed_retry)").unwrap();
    init_test_tracing();

    let database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = schema.users_schema().id;
    let store = NotifyingStore::new();
    let destination = MemoryDestination::new(store.clone());
    let pipeline_id = random_pipeline_id();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        schema.publication_name(),
        store.clone(),
        destination,
    )
    .with_retry_config(60_000, 1)
    .build();

    let timeout = Duration::from_secs(30);
    let errored = store.notify_on_table_state_type(table_id, TableStateType::Errored).await;

    pipeline.start().await.unwrap();

    errored.wait_for(timeout).notified().await;

    tokio::time::timeout(timeout, pipeline.shutdown_and_wait())
        .await
        .expect("shutdown waited through the table retry backoff")
        .unwrap();

    assert!(matches!(
        store.get_table_state(table_id).await.unwrap(),
        Some(TableState::Errored { retry_policy: TableRetryPolicy::TimedRetry { .. }, .. })
    ));
}

/// Exercises the handoff and resource cleanup after a committed store write
/// reports an error.
async fn assert_table_sync_finishes_after_store_error(failpoint: &str) {
    let _scenario = FailScenario::setup();
    let finished_copy_pause = pause_failpoint(TABLE_SYNC_AFTER_FINISHED_COPY_FP);
    fail::cfg(failpoint, "1*return(timed_retry)").unwrap();
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users = schema.users_schema();
    let table_id = users.id;
    let worker_type = WorkerType::TableSync { table_id };
    let pipeline_id = random_pipeline_id();
    let slot_name: String =
        EtlReplicationSlot::for_table_sync_worker(&pipeline_id, table_id).try_into().unwrap();
    insert_users_data(&mut database, &users.name, 1..=1).await;

    let store = PostgresStore::new(pipeline_id.as_str(), database.config.clone()).await.unwrap();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        schema.publication_name(),
        store.clone(),
        destination.clone(),
    );
    let streamed = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    pipeline.start().await.unwrap();

    wait_for_table_state_type(
        &store,
        table_id,
        TableStateType::FinishedCopy,
        DEFAULT_NOTIFY_TIMEOUT,
    )
    .await
    .unwrap();

    // Leave a checkpoint at the slot's confirmed position so cleanup must
    // remove both resources even when catchup has no rows to replay.
    let (checkpoint, _) =
        replication_slot_state(database.client.as_ref().unwrap(), &slot_name).await;
    store.upsert_replication_checkpoint(worker_type, checkpoint).await.unwrap();
    drop(finished_copy_pause);

    wait_for_table_sync_complete(&store, table_id, DEFAULT_NOTIFY_TIMEOUT).await.unwrap();
    insert_users_data(&mut database, &users.name, 2..=2).await;

    let wait = pipeline.wait();
    tokio::pin!(wait);
    tokio::select! {
        result = &mut wait => panic!("pipeline stopped before streaming after handoff: {result:?}"),

        () = streamed.notified() => {}
    }

    pipeline.shutdown();
    wait.await.unwrap();

    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);
    let inserts = grouped.get(&(EventType::Insert, table_id)).unwrap();
    assert_events_equal(inserts, &build_expected_users_inserts(2, &users, vec![("user_2", 2)]));
    assert_eq!(destination.get_table_rows().await[&table_id].len(), 1);
    assert!(!destination.was_table_dropped_for_copy(table_id).await);
    assert_eq!(store.get_replication_checkpoint(worker_type).await.unwrap(), None);
    assert_eq!(database.get_replication_slot_state(&slot_name).await.unwrap(), None);
    assert!(fail::eval(failpoint, |_| ()).is_none(), "{failpoint} was never reached");
}

/// A lost `SyncDone` acknowledgement still permits handoff and worker cleanup.
#[tokio::test(flavor = "multi_thread")]
async fn table_sync_finishes_after_a_committed_sync_done_write_reports_an_error() {
    assert_table_sync_finishes_after_store_error(&table_state_commit_failpoint(
        TableStateType::SyncDone,
    ))
    .await;
}

/// A lost state-write acknowledgement during backoff keeps the retry alive.
#[tokio::test(flavor = "multi_thread")]
async fn table_sync_retries_after_committed_retry_state_writes_report_errors() {
    let _scenario = FailScenario::setup();
    fail::cfg(TABLE_SYNC_BEFORE_SLOT_CREATION_FP, "1*return(timed_retry)").unwrap();
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users = schema.users_schema();
    insert_users_data(&mut database, &users.name, 1..=1).await;

    let pipeline_id = random_pipeline_id();
    let store = PostgresStore::new(pipeline_id.as_str(), database.config.clone()).await.unwrap();
    // Seed Init so the fault targets the transition that starts the retry.
    store.update_table_state(users.id, TableState::Init).await.unwrap();
    let write_failpoints =
        [TableStateType::Errored, TableStateType::Init].map(table_state_commit_failpoint);
    for failpoint in &write_failpoints {
        fail::cfg(failpoint.as_str(), "1*return").unwrap();
    }

    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    pipeline.start().await.unwrap();

    wait_for_table_sync_complete(&store, users.id, DEFAULT_NOTIFY_TIMEOUT).await.unwrap();
    pipeline.shutdown_and_wait().await.unwrap();

    assert_eq!(destination.get_table_rows().await[&users.id].len(), 1);
    assert!(fail::eval(TABLE_SYNC_BEFORE_SLOT_CREATION_FP, |_| ()).is_none());
    for failpoint in write_failpoints {
        assert!(fail::eval(&failpoint, |_| ()).is_none(), "{failpoint} was never reached");
    }
}

/// An error after checkpoint deletion must leave the completed slot gone.
#[tokio::test(flavor = "multi_thread")]
async fn table_sync_releases_the_slot_when_checkpoint_delete_reports_an_error() {
    assert_table_sync_finishes_after_store_error(
        STORE_AFTER_TABLE_SYNC_CHECKPOINT_DELETE_COMMIT_FP,
    )
    .await;
}

/// Startup can resume after the removed table's state deletion commits and
/// the store loses its acknowledgement.
#[tokio::test(flavor = "multi_thread")]
async fn publication_removal_leaves_no_slot_when_state_delete_reports_an_error() {
    let _scenario = FailScenario::setup();
    fail::cfg(STORE_AFTER_TABLE_STATE_DELETE_COMMIT_FP, "1*return(timed_retry)").unwrap();
    init_test_tracing();

    let database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::Both).await;
    let removed_table = schema.orders_schema();
    let table_id = removed_table.id;
    let publication_name = schema.publication_name();
    let pipeline_id = random_pipeline_id();
    let slot_name: String =
        EtlReplicationSlot::for_table_sync_worker(&pipeline_id, table_id).try_into().unwrap();
    let store = PostgresStore::new(pipeline_id.as_str(), database.config.clone()).await.unwrap();
    store.update_table_state(table_id, TableState::FinishedCopy).await.unwrap();
    database
        .client
        .as_ref()
        .unwrap()
        .query_one("select pg_create_logical_replication_slot($1, 'pgoutput')", &[&slot_name])
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "alter publication {} drop table {}",
            quote_identifier(&publication_name),
            removed_table.name.as_quoted_identifier(),
        ))
        .await
        .unwrap();

    let destination = MemoryDestination::new(store.clone());
    let mut interrupted = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        store.clone(),
        destination.clone(),
    );
    assert_eq!(interrupted.start().await.unwrap_err().kind(), ErrorKind::WithTimedRetry);
    assert_eq!(store.get_table_state(table_id).await.unwrap(), None);

    let mut restarted = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name,
        store,
        destination,
    );
    restarted.start().await.unwrap();

    restarted.shutdown_and_wait().await.unwrap();

    assert_eq!(database.get_replication_slot_state(&slot_name).await.unwrap(), None);
}

/// An uncommitted handoff leaves the table errored and the sync slot intact.
#[tokio::test(flavor = "multi_thread")]
async fn table_sync_keeps_its_slot_when_sync_done_is_rejected() {
    let _scenario = FailScenario::setup();
    init_test_tracing();

    let database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = schema.users_schema().id;
    let pipeline_id = random_pipeline_id();
    let store = PostgresStore::new(pipeline_id.as_str(), database.config.clone()).await.unwrap();
    let client = database.client.as_ref().unwrap();
    client
        .batch_execute(
            r#"
            create function test.reject_sync_done() returns trigger language plpgsql as $$
            begin
                raise exception 'test rejected sync_done write';
            end;
            $$;
            create trigger reject_sync_done before insert on etl.replication_state
            for each row when (new.state = 'sync_done')
            execute function test.reject_sync_done();
            "#,
        )
        .await
        .unwrap();

    let destination = MemoryDestination::new(store.clone());
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        schema.publication_name(),
        store.clone(),
        destination,
    );

    pipeline.start().await.unwrap();

    wait_for_table_state_type(&store, table_id, TableStateType::Errored, DEFAULT_NOTIFY_TIMEOUT)
        .await
        .unwrap();
    pipeline.shutdown_and_wait().await.unwrap();

    let state = store.get_table_state(table_id).await.unwrap();
    assert!(
        matches!(&state, Some(TableState::Errored { reason, .. }) if reason.contains("test rejected sync_done write")),
        "expected the rejected SyncDone write to error the table, found {state:?}"
    );

    let slot_name: String =
        EtlReplicationSlot::for_table_sync_worker(&pipeline_id, table_id).try_into().unwrap();
    assert_eq!(
        database.get_replication_slot_state(&slot_name).await.unwrap(),
        Some(ReplicationSlotState::Inactive)
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn persisted_checkpoint_prevents_replay_when_status_updates_are_skipped() {
    let _scenario = FailScenario::setup();
    fail::cfg(FEEDBACK_SKIP_STATUS_UPDATE_FP, "return").unwrap();

    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let apply_slot_name: String =
        EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;
    let table_ready_notify =
        store.notify_on_table_state_type(table_id, TableStateType::Ready).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    let initial_inserts_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 2)])
        .await;

    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=2).await;

    initial_inserts_notify.notified().await;
    table_ready_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    // The persisted checkpoint is strictly greater than PostgreSQL's confirmed
    // flush LSN because this test artificially stopped status updates.
    let persisted_checkpoint_lsn =
        store.get_replication_checkpoint(WorkerType::Apply).await.unwrap().unwrap();
    let (confirmed_flush_lsn, _) =
        replication_slot_state(database.client.as_ref().unwrap(), &apply_slot_name).await;
    assert!(confirmed_flush_lsn < persisted_checkpoint_lsn);

    // We check the expected events after the first two inserts.
    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let inserts = grouped_events.get(&(EventType::Insert, table_id)).unwrap();
    let expected_inserts = build_expected_users_inserts(
        1,
        &database_schema.users_schema(),
        vec![("user_1", 1), ("user_2", 2)],
    );

    assert_events_equal(inserts, &expected_inserts);

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    // We wait until 4 inserts have been reached, the previous ones + the
    // current ones.
    let new_inserts_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 4)])
        .await;

    pipeline.start().await.unwrap();

    insert_users_data(&mut database, &database_schema.users_schema().name, 3..=4).await;

    new_inserts_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    // We check the expected events after all the inserts.
    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let inserts = grouped_events.get(&(EventType::Insert, table_id)).unwrap();
    let expected_inserts = build_expected_users_inserts(
        1,
        &database_schema.users_schema(),
        vec![("user_1", 1), ("user_2", 2), ("user_3", 3), ("user_4", 4)],
    );
    assert_events_equal(inserts, &expected_inserts);
}

/// Rows whose WAL precedes idle feedback remain replayable if their transaction
/// commits after the replication stream restarts.
#[tokio::test(flavor = "multi_thread")]
async fn quiescent_feedback_preserves_open_transaction_across_restart() {
    init_test_tracing();

    let (database, table_name, table_id, store, destination, pipeline, pipeline_id, publication) =
        create_database_and_sync_done_pipeline_with_table(
            "open_transaction_feedback",
            &[("value", "int4 not null")],
        )
        .await;

    let other_database = spawn_source_database().await;
    let other_table = test_table_name("unrelated_wal");
    other_database
        .create_table(other_table.clone(), true, &[("value", "int4 not null")])
        .await
        .unwrap();

    let mut transaction_database = PgDatabase::try_connect(database.config.clone()).await.unwrap();
    let transaction = transaction_database.begin_transaction().await;
    transaction.insert_values(table_name, &["value"], &[&42_i32]).await.unwrap();
    let open_transaction_wal: PgLsn = database
        .client
        .as_ref()
        .unwrap()
        .query_one("select pg_current_wal_insert_lsn()", &[])
        .await
        .unwrap()
        .get(0);

    // A commit in another database flushes the open transaction's row WAL
    // without emitting a transaction on this stream, allowing idle feedback.
    other_database.insert_values(other_table.clone(), &["value"], &[&1_i32]).await.unwrap();
    let target_lsn = other_database.current_wal_flush_lsn().await.unwrap();
    let confirmed_lsn =
        wait_for_apply_worker_to_reach(&database, pipeline_id.clone(), target_lsn).await;
    assert!(confirmed_lsn > open_transaction_wal);

    pipeline.shutdown_and_wait().await.unwrap();

    let mut pipeline =
        create_pipeline(&database.config, &pipeline_id, publication, store, destination.clone());
    pipeline.start().await.unwrap();

    // Fresh feedback proves the new stream has started while the source
    // transaction is still open; the old confirmed position cannot prove that.
    other_database.insert_values(other_table, &["value"], &[&2_i32]).await.unwrap();
    let restart_target = other_database.current_wal_flush_lsn().await.unwrap();
    let restarted_lsn =
        wait_for_apply_worker_to_reach(&database, pipeline_id, restart_target).await;
    assert!(restarted_lsn > confirmed_lsn);

    let insert_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    transaction.commit_transaction().await;

    insert_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let inserts = events
        .iter()
        .filter_map(|event| match event {
            Event::Insert(insert) if insert.replicated_table_schema.id() == table_id => {
                Some(insert)
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(inserts.len(), 1);
    assert_eq!(inserts[0].table_row.values(), &[Cell::I64(1), Cell::I32(42)]);
    assert!(inserts[0].commit_lsn >= restarted_lsn);
}

/// Whether the first replicated row precedes the first schema change.
#[derive(Clone, Copy)]
enum SchemaReplayOrder {
    DmlBeforeDdl,
    DdlBeforeDml,
}

/// Whether the replay sequence is committed atomically or incrementally.
#[derive(Clone, Copy)]
enum SchemaReplayTransactionScope {
    OneTransaction,
    SeparateTransactions,
}

/// Exercises one cell of the schema-replay order and transaction matrix.
async fn run_schema_replay_scenario(
    order: SchemaReplayOrder,
    transaction_scope: SchemaReplayTransactionScope,
) {
    let _scenario = FailScenario::setup();
    fail::cfg(FEEDBACK_SKIP_STATUS_UPDATE_FP, "return").unwrap();
    fail::cfg(APPLY_LOOP_SKIP_CHECKPOINT_FP, "return(apply)").unwrap();

    init_test_tracing();

    let (
        mut database,
        table_name,
        table_id,
        store,
        destination,
        pipeline,
        pipeline_id,
        publication,
    ) = create_database_and_sync_done_pipeline_with_table(
        "schema_add_column",
        &[("name", "text not null"), ("age", "integer not null")],
    )
    .await;

    destination.clear_events().await;

    let event_count = match order {
        SchemaReplayOrder::DmlBeforeDdl => 3,
        SchemaReplayOrder::DdlBeforeDml => 2,
    };
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, event_count),
            EventCondition::TableCount(EventType::Insert, table_id, event_count),
        ])
        .await;

    match transaction_scope {
        SchemaReplayTransactionScope::OneTransaction => {
            let transaction = database.begin_transaction().await;

            if matches!(order, SchemaReplayOrder::DmlBeforeDdl) {
                transaction
                    .insert_values(table_name.clone(), &["name", "age"], &[&"first", &25])
                    .await
                    .unwrap();
            }
            transaction
                .alter_table(
                    table_name.clone(),
                    &[TableModification::AddColumn {
                        name: "status",
                        data_type: "text not null default 'pending'",
                    }],
                )
                .await
                .unwrap();
            transaction
                .insert_values(
                    table_name.clone(),
                    &["name", "age", "status"],
                    &[&"second", &28, &"active"],
                )
                .await
                .unwrap();
            transaction
                .alter_table(table_name.clone(), &[TableModification::DropColumn { name: "age" }])
                .await
                .unwrap();
            transaction
                .insert_values(table_name.clone(), &["name", "status"], &[&"third", &"pending"])
                .await
                .unwrap();
            transaction.commit_transaction().await;
        }
        SchemaReplayTransactionScope::SeparateTransactions => {
            if matches!(order, SchemaReplayOrder::DmlBeforeDdl) {
                database
                    .insert_values(table_name.clone(), &["name", "age"], &[&"first", &25])
                    .await
                    .unwrap();
            }
            database
                .alter_table(
                    table_name.clone(),
                    &[TableModification::AddColumn {
                        name: "status",
                        data_type: "text not null default 'pending'",
                    }],
                )
                .await
                .unwrap();
            database
                .insert_values(
                    table_name.clone(),
                    &["name", "age", "status"],
                    &[&"second", &28, &"active"],
                )
                .await
                .unwrap();
            database
                .alter_table(table_name.clone(), &[TableModification::DropColumn { name: "age" }])
                .await
                .unwrap();
            database
                .insert_values(table_name.clone(), &["name", "status"], &[&"third", &"pending"])
                .await
                .unwrap();
        }
    }

    events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let initial_columns = [("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4)];
    let added_columns =
        [("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4), ("status", Type::TEXT)];
    let final_columns = [("id", Type::INT8), ("name", Type::TEXT), ("status", Type::TEXT)];
    let mut expected_events = Vec::new();
    if matches!(order, SchemaReplayOrder::DmlBeforeDdl) {
        expected_events.extend([
            ExpectedReplicatedEvent::Relation(initial_columns.as_slice()),
            ExpectedReplicatedEvent::Insert(initial_columns.as_slice()),
        ]);
    }
    expected_events.extend([
        ExpectedReplicatedEvent::Relation(added_columns.as_slice()),
        ExpectedReplicatedEvent::Insert(added_columns.as_slice()),
        ExpectedReplicatedEvent::Relation(final_columns.as_slice()),
        ExpectedReplicatedEvent::Insert(final_columns.as_slice()),
    ]);
    assert_table_event_sequence(&events, table_id, &expected_events);

    let table_schemas = store.get_table_schemas().await;
    let table_schemas_snapshots = table_schemas.get(&table_id).unwrap();
    assert_table_schema_snapshots(
        table_schemas_snapshots,
        &[initial_columns.as_slice(), added_columns.as_slice(), final_columns.as_slice()],
    );
    let expected_event_snapshot_ids = match order {
        SchemaReplayOrder::DmlBeforeDdl => table_schemas_snapshots.as_slice(),
        SchemaReplayOrder::DdlBeforeDml => &table_schemas_snapshots[1..],
    }
    .iter()
    .map(|(snapshot_id, _)| *snapshot_id)
    .collect::<Vec<_>>();
    assert_relation_insert_schema_pairs(&events, table_id, &expected_event_snapshot_ids);

    let initial_events = collect_table_events(&events, table_id);
    let initial_table_schema_snapshots = table_schemas_snapshots.clone();

    if matches!(transaction_scope, SchemaReplayTransactionScope::OneTransaction) {
        // Adjacent commits can leave the previous transaction's end LSN equal
        // to this transaction's commit LSN. Recreate that durable restart
        // boundary with all of this transaction's schemas already stored.
        let restart_lsn = table_schemas_snapshots[1].0.commit_lsn();
        assert_eq!(restart_lsn, table_schemas_snapshots[2].0.commit_lsn());

        let apply_slot_name: String =
            EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
        let (confirmed_flush_lsn, _) =
            replication_slot_state(database.client.as_ref().unwrap(), &apply_slot_name).await;
        assert!(confirmed_flush_lsn < restart_lsn);

        store.upsert_replication_checkpoint(WorkerType::Apply, restart_lsn).await.unwrap();
    }

    fail::remove(FEEDBACK_SKIP_STATUS_UPDATE_FP);
    destination.clear_events().await;

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id,
        publication,
        store.clone(),
        destination.clone(),
    );

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, event_count),
            EventCondition::TableCount(EventType::Insert, table_id, event_count),
        ])
        .await;

    pipeline.start().await.unwrap();

    events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let restarted_events = destination.get_events().await;
    assert_events_equal(&collect_table_events(&restarted_events, table_id), &initial_events);
    assert_relation_insert_schema_pairs(&restarted_events, table_id, &expected_event_snapshot_ids);

    let restarted_table_schemas = store.get_table_schemas().await;
    assert_restarted_schema_snapshot_pairs(
        restarted_table_schemas.get(&table_id).unwrap(),
        &initial_table_schema_snapshots,
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_replay_preserves_dml_before_ddl_in_one_transaction() {
    run_schema_replay_scenario(
        SchemaReplayOrder::DmlBeforeDdl,
        SchemaReplayTransactionScope::OneTransaction,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_replay_preserves_dml_before_ddl_across_transactions() {
    run_schema_replay_scenario(
        SchemaReplayOrder::DmlBeforeDdl,
        SchemaReplayTransactionScope::SeparateTransactions,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_replay_preserves_ddl_before_dml_in_one_transaction() {
    run_schema_replay_scenario(
        SchemaReplayOrder::DdlBeforeDml,
        SchemaReplayTransactionScope::OneTransaction,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_replay_preserves_ddl_before_dml_across_transactions() {
    run_schema_replay_scenario(
        SchemaReplayOrder::DdlBeforeDml,
        SchemaReplayTransactionScope::SeparateTransactions,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_snapshots_are_pruned_after_durable_relation_batch() {
    let _scenario = FailScenario::setup();

    init_test_tracing();

    let (database, table_name, table_id, store, destination, pipeline, _pipeline_id, _publication) =
        create_database_and_sync_done_pipeline_with_table(
            "schema_cleanup",
            &[("name", "text not null"), ("age", "integer not null")],
        )
        .await;

    let ready_notify = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;
    let prune_notify = store.notify_on_table_schema_prune().await;
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 2),
            EventCondition::TableCount(EventType::Insert, table_id, 2),
        ])
        .await;

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn {
                name: "email",
                data_type: "text not null default 'unknown@example.com'",
            }],
        )
        .await
        .unwrap();

    database
        .insert_values(
            table_name.clone(),
            &["name", "age", "email"],
            &[&"Alice", &25, &"alice@example.com"],
        )
        .await
        .unwrap();

    database
        .alter_table(table_name.clone(), &[TableModification::DropColumn { name: "age" }])
        .await
        .unwrap();

    database
        .insert_values(table_name.clone(), &["name", "email"], &[&"Bob", &"bob@example.com"])
        .await
        .unwrap();

    ready_notify.notified().await;
    events_notify.notified().await;
    prune_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_schemas = store.get_table_schemas().await;
    let after_snapshots = table_schemas.get(&table_id).unwrap();
    assert_eq!(after_snapshots.len(), 1);
    assert_table_schema_column_names_types(
        &after_snapshots[0].1,
        &[("id", Type::INT8), ("name", Type::TEXT), ("email", Type::TEXT)],
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn first_relation_after_restart_retries_schema_cleanup() {
    let _scenario = FailScenario::setup();
    fail::cfg(APPLY_LOOP_SKIP_CHECKPOINT_FP, "return(apply)").unwrap();

    init_test_tracing();

    let (database, table_name, table_id, store, destination, pipeline, pipeline_id, publication) =
        create_database_and_sync_done_pipeline_with_table(
            "schema_cleanup_restart",
            &[("name", "text not null"), ("age", "integer not null")],
        )
        .await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 2),
            EventCondition::TableCount(EventType::Insert, table_id, 2),
        ])
        .await;

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn {
                name: "email",
                data_type: "text not null default 'unknown@example.com'",
            }],
        )
        .await
        .unwrap();
    database
        .insert_values(
            table_name.clone(),
            &["name", "age", "email"],
            &[&"Alice", &25, &"alice@example.com"],
        )
        .await
        .unwrap();

    database
        .alter_table(table_name.clone(), &[TableModification::DropColumn { name: "age" }])
        .await
        .unwrap();
    database
        .insert_values(table_name.clone(), &["name", "email"], &[&"Bob", &"bob@example.com"])
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    // Without a persisted checkpoint, cleanup cannot determine a crash-safe
    // retention boundary. All schema versions therefore remain available.
    let table_schemas = store.get_table_schemas().await;
    assert_table_schema_snapshots(
        table_schemas.get(&table_id).unwrap(),
        &[
            &[("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4)],
            &[("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4), ("email", Type::TEXT)],
            &[("id", Type::INT8), ("name", Type::TEXT), ("email", Type::TEXT)],
        ],
    );

    fail::remove(APPLY_LOOP_SKIP_CHECKPOINT_FP);

    let mut pipeline =
        create_pipeline(&database.config, pipeline_id, publication, store.clone(), destination);
    let mut prune_notify = store.notify_on_table_schema_prune().await;

    pipeline.start().await.unwrap();

    // The first post-restart DML emits a relation even without another DDL.
    // That relation reconstructs the in-memory cleanup candidate lost at
    // shutdown.
    database
        .insert_values(table_name, &["name", "email"], &[&"Charlie", &"charlie@example.com"])
        .await
        .unwrap();

    loop {
        prune_notify.notified().await;

        // Register the next notification before checking so a cleanup between
        // the check and the next wait cannot be missed.
        let next_prune_notify = store.notify_on_table_schema_prune().await;
        let table_schemas = store.get_table_schemas().await;
        if table_schemas.get(&table_id).unwrap().len() == 1 {
            break;
        }

        prune_notify = next_prune_notify;
    }

    pipeline.shutdown_and_wait().await.unwrap();

    let table_schemas = store.get_table_schemas().await;
    let after_snapshots = table_schemas.get(&table_id).unwrap();
    assert_eq!(after_snapshots.len(), 1);
    assert_table_schema_column_names_types(
        &after_snapshots[0].1,
        &[("id", Type::INT8), ("name", Type::TEXT), ("email", Type::TEXT)],
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_schema_snapshots_replay_before_each_table_first_relation() {
    let _scenario = FailScenario::setup();
    fail::cfg(FEEDBACK_SKIP_STATUS_UPDATE_FP, "return").unwrap();

    init_test_tracing();
    let database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for column filters");
        return;
    }

    let first_table = test_table_name("publication_replay_first");
    let first_table_id = database
        .create_table(
            first_table.clone(),
            true,
            &[("a", "integer not null"), ("b", "integer not null"), ("c", "integer not null")],
        )
        .await
        .unwrap();
    let second_table = test_table_name("publication_replay_second");
    let second_table_id = database
        .create_table(
            second_table.clone(),
            true,
            &[("x", "integer not null"), ("y", "integer not null"), ("z", "integer not null")],
        )
        .await
        .unwrap();

    let publication_name = format!("PublicationReplay{}", random::<u32>());
    let quoted_publication_name = quote_identifier(&publication_name);
    database
        .run_sql(&format!(
            "create publication {quoted_publication_name} for table {} (id, a, b, c), {} (id, x, \
             y, z)",
            first_table.as_quoted_identifier(),
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    let other_publication_name = format!("other_pub_{}", random::<u32>());
    database
        .run_sql(&format!(
            "create publication {other_publication_name} for table {} (id, a, b, c), {} (id, x, \
             y, z)",
            first_table.as_quoted_identifier(),
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        store.clone(),
        destination.clone(),
    );

    let first_sync_complete_notify = store.notify_on_table_sync_complete(first_table_id).await;
    let second_sync_complete_notify = store.notify_on_table_sync_complete(second_table_id).await;

    pipeline.start().await.unwrap();

    first_sync_complete_notify.notified().await;
    second_sync_complete_notify.notified().await;
    fail::cfg(APPLY_LOOP_SKIP_CHECKPOINT_FP, "return").unwrap();

    let first_schema_stored_notify = store.notify_on_table_schema_count(first_table_id, 3).await;
    let second_schema_stored_notify = store.notify_on_table_schema_count(second_table_id, 2).await;
    let ddl_commits_notify =
        destination.wait_for_events(vec![EventCondition::AnyCount(EventType::Commit, 3)]).await;

    // A logical message for another publication is visible in this slot but
    // must not create a schema snapshot or invalidate either table's cache.
    database
        .run_sql(&format!(
            "alter publication {other_publication_name} set table {} (id, b, c), {} (id, x, z)",
            first_table.as_quoted_identifier(),
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // A physical schema change also advances the schema snapshot without
    // synthesizing a Relation because no DML has occurred.
    database
        .run_sql(&format!(
            "alter table {} add column d integer not null default 0",
            first_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // Both affected tables are carried by one source transaction as separate
    // self-describing schema messages. No DML has occurred for either table.
    database
        .run_sql(&format!(
            "alter publication {quoted_publication_name} set table {} (id, a, c, d), {} (id, y, z)",
            first_table.as_quoted_identifier(),
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    first_schema_stored_notify.notified().await;
    second_schema_stored_notify.notified().await;
    ddl_commits_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let first_run_events = destination.get_events().await;
    assert!(
        collect_table_events(&first_run_events, first_table_id).is_empty()
            && collect_table_events(&first_run_events, second_table_id).is_empty()
    );

    let first_run_schemas = store.get_table_schemas().await;
    let first_snapshots = first_run_schemas.get(&first_table_id).unwrap();
    let second_snapshots = first_run_schemas.get(&second_table_id).unwrap();
    assert_table_schema_snapshots(
        first_snapshots,
        &[
            &[("id", Type::INT8), ("a", Type::INT4), ("b", Type::INT4), ("c", Type::INT4)],
            &[
                ("id", Type::INT8),
                ("a", Type::INT4),
                ("b", Type::INT4),
                ("c", Type::INT4),
                ("d", Type::INT4),
            ],
            &[
                ("id", Type::INT8),
                ("a", Type::INT4),
                ("b", Type::INT4),
                ("c", Type::INT4),
                ("d", Type::INT4),
            ],
        ],
    );
    assert_table_schema_snapshots(
        second_snapshots,
        &[
            &[("id", Type::INT8), ("x", Type::INT4), ("y", Type::INT4), ("z", Type::INT4)],
            &[("id", Type::INT8), ("x", Type::INT4), ("y", Type::INT4), ("z", Type::INT4)],
        ],
    );
    // Isolate the replay phase without clearing stored schemas. Replayed
    // snapshots are de-duplicated by table and snapshot ID.
    fail::remove(FEEDBACK_SKIP_STATUS_UPDATE_FP);
    destination.clear_events().await;

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        store.clone(),
        destination.clone(),
    );

    let row_events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, first_table_id, 1),
            EventCondition::TableCount(EventType::Insert, first_table_id, 1),
            EventCondition::TableCount(EventType::Relation, second_table_id, 1),
            EventCondition::TableCount(EventType::Insert, second_table_id, 1),
        ])
        .await;

    pipeline.start().await.unwrap();

    database
        .run_sql(&format!(
            "insert into {} (a, b, c, d) values (1, 2, 3, 4)",
            first_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (x, y, z) values (4, 5, 6)",
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    row_events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let replayed_schemas = store.get_table_schemas().await;
    assert_eq!(replayed_schemas, first_run_schemas);

    let events = destination.get_events().await;
    assert_filtered_table_events(
        &events,
        first_table_id,
        &[("id", Type::INT8), ("a", Type::INT4), ("c", Type::INT4), ("d", Type::INT4)],
        &[1, 1, 0, 1, 1],
        first_snapshots[2].0,
        &[Cell::I64(1), Cell::I32(1), Cell::I32(3), Cell::I32(4)],
    );
    assert_filtered_table_events(
        &events,
        second_table_id,
        &[("id", Type::INT8), ("y", Type::INT4), ("z", Type::INT4)],
        &[1, 0, 1, 1],
        second_snapshots[1].0,
        &[Cell::I64(1), Cell::I32(5), Cell::I32(6)],
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn table_and_publication_schema_changes_replay_after_restart() {
    let _scenario = FailScenario::setup();
    fail::cfg(FEEDBACK_SKIP_STATUS_UPDATE_FP, "return").unwrap();

    init_test_tracing();
    let database = spawn_source_database().await;

    // Column filters in publication are only available from Postgres 15+.
    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for column filters");
        return;
    }

    // Create a table with 3 columns (plus auto-generated id).
    let table_name = test_table_name("col_removal");
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[("name", "text not null"), ("age", "integer not null"), ("email", "text not null")],
        )
        .await
        .unwrap();

    // Start without a column list so a physical ADD COLUMN is immediately
    // visible to the publication.
    let publication_name = format!("pub_{}", random::<u32>());
    database
        .create_publication(&publication_name, std::slice::from_ref(&table_name))
        .await
        .unwrap();

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        store.clone(),
        destination.clone(),
    );

    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;
    fail::cfg(APPLY_LOOP_SKIP_CHECKPOINT_FP, "return").unwrap();

    // We expect one relation and insert for the initial state, the physical
    // table change, and the publication-filter change.
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 3),
            EventCondition::TableCount(EventType::Insert, table_id, 3),
        ])
        .await;

    // State 1: Insert with all 4 columns (id, name, age, email).
    database
        .run_sql(&format!(
            "insert into {} (name, age, email) values ('Alice', 25, 'alice@example.com')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // State 2: Add a physical column, then insert with the expanded schema.
    database
        .run_sql(&format!(
            "alter table {} add column status text not null default 'pending'",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    database
        .run_sql(&format!(
            "insert into {} (name, age, email, status) values ('Bob', 30, 'bob@example.com', \
             'active')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // State 3: Keep the physical schema but remove age from the publication.
    database
        .run_sql(&format!(
            "alter publication {publication_name} set table {} (id, name, email, status)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    database
        .run_sql(&format!(
            "insert into {} (name, age, email, status) values ('Charlie', 35, \
             'charlie@example.com', 'inactive')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    events_notify.notified().await;

    // Helper to verify events after each run.
    let verify_events = |events: &[Event], table_id: TableId| {
        let grouped = group_events_by_type_and_table_id(events);

        // Verify we have 3 relation events.
        let relation_events: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                Event::Relation(relation) if relation.replicated_table_schema.id() == table_id => {
                    Some(relation.clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(relation_events.len(), 3);

        assert!(
            relation_events[0].replicated_table_schema.inner().snapshot_id
                < relation_events[1].replicated_table_schema.inner().snapshot_id
        );
        assert!(
            relation_events[1].replicated_table_schema.inner().snapshot_id
                < relation_events[2].replicated_table_schema.inner().snapshot_id
        );

        // Verify relation column names for each state.
        let relation_1_cols: Vec<&str> = relation_events[0]
            .replicated_table_schema
            .column_schemas()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(relation_1_cols, vec!["id", "name", "age", "email"]);

        let relation_2_cols: Vec<&str> = relation_events[1]
            .replicated_table_schema
            .column_schemas()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(relation_2_cols, vec!["id", "name", "age", "email", "status"]);

        let relation_3_cols: Vec<&str> = relation_events[2]
            .replicated_table_schema
            .column_schemas()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(relation_3_cols, vec!["id", "name", "email", "status"]);

        // Verify replication masks.
        assert_eq!(
            relation_events[0].replicated_table_schema.replication_mask().as_slice(),
            &[1, 1, 1, 1]
        );
        assert_eq!(
            relation_events[1].replicated_table_schema.replication_mask().as_slice(),
            &[1, 1, 1, 1, 1]
        );
        assert_eq!(
            relation_events[2].replicated_table_schema.replication_mask().as_slice(),
            &[1, 1, 0, 1, 1]
        );

        // The final publication mask removes `age`, but the stored physical
        // schema still contains it.
        assert_eq!(relation_events[2].replicated_table_schema.inner().column_schemas.len(), 5);

        let insert_events = grouped.get(&(EventType::Insert, table_id)).unwrap();

        // Verify exact payloads so a publication-column shift cannot pass by
        // preserving only the number of decoded values.
        let insert_values: Vec<Vec<Cell>> = insert_events
            .iter()
            .filter_map(|event| {
                if let Event::Insert(InsertEvent { table_row, .. }) = event {
                    Some(table_row.values().to_vec())
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(
            insert_values,
            vec![
                vec![
                    Cell::I64(1),
                    Cell::String("Alice".to_owned()),
                    Cell::I32(25),
                    Cell::String("alice@example.com".to_owned()),
                ],
                vec![
                    Cell::I64(2),
                    Cell::String("Bob".to_owned()),
                    Cell::I32(30),
                    Cell::String("bob@example.com".to_owned()),
                    Cell::String("active".to_owned()),
                ],
                vec![
                    Cell::I64(3),
                    Cell::String("Charlie".to_owned()),
                    Cell::String("charlie@example.com".to_owned()),
                    Cell::String("inactive".to_owned()),
                ],
            ]
        );
    };

    // Shutdown the pipeline.
    pipeline.shutdown_and_wait().await.unwrap();

    // Verify events from first run.
    let events = destination.get_events().await;
    verify_events(&events, table_id);

    // Verify schema snapshots are stored correctly.
    let table_schemas = store.get_table_schemas().await;
    let table_schemas_snapshots = table_schemas.get(&table_id).unwrap();
    assert_table_schema_snapshots(
        table_schemas_snapshots,
        &[
            &[("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4), ("email", Type::TEXT)],
            &[
                ("id", Type::INT8),
                ("name", Type::TEXT),
                ("age", Type::INT4),
                ("email", Type::TEXT),
                ("status", Type::TEXT),
            ],
            &[
                ("id", Type::INT8),
                ("name", Type::TEXT),
                ("age", Type::INT4),
                ("email", Type::TEXT),
                ("status", Type::TEXT),
            ],
        ],
    );
    let expected_snapshot_ids =
        table_schemas_snapshots.iter().map(|(snapshot_id, _)| *snapshot_id).collect::<Vec<_>>();
    assert_relation_insert_schema_pairs(&events, table_id, &expected_snapshot_ids);

    let initial_events = collect_table_events(&events, table_id);
    let initial_table_schema_snapshots = table_schemas_snapshots.clone();

    // Discard the first run's events before collecting the replay.
    destination.clear_events().await;

    // Remove the failpoint now that run 1 has shut down. Run 1 never acked
    // progress, so the slot still holds all of run 1's WAL for replay; we no
    // longer need to suppress acks in run 2. Doing so risks wal_sender_timeout
    // firing under slow CI and producing duplicates that invalidate the
    // assertions below.
    fail::remove(FEEDBACK_SKIP_STATUS_UPDATE_FP);

    // Restart the pipeline. PostgreSQL resends the first run because its slot
    // received no progress feedback.
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        store.clone(),
        destination.clone(),
    );

    // Wait for 3 relation events and 3 insert events again after restart.
    let restart_events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 3),
            EventCondition::TableCount(EventType::Insert, table_id, 3),
        ])
        .await;

    pipeline.start().await.unwrap();

    restart_events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    // Verify the same events are received after restart.
    let events_after_restart = destination.get_events().await;
    assert_events_equal(&collect_table_events(&events_after_restart, table_id), &initial_events);
    let restarted_table_schemas = store.get_table_schemas().await;
    assert_restarted_schema_snapshot_pairs(
        restarted_table_schemas.get(&table_id).unwrap(),
        &initial_table_schema_snapshots,
    );
    assert_relation_insert_schema_pairs(&events_after_restart, table_id, &expected_snapshot_ids);
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_connections_are_tagged_with_per_worker_application_names() {
    let _scenario = FailScenario::setup();
    let finished_copy_pause = pause_failpoint(TABLE_SYNC_AFTER_FINISHED_COPY_FP);

    init_test_tracing();

    // --- GIVEN: a pipeline whose table sync worker is paused after copy, so
    // both worker connections are alive ---
    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;

    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=1).await;

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let finished_copy_notify =
        store.notify_on_table_state_type(table_id, TableStateType::FinishedCopy).await;

    pipeline.start().await.unwrap();

    finished_copy_notify.notified().await;

    // --- THEN: pg_stat_activity shows both connections under their per-worker
    // application names ---
    //
    // Names are computed with the same helpers used by the workers because the
    // random test pipeline ids can be long enough to clamp the base name.
    let apply_name =
        apply_worker_application_name("supabase_etl_replicator_replication", &pipeline_id);
    let table_sync_name = table_sync_worker_application_name(
        "supabase_etl_replicator_replication",
        &pipeline_id,
        table_id,
    );

    let client = database.client.as_ref().unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let rows = client
                .query(
                    "select application_name from pg_stat_activity where datname = \
                     current_database() and application_name in ($1, $2)",
                    &[&apply_name, &table_sync_name],
                )
                .await
                .unwrap();
            let names: Vec<String> = rows.iter().map(|row| row.get(0)).collect();

            if names.contains(&apply_name) && names.contains(&table_sync_name) {
                break;
            }

            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("timed out waiting for per-worker application names in pg_stat_activity");

    let sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    drop(finished_copy_pause);

    sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();
}

/// Asserts the apply checkpoint covers `lsn` without passing any commit the
/// destination received.
///
/// The checkpoint may be later than `lsn` when the destination acknowledged an
/// unrelated transaction; see [`DeferredEventsDestination`].
async fn assert_checkpoint_reached(
    store: &NotifyingStore,
    received_end_lsn: &Mutex<Option<PgLsn>>,
    lsn: PgLsn,
) {
    let checkpoint = store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
    let received = *received_end_lsn.lock().unwrap();
    assert!(checkpoint >= Some(lsn), "checkpoint {checkpoint:?} is before {lsn}");
    assert!(checkpoint <= received, "checkpoint {checkpoint:?} is past received {received:?}");
}

/// Running apply-worker pipeline with externally controlled destination
/// results.
struct IdleDurabilityTest {
    /// Isolated source database.
    database: PgDatabase<Client>,
    /// Published table receiving the test transactions.
    table_name: TableName,
    /// Pipeline whose initial copy was skipped to isolate apply-worker
    /// behavior.
    pipeline: Pipeline<NotifyingStore, DeferredEventsDestination>,
    /// Store exposing the persisted apply checkpoint.
    store: NotifyingStore,
    /// Main replication slot name.
    slot_name: String,
    /// Ordered destination calls awaiting test-controlled results.
    writes_rx: mpsc::UnboundedReceiver<DeferredEventsWrite>,
    /// Highest commit end LSN the destination received.
    received_end_lsn: Arc<Mutex<Option<PgLsn>>>,
}

impl IdleDurabilityTest {
    /// Starts an empty streaming table with controlled destination results.
    async fn start() -> Self {
        Self::start_with_settle_interval(None).await
    }

    /// Starts like [`Self::start`], with an optional idle durability window.
    async fn start_with_settle_interval(settle_durable_interval_ms: Option<u64>) -> Self {
        Self::start_with_batch(settle_durable_interval_ms, None).await
    }

    /// Starts the fixture with an optional batch size for split transactions.
    async fn start_with_batch(
        settle_durable_interval_ms: Option<u64>,
        batch: Option<BatchConfig>,
    ) -> Self {
        init_test_tracing();
        let database = spawn_source_database().await;
        let table_name = test_table_name("idle_durability");
        let table_id = database
            .create_table(table_name.clone(), true, &[("value", "int4 not null")])
            .await
            .unwrap();
        let publication_name = "idle_durability_publication";
        database
            .create_publication(publication_name, std::slice::from_ref(&table_name))
            .await
            .unwrap();
        let store = NotifyingStore::new();
        let (destination, writes_rx) = DeferredEventsDestination::new(table_id);
        let received_end_lsn = destination.received_end_lsn();
        let pipeline_id = random_pipeline_id();
        let slot_name = EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
        let mut builder = PipelineBuilder::new(
            database.config.clone(),
            pipeline_id.as_str(),
            publication_name.to_owned(),
            store.clone(),
            destination,
        )
        .with_table_sync_copy_config(TableSyncCopyConfig::SkipAllTables)
        .with_settle_durable_interval_ms(settle_durable_interval_ms)
        .with_retry_config(PipelineConfig::MIN_TABLE_ERROR_RETRY_DELAY_MS, 1);
        if let Some(batch) = batch {
            builder = builder.with_batch_config(batch);
        }
        let mut pipeline = builder.build();
        let synced = store.notify_on_table_sync_complete(table_id).await;

        pipeline.start().await.unwrap();

        synced.notified().await;

        // Analyze now so autovacuum has nothing to analyze during the test. On
        // PostgreSQL 14 its catalog-only transaction would reach the
        // destination, settle the test's accepted write, and suppress the
        // barrier the test waits for. These empty transactions precede every
        // test insert, so no accepted write is pending yet.
        database.run_sql("analyze").await.unwrap();

        Self { database, table_name, pipeline, store, slot_name, writes_rx, received_end_lsn }
    }

    /// Inserts one row without producing any schema changes.
    async fn insert(&self, value: i32) {
        self.database.insert_values(self.table_name.clone(), &["value"], &[&value]).await.unwrap();
    }

    /// Receives the next event batch, failing if an unexpected barrier
    /// overtakes it.
    async fn next_batch(&mut self) -> (PgLsn, WriteEventsResult) {
        let write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, self.writes_rx.recv())
            .await
            .expect("timed out waiting for an event batch")
            .unwrap();
        let DeferredEventsWrite::Batch { commit_end_lsn, result, .. } = write else {
            panic!("expected an event batch");
        };

        (commit_end_lsn, result)
    }

    /// Receives an empty barrier driven by an incoming primary keepalive,
    /// including a reply requested by ETL's periodic feedback.
    async fn next_barrier(&mut self) -> WriteEventsResult {
        let write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, self.writes_rx.recv())
            .await
            .expect("timed out waiting for an idle durability barrier")
            .unwrap();
        let DeferredEventsWrite::DurabilityBarrier { result } = write else {
            panic!("expected an idle durability barrier");
        };

        result
    }

    /// Waits until source feedback proves a successor was decoded while its
    /// predecessor's destination result is still held.
    async fn wait_for_received(&self, target: PgLsn) {
        tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, async {
            loop {
                let row = self
                    .database
                    .client
                    .as_ref()
                    .unwrap()
                    .query_one(
                        "select r.write_lsn from pg_stat_replication r join pg_replication_slots \
                         s on s.active_pid = r.pid where s.slot_name = $1",
                        &[&self.slot_name],
                    )
                    .await
                    .unwrap();
                if row.get::<_, Option<PgLsn>>(0).is_some_and(|lsn| lsn > target) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    /// Reads the source slot's acknowledged durable position.
    async fn confirmed_lsn(&self) -> PgLsn {
        replication_slot_state(self.database.client.as_ref().unwrap(), &self.slot_name).await.0
    }

    /// Waits for feedback covering durable destination work.
    async fn wait_for_flush(&self, lsn: PgLsn) {
        wait_for_replication_slot_flush_lsn(
            self.database.client.as_ref().unwrap(),
            &self.slot_name,
            lsn,
        )
        .await;
    }
}

/// Directly durable writes publish feedback while intake is suspended without
/// acknowledging a buffered successor whose destination result is unresolved.
#[tokio::test(flavor = "multi_thread")]
async fn durable_flush_updates_feedback_with_intake_suspended() {
    let _scenario = FailScenario::setup();
    let mut test = IdleDurabilityTest::start().await;

    test.insert(1).await;
    let (first_lsn, first_result) = test.next_batch().await;
    let received = test.database.current_wal_flush_lsn().await.unwrap();

    test.insert(2).await;
    test.wait_for_received(received).await;
    assert!(test.writes_rx.try_recv().is_err());
    assert!(test.confirmed_lsn().await < first_lsn);

    // The successor is buffered before intake stops. Completing the first
    // write must publish its own commit without another source keepalive.
    fail::cfg(APPLY_LOOP_PAUSE_INTAKE_FP, "return").unwrap();
    first_result.send(Ok(DestinationWriteStatus::Durable));

    let (second_lsn, second_result) = test.next_batch().await;
    assert!(second_lsn > first_lsn);
    let checkpoint = test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
    assert!(checkpoint >= Some(first_lsn));
    assert!(checkpoint < Some(second_lsn));

    tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.wait_for_flush(first_lsn))
        .await
        .unwrap();
    assert!(test.confirmed_lsn().await < second_lsn);

    second_result.send(Ok(DestinationWriteStatus::Durable));

    test.wait_for_flush(second_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, second_lsn).await;
    assert!(test.writes_rx.try_recv().is_err());
}

/// Only successful replay may checkpoint a batch dispatched by a failed
/// attempt, even when the original write completed durably.
#[tokio::test(flavor = "multi_thread")]
async fn apply_retry_replays_dispatched_write_without_checkpointing() {
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let _scenario = FailScenario::setup();
    let mut test = IdleDurabilityTest::start().await;

    // Failure is injected after dispatch and before completion handling, so
    // releasing the result cannot let the failed attempt checkpoint it.
    fail::cfg(APPLY_LOOP_FAIL_AFTER_BATCH_DISPATCH_FP, "1*return(apply)").unwrap();

    test.insert(1).await;

    let (commit_lsn, result) = test.next_batch().await;
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(commit_lsn)
    );
    assert!(test.confirmed_lsn().await < commit_lsn);

    tokio::time::timeout(Duration::from_secs(10), async {
        while durability_age(&metrics.render(), test.pipeline.id()) < 1.0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let pending_age = durability_age(&metrics.render(), test.pipeline.id());

    result.send(Ok(DestinationWriteStatus::Durable));

    let (replay_lsn, replay_result) = test.next_batch().await;
    assert_eq!(replay_lsn, commit_lsn);
    assert!(durability_age(&metrics.render(), test.pipeline.id()) >= pending_age);
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(commit_lsn)
    );

    replay_result.send(Ok(DestinationWriteStatus::Durable));

    test.wait_for_flush(commit_lsn).await;
    assert_eq!(durability_age(&metrics.render(), test.pipeline.id()), 0.0);
    test.pipeline.shutdown_and_wait().await.unwrap();

    assert_checkpoint_reached(&test.store, &test.received_end_lsn, commit_lsn).await;
}

/// A failed catchup attempt recopies from a fresh snapshot even when its
/// dispatched write completed durably.
#[tokio::test(flavor = "multi_thread")]
async fn catchup_retry_recopies_after_dispatched_write() {
    let _scenario = FailScenario::setup();
    let finished_copy_pause = pause_failpoint(TABLE_SYNC_AFTER_FINISHED_COPY_FP);
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = schema.users_schema().id;

    // Refresh catalog statistics before the snapshot to reduce PostgreSQL 14
    // background transactions during the held catchup write.
    database.run_sql("analyze").await.unwrap();

    let store = NotifyingStore::new();
    let (destination, mut writes_rx) = DeferredEventsDestination::new(table_id);
    let destination = TestDestinationWrapper::wrap(destination);
    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        schema.publication_name(),
        store.clone(),
        destination.clone(),
    );
    let finished_copy =
        store.notify_on_table_state_type(table_id, TableStateType::FinishedCopy).await;

    pipeline.start().await.unwrap();

    finished_copy.notified().await;

    insert_users_data(&mut database, &schema.users_schema().name, 1..=1).await;

    // Move the catchup target beyond the held transaction so its write uses
    // MayDefer, independently of the terminal durability barrier.
    let other_database = spawn_source_database().await;
    let other_table = test_table_name("retry_catchup_wal");
    other_database.create_table(other_table.clone(), true, &[("value", "int4")]).await.unwrap();
    other_database.insert_values(other_table, &["value"], &[&1_i32]).await.unwrap();
    let target_lsn = database.current_wal_flush_lsn().await.unwrap();
    wait_for_apply_worker_to_reach(&database, pipeline_id.as_str().into(), target_lsn).await;
    let errored = store.notify_on_table_state_type(table_id, TableStateType::Errored).await;
    let copied_again =
        store.notify_on_table_state_type(table_id, TableStateType::FinishedCopy).await;
    let synced = store.notify_on_table_sync_complete(table_id).await;
    fail::cfg(APPLY_LOOP_FAIL_AFTER_BATCH_DISPATCH_FP, "1*return(table_sync)").unwrap();
    drop(finished_copy_pause);

    let write = writes_rx.recv().await.unwrap();
    let DeferredEventsWrite::Batch { result, .. } = write else {
        panic!("Expected a catchup batch");
    };
    result.send(Ok(DestinationWriteStatus::Durable));

    errored.notified().await;
    copied_again.notified().await;
    synced.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    assert!(writes_rx.try_recv().is_err());
    let table_rows = destination.get_table_rows().await;
    assert_table_rows_equal_ignoring_size(
        table_rows.get(&table_id).unwrap(),
        &[TableRow::new(vec![Cell::I64(1), Cell::String("user_1".to_owned()), Cell::I32(1)])],
    );
}

/// Expired debt forces a busy successor to confirm durability, and its result
/// cannot acknowledge a later buffered transaction.
#[tokio::test(flavor = "multi_thread")]
async fn durability_deadline_flushes_busy_successor_without_acknowledging_later_work() {
    let _scenario = FailScenario::setup();
    // Idle keepalives cannot settle this debt during the test.
    let mut test = IdleDurabilityTest::start_with_settle_interval(Some(600_000)).await;
    test.insert(1).await;
    let (first_lsn, first_result) = test.next_batch().await;
    let received = test.database.current_wal_flush_lsn().await.unwrap();

    test.insert(2).await;
    test.wait_for_received(received).await;
    assert!(test.writes_rx.try_recv().is_err());
    fail::cfg(APPLY_LOOP_EXPIRE_DURABILITY_FP, "1*return(apply)").unwrap();
    first_result.send(Ok(DestinationWriteStatus::Accepted));

    let write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.writes_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let DeferredEventsWrite::Batch { commit_end_lsn: second_lsn, durability, result } = write
    else {
        panic!("expected buffered work in the required-durability write");
    };
    assert_eq!(durability, WriteEventsDurability::RequireDurable);
    assert!(second_lsn > first_lsn);
    assert!(test.confirmed_lsn().await < first_lsn);
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(first_lsn)
    );

    let received = test.database.current_wal_flush_lsn().await.unwrap();
    test.insert(3).await;
    test.wait_for_received(received).await;
    // Cross the normal batch deadline so the nonterminal required write has
    // a queued successor when it completes.
    assert!(tokio::time::timeout(Duration::from_secs(2), test.writes_rx.recv()).await.is_err());
    result.send(Ok(DestinationWriteStatus::Durable));

    let (third_lsn, third_result) = test.next_batch().await;
    test.wait_for_flush(second_lsn).await;
    assert!(test.confirmed_lsn().await < third_lsn);
    assert_eq!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap(),
        Some(second_lsn)
    );

    third_result.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(third_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, third_lsn).await;
    assert!(test.writes_rx.try_recv().is_err());
}

/// Timer-driven confirmation and source feedback progress without polling
/// source messages, as required while intake is backpressured.
#[tokio::test(flavor = "multi_thread")]
async fn durability_deadline_settles_with_intake_suspended() {
    let _scenario = FailScenario::setup();
    let mut test = IdleDurabilityTest::start_with_settle_interval(Some(600_000)).await;
    test.insert(1).await;
    let (commit_lsn, result) = test.next_batch().await;
    fail::cfg(APPLY_LOOP_PAUSE_INTAKE_FP, "return").unwrap();
    fail::cfg(APPLY_LOOP_EXPIRE_DURABILITY_FP, "1*return(apply)").unwrap();
    result.send(Ok(DestinationWriteStatus::Accepted));

    let barrier = test.next_barrier().await;
    assert!(test.confirmed_lsn().await < commit_lsn);
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(commit_lsn)
    );
    barrier.send(Ok(DestinationWriteStatus::Durable));

    test.wait_for_flush(commit_lsn).await;
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, commit_lsn).await;
    // Closing the debt must disarm the timer, including while intake remains
    // suspended and no new source message can change the state.
    assert!(tokio::time::timeout(Duration::from_millis(200), test.writes_rx.recv()).await.is_err());
    test.pipeline.shutdown_and_wait().await.unwrap();
}

/// A failed deadline barrier cannot acknowledge its accepted predecessor;
/// restart must replay that commit before it can advance progress.
#[tokio::test(flavor = "multi_thread")]
async fn durability_deadline_failure_replays_unconfirmed_work() {
    let _scenario = FailScenario::setup();
    let mut test = IdleDurabilityTest::start_with_settle_interval(Some(600_000)).await;
    test.insert(1).await;
    let (commit_lsn, result) = test.next_batch().await;
    fail::cfg(APPLY_LOOP_EXPIRE_DURABILITY_FP, "1*return(apply)").unwrap();
    result.send(Ok(DestinationWriteStatus::Accepted));
    let barrier = test.next_barrier().await;
    barrier.send(Err(etl::etl_error!(
        ErrorKind::WithTimedRetry,
        "Test deadline confirmation failure"
    )));

    let (replayed_lsn, replayed_result) = test.next_batch().await;
    assert_eq!(replayed_lsn, commit_lsn);
    assert!(test.confirmed_lsn().await < commit_lsn);
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(commit_lsn)
    );
    replayed_result.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(commit_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
}

/// A deadline can confirm part of a large transaction but cannot checkpoint
/// that transaction until its commit has been sent and confirmed.
#[tokio::test(flavor = "multi_thread")]
async fn durability_deadline_during_split_transaction_keeps_commit_boundary() {
    let _scenario = FailScenario::setup();
    let mut test = IdleDurabilityTest::start_with_batch(
        Some(600_000),
        Some(BatchConfig {
            max_fill_ms: 100,
            max_bytes: NonZeroU64::new(16_384).unwrap(),
            memory_budget_ratio: 0.2,
        }),
    )
    .await;
    test.insert(1).await;
    let (first_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));

    test.database
        .run_sql(&format!(
            "insert into {} (value) select generate_series(2, 2000)",
            test.table_name
        ))
        .await
        .unwrap();
    let write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.writes_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let DeferredEventsWrite::PartialBatch { durability, result } = write else {
        panic!("expected a split transaction");
    };
    assert_eq!(durability, WriteEventsDurability::MayDefer);
    fail::cfg(APPLY_LOOP_EXPIRE_DURABILITY_FP, "1*return(apply)").unwrap();
    result.send(Ok(DestinationWriteStatus::Accepted));

    let write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.writes_rx.recv())
        .await
        .unwrap()
        .unwrap();
    // The deadline may fire before the next fragment is buffered. Both an
    // empty barrier and a buffered fragment must confirm only earlier commits.
    let result = match write {
        DeferredEventsWrite::PartialBatch { durability, result } => {
            assert_eq!(durability, WriteEventsDurability::RequireDurable);
            result
        }
        DeferredEventsWrite::DurabilityBarrier { result } => result,
        DeferredEventsWrite::Batch { .. } => {
            panic!("expected durability confirmation before the transaction commit");
        }
    };
    assert!(test.confirmed_lsn().await < first_lsn);
    result.send(Ok(DestinationWriteStatus::Durable));

    let mut write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.writes_rx.recv())
        .await
        .unwrap()
        .unwrap();
    test.wait_for_flush(first_lsn).await;
    assert_eq!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap(),
        Some(first_lsn)
    );
    let transaction_lsn = loop {
        match write {
            DeferredEventsWrite::PartialBatch { result, .. } => {
                result.send(Ok(DestinationWriteStatus::Durable));
            }
            DeferredEventsWrite::Batch { commit_end_lsn, result, .. } => {
                assert!(test.confirmed_lsn().await < commit_end_lsn);
                assert_eq!(
                    test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap(),
                    Some(first_lsn)
                );
                result.send(Ok(DestinationWriteStatus::Durable));
                break commit_end_lsn;
            }
            DeferredEventsWrite::DurabilityBarrier { .. } => panic!("unexpected extra barrier"),
        }
        write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.writes_rx.recv())
            .await
            .unwrap()
            .unwrap();
    };
    test.wait_for_flush(transaction_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, transaction_lsn).await;
}

/// Main apply-worker durability remains visible while another table is copying.
#[tokio::test(flavor = "multi_thread")]
async fn durability_age_observes_cdc_while_another_table_is_copying() {
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let database = spawn_source_database().await;
    let streaming_name = test_table_name("durability_streaming");
    let copying_name = test_table_name("durability_copying");
    let streaming_id = database
        .create_table(streaming_name.clone(), true, &[("value", "int4 not null")])
        .await
        .unwrap();
    let copying_id = database
        .create_table(copying_name.clone(), true, &[("value", "int4 not null")])
        .await
        .unwrap();
    database.insert_values(copying_name.clone(), &["value"], &[&1_i32]).await.unwrap();
    let publication = "durability_mixed_publication";
    database
        .create_publication(publication, &[streaming_name.clone(), copying_name])
        .await
        .unwrap();
    let store = NotifyingStore::new();
    let (destination, mut writes) = DeferredEventsDestination::new(streaming_id);
    let (fault, copy_hold) = FaultAction::hold();
    let FaultAction::HoldResponse(copy_gate) = fault else {
        panic!("FaultAction::hold must produce a hold gate");
    };
    *destination.copy_gate.lock().unwrap() = Some((copying_id, copy_gate));
    let pipeline_id = random_pipeline_id();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        publication.to_owned(),
        store.clone(),
        destination,
    )
    .with_table_sync_copy_config(TableSyncCopyConfig::SkipTables {
        table_ids: vec![streaming_id.0],
    })
    .with_max_table_sync_workers(2)
    .build();
    let synced = store.notify_on_table_sync_complete(streaming_id).await;

    pipeline.start().await.unwrap();

    synced.wait_for(Duration::from_secs(30)).notified().await;
    copy_hold.wait_reached().await;
    database.run_sql("analyze").await.unwrap();
    database.insert_values(streaming_name, &["value"], &[&1_i32]).await.unwrap();
    let write =
        tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, writes.recv()).await.unwrap().unwrap();
    let DeferredEventsWrite::Batch { result, .. } = write else {
        panic!("The first target-table write must be a nonempty batch");
    };

    tokio::time::timeout(Duration::from_secs(10), async {
        while durability_age(&metrics.render(), pipeline_id.as_str().into()) < 1.0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(store.get_table_state(copying_id).await.unwrap(), Some(TableState::DataSync)));

    result.send(Ok(DestinationWriteStatus::Durable));
    copy_hold.release_ok();
    pipeline.shutdown_and_wait().await.unwrap();
    assert_eq!(durability_age(&metrics.render(), pipeline_id.as_str().into()), -1.0);
}

/// A single accepted batch settles without another source write.
#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_settles_on_primary_keepalive() {
    let mut test = IdleDurabilityTest::start().await;
    test.insert(1).await;
    let (commit_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));
    let barrier = test.next_barrier().await;
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(commit_lsn)
    );
    assert!(test.confirmed_lsn().await < commit_lsn);

    barrier.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(commit_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, commit_lsn).await;
    assert!(test.writes_rx.try_recv().is_err());
}

/// Later inserts are accepted during the settle window and remain undurable
/// together with the earlier write. Exported age grows from the first dispatch
/// through acceptance and keepalives until durable confirmation.
#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_allows_multiple_writes_during_settle_interval() {
    const SETTLE_AFTER_MS: u64 = 3_000;
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let mut test = IdleDurabilityTest::start_with_settle_interval(Some(SETTLE_AFTER_MS)).await;
    let pipeline_id = test.pipeline.id();

    test.insert(1).await;
    let (first_lsn, first_result) = test.next_batch().await;

    // Hold the first result until sampling observes its age before acceptance.
    tokio::time::timeout(Duration::from_secs(10), async {
        while durability_age(&metrics.render(), pipeline_id.clone()) < 1.0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let pending_age = durability_age(&metrics.render(), pipeline_id.clone());
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(first_lsn)
    );
    let accepted_at = Instant::now();
    first_result.send(Ok(DestinationWriteStatus::Accepted));

    let mut previous_lsn = first_lsn;
    for value in [2, 3] {
        test.insert(value).await;
        let (lsn, result) = test.next_batch().await;
        assert!(lsn > previous_lsn);
        assert!(accepted_at.elapsed() < Duration::from_millis(SETTLE_AFTER_MS));
        assert!(durability_age(&metrics.render(), pipeline_id.clone()) >= pending_age);
        result.send(Ok(DestinationWriteStatus::Accepted));
        previous_lsn = lsn;
    }
    assert!(test.confirmed_lsn().await < first_lsn);

    let barrier = test.next_barrier().await;
    assert!(accepted_at.elapsed() >= Duration::from_millis(SETTLE_AFTER_MS));
    assert!(durability_age(&metrics.render(), pipeline_id.clone()) >= pending_age + 2.0);
    assert!(test.confirmed_lsn().await < first_lsn);
    barrier.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(previous_lsn).await;
    assert_eq!(durability_age(&metrics.render(), pipeline_id.clone()), 0.0);
    test.pipeline.shutdown_and_wait().await.unwrap();
    assert_eq!(durability_age(&metrics.render(), pipeline_id), -1.0);
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, previous_lsn).await;
}

/// Without a settle window, a keepalive can start a barrier immediately; a
/// later insert must wait for that already-dispatched barrier to complete.
#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_serializes_writes_after_immediate_idle_barrier() {
    let mut test = IdleDurabilityTest::start().await;
    test.insert(1).await;
    let (_commit_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));
    let barrier = test.next_barrier().await;

    test.insert(2).await;
    assert!(tokio::time::timeout(Duration::from_secs(2), test.writes_rx.recv()).await.is_err());
    barrier.send(Ok(DestinationWriteStatus::Durable));
    let (commit_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(commit_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_buffers_resumed_traffic_without_acknowledging_it() {
    let mut test = IdleDurabilityTest::start().await;
    test.insert(1).await;
    let (first_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));
    let barrier = test.next_barrier().await;
    let activities = activity::snapshot();
    assert_eq!(activities.len(), 1);
    let observed_at = activities[0].last_observed_at();

    let received_target = test.database.current_wal_flush_lsn().await.unwrap();
    test.insert(2).await;
    // Feedback proves the new transaction was decoded while the barrier was
    // held. Waiting beyond the batch deadline also exercises queued flushing.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let row = test
                .database
                .client
                .as_ref()
                .unwrap()
                .query_one(
                    "select r.write_lsn from pg_stat_replication r join pg_replication_slots s on \
                     s.active_pid = r.pid where s.slot_name = $1",
                    &[&test.slot_name],
                )
                .await
                .unwrap();
            if row.get::<_, Option<PgLsn>>(0).is_some_and(|lsn| lsn > received_target) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), test.writes_rx.recv()).await.is_err());
    assert!(test.confirmed_lsn().await < first_lsn);
    // The loop remains active while it can process source messages, even with
    // a pending destination barrier.
    assert!(activity::snapshot()[0].last_observed_at() > observed_at);

    barrier.send(Ok(DestinationWriteStatus::Durable));
    let (second_lsn, second_result) = test.next_batch().await;
    assert!(second_lsn > first_lsn);
    test.wait_for_flush(first_lsn).await;
    let confirmed_lsn = test.confirmed_lsn().await;
    assert!(confirmed_lsn >= first_lsn && confirmed_lsn < second_lsn);
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, first_lsn).await;
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(second_lsn)
    );

    second_result.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(second_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, second_lsn).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_failure_replays_the_unconfirmed_commit() {
    let mut test = IdleDurabilityTest::start().await;
    test.insert(1).await;
    let (commit_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));
    let barrier = test.next_barrier().await;
    barrier.send(Err(etl::etl_error!(ErrorKind::WithTimedRetry, "Test durability failure")));

    let (replayed_lsn, replayed_result) = test.next_batch().await;
    assert_eq!(replayed_lsn, commit_lsn);
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(commit_lsn)
    );
    assert!(test.confirmed_lsn().await < commit_lsn);
    replayed_result.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(commit_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_shutdown_drains_the_existing_barrier() {
    let mut test = IdleDurabilityTest::start().await;
    test.insert(1).await;
    let (commit_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));
    let barrier = test.next_barrier().await;

    test.pipeline.shutdown();
    let shutdown = test.pipeline.wait();
    tokio::pin!(shutdown);
    assert!(tokio::time::timeout(Duration::from_millis(100), &mut shutdown).await.is_err());
    barrier.send(Ok(DestinationWriteStatus::Durable));
    tokio::time::timeout(Duration::from_secs(30), shutdown).await.unwrap().unwrap();
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, commit_lsn).await;
    assert!(test.writes_rx.try_recv().is_err());
}

/// Failed draining barriers preserve replay progress and the worker's error
/// policy: cancellation ends a retry wait, while non-retriable errors
/// propagate.
#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_shutdown_preserves_error_policy_and_checkpoint() {
    for kind in [ErrorKind::WithTimedRetry, ErrorKind::WithNoRetry] {
        let mut test = IdleDurabilityTest::start().await;
        test.insert(1).await;
        let (commit_lsn, result) = test.next_batch().await;
        result.send(Ok(DestinationWriteStatus::Accepted));
        let barrier = test.next_barrier().await;

        test.pipeline.shutdown();
        barrier.send(Err(etl::etl_error!(kind, "Test shutdown write failure")));
        let result = test.pipeline.wait().await;

        if kind == ErrorKind::WithTimedRetry {
            result.unwrap();
        } else {
            assert!(result.unwrap_err().kinds().contains(&kind));
        }
        assert!(
            test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap()
                < Some(commit_lsn)
        );
        assert!(test.writes_rx.try_recv().is_err());
    }
}
