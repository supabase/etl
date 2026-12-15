//! Replication feedback while apply is stalled or restarting.
//!
//! These cases check sender liveness and verify that resuming from a
//! checkpoint neither skips an open transaction nor replays checkpointed work.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use chrono::{DateTime, Utc};
use etl::{
    activity,
    data::{Cell, TableRow},
    destination::{
        ApplySlotPolicy, Destination, DropTableForCopyResult, TableCopyBatchId,
        WriteEventsDurability, WriteEventsResult, WriteTableRowsResult,
    },
    error::EtlResult,
    event::{Event, EventType},
    failpoints::{FEEDBACK_SKIP_STATUS_UPDATE_FP, TABLE_SYNC_BEFORE_CATCHUP_STREAM_FP},
    pipeline::PipelineId,
    schema::ReplicatedTableSchema,
    store::{StateStore, TableStateType, WorkerType},
    test_utils::{
        database::{replication_slot_state, spawn_source_database, test_table_name},
        event::{EventCondition, group_events_by_type_and_table_id},
        faults::{FaultAction, HoldGate},
        memory_destination::MemoryDestination,
        notify::DEFAULT_NOTIFY_TIMEOUT,
        pipeline::{create_pipeline, random_pipeline_id},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{
            TableSelection, assert_events_equal, build_expected_users_inserts, insert_users_data,
            setup_test_database_schema,
        },
    },
};
use etl_postgres::{slots::EtlReplicationSlot, tokio::test_utils::PgDatabase};
use etl_telemetry::tracing::init_test_tracing;
use fail::FailScenario;
use pg_escape::quote_identifier;
use tokio_postgres::{Client, types::PgLsn};

use crate::{
    failpoints::support::{durability_age, wait_for_apply_worker_to_reach},
    synced_pipeline::SyncedPipeline,
};

/// PostgreSQL inactivity timeout used by the suspended-feedback tests.
const FEEDBACK_TEST_WAL_SENDER_TIMEOUT: Duration = Duration::from_secs(2);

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
    inner: MemoryDestination<TestStore>,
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

    let store = TestStore::new();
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

    let store = TestStore::new();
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
async fn persisted_checkpoint_prevents_replay_when_status_updates_are_skipped() {
    let _scenario = FailScenario::setup();
    fail::cfg(FEEDBACK_SKIP_STATUS_UPDATE_FP, "return").unwrap();

    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;

    let store = TestStore::new();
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

    let new_inserts_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 4)])
        .await;

    pipeline.start().await.unwrap();

    insert_users_data(&mut database, &database_schema.users_schema().name, 3..=4).await;

    new_inserts_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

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
async fn check_open_transaction_across_restart(upgrade: bool) {
    init_test_tracing();

    let SyncedPipeline {
        database,
        table_name,
        table_id,
        store,
        destination,
        pipeline,
        pipeline_id,
        publication,
    } = SyncedPipeline::start("open_transaction_feedback", &[("value", "int4 not null")]).await;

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

    let destination = if upgrade {
        let checkpoint = store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
        assert!(checkpoint.is_none_or(|lsn| lsn < confirmed_lsn));
        let copies = destination.write_table_rows_called().await;
        let mut preparer = create_pipeline(
            &database.config,
            &pipeline_id,
            publication.clone(),
            store.clone(),
            destination.clone().with_apply_slot_policy(ApplySlotPolicy::Prepare),
        );
        preparer.start().await.unwrap();

        // Unpublished WAL must become durable without a write to the source
        // table and without closing the in-flight transaction.
        other_database.insert_values(other_table.clone(), &["value"], &[&3_i32]).await.unwrap();
        let target = other_database.current_wal_flush_lsn().await.unwrap();
        let prepared = wait_for_apply_worker_to_reach(&database, pipeline_id.clone(), target).await;
        preparer.shutdown_and_wait().await.unwrap();
        let checkpoint =
            store.get_replication_checkpoint(WorkerType::Apply).await.unwrap().unwrap();
        assert!(checkpoint >= prepared);
        assert_eq!(destination.write_table_rows_called().await, copies);
        destination.with_apply_slot_policy(ApplySlotPolicy::Strict)
    } else {
        destination
    };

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

/// Restart under the original independent feedback policy.
#[tokio::test(flavor = "multi_thread")]
async fn quiescent_feedback_preserves_open_transaction_across_restart() {
    check_open_transaction_across_restart(false).await;
}

/// A transaction can begin before preparation and commit after strict startup.
#[tokio::test(flavor = "multi_thread")]
async fn legacy_feedback_upgrade_preserves_open_transaction_across_both_restarts() {
    check_open_transaction_across_restart(true).await;
}
