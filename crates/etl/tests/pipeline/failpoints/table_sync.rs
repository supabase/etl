//! Table-sync failure recovery and the handoff to the apply worker.
//!
//! Failpoints exercise retry policies, decoder continuity, and resource
//! cleanup at specific worker boundaries.

use std::time::Duration;

use etl::{
    config::UnsupportedSourceValueBehavior,
    error::ErrorKind,
    event::{Event, EventType},
    failpoints::{
        APPLY_LOOP_SKIP_CHECKPOINT_FP, TABLE_SYNC_AFTER_COPY_BATCH_FP,
        TABLE_SYNC_AFTER_FINISHED_COPY_FP, TABLE_SYNC_AFTER_SYNC_DONE_WRITE_FP,
        TABLE_SYNC_BEFORE_CATCHUP_STREAM_FP, TABLE_SYNC_BEFORE_CLEANUP_FP,
        TABLE_SYNC_BEFORE_SLOT_CREATION_FP,
    },
    postgres::client::PgReplicationClient,
    schema::TableId,
    store::{PostgresStore, StateStore, TableRetryPolicy, TableState, TableStateType, WorkerType},
    test_utils::{
        cdc_workload::notify_on_commit,
        database::{current_xid, replication_slot_state, spawn_source_database, test_table_name},
        event::{EventCondition, group_events_by_type_and_table_id},
        faults::FaultyOp,
        memory_destination::MemoryDestination,
        pipeline::{PipelineBuilder, create_pipeline, random_pipeline_id, wait_for_pipeline_error},
        store::{TestStore, wait_for_table_state_type},
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{
            TableSelection, assert_events_equal, build_expected_users_inserts, insert_orders_data,
            insert_users_data, setup_test_database_schema,
        },
    },
};
use etl_config::shared::PipelineConfig;
use etl_postgres::{
    application_name::{apply_worker_application_name, table_sync_worker_application_name},
    slots::EtlReplicationSlot,
    tokio::test_utils::ReplicationSlotState,
};
use etl_telemetry::{metrics::init_metrics_handle, tracing::init_test_tracing};
use fail::FailScenario;
use tokio_postgres::types::{PgLsn, Type};

use crate::failpoints::support::{
    assert_table_schema_snapshots, pause_failpoint, wait_for_apply_worker_to_reach,
};

/// Verifies copied rows and stored schema after a table-sync error is retried.
async fn run_table_copy_timed_retry_scenario(failpoint: &str) {
    let _scenario = FailScenario::setup();
    fail::cfg(failpoint, "1*return(timed_retry)").unwrap();

    init_test_tracing();

    let mut database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users = schema.users_schema();
    let rows_inserted = 10;
    insert_users_data(&mut database, &users.name, 1..=rows_inserted).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id(),
        schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let sync_complete = store.notify_on_table_sync_complete(users.id).await;

    pipeline.start().await.unwrap();

    sync_complete.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_rows = destination.get_table_rows().await;
    let users_table_rows = table_rows.get(&users.id).unwrap();
    assert_eq!(users_table_rows.len(), rows_inserted);

    let table_schemas = store.latest_table_schemas().await;
    let mut expected_users_schema = users;
    expected_users_schema.column_schemas[0].default_expression =
        Some("nextval('test.users_id_seq'::regclass)".to_owned());

    assert_eq!(table_schemas.len(), 1);
    assert_eq!(table_schemas.get(&expected_users_schema.id), Some(&expected_users_schema));
}

/// Verifies a failure before slot creation leaves no copied rows or schema.
async fn assert_table_sync_failure_before_slot_creation(
    action: &str,
    expected_retry_policy: TableRetryPolicy,
) {
    let _scenario = FailScenario::setup();
    fail::cfg(TABLE_SYNC_BEFORE_SLOT_CREATION_FP, action).unwrap();
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users = schema.users_schema();
    insert_users_data(&mut database, &users.name, 1..=10).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id(),
        schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let errored = store.notify_on_table_state_type(users.id, TableStateType::Errored).await;

    pipeline.start().await.unwrap();

    errored.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let state = store.get_table_state(users.id).await.unwrap();
    let Some(TableState::Errored { retry_policy, .. }) = state else {
        panic!("Expected an errored table, got {state:?}");
    };
    assert_eq!(retry_policy, expected_retry_policy);
    assert!(destination.get_table_rows().await.is_empty());
    assert!(store.latest_table_schemas().await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_worker_panic_marks_table_errored() {
    assert_table_sync_failure_before_slot_creation("1*panic", TableRetryPolicy::ManualRetry).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_stops_after_non_retryable_failure_before_slot_creation() {
    assert_table_sync_failure_before_slot_creation("1*return(no_retry)", TableRetryPolicy::NoRetry)
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_requires_manual_retry_after_exhausting_timed_retries() {
    let _scenario = FailScenario::setup();
    fail::cfg(TABLE_SYNC_BEFORE_SLOT_CREATION_FP, "3*return(timed_retry)").unwrap();
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users = database_schema.users_schema();
    insert_users_data(&mut database, &users.name, 1..=10).await;

    let store = TestStore::new();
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

    let history = store.table_state_history(users.id).await;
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
    assert!(store.latest_table_schemas().await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_recovers_from_failure_before_slot_creation() {
    run_table_copy_timed_retry_scenario(TABLE_SYNC_BEFORE_SLOT_CREATION_FP).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_recovers_from_failure_after_copy_batch() {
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

    let store = TestStore::new();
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
    let latest_table_schemas = store.latest_table_schemas().await;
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

    let store = TestStore::new();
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

    let store = TestStore::new();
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

    let state_history = store.table_state_history(table_id).await;
    assert!(state_history.iter().all(|state| !matches!(state, TableState::SyncDone { .. })));

    let table_schemas = store.table_schema_snapshots().await;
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

    let store = TestStore::new();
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

    let store = TestStore::new();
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
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = schema.users_schema().id;
    let store = TestStore::new();
    let destination = MemoryDestination::new(store.clone());
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id(),
        schema.publication_name(),
        store.clone(),
        destination,
    );

    // Let the first attempt record a timed retry and reject the later error.
    let rejected = store
        .reject_next_table_state_update(table_id, |state| {
            matches!(state, TableState::Errored { retry_policy: TableRetryPolicy::NoRetry, .. })
        })
        .await;

    pipeline.start().await.unwrap();

    let error = wait_for_pipeline_error(&pipeline).await;

    assert_eq!(error.kind(), ErrorKind::InvalidState);
    assert_eq!(error.description(), Some("Table sync worker exited during catchup"));

    rejected.notified().await;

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
    let store = TestStore::new();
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

/// The slot PostgreSQL still considers active when the pipeline restarts.
#[derive(Clone, Copy, PartialEq, Eq)]
enum HeldSlot {
    Neither,
    Apply,
    TableSync,
}

/// Reads the timed apply retry counter, which appears on the first retry.
fn apply_retries(rendered: &str) -> u64 {
    rendered
        .lines()
        .find(|line| {
            line.starts_with("etl_worker_errors_total{")
                && line.contains("worker_type=\"apply\"")
                && line.contains("error_type=\"timed\"")
        })
        .map_or(0, |line| line.split_whitespace().last().unwrap().parse().unwrap())
}

/// A crash after persisting `SyncDone` leaves a slot that restart can reclaim
/// without repeating the copy.
async fn assert_restart_reclaims_table_sync_slot(held: HeldSlot) {
    let _scenario = FailScenario::setup();
    fail::cfg(TABLE_SYNC_AFTER_SYNC_DONE_WRITE_FP, "1*return(timed_retry)").unwrap();
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users = schema.users_schema();
    let table_id = users.id;
    let pipeline_id = random_pipeline_id();
    let apply_slot: String = EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
    let slot_name: String =
        EtlReplicationSlot::for_table_sync_worker(&pipeline_id, table_id).try_into().unwrap();

    insert_users_data(&mut database, &users.name, 1..=1).await;

    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(TestStore::new()));
    let config = database.config.clone();
    // Reopen the store on every start to recover only durable state.
    let new_pipeline = async || {
        let store = PostgresStore::new(pipeline_id.as_str(), config.clone()).await.unwrap();
        let pipeline = create_pipeline(
            &config,
            pipeline_id.as_str(),
            schema.publication_name(),
            store.clone(),
            destination.clone(),
        );
        (pipeline, store)
    };

    let (mut pipeline, _) = new_pipeline().await;
    pipeline.start().await.unwrap();
    let error = wait_for_pipeline_error(&pipeline).await;

    assert_eq!(error.kind(), ErrorKind::InvalidState);
    drop(pipeline);

    database.wait_for_slot_inactive(&apply_slot).await;
    database.wait_for_slot_inactive(&slot_name).await;

    assert_eq!(
        database.get_replication_slot_state(&slot_name).await.unwrap(),
        Some(ReplicationSlotState::Inactive)
    );

    let (mut restarted, store) = new_pipeline().await;

    assert!(matches!(
        store.get_table_state(table_id).await.unwrap(),
        Some(TableState::SyncDone { .. })
    ));

    // Sharing a pipeline name is insufficient without a durable handoff.
    let untracked_slot: String =
        EtlReplicationSlot::for_table_sync_worker(&pipeline_id, TableId::new(1))
            .try_into()
            .unwrap();
    database
        .client
        .as_ref()
        .unwrap()
        .query_one("select pg_create_logical_replication_slot($1, 'pgoutput')", &[&untracked_slot])
        .await
        .unwrap();

    let held_name = match held {
        HeldSlot::Neither => None,
        HeldSlot::Apply => Some(&apply_slot),
        HeldSlot::TableSync => Some(&slot_name),
    };
    let mut previous = if let Some(name) = held_name {
        let client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
        let (stream, _) = client
            .start_logical_replication(&schema.publication_name(), name, PgLsn::from(0), None)
            .await
            .unwrap();
        Some((stream, client))
    } else {
        None
    };

    let streamed = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;
    let retry = (held == HeldSlot::Apply).then(|| {
        let metrics = init_metrics_handle().unwrap();
        let before = apply_retries(&metrics.render());
        (metrics, before)
    });

    // A newly created apply slot would miss this change.
    insert_users_data(&mut database, &users.name, 2..=2).await;
    restarted.start().await.unwrap();

    if let Some((metrics, before)) = retry {
        tokio::time::timeout(Duration::from_secs(10), async {
            while apply_retries(&metrics.render()) == before {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("apply did not retry while the previous connection held its slot");

        assert_eq!(
            database.get_replication_slot_state(&slot_name).await.unwrap(),
            Some(ReplicationSlotState::Inactive)
        );
        drop(previous.take());
    }

    streamed.wait_for(Duration::from_secs(30)).notified().await;
    wait_for_table_state_type(&store, table_id, TableStateType::Ready, Duration::from_secs(30))
        .await
        .unwrap();
    restarted.shutdown_and_wait().await.unwrap();

    if held == HeldSlot::TableSync {
        // A live sync slot must survive the first restart. Once idle it
        // remains eligible even though Apply has already persisted Ready.
        assert_eq!(
            database.get_replication_slot_state(&slot_name).await.unwrap(),
            Some(ReplicationSlotState::Active)
        );
        drop(previous);
        database.wait_for_slot_inactive(&slot_name).await;
        database.wait_for_slot_inactive(&apply_slot).await;

        let (mut next, reopened) = new_pipeline().await;

        assert_eq!(reopened.get_table_state(table_id).await.unwrap(), Some(TableState::Ready));

        let streamed = destination
            .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 2)])
            .await;

        insert_users_data(&mut database, &users.name, 3..=3).await;
        next.start().await.unwrap();
        streamed.wait_for(Duration::from_secs(30)).notified().await;
        next.shutdown_and_wait().await.unwrap();
    }

    assert_eq!(database.get_replication_slot_state(&slot_name).await.unwrap(), None);
    assert_eq!(
        database.get_replication_slot_state(&untracked_slot).await.unwrap(),
        Some(ReplicationSlotState::Inactive)
    );

    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);
    let inserts = grouped.get(&(EventType::Insert, table_id)).unwrap();
    let expected = match held {
        HeldSlot::TableSync => vec![("user_2", 2), ("user_3", 3)],
        _ => vec![("user_2", 2)],
    };

    assert_events_equal(inserts, &build_expected_users_inserts(2, &users, expected));
    assert_eq!(destination.get_table_rows().await[&table_id].len(), 1);
    assert!(!destination.was_table_dropped_for_copy(table_id).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_reclaims_table_sync_slot_after_sync_done_write() {
    assert_restart_reclaims_table_sync_slot(HeldSlot::Neither).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_reclaims_table_sync_slot_after_apply_slot_retry() {
    assert_restart_reclaims_table_sync_slot(HeldSlot::Apply).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_reclaims_table_sync_slot_only_after_it_becomes_idle() {
    assert_restart_reclaims_table_sync_slot(HeldSlot::TableSync).await;
}

/// A rejected checkpoint deletion still leaves the completed slot gone.
#[tokio::test(flavor = "multi_thread")]
async fn table_sync_drops_slot_when_checkpoint_deletion_fails() {
    let _scenario = FailScenario::setup();
    let finished_copy_pause = pause_failpoint(TABLE_SYNC_AFTER_FINISHED_COPY_FP);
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

    let store = TestStore::new();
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
    let finished_copy =
        store.notify_on_table_state_type(table_id, TableStateType::FinishedCopy).await;
    let sync_complete = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    finished_copy.notified().await;

    // Leave a checkpoint at the slot's confirmed position so cleanup must
    // remove both resources even when catchup has no rows to replay.
    let (checkpoint, _) =
        replication_slot_state(database.client.as_ref().unwrap(), &slot_name).await;
    store.upsert_replication_checkpoint(worker_type, checkpoint).await.unwrap();
    let rejected = store.reject_next_checkpoint_deletion(worker_type).await;

    drop(finished_copy_pause);

    sync_complete.notified().await;
    rejected.notified().await;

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
    assert_eq!(store.get_replication_checkpoint(worker_type).await.unwrap(), Some(checkpoint));
    assert_eq!(database.get_replication_slot_state(&slot_name).await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn worker_connections_are_tagged_with_per_worker_application_names() {
    let _scenario = FailScenario::setup();

    // Pause after copy so both worker connections stay open.
    let finished_copy_pause = pause_failpoint(TABLE_SYNC_AFTER_FINISHED_COPY_FP);

    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;

    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=1).await;

    let store = TestStore::new();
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

    // Use the workers' naming helpers because a long pipeline ID can
    // truncate the base application name.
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

/// An unsupported value streamed while the table sync worker is between its
/// handoff and its cleanup must error only that table, and the worker must
/// still drop its slot.
#[tokio::test(flavor = "multi_thread")]
async fn stop_table_after_handoff_still_drops_table_sync_slot() {
    let _scenario = FailScenario::setup();
    init_test_tracing();

    // Hold the worker after its handoff, and report when it gets there.
    let reached = std::sync::Arc::new(tokio::sync::Notify::new());
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = std::sync::Mutex::new(release_rx);
    let reached_hit = std::sync::Arc::clone(&reached);
    fail::cfg_callback(TABLE_SYNC_BEFORE_CLEANUP_FP, move || {
        reached_hit.notify_one();
        tokio::task::block_in_place(|| {
            let _ = release_rx.lock().unwrap().recv();
        });
    })
    .unwrap();

    let database = spawn_source_database().await;
    let audit_log = test_table_name("audit_log");
    let table_id = database
        .create_table(audit_log.clone(), true, &[("payload", "jsonb not null")])
        .await
        .unwrap();
    let publication_name = format!("pub_{}", rand::random::<u32>());
    database.create_publication(&publication_name, std::slice::from_ref(&audit_log)).await.unwrap();
    let pipeline_id = random_pipeline_id();
    let slot_name: String =
        EtlReplicationSlot::for_table_sync_worker(&pipeline_id, table_id).try_into().unwrap();

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        publication_name,
        store.clone(),
        destination.clone(),
    )
    .with_unsupported_source_value_behavior(UnsupportedSourceValueBehavior::StopTable)
    .build();

    let errored = store.notify_on_table_state_type(table_id, TableStateType::Errored).await;

    pipeline.start().await.unwrap();

    // The worker has published `SyncDone` and is still active.
    reached.notified().await;

    // Nested one level past what the JSON decoder accepts.
    database
        .run_sql(&format!(
            "insert into {} (payload) values ('{}{}'::jsonb)",
            audit_log.as_quoted_identifier(),
            "[".repeat(128),
            "]".repeat(128)
        ))
        .await
        .unwrap();

    errored.notified().await;
    drop(release_tx);

    // The pipeline must still be running, and the worker must have dropped
    // its slot on its way out.
    pipeline.shutdown_and_wait().await.unwrap();

    assert!(matches!(
        store.get_table_state(table_id).await.unwrap(),
        Some(TableState::Errored { retry_policy: TableRetryPolicy::ManualRetry, .. })
    ));
    assert_eq!(database.get_replication_slot_state(&slot_name).await.unwrap(), None);
}
