use std::time::Duration;

use etl::{
    error::ErrorKind,
    etl_error,
    event::{Event, EventType},
    store::{StateStore, TableRetryPolicy, TableState, TableStateType, WorkerType},
    test_utils::{
        database::{
            replication_slot_state, spawn_source_database, terminate_walsender, test_table_name,
            wait_for_new_walsender,
        },
        event::{EventCondition, group_events_by_type_and_table_id},
        faults::FaultyOp,
        memory_destination::MemoryDestination,
        notify::DEFAULT_NOTIFY_TIMEOUT,
        pipeline::{PipelineBuilder, create_pipeline, random_pipeline_id, wait_for_pipeline_error},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{
            TableSelection, assert_events_equal, build_expected_users_inserts, insert_users_data,
            setup_test_database_schema,
        },
    },
};
use etl_config::shared::InvalidatedSlotBehavior;
use etl_postgres::{slots::EtlReplicationSlot, tokio::test_utils::ReplicationSlotState};
use etl_telemetry::tracing::init_test_tracing;
use pg_escape::{quote_identifier, quote_literal};
use tokio::time::sleep;
use tokio_postgres::types::PgLsn;

/// Verifies that invalidating a table-sync slot during an active copy aborts
/// the copy and persists a manually retryable table error.
// Serialized via nextest test-group "shared-pg" (mutates cluster-wide WAL settings).
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_table_copy_fails_when_slot_invalidated() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users_schema = database_schema.users_schema();
    let table_id = users_schema.id;
    insert_users_data(&mut database, &users_schema.name, 1..=3).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let held_write = destination.hold_next(FaultyOp::WriteTableRows).await;

    let pipeline_id = random_pipeline_id();
    let slot_name: String =
        EtlReplicationSlot::for_table_sync_worker(&pipeline_id, table_id).try_into().unwrap();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination,
    )
    .with_table_sync_monitor_refresh_interval_ms(100)
    .build();

    let errored = store.notify_on_table_state_type(table_id, TableStateType::Errored).await;

    pipeline.start().await.unwrap();

    held_write.wait_reached().await;

    database.invalidate_slot(&slot_name).await.unwrap();

    errored.notified().await;

    held_write.release_ok();

    pipeline.shutdown_and_wait().await.unwrap();

    let state = store.get_table_state(table_id).await.unwrap().unwrap();
    let TableState::Errored { retry_policy, source_err, .. } = state else {
        panic!("table copy should be marked errored after its slot is invalidated");
    };
    assert!(matches!(retry_policy, TableRetryPolicy::ManualRetry));
    assert_eq!(source_err.kind(), ErrorKind::ReplicationSlotInvalidated);
}

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_recreates_missing_apply_slot_with_mixed_table_states() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;

    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=3).await;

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

    // Materialize apply-owned decoding state so this table is genuinely Ready
    // before testing slot recreation with mixed table states.
    let table_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;
    let table_ready_notify = store
        .notify_on_table_state_type(database_schema.users_schema().id, TableStateType::Ready)
        .await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;
    database
        .run_sql(&format!(
            "update {} set age = age where id = 1",
            database_schema.users_schema().name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    table_ready_notify.notified().await;

    // Add two tables while the original apply slot is still active. Publication
    // membership is reconciled on restart, when one table will be initialized
    // as `Init` and the other will already have a persisted `Errored` state.
    let init_table_name = test_table_name("init_before_slot_loss");
    let init_table_id = database
        .create_table(init_table_name.clone(), true, &[("value", "int4 not null")])
        .await
        .unwrap();
    database.insert_values(init_table_name.clone(), &["value"], &[&1]).await.unwrap();

    let errored_table_name = test_table_name("errored_before_slot_loss");
    let errored_table_id = database
        .create_table(errored_table_name.clone(), true, &[("value", "int4 not null")])
        .await
        .unwrap();
    database.insert_values(errored_table_name.clone(), &["value"], &[&1]).await.unwrap();

    database
        .run_sql(&format!(
            "alter publication {} add table {}, {}",
            quote_identifier(&database_schema.publication_name()),
            init_table_name.as_quoted_identifier(),
            errored_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    pipeline.shutdown_and_wait().await.unwrap();

    let table_rows = destination.get_table_rows().await;
    assert_eq!(table_rows[&database_schema.users_schema().id].len(), 3);
    assert_eq!(store.get_table_state(init_table_id).await.unwrap(), None);
    assert_eq!(store.get_table_state(errored_table_id).await.unwrap(), None);
    let table_schemas = store.table_schema_snapshots().await;
    assert!(!table_schemas.contains_key(&init_table_id));
    assert!(!table_schemas.contains_key(&errored_table_id));

    // Verify that the replication slot for the apply worker exists and is
    // inactive.
    database.wait_for_slot_inactive(&apply_slot_name).await;

    let slot_state = database.get_replication_slot_state(&apply_slot_name).await.unwrap();
    assert_eq!(slot_state, Some(ReplicationSlotState::Inactive));

    store
        .update_table_state(
            errored_table_id,
            TableState::Errored {
                reason: "Injected test error".to_owned(),
                solution: None,
                retry_policy: TableRetryPolicy::NoRetry,
                source_err: etl_error!(ErrorKind::Unknown, "Injected test error"),
            },
        )
        .await
        .unwrap();

    // Simulate a persisted checkpoint from an unrelated WAL lineage. The
    // replacement slot must not use this position even when it is ahead of the
    // new slot's consistent point.
    let stale_checkpoint = PgLsn::from(u64::MAX);
    store.upsert_replication_checkpoint(WorkerType::Apply, stale_checkpoint).await.unwrap();

    // Delete the apply worker slot after pausing the pipeline. No source
    // changes occur between the pause and slot recreation.
    database
        .run_sql(&format!("select pg_drop_replication_slot({})", quote_literal(&apply_slot_name)))
        .await
        .unwrap();
    let slot_state = database.get_replication_slot_state(&apply_slot_name).await.unwrap();
    assert_eq!(slot_state, None);

    // The Init table should be copied, the Ready users table should continue
    // from the new slot, and the Errored table should remain stopped.
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let init_table_sync_complete_notify = store.notify_on_table_sync_complete(init_table_id).await;

    pipeline.start().await.unwrap();

    init_table_sync_complete_notify.notified().await;

    let users_insert_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(
            EventType::Insert,
            database_schema.users_schema().id,
            1,
        )])
        .await;

    // Put both changes in one transaction so observing the users event also
    // proves the apply worker processed the errored-table change.
    let mut transaction = database.begin_transaction().await;
    transaction.insert_values(errored_table_name, &["value"], &[&2]).await.unwrap();
    insert_users_data(&mut transaction, &database_schema.users_schema().name, 4..=4).await;
    transaction.commit_transaction().await;

    users_insert_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    // The Ready table was not recopied, the Init table was copied, and the
    // Errored table remained stopped.
    let table_rows = destination.get_table_rows().await;
    assert_eq!(table_rows[&database_schema.users_schema().id].len(), 3);
    assert_eq!(table_rows[&init_table_id].len(), 1);
    assert!(!table_rows.contains_key(&errored_table_id));

    let errored_table_state =
        store.get_table_state(errored_table_id).await.unwrap().expect("table state should exist");
    assert!(matches!(
        errored_table_state,
        TableState::Errored { retry_policy: TableRetryPolicy::NoRetry, .. }
    ));

    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let users_inserts =
        grouped_events.get(&(EventType::Insert, database_schema.users_schema().id)).unwrap();
    let expected_users_inserts =
        build_expected_users_inserts(4, &database_schema.users_schema(), vec![("user_4", 4)]);
    assert_events_equal(users_inserts, &expected_users_inserts);
    assert!(!grouped_events.contains_key(&(EventType::Insert, errored_table_id)));

    let persisted_checkpoint_lsn = store
        .get_replication_checkpoint(WorkerType::Apply)
        .await
        .unwrap()
        .expect("the recreated apply worker should persist its new checkpoint");
    assert_ne!(persisted_checkpoint_lsn, stale_checkpoint);
}

// Serialized via nextest test-group "shared-pg" (shares the source PG cluster).
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_pipeline_fails_when_slot_invalidated_with_error_behavior() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();

    let apply_slot_name: String =
        EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();

    // Create pipeline with default Error behavior for invalidated slots.
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    )
    .with_invalidated_slot_behavior(InvalidatedSlotBehavior::Error)
    .build();

    // Wait for initial sync to complete before invalidating the inactive slot.
    let table_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    database.wait_for_slot_inactive(&apply_slot_name).await;

    // Invalidate the slot.
    database.invalidate_slot(&apply_slot_name).await.unwrap();

    // Restart the pipeline, it should fail because the slot is invalidated and
    // error behavior is configured.
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    )
    .with_invalidated_slot_behavior(InvalidatedSlotBehavior::Error)
    .build();

    pipeline.start().await.unwrap();

    // Requesting shutdown here could cancel worker initialization before it
    // checks the invalidated apply slot. Wait for the failure itself instead.
    let err = wait_for_pipeline_error(&pipeline).await;
    assert!(err.kinds().contains(&ErrorKind::ReplicationSlotInvalidated));
}

// Serialized via nextest test-group "shared-pg" (shares the source PG cluster).
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_pipeline_recovers_when_slot_invalidated_with_recreate_behavior() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;

    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=5).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();

    let apply_slot_name: String =
        EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();

    // Create pipeline with Recreate behavior for invalidated slots.
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    )
    .with_invalidated_slot_behavior(InvalidatedSlotBehavior::Recreate)
    .build();

    let table_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    // Validate that we have users data.
    let table_rows = destination.get_table_rows().await;
    let users_table_copied_rows =
        table_rows.get(&database_schema.users_schema().id).map_or(0, Vec::len);
    assert_eq!(users_table_copied_rows, 5);

    database.wait_for_slot_inactive(&apply_slot_name).await;

    // Invalidate the slot.
    database.invalidate_slot(&apply_slot_name).await.unwrap();

    let slot_state = database.get_replication_slot_state(&apply_slot_name).await.unwrap();
    assert_eq!(slot_state, Some(ReplicationSlotState::Invalidated));

    // Restart the pipeline using the same store, this simulates a real restart
    // where state persists. The pipeline should detect the invalidated slot,
    // recreate it, and reset all table states to Init.
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    )
    .with_invalidated_slot_behavior(InvalidatedSlotBehavior::Recreate)
    .build();

    let table_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    // Validate that we have users data.
    let table_rows = destination.get_table_rows().await;
    let users_table_copied_rows =
        table_rows.get(&database_schema.users_schema().id).map_or(0, Vec::len);
    assert_eq!(users_table_copied_rows, 5);

    let slot_state = database.get_replication_slot_state(&apply_slot_name).await.unwrap();
    assert_eq!(slot_state, Some(ReplicationSlotState::Active));

    pipeline.shutdown_and_wait().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn streaming_reconnect_does_not_replay_already_flushed_events() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;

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

    let users_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;
    let users_ready_notify = store
        .notify_on_table_state_type(database_schema.users_schema().id, TableStateType::Ready)
        .await;

    pipeline.start().await.unwrap();

    users_sync_complete_notify.notified().await;

    let first_insert_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(
            EventType::Insert,
            database_schema.users_schema().id,
            1,
        )])
        .await;
    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=1).await;
    first_insert_notify.notified().await;
    users_ready_notify.notified().await;

    let first_insert = destination
        .get_events()
        .await
        .into_iter()
        .find_map(|event| match event {
            Event::Insert(insert)
                if insert.replicated_table_schema.id() == database_schema.users_schema().id =>
            {
                Some(insert)
            }
            _ => None,
        })
        .expect("expected first streamed insert event");

    let client = database.client.as_ref().unwrap();
    let terminated_pid = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let (confirmed_flush_lsn, active_pid) =
                replication_slot_state(client, &apply_slot_name).await;

            if confirmed_flush_lsn >= first_insert.commit_lsn
                && let Some(active_pid) = active_pid
            {
                break active_pid;
            }

            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("timed out waiting for confirmed_flush_lsn to advance after flush");

    assert!(terminate_walsender(client, terminated_pid).await.unwrap());

    assert!(
        wait_for_new_walsender(client, &apply_slot_name, terminated_pid, DEFAULT_NOTIFY_TIMEOUT,)
            .await
            .unwrap()
            .is_some()
    );

    let second_insert_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(
            EventType::Insert,
            database_schema.users_schema().id,
            2,
        )])
        .await;
    let duplicate_insert_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(
            EventType::Insert,
            database_schema.users_schema().id,
            3,
        )])
        .await;

    insert_users_data(&mut database, &database_schema.users_schema().name, 2..=2).await;
    second_insert_notify.notified().await;

    assert!(
        tokio::time::timeout(Duration::from_secs(3), duplicate_insert_notify.notified())
            .await
            .is_err()
    );

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);
    let users_inserts =
        grouped.get(&(EventType::Insert, database_schema.users_schema().id)).cloned().unwrap();
    assert_eq!(users_inserts.len(), 2);
}
