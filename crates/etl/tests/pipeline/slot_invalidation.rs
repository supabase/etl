//! Pipeline behavior after PostgreSQL invalidates a replication slot.
//!
//! These cases temporarily change WAL retention for the whole source server.
//! Nextest serializes them with other source tests on one cluster, or assigns
//! each running case its own cluster in the sharded profile.

use etl::{
    error::ErrorKind,
    store::{StateStore, TableRetryPolicy, TableState, TableStateType},
    test_utils::{
        database::spawn_source_database,
        faults::FaultyOp,
        memory_destination::MemoryDestination,
        pipeline::{PipelineBuilder, random_pipeline_id, wait_for_pipeline_error},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{TableSelection, insert_users_data, setup_test_database_schema},
    },
};
use etl_config::shared::InvalidatedSlotBehavior;
use etl_postgres::{slots::EtlReplicationSlot, tokio::test_utils::ReplicationSlotState};
use etl_telemetry::tracing::init_test_tracing;

/// Verifies that invalidating a table-sync slot during an active copy aborts
/// the copy and persists a manually retryable table error.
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
async fn exclusive_pipeline_fails_when_slot_invalidated_with_error_behavior() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();

    let apply_slot_name: String =
        EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();

    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    )
    .with_invalidated_slot_behavior(InvalidatedSlotBehavior::Error)
    .build();

    let table_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    database.wait_for_slot_inactive(&apply_slot_name).await;

    database.invalidate_slot(&apply_slot_name).await.unwrap();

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

    let table_rows = destination.get_table_rows().await;
    let users_table_copied_rows =
        table_rows.get(&database_schema.users_schema().id).map_or(0, Vec::len);
    assert_eq!(users_table_copied_rows, 5);

    database.wait_for_slot_inactive(&apply_slot_name).await;

    database.invalidate_slot(&apply_slot_name).await.unwrap();

    let slot_state = database.get_replication_slot_state(&apply_slot_name).await.unwrap();
    assert_eq!(slot_state, Some(ReplicationSlotState::Invalidated));

    // Reuse the store so the replacement slot must reset the retained table
    // state.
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

    let table_rows = destination.get_table_rows().await;
    let users_table_copied_rows =
        table_rows.get(&database_schema.users_schema().id).map_or(0, Vec::len);
    assert_eq!(users_table_copied_rows, 5);

    let slot_state = database.get_replication_slot_state(&apply_slot_name).await.unwrap();
    assert_eq!(slot_state, Some(ReplicationSlotState::Active));

    pipeline.shutdown_and_wait().await.unwrap();
}
