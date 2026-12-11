//! Creation and upgrade of failover-enabled slots on a PostgreSQL primary.
//!
//! PostgreSQL 17 introduced the failover slot option. These cases check that
//! ETL sets it on new slots and upgrades an existing apply slot in place.

use etl::{
    event::EventType,
    store::TableStateType,
    test_utils::{
        database::spawn_source_database,
        event::{EventCondition, group_events_by_type_and_table_id},
        faults::FaultyOp,
        memory_destination::MemoryDestination,
        pipeline::{PipelineBuilder, random_pipeline_id},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{
            TableSelection, assert_events_equal, build_expected_users_inserts, insert_users_data,
            setup_test_database_schema,
        },
    },
};
use etl_config::shared::TableSyncCopyConfig;
use etl_postgres::{
    below_version, slots::EtlReplicationSlot, tokio::test_utils::PgDatabase, version::POSTGRES_17,
};
use etl_telemetry::tracing::init_test_tracing;
use tokio_postgres::Client;

/// Returns whether the test database supports failover-enabled logical slots.
pub(super) fn supports_replication_slot_failover(database: &PgDatabase<Client>) -> bool {
    if below_version!(database.server_version(), POSTGRES_17) {
        eprintln!("Skipping test: PostgreSQL 17+ required for failover replication slots");
        false
    } else {
        true
    }
}

/// Returns the failover setting for a replication slot, or [`None`] when the
/// slot does not exist.
async fn replication_slot_failover(database: &PgDatabase<Client>, slot_name: &str) -> Option<bool> {
    database
        .client
        .as_ref()
        .unwrap()
        .query_opt("select failover from pg_replication_slots where slot_name = $1", &[&slot_name])
        .await
        .unwrap()
        .map(|row| row.get(0))
}

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_creates_failover_apply_and_table_sync_slots() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    if !supports_replication_slot_failover(&database) {
        return;
    }

    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users_schema = database_schema.users_schema();
    let table_id = users_schema.id;
    insert_users_data(&mut database, &users_schema.name, 1..=1).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let pipeline_id = random_pipeline_id();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    )
    .with_replication_slot_failover(true)
    .build();

    let sync_done_notify =
        store.notify_on_table_state_type(table_id, TableStateType::SyncDone).await;
    let ready_notify = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;
    let held_copy = destination.hold_next(FaultyOp::WriteTableRows).await;

    pipeline.start().await.unwrap();

    // Hold the copy response while both replication slots exist, avoiding a
    // race with table-sync cleanup.
    held_copy.wait_reached().await;

    let apply_slot_name: String =
        EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
    let table_sync_slot_name: String =
        EtlReplicationSlot::for_table_sync_worker(&pipeline_id, table_id).try_into().unwrap();
    assert_eq!(replication_slot_failover(&database, &apply_slot_name).await, Some(true));
    assert_eq!(replication_slot_failover(&database, &table_sync_slot_name).await, Some(true));

    let catchup_notify = destination
        .wait_for_all_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 2)])
        .await;

    held_copy.release_ok();
    insert_users_data(&mut database, &users_schema.name, 2..=2).await;

    catchup_notify.notified().await;
    sync_done_notify.notified().await;

    let insert_notify = destination
        .wait_for_all_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 3)])
        .await;

    insert_users_data(&mut database, &users_schema.name, 3..=3).await;

    ready_notify.notified().await;
    insert_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    assert_eq!(replication_slot_failover(&database, &table_sync_slot_name).await, None);

    let table_rows = destination.get_table_rows().await;
    assert_eq!(table_rows.get(&table_id).map_or(0, Vec::len), 1);

    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let insert_events = grouped_events.get(&(EventType::Insert, table_id)).unwrap();
    let expected_events =
        build_expected_users_inserts(2, &users_schema, vec![("user_2", 2), ("user_3", 3)]);
    assert_events_equal(insert_events, &expected_events);
}

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_enables_failover_on_an_existing_apply_slot() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    if !supports_replication_slot_failover(&database) {
        return;
    }

    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users_schema = database_schema.users_schema();
    let table_id = users_schema.id;
    let pipeline_id = random_pipeline_id();
    let apply_slot_name: String =
        EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();

    // Model a pipeline whose apply slot predates the failover setting.
    let mut replication_client =
        etl::postgres::client::PgReplicationClient::connect(database.config.clone()).await.unwrap();
    replication_client.create_slot(&apply_slot_name, &Default::default()).await.unwrap();
    assert_eq!(replication_slot_failover(&database, &apply_slot_name).await, Some(false));

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    )
    .with_table_sync_copy_config(TableSyncCopyConfig::SkipAllTables)
    .with_replication_slot_failover(true)
    .build();

    let sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;
    let ready_notify = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;

    pipeline.start().await.unwrap();

    sync_complete_notify.notified().await;

    let insert_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    insert_users_data(&mut database, &users_schema.name, 1..=1).await;

    ready_notify.notified().await;
    insert_notify.notified().await;

    assert_eq!(replication_slot_failover(&database, &apply_slot_name).await, Some(true));

    pipeline.shutdown_and_wait().await.unwrap();

    let table_rows = destination.get_table_rows().await;
    assert_eq!(table_rows.get(&table_id).map_or(0, Vec::len), 0);
    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let insert_events = grouped_events.get(&(EventType::Insert, table_id)).unwrap();
    let expected_events = build_expected_users_inserts(1, &users_schema, vec![("user_1", 1)]);
    assert_events_equal(insert_events, &expected_events);
}
