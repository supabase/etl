//! The handover from initial copy to apply-owned streaming. A table can
//! finish sync before it receives the first change needed for readiness.

use etl::{
    event::EventType,
    store::{StateStore, TableState, TableStateType},
    test_utils::{
        database::spawn_source_database,
        event::{EventCondition, group_events_by_type_and_table_id},
        memory_destination::MemoryDestination,
        pipeline::{create_pipeline, create_pipeline_with_batch_config, random_pipeline_id},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{
            TableSelection, assert_events_equal, build_expected_orders_inserts,
            build_expected_users_inserts, get_n_integers_sum, get_users_age_sum_from_rows,
            insert_mock_data, insert_users_data, setup_test_database_schema,
        },
    },
};
use etl_config::shared::BatchConfig;
use etl_postgres::slots::EtlReplicationSlot;
use etl_telemetry::tracing::init_test_tracing;

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_and_sync_streams_new_data() {
    init_test_tracing();
    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::Both).await;

    let rows_inserted = 10;
    insert_mock_data(
        &mut database,
        &database_schema.users_schema().name,
        &database_schema.orders_schema().name,
        1..=rows_inserted,
        false,
    )
    .await;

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

    let users_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;
    let orders_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.orders_schema().id).await;
    let users_ready_notify = store
        .notify_on_table_state_type(database_schema.users_schema().id, TableStateType::Ready)
        .await;
    let orders_ready_notify = store
        .notify_on_table_state_type(database_schema.orders_schema().id, TableStateType::Ready)
        .await;

    pipeline.start().await.unwrap();

    users_sync_complete_notify.notified().await;
    orders_sync_complete_notify.notified().await;

    insert_mock_data(
        &mut database,
        &database_schema.users_schema().name,
        &database_schema.orders_schema().name,
        (rows_inserted + 1)..=(rows_inserted + 2),
        true,
    )
    .await;

    users_ready_notify.notified().await;
    orders_ready_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Insert, database_schema.users_schema().id, 4),
            EventCondition::TableCount(EventType::Insert, database_schema.orders_schema().id, 4),
        ])
        .await;

    // After Ready, the apply worker owns all subsequent rows.
    insert_mock_data(
        &mut database,
        &database_schema.users_schema().name,
        &database_schema.orders_schema().name,
        (rows_inserted + 3)..=(rows_inserted + 4),
        true,
    )
    .await;

    events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_rows = destination.get_table_rows().await;
    let users_table_rows = table_rows.get(&database_schema.users_schema().id).unwrap();
    let orders_table_rows = table_rows.get(&database_schema.orders_schema().id).unwrap();
    assert_eq!(users_table_rows.len(), rows_inserted);
    assert_eq!(orders_table_rows.len(), rows_inserted);

    let expected_age_sum = get_n_integers_sum(rows_inserted);
    let age_sum =
        get_users_age_sum_from_rows(&destination, database_schema.users_schema().id).await;
    assert_eq!(age_sum, expected_age_sum);

    // Check order per table because each table can finish its copy
    // independently.
    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let users_inserts =
        grouped_events.get(&(EventType::Insert, database_schema.users_schema().id)).unwrap();
    let orders_inserts =
        grouped_events.get(&(EventType::Insert, database_schema.orders_schema().id)).unwrap();

    let expected_users_inserts = build_expected_users_inserts(
        11,
        &database_schema.users_schema(),
        vec![("user_11", 11), ("user_12", 12), ("user_13", 13), ("user_14", 14)],
    );
    let expected_orders_inserts = build_expected_orders_inserts(
        11,
        &database_schema.orders_schema(),
        vec!["description_11", "description_12", "description_13", "description_14"],
    );
    assert_events_equal(users_inserts, &expected_users_inserts);
    assert_events_equal(orders_inserts, &expected_orders_inserts);

    let users_replication_slot: String =
        EtlReplicationSlot::for_table_sync_worker(&pipeline_id, database_schema.users_schema().id)
            .try_into()
            .unwrap();
    let orders_replication_slot: String =
        EtlReplicationSlot::for_table_sync_worker(&pipeline_id, database_schema.orders_schema().id)
            .try_into()
            .unwrap();
    assert_eq!(database.get_replication_slot_state(&users_replication_slot).await.unwrap(), None);
    assert_eq!(database.get_replication_slot_state(&orders_replication_slot).await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn cdc_flushes_partial_batch_after_fill_timeout() {
    init_test_tracing();
    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    // The inserts stay below the byte limit, so the fill timeout must send
    // them.
    let batch_config = BatchConfig {
        max_fill_ms: 1000,
        memory_budget_ratio: 0.2,
        max_bytes: BatchConfig::DEFAULT_MAX_BYTES,
    };
    let mut pipeline = create_pipeline_with_batch_config(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
        batch_config,
    );

    let users_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;
    let users_ready_notify = store
        .notify_on_table_state_type(database_schema.users_schema().id, TableStateType::Ready)
        .await;

    pipeline.start().await.unwrap();

    users_sync_complete_notify.notified().await;

    let rows_inserted = 5;
    let events_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(
            EventType::Insert,
            database_schema.users_schema().id,
            5,
        )])
        .await;

    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=rows_inserted).await;

    events_notify.notified().await;
    users_ready_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let users_inserts =
        grouped_events.get(&(EventType::Insert, database_schema.users_schema().id)).unwrap();
    let expected_users_inserts = build_expected_users_inserts(
        1,
        &database_schema.users_schema(),
        vec![("user_1", 1), ("user_2", 2), ("user_3", 3), ("user_4", 4), ("user_5", 5)],
    );
    assert_events_equal(users_inserts, &expected_users_inserts);
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_table_moves_from_sync_done_to_ready_on_first_dml() {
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
    let ready_notify = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;

    pipeline.start().await.unwrap();

    sync_done_notify.notified().await;
    let table_state = store.get_table_state(table_id).await.unwrap().unwrap();
    let TableState::SyncDone { table_decoding_state, .. } = table_state else {
        panic!("an eventless handover should remain in SyncDone");
    };
    assert!(table_decoding_state.is_some());

    let first_streamed_row_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    insert_users_data(&mut database, &users_schema.name, 1..=1).await;

    first_streamed_row_notify.notified().await;
    ready_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let inserts = grouped_events.get(&(EventType::Insert, table_id)).unwrap();
    let expected_inserts = build_expected_users_inserts(1, &users_schema, vec![("user_1", 1)]);
    assert_events_equal(inserts, &expected_inserts);
}
