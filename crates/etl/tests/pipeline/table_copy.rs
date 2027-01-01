//! Initial snapshot rows and schema, including parallel copy, publication
//! filters, and per-table copy selection. Resetting a completed table
//! replaces its prior destination contents with a fresh copy.

use std::num::NonZeroU64;

use etl::{
    event::EventType,
    schema::TableId,
    store::{SchemaStore, StateStore, TableState, TableStateType},
    test_utils::{
        database::{spawn_source_database, test_table_name},
        event::{EventCondition, group_events_by_type_and_table_id},
        faults::FaultyOp,
        memory_destination::MemoryDestination,
        pipeline::{
            PipelineBuilder, create_pipeline, create_pipeline_with_table_sync_copy_config,
            random_pipeline_id,
        },
        schema::assert_table_schema_columns,
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{
            TableSelection, get_n_integers_sum, get_users_age_sum_from_rows, insert_mock_data,
            insert_orders_data, insert_users_data, setup_test_database_schema,
        },
    },
};
use etl_config::shared::{BatchConfig, TableSyncCopyConfig};
use etl_postgres::{slots::EtlReplicationSlot, tokio::test_utils::id_column_schema};
use etl_telemetry::tracing::init_test_tracing;
use pg_escape::quote_identifier;
use rand::random;
use tokio_postgres::types::Type;

use crate::support::schema::test_column;

async fn run_table_sync_copy_case<F>(
    table_sync_copy_fn: F,
    expected_users_copied_rows: usize,
    expected_orders_copied_rows: usize,
) where
    F: FnOnce(TableId, TableId) -> TableSyncCopyConfig,
{
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::Both).await;

    let users_table_id = database_schema.users_schema().id;
    let orders_table_id = database_schema.orders_schema().id;
    let users_table_name = database_schema.users_schema().name.clone();
    let orders_table_name = database_schema.orders_schema().name.clone();

    insert_users_data(&mut database, &users_table_name, 0..=0).await;
    insert_orders_data(&mut database, &orders_table_name, 0..=0).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let table_sync_copy = table_sync_copy_fn(users_table_id, orders_table_id);
    let mut pipeline = create_pipeline_with_table_sync_copy_config(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
        table_sync_copy,
    );

    let users_sync_complete_notify = store.notify_on_table_sync_complete(users_table_id).await;
    let orders_sync_complete_notify = store.notify_on_table_sync_complete(orders_table_id).await;
    let users_table_ready_notify =
        store.notify_on_table_state_type(users_table_id, TableStateType::Ready).await;
    let orders_table_ready_notify =
        store.notify_on_table_state_type(orders_table_id, TableStateType::Ready).await;

    pipeline.start().await.unwrap();

    users_sync_complete_notify.notified().await;
    orders_sync_complete_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Insert, users_table_id, 1),
            EventCondition::TableCount(EventType::Insert, orders_table_id, 1),
        ])
        .await;

    insert_users_data(&mut database, &users_table_name, 1..=1).await;
    insert_orders_data(&mut database, &orders_table_name, 1..=1).await;

    events_notify.notified().await;
    users_table_ready_notify.notified().await;
    orders_table_ready_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_rows = destination.get_table_rows().await;
    let users_table_copied_rows = table_rows.get(&users_table_id).map_or(0, Vec::len);
    let orders_table_copied_rows = table_rows.get(&orders_table_id).map_or(0, Vec::len);
    assert_eq!(users_table_copied_rows, expected_users_copied_rows);
    assert_eq!(orders_table_copied_rows, expected_orders_copied_rows);
    // We always expect the method to be called since the downstream table
    // should be created nonetheless.
    assert_eq!(destination.write_table_rows_called().await, 2);

    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    assert_eq!(grouped_events.get(&(EventType::Insert, users_table_id)).unwrap().len(), 1);
    assert_eq!(grouped_events.get(&(EventType::Insert, orders_table_id)).unwrap().len(), 1);
}

/// Verifies that resetting a table during an active copy is overwritten by the
/// active worker.
///
/// Real-time resets are not supported yet: the active worker currently owns a
/// separate in-memory state and can overwrite the stored `Init` state when it
/// advances. Supporting resets without restarting the pipeline requires
/// coordinating the reset with that worker and changing this expectation so a
/// fresh copy drops the existing destination table.
#[tokio::test(flavor = "multi_thread")]
async fn reset_during_active_copy_is_overwritten_by_active_worker() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;
    insert_users_data(&mut database, &database_schema.users_schema().name, 1..=1).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let held_write = destination.hold_next(FaultyOp::WriteTableRows).await;

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let table_sync_done_notify =
        store.notify_on_table_state_type(table_id, TableStateType::SyncDone).await;

    pipeline.start().await.unwrap();

    held_write.wait_reached().await;

    store.reset_table_state(table_id).await.unwrap();

    held_write.release_ok();

    // The still-active worker owns the final state transition.
    table_sync_done_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    assert!(matches!(
        store.get_table_state(table_id).await.unwrap(),
        Some(TableState::SyncDone { .. })
    ));
    assert!(!destination.was_table_dropped_for_copy(table_id).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_replicates_many_rows_with_parallel_connections() {
    init_test_tracing();

    let database = spawn_source_database().await;

    let table_name = test_table_name("large_table");
    let table_id = database
        .create_table(table_name.clone(), true, &[("value", "int4 not null")])
        .await
        .unwrap();

    let publication_name = format!("pub_{}", random::<u32>());
    database
        .create_publication(&publication_name, std::slice::from_ref(&table_name))
        .await
        .unwrap();

    let total_rows: i64 = 100000;
    let rows_affected = database
        .insert_generate_series(table_name.clone(), &["value"], 1, total_rows, 1)
        .await
        .unwrap();
    assert_eq!(rows_affected, total_rows as u64);

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        publication_name,
        store.clone(),
        destination.clone(),
    )
    .with_max_copy_connections_per_table(100)
    .with_batch_config(BatchConfig {
        max_fill_ms: 1000,
        memory_budget_ratio: 0.2,
        max_bytes: NonZeroU64::new(8 * 1024 * 1024).unwrap(),
    })
    .build();

    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_rows = destination.get_table_rows().await;
    let copied_rows = table_rows.get(&table_id).map_or(0, Vec::len);
    assert_eq!(copied_rows, total_rows as usize);
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_with_row_filter_and_parallel_connections() {
    init_test_tracing();

    let database = spawn_source_database().await;

    let table_name = test_table_name("filtered_table");
    let table_id =
        database.create_table(table_name.clone(), true, &[("age", "int4 not null")]).await.unwrap();

    let publication_name = format!("pub_{}", random::<u32>());
    database
        .run_sql(&format!(
            "create publication {} for table {} where (age >= 18)",
            quote_identifier(&publication_name),
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let total_rows: i64 = 10000;
    let rows_affected = database
        .insert_generate_series(table_name.clone(), &["age"], 1, total_rows, 1)
        .await
        .unwrap();
    assert_eq!(rows_affected, total_rows as u64);

    // Only rows with age >= 18 should be replicated (18..=10000 = 9983 rows).
    let expected_rows = (total_rows - 18 + 1) as usize;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        publication_name,
        store.clone(),
        destination.clone(),
    )
    .with_max_copy_connections_per_table(100)
    .with_batch_config(BatchConfig {
        max_fill_ms: 1000,
        memory_budget_ratio: 0.2,
        max_bytes: BatchConfig::DEFAULT_MAX_BYTES,
    })
    .build();

    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_rows = destination.get_table_rows().await;
    let copied_rows = table_rows.get(&table_id).map_or(0, Vec::len);
    assert_eq!(copied_rows, expected_rows);
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_streams_using_schemas_stored_during_copy() {
    init_test_tracing();
    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::Both).await;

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

    pipeline.start().await.unwrap();

    users_sync_complete_notify.notified().await;
    orders_sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let mut expected_users_schema = database_schema.users_schema();
    expected_users_schema.column_schemas[0].default_expression =
        Some("nextval('test.users_id_seq'::regclass)".to_owned());
    let mut expected_orders_schema = database_schema.orders_schema();
    expected_orders_schema.column_schemas[0].default_expression =
        Some("nextval('test.orders_id_seq'::regclass)".to_owned());

    let table_schemas = store.latest_table_schemas().await;
    assert_eq!(table_schemas.len(), 2);
    assert_eq!(*table_schemas.get(&expected_users_schema.id).unwrap(), expected_users_schema);
    assert_eq!(*table_schemas.get(&expected_orders_schema.id).unwrap(), expected_orders_schema);

    // Reuse the store so the second pipeline can restore the schemas from copy.
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    pipeline.start().await.unwrap();

    let insert_events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Insert, database_schema.users_schema().id, 1),
            EventCondition::TableCount(EventType::Insert, database_schema.orders_schema().id, 1),
        ])
        .await;

    insert_mock_data(
        &mut database,
        &database_schema.users_schema().name,
        &database_schema.orders_schema().name,
        // 1 element.
        0..=0,
        true,
    )
    .await;

    insert_events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let users_inserts =
        grouped_events.get(&(EventType::Insert, database_schema.users_schema().id)).unwrap();
    let orders_inserts =
        grouped_events.get(&(EventType::Insert, database_schema.orders_schema().id)).unwrap();

    assert_eq!(users_inserts.len(), 1);
    assert_eq!(orders_inserts.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_copy_include_all_tables() {
    run_table_sync_copy_case(|_, _| TableSyncCopyConfig::IncludeAllTables, 1, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_copy_skip_all_tables() {
    run_table_sync_copy_case(|_, _| TableSyncCopyConfig::SkipAllTables, 0, 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_copy_include_only_specified_tables() {
    run_table_sync_copy_case(
        |users_table_id, _| TableSyncCopyConfig::IncludeTables {
            table_ids: vec![users_table_id.into_inner()],
        },
        1,
        0,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_copy_skip_only_specified_tables() {
    run_table_sync_copy_case(
        |users_table_id, _| TableSyncCopyConfig::SkipTables {
            table_ids: vec![users_table_id.into_inner()],
        },
        0,
        1,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_replicates_existing_data() {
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

    pipeline.start().await.unwrap();

    users_sync_complete_notify.notified().await;
    orders_sync_complete_notify.notified().await;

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
async fn empty_tables_are_created_at_destination() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("empty_table");
    let table_id = database
        .create_table(table_name.clone(), true, &[("name", "text"), ("created_at", "timestamp")])
        .await
        .unwrap();

    let publication_name = format!("pub_{}", random::<u32>());
    database
        .run_sql(&format!(
            "create publication {} for table {}",
            quote_identifier(&publication_name),
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let state_store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name,
        state_store.clone(),
        destination.clone(),
    );

    // An empty table has no apply-owned row from which to materialize a local
    // decoder, so its completed handover intentionally remains in SyncDone.
    let table_sync_complete_notify = state_store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_schemas = state_store.latest_table_schemas().await;
    let table_schema = table_schemas.get(&table_id).unwrap();
    assert_eq!(table_schema.id, table_id);
    assert_eq!(table_schema.name, table_name);
    assert_table_schema_columns(
        table_schema,
        &[
            id_column_schema(),
            test_column("name", Type::TEXT, 2, true, false),
            test_column("created_at", Type::TIMESTAMP, 3, true, false),
        ],
    );

    let all_table_rows = destination.get_table_rows().await;
    let empty_vec = vec![];
    let table_rows = all_table_rows.get(&table_id).unwrap_or(&empty_vec);
    assert!(table_rows.is_empty());

    assert_eq!(destination.write_table_rows_called().await, 1);
}

/// Tests that resetting a table's state to Init triggers a table sync that
/// drops the destination table before re-copying data. This ensures no
/// duplicate data after a state reset.
///
/// Test flow:
/// 1. Initial table sync: 5 rows (ids 1-5) written to table_rows for both users
///    and orders
/// 2. CDC phase: 2 rows (ids 6-7) written as events for both tables
/// 3. Reset users table state to Init
/// 4. Insert 3 new rows (ids 100-102) for users only
/// 5. Verify: users has 10 total rows (table_rows + events), orders unchanged
#[tokio::test(flavor = "multi_thread")]
async fn table_sync_drops_destination_table_after_state_reset() {
    init_test_tracing();
    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::Both).await;

    let initial_rows = 5;
    let cdc_rows = 2;
    let new_rows_after_reset = 3;

    insert_mock_data(
        &mut database,
        &database_schema.users_schema().name,
        &database_schema.orders_schema().name,
        1..=initial_rows,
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

    // Register readiness before startup because initial sync may stop at
    // SyncDone. Reset only after the apply worker owns the table so the
    // finishing table-sync worker cannot overwrite the new Init state.
    let users_ready_notify = store
        .notify_on_table_state_type(database_schema.users_schema().id, TableStateType::Ready)
        .await;
    let users_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;
    let orders_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.orders_schema().id).await;

    pipeline.start().await.unwrap();

    users_sync_complete_notify.notified().await;
    orders_sync_complete_notify.notified().await;

    let cdc_events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(
                EventType::Insert,
                database_schema.users_schema().id,
                cdc_rows as u64,
            ),
            EventCondition::TableCount(
                EventType::Insert,
                database_schema.orders_schema().id,
                cdc_rows as u64,
            ),
        ])
        .await;

    insert_mock_data(
        &mut database,
        &database_schema.users_schema().name,
        &database_schema.orders_schema().name,
        (initial_rows + 1)..=(initial_rows + cdc_rows),
        true,
    )
    .await;

    cdc_events_notify.notified().await;
    users_ready_notify.notified().await;

    // Track copy and CDC rows separately because the reset replaces
    // the prior history for the table.
    let table_rows_before = destination.get_table_rows().await;
    let users_rows_before =
        table_rows_before.get(&database_schema.users_schema().id).unwrap().len();
    let orders_rows_before =
        table_rows_before.get(&database_schema.orders_schema().id).unwrap().len();
    assert_eq!(users_rows_before, initial_rows);
    assert_eq!(orders_rows_before, initial_rows);

    let events_before = destination.get_events().await;
    let grouped_events_before = group_events_by_type_and_table_id(&events_before);
    let users_events_before = grouped_events_before
        .get(&(EventType::Insert, database_schema.users_schema().id))
        .unwrap()
        .len();
    let orders_events_before = grouped_events_before
        .get(&(EventType::Insert, database_schema.orders_schema().id))
        .unwrap()
        .len();
    assert_eq!(users_events_before, cdc_rows);
    assert_eq!(orders_events_before, cdc_rows);

    let orders_total_before = orders_rows_before + orders_events_before;

    let expected_users_resync_writes = initial_rows + cdc_rows + new_rows_after_reset;

    // Register waits before resetting state and producing the rows that drive
    // the resync.
    let users_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;
    let users_drop_held = destination.hold_next(FaultyOp::DropTableForCopy).await;
    let all_users_events_notify = destination
        .wait_for_all_events(vec![EventCondition::TableCount(
            EventType::Insert,
            database_schema.users_schema().id,
            expected_users_resync_writes as u64,
        )])
        .await;

    store.reset_table_state(database_schema.users_schema().id).await.unwrap();
    users_drop_held.wait_reached().await;
    users_drop_held.release_ok();

    for id in 100i64..103i64 {
        database
            .insert_values(
                database_schema.users_schema().name.clone(),
                &["id", "name", "age"],
                &[&id, &format!("user_{id}"), &(id as i32)],
            )
            .await
            .unwrap();
    }

    users_sync_complete_notify.notified().await;
    all_users_events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_rows_after = destination.get_table_rows().await;
    let events_after = destination.get_events().await;
    let grouped_events_after = group_events_by_type_and_table_id(&events_after);

    // Dropping users for a fresh copy removes that table's prior history from
    // the wrapper. The replacement writes may be split between copy and
    // streaming events.
    let users_rows = table_rows_after.get(&database_schema.users_schema().id).unwrap().len();
    let users_events = grouped_events_after
        .get(&(EventType::Insert, database_schema.users_schema().id))
        .map_or(0, Vec::len);
    assert_eq!(users_rows + users_events, expected_users_resync_writes);

    // Orders are not resynced, so their cumulative history remains unchanged.
    let orders_rows = table_rows_after.get(&database_schema.orders_schema().id).map_or(0, Vec::len);
    let orders_events = grouped_events_after
        .get(&(EventType::Insert, database_schema.orders_schema().id))
        .map_or(0, Vec::len);
    assert_eq!(orders_rows + orders_events, orders_total_before);

    assert!(destination.was_table_dropped_for_copy(database_schema.users_schema().id).await);
    assert!(!destination.was_table_dropped_for_copy(database_schema.orders_schema().id).await);

    let user_schemas = SchemaStore::get_table_schemas(&store)
        .await
        .unwrap()
        .into_iter()
        .filter(|schema| schema.id == database_schema.users_schema().id)
        .collect::<Vec<_>>();
    assert_eq!(user_schemas.len(), 1);
    assert_eq!(user_schemas[0].snapshot_id, etl::schema::SnapshotId::initial());
}

/// Copies a three-row table that has row-level security enabled, connecting as
/// a role with the documented grants and the given extra attributes.
///
/// Returns the table state after the copy and the number of copied rows.
async fn copy_with_row_level_security(role_attributes: &str) -> (TableState, usize) {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = database_schema.users_schema().id;
    let table_name = database_schema.users_schema().name.clone();
    insert_users_data(&mut database, &table_name, 1..=3).await;

    // Roles are cluster-wide, so give this one a unique name.
    let role = format!("rls_copy_{}", random::<u32>());
    let client = database.client.as_ref().unwrap();
    client
        .batch_execute(&format!(
            "alter table {} enable row level security;
             create role {role} login replication {role_attributes} password 'postgres';
             grant usage on schema test, etl to {role};
             grant select on all tables in schema test to {role};
             grant execute on all functions in schema etl to {role};",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let mut replication_config = database.config.clone();
    replication_config.username = role.clone();
    replication_config.password = Some("postgres".to_owned().into());

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = PipelineBuilder::new(
        replication_config,
        random_pipeline_id(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    )
    .with_run_source_migrations(false)
    .build();

    let settled = store
        .notify_on_table_state(table_id, |state| {
            state.is_errored() || state.as_type().has_completed_table_sync()
        })
        .await;

    pipeline.start().await.unwrap();

    settled.notified().await;

    let state = store.get_table_state(table_id).await.unwrap().unwrap();
    let copied_rows = destination.get_table_rows().await.get(&table_id).map_or(0, Vec::len);

    pipeline.shutdown_and_wait().await.unwrap();
    client.batch_execute(&format!("drop owned by {role}; drop role {role}")).await.unwrap();

    (state, copied_rows)
}

/// A copy that row-level security would filter fails the table instead of
/// completing without the hidden rows.
///
/// PostgreSQL applies row policies to `COPY (select ...)` but not to logical
/// decoding. Without the error, the table would finish its copy empty and only
/// later changes would reach the destination.
#[tokio::test(flavor = "multi_thread")]
async fn copy_fails_when_row_level_security_hides_rows() {
    let (state, copied_rows) = copy_with_row_level_security("").await;

    let TableState::Errored { reason, .. } = state else {
        panic!("the table is {state} with {copied_rows} of 3 rows copied");
    };
    assert!(reason.contains("row-level security"), "{reason}");
}

/// A role with `BYPASSRLS` copies every row of a table that has row-level
/// security enabled.
#[tokio::test(flavor = "multi_thread")]
async fn copy_reads_all_rows_when_role_bypasses_row_level_security() {
    let (state, copied_rows) = copy_with_row_level_security("bypassrls").await;

    assert!(state.as_type().has_completed_table_sync(), "{state:?}");
    assert_eq!(copied_rows, 3);
}
