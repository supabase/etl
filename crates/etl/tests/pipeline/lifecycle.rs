use std::{error::Error, time::Duration};

use etl::{
    destination::Destination,
    error::ErrorKind,
    event::EventType,
    pipeline::{Pipeline, PipelineId},
    store::{TableState, TableStateType},
    test_utils::{
        database::spawn_source_database,
        event::{EventCondition, group_events_by_type_and_table_id},
        faults::{FaultAction, FaultyOp},
        memory_destination::MemoryDestination,
        notify::DEFAULT_NOTIFY_TIMEOUT,
        pipeline::{create_pipeline, random_pipeline_id, wait_for_pipeline_error},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{
            TableSelection, insert_mock_data, insert_users_data, setup_test_database_schema,
        },
    },
};
use etl_config::shared::PipelineConfig;
use etl_postgres::{slots::EtlReplicationSlot, tokio::test_utils::PgDatabase};
use etl_telemetry::tracing::init_test_tracing;
use futures::FutureExt;
use tokio::time::sleep;

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_rejects_second_start_before_destination_startup() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id: PipelineId = "03dg2o5teb2eucxr9ggh3uie6".parse().unwrap();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id,
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let table_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    destination
        .inject_fault(
            FaultyOp::Startup,
            FaultAction::reject(
                ErrorKind::DestinationError,
                "Second destination startup should not run",
            ),
        )
        .await;

    let second_start_result = pipeline.start().await;
    pipeline.shutdown_and_wait().await.unwrap();

    let err = second_start_result.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidState);
}

/// Shutdown requested before startup must reach workers created afterward.
#[tokio::test(flavor = "multi_thread")]
async fn pipeline_preserves_shutdown_requested_before_start() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id(),
        database_schema.publication_name(),
        store,
        destination.clone(),
    );

    pipeline.shutdown();
    pipeline.start().await.unwrap();
    pipeline.wait().await.unwrap();

    assert!(destination.shutdown_called().await);
}

/// Shutdown interrupts either worker's slot creation while an unrelated
/// transaction still holds the snapshot boundary, and restart copies its row.
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_interrupts_worker_slot_creation() {
    for existing_apply_slot in [false, true] {
        let mut database = spawn_source_database().await;
        let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
        let observer = PgDatabase::try_connect(database.config.clone()).await.unwrap();
        let client = observer.client.as_ref().unwrap();
        let pipeline_id = random_pipeline_id();
        let apply_slot: String =
            EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
        if existing_apply_slot {
            client
                .query(
                    "select * from pg_create_logical_replication_slot($1, 'pgoutput')",
                    &[&apply_slot],
                )
                .await
                .unwrap();
        }
        let waiting_slot: String = if existing_apply_slot {
            EtlReplicationSlot::for_table_sync_worker(&pipeline_id, schema.users_schema().id)
                .try_into()
                .unwrap()
        } else {
            apply_slot
        };
        let store = TestStore::new();
        let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
        let mut pipeline = create_pipeline(
            &database.config,
            pipeline_id.as_str(),
            schema.publication_name(),
            store.clone(),
            destination.clone(),
        );
        let mut transaction = database.begin_transaction().await;
        insert_users_data(&mut transaction, &schema.users_schema().name, 1..=1).await;
        pipeline.start().await.unwrap();

        tokio::time::timeout(DEFAULT_NOTIFY_TIMEOUT, async {
            loop {
                let row = client
                    .query_one(
                        "select exists(select 1 from pg_stat_activity where datname = \
                         current_database() and backend_type = 'walsender' and query ilike \
                         '%create_replication_slot%' and query like '%' || $1 || '%' and \
                         wait_event_type = 'Lock')",
                        &[&waiting_slot],
                    )
                    .await
                    .unwrap();
                if row.get::<_, bool>(0) {
                    break;
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();

        tokio::time::timeout(DEFAULT_NOTIFY_TIMEOUT, pipeline.shutdown_and_wait())
            .await
            .unwrap()
            .unwrap();
        assert!(destination.shutdown_called().await);
        transaction.commit_transaction().await;

        let mut pipeline = create_pipeline(
            &database.config,
            pipeline_id.as_str(),
            schema.publication_name(),
            store.clone(),
            destination.clone(),
        );
        let synced = store.notify_on_table_sync_complete(schema.users_schema().id).await;
        pipeline.start().await.unwrap();

        synced.notified().await;
        pipeline.shutdown_and_wait().await.unwrap();
        assert_eq!(destination.get_table_rows().await[&schema.users_schema().id].len(), 1);
    }
}

/// Cancelling initialization still allows destination teardown and reports its
/// failures without ever starting replication workers.
#[tokio::test(flavor = "multi_thread")]
async fn cancelled_startup_shuts_down_destination() {
    let database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let startup_hold = destination.hold_next(FaultyOp::Startup).await;
    destination
        .inject_fault(
            FaultyOp::Shutdown,
            FaultAction::fail_after_write(ErrorKind::DestinationError, "Test shutdown failure"),
        )
        .await;
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id(),
        schema.publication_name(),
        store,
        destination.clone(),
    );

    let mut startup = Box::pin(pipeline.start());
    tokio::select! {
        result = &mut startup => panic!("Startup completed before release: {result:?}"),

        _ = startup_hold.wait_reached() => {}
    }
    // Drop the initialization future before borrowing the pipeline for cleanup.
    drop(startup);
    let error = pipeline.shutdown_and_wait().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DestinationError);
    assert!(destination.shutdown_called().await);
    assert_eq!(destination.write_table_rows_called().await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_shutdown_calls_destination_shutdown() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;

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

    let table_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    // Shutdown should not have been called yet.
    assert!(!destination.shutdown_called().await);

    pipeline.shutdown();
    pipeline.wait().await.unwrap();

    assert!(destination.shutdown_called().await);
}

/// The owner can request shutdown while waiting and receives teardown errors.
#[tokio::test(flavor = "multi_thread")]
async fn pipeline_shutdown_while_waiting_propagates_destination_error() {
    let database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id(),
        schema.publication_name(),
        store.clone(),
        destination.clone(),
    );
    let synced = store.notify_on_table_sync_complete(schema.users_schema().id).await;
    pipeline.start().await.unwrap();

    synced.notified().await;
    destination
        .inject_fault(
            FaultyOp::Shutdown,
            FaultAction::fail_after_write(ErrorKind::DestinationError, "Test shutdown failure"),
        )
        .await;

    let waiting = pipeline.wait();
    tokio::pin!(waiting);
    assert!(waiting.as_mut().now_or_never().is_none());
    pipeline.shutdown();
    let error = waiting.await.unwrap_err();

    assert!(error.kinds().contains(&ErrorKind::DestinationError));
    assert!(destination.shutdown_called().await);
    assert_eq!(pipeline.wait().await.unwrap_err().kind(), ErrorKind::InvalidState);
}

/// Apply failure skips a stalled destination shutdown even if the caller
/// retains the pipeline after waiting.
#[tokio::test(flavor = "multi_thread")]
async fn pipeline_failure_returns_without_destination_teardown() {
    let mut database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id(),
        schema.publication_name(),
        store.clone(),
        destination.clone(),
    );
    let copied = store.notify_on_table_sync_complete(schema.users_schema().id).await;
    let ready =
        store.notify_on_table_state_type(schema.users_schema().id, TableStateType::Ready).await;
    pipeline.start().await.unwrap();

    copied.notified().await;
    insert_users_data(&mut database, &schema.users_schema().name, 1..=1).await;
    ready.notified().await;

    let held_shutdown = destination.hold_next(FaultyOp::Shutdown).await;
    destination
        .inject_fault(
            FaultyOp::WriteEvents,
            FaultAction::reject(ErrorKind::DestinationError, "Test apply failure"),
        )
        .await;
    insert_users_data(&mut database, &schema.users_schema().name, 2..=2).await;

    let error = wait_for_pipeline_error(&pipeline).await;
    assert_eq!(error.kind(), ErrorKind::DestinationError);
    assert!(!destination.shutdown_called().await);
    assert_eq!(pipeline.wait().await.unwrap_err().kind(), ErrorKind::InvalidState);
    assert_eq!(pipeline.start().await.unwrap_err().kind(), ErrorKind::InvalidState);

    // Destination-owned resources retain their explicit teardown contract.
    held_shutdown.release_ok();
    destination.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_processes_concurrent_inserts_during_startup() {
    init_test_tracing();
    let database = spawn_source_database().await;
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

    let rows_to_insert = 10;

    // Register startup and Ready notifications before starting the pipeline so
    // we do not miss state transitions or events that happen during startup.
    // `notify_on_*` and `wait_for_*` only fire on updates that occur after
    // registration. Every concurrent row may be consumed by table sync, so
    // completion does not require an apply-owned row that would advance
    // SyncDone to Ready.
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

    // Wait for all rows to be processed (either as table copy or streaming
    // inserts), requiring the expected count for each table.
    let all_events_notify = destination
        .wait_for_all_events(vec![
            EventCondition::TableCount(
                EventType::Insert,
                database_schema.users_schema().id,
                rows_to_insert as u64,
            ),
            EventCondition::TableCount(
                EventType::Insert,
                database_schema.orders_schema().id,
                rows_to_insert as u64,
            ),
        ])
        .await;

    // Start the pipeline only after all notifications are registered so we
    // cannot miss fast SyncDone transitions on CI.
    pipeline.start().await.unwrap();

    // This creates a race condition where some rows may be captured during
    // table copy and others during streaming replication.
    let users_table_name = database_schema.users_schema().name.clone();
    let orders_table_name = database_schema.orders_schema().name.clone();
    let mut duplicate_database = database.duplicate().await;

    let insert_handle = tokio::spawn(async move {
        insert_mock_data(
            &mut duplicate_database,
            &users_table_name,
            &orders_table_name,
            1..=rows_to_insert,
            true,
        )
        .await;

        duplicate_database
    });

    users_sync_complete_notify.notified().await;
    orders_sync_complete_notify.notified().await;
    all_events_notify.notified().await;

    // Reuse the insert task's connection for updates and deletes.
    let duplicate_database = insert_handle.await.unwrap();

    // Validate that the sum of table rows (from copy) + insert events (from
    // streaming) equals expected count.
    let table_rows = destination.get_table_rows().await;
    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);

    let users_copied_rows = table_rows.get(&database_schema.users_schema().id).map_or(0, Vec::len);
    let users_insert_events = grouped_events
        .get(&(EventType::Insert, database_schema.users_schema().id))
        .map_or(0, Vec::len);
    let total_users = users_copied_rows + users_insert_events;

    let orders_copied_rows =
        table_rows.get(&database_schema.orders_schema().id).map_or(0, Vec::len);
    let orders_insert_events = grouped_events
        .get(&(EventType::Insert, database_schema.orders_schema().id))
        .map_or(0, Vec::len);
    let total_orders = orders_copied_rows + orders_insert_events;

    assert_eq!(total_users, rows_to_insert);
    assert_eq!(total_orders, rows_to_insert);

    // Every startup insert may have been consumed by table sync, leaving no
    // apply-owned row from which to materialize a local decoder. If a row
    // crossed the ownership boundary, the table may already be Ready.
    let states = store.table_states().await;
    assert!(matches!(
        states.get(&database_schema.users_schema().id),
        Some(TableState::SyncDone { .. } | TableState::Ready)
    ));
    assert!(matches!(
        states.get(&database_schema.orders_schema().id),
        Some(TableState::SyncDone { .. } | TableState::Ready)
    ));

    let rows_to_update = 5;
    let rows_to_delete = 3;
    let users_table_name = database_schema.users_schema().name.clone();
    let orders_table_name = database_schema.orders_schema().name.clone();

    // The first apply-owned update restores each stored SyncDone decoder. The
    // Ready notifications are already armed; register the update/delete event
    // notification before producing that DML.
    let updates_deletes_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(
                EventType::Update,
                database_schema.users_schema().id,
                rows_to_update as u64,
            ),
            EventCondition::TableCount(
                EventType::Update,
                database_schema.orders_schema().id,
                rows_to_update as u64,
            ),
            EventCondition::TableCount(
                EventType::Delete,
                database_schema.users_schema().id,
                rows_to_delete as u64,
            ),
            EventCondition::TableCount(
                EventType::Delete,
                database_schema.orders_schema().id,
                rows_to_delete as u64,
            ),
        ])
        .await;

    let update_delete_handle = tokio::spawn(async move {
        // Update rows 1-5 for both tables.
        for i in 1..=rows_to_update {
            duplicate_database
                .update_with_expressions(
                    users_table_name.clone(),
                    &["age = age + 100"],
                    &["id"],
                    &[&i.to_string()],
                    " and ",
                )
                .await
                .unwrap();

            duplicate_database
                .update_with_expressions(
                    orders_table_name.clone(),
                    &["description = description || '_updated'"],
                    &["id"],
                    &[&i.to_string()],
                    " and ",
                )
                .await
                .unwrap();
        }

        // Delete rows 6-8 for both tables.
        for i in 6..=(6 + rows_to_delete - 1) {
            duplicate_database
                .delete_values(users_table_name.clone(), &["id"], &[&i.to_string()], " and ")
                .await
                .unwrap();

            duplicate_database
                .delete_values(orders_table_name.clone(), &["id"], &[&i.to_string()], " and ")
                .await
                .unwrap();
        }
    });

    updates_deletes_notify.notified().await;
    users_ready_notify.notified().await;
    orders_ready_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    update_delete_handle.await.unwrap();

    // Validate that both tables are in Ready state.
    let states = store.table_states().await;
    assert_eq!(states.get(&database_schema.users_schema().id), Some(&TableState::Ready));
    assert_eq!(states.get(&database_schema.orders_schema().id), Some(&TableState::Ready));

    // Validate the update and delete events were received correctly.
    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);

    let users_updates = grouped_events
        .get(&(EventType::Update, database_schema.users_schema().id))
        .map_or(0, Vec::len);
    let users_deletes = grouped_events
        .get(&(EventType::Delete, database_schema.users_schema().id))
        .map_or(0, Vec::len);

    let orders_updates = grouped_events
        .get(&(EventType::Update, database_schema.orders_schema().id))
        .map_or(0, Vec::len);
    let orders_deletes = grouped_events
        .get(&(EventType::Delete, database_schema.orders_schema().id))
        .map_or(0, Vec::len);

    assert_eq!(users_updates, rows_to_update);
    assert_eq!(users_deletes, rows_to_delete);
    assert_eq!(orders_updates, rows_to_update);
    assert_eq!(orders_deletes, rows_to_delete);
}

/// Unsupported IDs fail before migrations, connections, or destination startup.
#[tokio::test]
async fn pipeline_id_is_validated_before_startup() {
    for id in ["".to_owned(), "A".to_owned(), "pipeline-example".to_owned(), "a".repeat(29)] {
        let config: PipelineConfig = serde_json::from_value(serde_json::json!({
            "id": id,
            "publication_name": "publication",
            "pg_connection": {
                "host": "127.0.0.1", "port": 0, "name": "postgres", "username": "postgres",
                "tls": { "enabled": false, "trusted_root_certs": "" }
            }
        }))
        .unwrap();
        let store = TestStore::new();
        let destination = MemoryDestination::new(store.clone());
        let mut pipeline = Pipeline::new(config, store, destination);

        let error = pipeline.start().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigError);
        assert!(error.source().unwrap().is::<etl_postgres::slots::PipelineIdError>());
    }
}

/// Direct library callers receive a config error before any source startup
/// work.
#[tokio::test]
async fn pipeline_retry_delay_is_validated_before_startup() {
    for delay_ms in [0, 999, 86_400_001, u64::MAX] {
        let config: PipelineConfig = serde_json::from_value(serde_json::json!({
            "id": "1",
            "publication_name": "publication",
            "table_error_retry_delay_ms": delay_ms,
            "pg_connection": {
                "host": "127.0.0.1", "port": 0, "name": "postgres", "username": "postgres",
                "tls": { "enabled": false, "trusted_root_certs": "" }
            }
        }))
        .unwrap();
        let store = TestStore::new();
        let destination = MemoryDestination::new(store.clone());
        let mut pipeline = Pipeline::new(config, store, destination);

        let err = pipeline.start().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigError);
    }
}

/// Direct library callers receive a typed source TLS error before migrations
/// or connections can start.
#[tokio::test]
async fn pipeline_source_tls_is_validated_before_startup() {
    for trusted_root_certs in ["", " \t\r\n"] {
        let config: PipelineConfig = serde_json::from_value(serde_json::json!({
            "id": "1",
            "publication_name": "publication",
            "pg_connection": {
                "host": "127.0.0.1", "port": 0, "name": "postgres", "username": "postgres",
                "tls": { "enabled": true, "trusted_root_certs": trusted_root_certs }
            }
        }))
        .unwrap();
        let store = TestStore::new();
        let destination = MemoryDestination::new(store.clone());
        let mut pipeline = Pipeline::new(config, store, destination);

        let err = pipeline.start().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigError);
        assert_eq!(
            err.source().unwrap().to_string(),
            "Field `pg_connection.tls.trusted_root_certs` must not be blank when source TLS is \
             enabled"
        );
    }
}

/// Direct library callers receive a typed concurrency error before migrations
/// or source connections can start.
#[tokio::test]
async fn pipeline_copy_concurrency_is_validated_before_startup() {
    for (workers, connections) in [(1, 257), (257, 1), (17, 16), (u16::MAX, u16::MAX)] {
        let config: PipelineConfig = serde_json::from_value(serde_json::json!({
            "id": "1",
            "publication_name": "publication",
            "max_table_sync_workers": workers,
            "max_copy_connections_per_table": connections,
            "pg_connection": {
                "host": "127.0.0.1", "port": 0, "name": "postgres", "username": "postgres",
                "tls": { "enabled": false, "trusted_root_certs": "" }
            }
        }))
        .unwrap();
        let store = TestStore::new();
        let destination = MemoryDestination::new(store.clone());
        let mut pipeline = Pipeline::new(config, store, destination);

        let err = pipeline.start().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigError);
        assert_eq!(
            err.source().unwrap().to_string(),
            "Field `max_copy_connections_per_table` multiplied by `max_table_sync_workers` must \
             not exceed 256"
        );
    }
}
