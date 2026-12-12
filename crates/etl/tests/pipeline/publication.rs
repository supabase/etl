//! Publication membership and filters define the rows and columns the
//! pipeline can replicate. Filter changes can affect a running pipeline,
//! while table discovery is reconciled at startup.

use std::time::Duration;

use etl::{
    data::{Cell, OldTableRow, TableRow, UpdatedTableRow},
    error::ErrorKind,
    event::{Event, EventType},
    postgres::client::PgReplicationClient,
    schema::TableName,
    store::{PostgresStore, StateStore, TableState, TableStateType},
    test_utils::{
        database::{spawn_source_database, test_table_name},
        event::{EventCondition, group_events_by_type_and_table_id},
        memory_destination::MemoryDestination,
        pipeline::{create_pipeline, random_pipeline_id},
        store::{TestStore, wait_for_table_sync_complete},
        test_destination_wrapper::TestDestinationWrapper,
    },
};
use etl_postgres::{
    below_version,
    slots::EtlReplicationSlot,
    tokio::test_utils::ReplicationSlotState,
    version::{POSTGRES_15, POSTGRES_19},
};
use etl_telemetry::tracing::init_test_tracing;
use pg_escape::quote_identifier;
use tokio_postgres::{Client, types::PgLsn};

use crate::support::wait::wait_for_pg_condition;

/// The two operations that can interrupt cleanup of a removed table.
enum CleanupFailure {
    SlotDrop,
    StateDeletion,
}

/// Cancels only the drop of this test's slot, regardless of spacing or
/// identifier quoting. ETL generates the slot name from lowercase letters,
/// digits and underscores.
async fn cancel_slot_drop(client: &Client, slot_name: &str) {
    let pattern = format!(r#"^\s*DROP_REPLICATION_SLOT\s+"?{slot_name}"?(\s|;|$)"#);
    wait_for_pg_condition("startup slot deletion", || async {
        let row = client
            .query_opt(
                "select pg_cancel_backend(pid) from pg_stat_activity
                 where datname = current_database() and state = 'active' and query ~ $1",
                &[&pattern],
            )
            .await?;
        Ok(row.is_some_and(|row| row.get::<_, bool>(0)))
    })
    .await;
}

/// Verifies that a fresh store can finish cleanup after either failure.
async fn assert_removal_cleanup_retries(failure: CleanupFailure) {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let removed_table = test_table_name("removed_table");
    let removed_table_id =
        database.create_table(removed_table.clone(), true, &[("value", "integer")]).await.unwrap();
    let retained_table = test_table_name("retained_table");
    let retained_table_id =
        database.create_table(retained_table.clone(), true, &[("value", "integer")]).await.unwrap();
    let publication = "test_pub_slot_cleanup";
    database
        .create_publication(publication, &[removed_table.clone(), retained_table])
        .await
        .unwrap();
    let pipeline_id = random_pipeline_id();
    let slot_name: String =
        EtlReplicationSlot::for_table_sync_worker(&pipeline_id, removed_table_id)
            .try_into()
            .unwrap();

    // Seed an interrupted copy and use a PostgreSQL store so the retry has
    // to rediscover the table from persisted state after a cold restart.
    let store = PostgresStore::new(pipeline_id.as_str(), database.config.clone()).await.unwrap();
    store.update_table_state(removed_table_id, TableState::DataSync).await.unwrap();
    client
        .query_one("select pg_create_logical_replication_slot($1, 'pgoutput')", &[&slot_name])
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "alter publication {publication} drop table {}",
            removed_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication.to_owned(),
        store.clone(),
        MemoryDestination::new(store),
    );

    match failure {
        CleanupFailure::SlotDrop => {
            let reader = PgReplicationClient::connect(database.config.clone()).await.unwrap();
            let (stream, _) = reader
                .start_logical_replication(publication, &slot_name, PgLsn::from(0), None)
                .await
                .unwrap();

            // Keep the slot occupied until startup observes the cancellation.
            // Releasing it earlier could let the pending drop succeed.
            let (startup, ()) =
                tokio::join!(pipeline.start(), cancel_slot_drop(client, &slot_name));
            assert_eq!(startup.unwrap_err().kind(), ErrorKind::SourceOperationCanceled);

            drop((reader, stream));
            database.wait_for_slot_inactive(&slot_name).await;

            assert_eq!(
                database.get_replication_slot_state(&slot_name).await.unwrap(),
                Some(ReplicationSlotState::Inactive)
            );
        }
        CleanupFailure::StateDeletion => {
            // Reject the store transaction after PostgreSQL has dropped the
            // slot so the next startup must tolerate an absent slot.
            client
                .batch_execute(
                    "create function reject_state_deletion() returns trigger language plpgsql as \
                     $$
                     begin
                         raise exception 'injected state deletion failure';
                     end;
                     $$;
                     create trigger reject_state_deletion before delete on etl.replication_state
                     for each row execute function reject_state_deletion()",
                )
                .await
                .unwrap();

            let error = pipeline.start().await.unwrap_err();

            assert_eq!(error.kind(), ErrorKind::SourceQueryFailed);
            assert_eq!(database.get_replication_slot_state(&slot_name).await.unwrap(), None);

            database
                .run_sql("drop trigger reject_state_deletion on etl.replication_state")
                .await
                .unwrap();
        }
    }

    pipeline.shutdown_and_wait().await.unwrap();

    let store = PostgresStore::new(pipeline_id.as_str(), database.config.clone()).await.unwrap();
    assert_eq!(store.get_table_state(removed_table_id).await.unwrap(), Some(TableState::DataSync));

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication.to_owned(),
        store.clone(),
        MemoryDestination::new(store.clone()),
    );

    pipeline.start().await.unwrap();
    wait_for_table_sync_complete(&store, retained_table_id, Duration::from_secs(30)).await.unwrap();
    pipeline.shutdown_and_wait().await.unwrap();

    assert_eq!(database.get_replication_slot_state(&slot_name).await.unwrap(), None);
    assert!(store.get_table_state(removed_table_id).await.unwrap().is_none());
}

/// Changing a row filter affects CDC without reconciling previously copied
/// rows.
#[tokio::test(flavor = "multi_thread")]
async fn publication_row_filter_changes_apply_without_restart() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    if below_version!(database.server_version(), POSTGRES_15) {
        return;
    }

    let table_name = test_table_name("filtered_rows");
    let table_id = database
        .create_table(table_name.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();
    let table = table_name.as_quoted_identifier();
    client
        .batch_execute(&format!(
            "alter table {table} replica identity full;
             insert into {table} (id, value) values (1, 10), (2, 20), (3, 30), (4, 40);
             create publication filtered_pub for table {table} where (value >= 20)"
        ))
        .await
        .unwrap();

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id(),
        "filtered_pub".to_owned(),
        store.clone(),
        destination.clone(),
    );

    let sync_complete = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    sync_complete.notified().await;

    // The new predicate includes an uncopied row and excludes two copied rows.
    let changes_complete = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Insert, table_id, 1),
            EventCondition::TableCount(EventType::Update, table_id, 1),
            EventCondition::TableCount(EventType::Delete, table_id, 1),
        ])
        .await;

    client
        .batch_execute(&format!(
            "alter publication filtered_pub set table {table} where (value < 30);
             begin;
             update {table} set value = 11 where id = 1;
             update {table} set value = 30 where id = 2;
             update {table} set value = 50 where id = 4;
             update {table} set value = 20 where id = 3;
             commit"
        ))
        .await
        .unwrap();

    changes_complete.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let row = |id, value| TableRow::new(vec![Cell::I64(id), Cell::I32(value)]);
    let mut copied_rows = destination.get_table_rows().await.remove(&table_id).unwrap();
    copied_rows.sort_by_key(|row| match row.values()[0] {
        Cell::I64(id) => id,
        _ => unreachable!(),
    });
    assert_eq!(copied_rows, vec![row(2, 20), row(3, 30), row(4, 40)]);

    let events = destination.get_events().await;
    let changes: Vec<_> = events
        .iter()
        .filter(|event| event.has_table_id(&table_id))
        .filter(|event| matches!(event, Event::Insert(_) | Event::Update(_) | Event::Delete(_)))
        .collect();
    let [Event::Update(update), Event::Delete(exit), Event::Insert(entry)] = changes.as_slice()
    else {
        panic!("Expected the filtered update, delete, insert sequence");
    };
    assert_eq!(update.updated_table_row, UpdatedTableRow::Full(row(1, 11)));
    assert_eq!(exit.old_table_row, Some(OldTableRow::Full(row(2, 20))));
    assert_eq!(entry.table_row, row(3, 20));
}

/// Verifies copy and CDC for a database-wide publication with an exclusion.
#[tokio::test(flavor = "multi_thread")]
async fn pipeline_respects_publication_table_exclusions() {
    init_test_tracing();
    let database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_19) {
        eprintln!("Skipping test: PostgreSQL 19+ required for publication exclusions");
        return;
    }

    let published = test_table_name("published");
    let published_id =
        database.create_table(published.clone(), true, &[("value", "int4")]).await.unwrap();
    let published_in_public = TableName::new("public".to_owned(), "published".to_owned());
    let published_in_public_id = database
        .create_table(published_in_public.clone(), true, &[("value", "int4")])
        .await
        .unwrap();
    let excluded = test_table_name("excluded");
    let excluded_id =
        database.create_table(excluded.clone(), true, &[("value", "int4")]).await.unwrap();
    let publication_name = "test_pub_exclusions";
    database
        .run_sql(&format!(
            "create publication {publication_name} for all tables except (table {})",
            excluded.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database.insert_values(published.clone(), &["value"], &[&1]).await.unwrap();
    database.insert_values(published_in_public.clone(), &["value"], &[&2]).await.unwrap();
    database.insert_values(excluded.clone(), &["value"], &[&2]).await.unwrap();

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );
    let sync_complete = store.notify_on_table_sync_complete(published_id).await;
    let public_sync_complete = store.notify_on_table_sync_complete(published_in_public_id).await;

    pipeline.start().await.unwrap();

    sync_complete.notified().await;
    public_sync_complete.notified().await;

    let insert = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Insert, published_id, 1),
            EventCondition::TableCount(EventType::Insert, published_in_public_id, 1),
        ])
        .await;

    database.insert_values(excluded, &["value"], &[&3]).await.unwrap();
    database.insert_values(published, &["value"], &[&4]).await.unwrap();
    database.insert_values(published_in_public, &["value"], &[&5]).await.unwrap();

    insert.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    let copied_rows = destination.get_table_rows().await;
    assert_eq!(copied_rows.get(&published_id).unwrap().len(), 1);
    assert_eq!(copied_rows.get(&published_in_public_id).unwrap().len(), 1);
    assert!(!copied_rows.contains_key(&excluded_id));

    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);
    assert_eq!(grouped.get(&(EventType::Insert, published_id)).unwrap().len(), 1);
    assert_eq!(grouped.get(&(EventType::Insert, published_in_public_id)).unwrap().len(), 1);
    assert!(!grouped.contains_key(&(EventType::Insert, excluded_id)));
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_discovers_new_tables_and_cleans_up_dropped_table_state() {
    init_test_tracing();

    let database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for FOR TABLES IN SCHEMA");
        return;
    }

    let table_1 = test_table_name("table_1");
    let table_1_id =
        database.create_table(table_1.clone(), true, &[("value", "int4 not null")]).await.unwrap();
    let table_2 = test_table_name("table_2");
    let table_2_id =
        database.create_table(table_2.clone(), true, &[("value", "int4 not null")]).await.unwrap();

    let publication_name = "test_pub_cleanup";
    database.create_publication_for_all(publication_name, Some(&table_1.schema)).await.unwrap();

    database.insert_values(table_2.clone(), &["value"], &[&0]).await.unwrap();

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );

    let table_1_sync_complete_notify = store.notify_on_table_sync_complete(table_1_id).await;
    let table_2_sync_complete_notify = store.notify_on_table_sync_complete(table_2_id).await;

    pipeline.start().await.unwrap();

    table_1_sync_complete_notify.notified().await;
    table_2_sync_complete_notify.notified().await;

    let inserts_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Insert, table_1_id, 1),
            EventCondition::TableCount(EventType::Insert, table_2_id, 1),
        ])
        .await;

    database.insert_values(table_1.clone(), &["value"], &[&1]).await.unwrap();
    database.insert_values(table_2.clone(), &["value"], &[&1]).await.unwrap();

    inserts_notify.notified().await;

    database
        .client
        .as_ref()
        .unwrap()
        .execute(&format!("drop table {}", table_2.as_quoted_identifier()), &[])
        .await
        .unwrap();

    // Dropping the published table must still permit a clean shutdown.
    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);
    let table_1_inserts = grouped.get(&(EventType::Insert, table_1_id)).cloned().unwrap();
    assert_eq!(table_1_inserts.len(), 1);
    let table_2_inserts = grouped.get(&(EventType::Insert, table_2_id)).cloned().unwrap();
    assert_eq!(table_2_inserts.len(), 1);

    let table_3 = test_table_name("table_3");
    let table_3_id =
        database.create_table(table_3.clone(), true, &[("value", "int4 not null")]).await.unwrap();

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );

    let table_3_sync_complete_notify = store.notify_on_table_sync_complete(table_3_id).await;

    pipeline.start().await.unwrap();

    table_3_sync_complete_notify.notified().await;

    let inserts_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Insert, table_1_id, 2),
            EventCondition::TableCount(EventType::Insert, table_3_id, 1),
        ])
        .await;

    database.insert_values(table_1.clone(), &["value"], &[&2]).await.unwrap();
    database.insert_values(table_3.clone(), &["value"], &[&1]).await.unwrap();

    inserts_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let states = store.table_states().await;
    assert!(states.contains_key(&table_1_id));
    assert!(!states.contains_key(&table_2_id));
    assert!(states.contains_key(&table_3_id));
    assert_eq!(
        destination.get_table_rows().await[&table_2_id],
        vec![TableRow::new(vec![Cell::I64(1), Cell::I32(0)])]
    );

    let table_2_slot_name: String =
        EtlReplicationSlot::for_table_sync_worker(&pipeline_id, table_2_id).try_into().unwrap();
    let slot_state = database.get_replication_slot_state(&table_2_slot_name).await.unwrap();
    assert_eq!(slot_state, None);

    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);
    let table_1_inserts = grouped.get(&(EventType::Insert, table_1_id)).cloned().unwrap();
    assert_eq!(table_1_inserts.len(), 2);
    let table_3_inserts = grouped.get(&(EventType::Insert, table_3_id)).cloned().unwrap();
    assert_eq!(table_3_inserts.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_retries_slot_cleanup_for_table_removed_from_publication() {
    assert_removal_cleanup_retries(CleanupFailure::SlotDrop).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_retries_state_deletion_after_slot_was_dropped() {
    assert_removal_cleanup_retries(CleanupFailure::StateDeletion).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_for_all_tables_in_schema_ignores_new_tables_until_restart() {
    init_test_tracing();

    let database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for FOR TABLES IN SCHEMA");
        return;
    }

    let table_1 = test_table_name("table_1");
    let table_1_id =
        database.create_table(table_1.clone(), true, &[("name", "text not null")]).await.unwrap();
    database.insert_values(table_1.clone(), &["name"], &[&"test_name_1".to_owned()]).await.unwrap();

    let publication_name = "test_pub_all_schema";
    database.create_publication_for_all(publication_name, Some(&table_1.schema)).await.unwrap();

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );

    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_1_id).await;
    let table_ready_notify =
        store.notify_on_table_state_type(table_1_id, TableStateType::Ready).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    let insert_events_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_1_id, 1)])
        .await;

    database.insert_values(table_1.clone(), &["name"], &[&"test_name_2".to_owned()]).await.unwrap();

    insert_events_notify.notified().await;
    table_ready_notify.notified().await;

    let table_2 = test_table_name("table_2");
    let table_2_id =
        database.create_table(table_2.clone(), true, &[("value", "int4 not null")]).await.unwrap();
    database.insert_values(table_2.clone(), &["value"], &[&1_i32]).await.unwrap();

    // A later marker on the ready table proves apply consumed the new table's
    // WAL.
    let marker_name = "apply_progress_marker";
    let marker_notify = destination
        .notify_on_events(move |events| {
            events.iter().any(|event| {
                matches!(event, Event::Insert(insert)
                    if insert.replicated_table_schema.id() == table_1_id
                        && matches!(insert.table_row.values().get(1), Some(Cell::String(name))
                            if name == marker_name))
            })
        })
        .await;

    database.insert_values(table_1.clone(), &["name"], &[&marker_name]).await.unwrap();

    marker_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_schemas = store.latest_table_schemas().await;
    assert_eq!(table_schemas.len(), 1);
    assert!(table_schemas.contains_key(&table_1_id));
    assert!(!table_schemas.contains_key(&table_2_id));

    let table_rows = destination.get_table_rows().await;
    assert_eq!(table_rows.get(&table_1_id).unwrap().len(), 1);
    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let insert_events = grouped_events.get(&(EventType::Insert, table_1_id)).unwrap();
    assert_eq!(insert_events.len(), 2);

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );

    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_2_id).await;
    let table_ready_notify =
        store.notify_on_table_state_type(table_2_id, TableStateType::Ready).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    let insert_events_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_2_id, 1)])
        .await;

    database.insert_values(table_2.clone(), &["value"], &[&2_i32]).await.unwrap();

    insert_events_notify.notified().await;
    table_ready_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_schemas = store.latest_table_schemas().await;
    assert_eq!(table_schemas.len(), 2);
    assert!(table_schemas.contains_key(&table_1_id));
    assert!(table_schemas.contains_key(&table_2_id));

    let table_rows = destination.get_table_rows().await;
    assert_eq!(table_rows.get(&table_2_id).unwrap().len(), 1);
    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let insert_events = grouped_events.get(&(EventType::Insert, table_2_id)).unwrap();
    assert_eq!(insert_events.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_column_filter_changes_update_snapshots_without_shifting_dml_ordinals() {
    init_test_tracing();
    let database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for column filters");
        return;
    }

    let table_name = test_table_name("users");
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[
                ("name", "text not null"),
                ("age", "integer not null"),
                ("email", "text not null"),
                ("phone", "text not null"),
            ],
        )
        .await
        .unwrap();

    let publication_name = "test_pub".to_owned();
    database
        .run_sql(&format!(
            "create publication {} for table {} (id, name, age)",
            quote_identifier(&publication_name),
            table_name.as_quoted_identifier()
        ))
        .await
        .expect("Failed to create publication with column filter");

    let state_store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        state_store.clone(),
        destination.clone(),
    );

    let table_sync_complete_notify = state_store.notify_on_table_sync_complete(table_id).await;
    let table_ready_notify =
        state_store.notify_on_table_state_type(table_id, TableStateType::Ready).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;

    let insert_events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 1),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
        ])
        .await;

    database
        .run_sql(&format!(
            "insert into {} (name, age, email, phone) values ('Alice', 25, 'alice@example.com', \
             '555-0001')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    insert_events_notify.notified().await;
    table_ready_notify.notified().await;

    database
        .run_sql(&format!(
            "alter publication {publication_name} set table {} (id, name, age, email)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let insert_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 2),
            EventCondition::TableCount(EventType::Insert, table_id, 2),
        ])
        .await;

    database
        .run_sql(&format!(
            "insert into {} (name, age, email, phone) values ('Charlie', 35, \
             'charlie@example.com', '555-0003')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    insert_notify.notified().await;

    database
        .run_sql(&format!(
            "alter publication {publication_name} set table {} (id, name, email)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let insert_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 3),
            EventCondition::TableCount(EventType::Insert, table_id, 3),
        ])
        .await;

    database
        .run_sql(&format!(
            "insert into {} (name, age, email, phone) values ('Diana', 40, 'diana@example.com', \
             '555-0004')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    insert_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let relations = events
        .iter()
        .filter_map(|event| match event {
            Event::Relation(relation) if relation.replicated_table_schema.id() == table_id => {
                Some(relation)
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    let inserts = events
        .iter()
        .filter_map(|event| match event {
            Event::Insert(insert) if insert.replicated_table_schema.id() == table_id => {
                Some(insert)
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(relations.len(), 3);
    assert_eq!(inserts.len(), 3);

    let expected_column_names = [
        vec!["id", "name", "age"],
        vec!["id", "name", "age", "email"],
        vec!["id", "name", "email"],
    ];
    let expected_masks = [vec![1_u8, 1, 1, 0, 0], vec![1, 1, 1, 1, 0], vec![1, 1, 0, 1, 0]];

    for ((relation, expected_names), expected_mask) in
        relations.iter().zip(expected_column_names).zip(expected_masks)
    {
        let column_names = relation
            .replicated_table_schema
            .column_schemas()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(column_names, expected_names);
        assert_eq!(relation.replicated_table_schema.replication_mask().as_slice(), expected_mask);
        assert_eq!(relation.replicated_table_schema.inner().column_schemas.len(), 5);
    }

    let relation_snapshot_ids = relations
        .iter()
        .map(|relation| relation.replicated_table_schema.inner().snapshot_id)
        .collect::<Vec<_>>();
    assert!(relation_snapshot_ids.windows(2).all(|window| window[0] < window[1]));

    // BEGIN consumes ordinal 0. Connection-local Relation messages must not
    // consume ordinals, including after either publication change.
    assert!(inserts.iter().all(|insert| insert.tx_ordinal == 1));
    let insert_snapshot_ids = inserts
        .iter()
        .map(|insert| insert.replicated_table_schema.inner().snapshot_id)
        .collect::<Vec<_>>();
    assert_eq!(insert_snapshot_ids, relation_snapshot_ids);
    let insert_values =
        inserts.iter().map(|insert| insert.table_row.values().to_vec()).collect::<Vec<_>>();
    assert_eq!(
        insert_values,
        vec![
            vec![Cell::I64(1), Cell::String("Alice".to_owned()), Cell::I32(25)],
            vec![
                Cell::I64(2),
                Cell::String("Charlie".to_owned()),
                Cell::I32(35),
                Cell::String("charlie@example.com".to_owned()),
            ],
            vec![
                Cell::I64(3),
                Cell::String("Diana".to_owned()),
                Cell::String("diana@example.com".to_owned()),
            ],
        ]
    );

    let stored_snapshots = state_store.table_schema_snapshots().await;
    let stored_snapshot_ids =
        stored_snapshots[&table_id].iter().map(|(snapshot_id, _)| *snapshot_id).collect::<Vec<_>>();
    assert_eq!(stored_snapshot_ids, vec![relation_snapshot_ids[2]]);
}
