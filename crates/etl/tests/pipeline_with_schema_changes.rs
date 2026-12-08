#![cfg(feature = "test-utils")]

use etl::{
    data::{ArrayCell, Cell, Date},
    error::ErrorKind,
    event::{Event, EventType},
    schema::{ColumnSchema, SnapshotId, TableId, TableSchema},
    store::TableStateType,
    test_utils::{
        database::{spawn_source_database, test_table_name},
        event::{EventCondition, group_events_by_type_and_table_id},
        memory_destination::MemoryDestination,
        notifying_store::NotifyingStore,
        pipeline::{
            create_database_and_sync_done_pipeline_with_table, create_pipeline, random_pipeline_id,
            wait_for_pipeline_error,
        },
        schema::{
            assert_replicated_schema_column_names_types, assert_schema_snapshots_ordering,
            assert_table_schema_column_names_types,
        },
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::create_partitioned_table,
    },
};
use etl_postgres::{
    below_version,
    tokio::test_utils::{TableModification, connect_to_pg_database},
    version::POSTGRES_15,
};
use etl_telemetry::{metrics::init_metrics_handle, tracing::init_test_tracing};
use pg_escape::quote_identifier;
use tokio_postgres::types::Type;

fn get_last_relation_event(events: &[Event], table_id: TableId) -> &Event {
    events
        .iter()
        .rev()
        .find(|e| matches!(e, Event::Relation(r) if r.replicated_table_schema.id() == table_id))
        .expect("no relation events for table")
}

fn get_last_insert_event(events: &[Event], table_id: TableId) -> &Event {
    events
        .iter()
        .rev()
        .find(|e| matches!(e, Event::Insert(i) if i.replicated_table_schema.id() == table_id))
        .expect("no insert events for table")
}

fn assert_column_default_contains<'a>(
    columns: impl IntoIterator<Item = &'a ColumnSchema>,
    column_name: &str,
    fragments: &[&str],
) {
    let column = columns
        .into_iter()
        .find(|column| column.name == column_name)
        .unwrap_or_else(|| panic!("expected column {column_name}"));
    let expression = column
        .default_expression
        .as_deref()
        .unwrap_or_else(|| panic!("expected default expression for column {column_name}"));
    let expression = expression.to_ascii_lowercase();

    for fragment in fragments {
        assert!(expression.contains(&fragment.to_ascii_lowercase()));
    }
}

/// Asserts that cleanup retained only the expected current schema.
fn assert_only_schema_snapshot<'a>(
    snapshots: &'a [(SnapshotId, TableSchema)],
    expected: &[(&str, Type)],
) -> &'a TableSchema {
    assert_eq!(snapshots.len(), 1);
    assert_schema_snapshots_ordering(snapshots, false);

    let (_, schema) = &snapshots[0];
    assert_table_schema_column_names_types(schema, expected);

    schema
}

/// Schema mutation exercised by [`run_relation_schema_change`].
#[derive(Clone, Copy)]
enum RelationSchemaChange {
    AddColumn,
    DropColumn,
    RenameColumn,
    ChangeColumnType,
    ChangeColumnDefault,
    ChangeColumnNullability,
}

/// Verifies that one table-schema mutation produces the matching Relation,
/// decodes the following row, and retains the current schema snapshot.
async fn run_relation_schema_change(change: RelationSchemaChange) {
    init_test_tracing();

    let table_suffix = match change {
        RelationSchemaChange::AddColumn => "schema_add_column",
        RelationSchemaChange::DropColumn => "schema_remove_column",
        RelationSchemaChange::RenameColumn => "schema_rename_column",
        RelationSchemaChange::ChangeColumnType => "schema_change_type",
        RelationSchemaChange::ChangeColumnDefault => "schema_change_default",
        RelationSchemaChange::ChangeColumnNullability => "schema_change_nullability",
    };
    let (database, table_name, table_id, store, destination, pipeline, _pipeline_id, _publication) =
        create_database_and_sync_done_pipeline_with_table(
            table_suffix,
            &[("name", "text not null"), ("age", "integer not null")],
        )
        .await;

    let ready_notify = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 1),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
        ])
        .await;

    let expected_columns = match change {
        RelationSchemaChange::AddColumn => {
            database
                .alter_table(
                    table_name.clone(),
                    &[TableModification::AddColumn { name: "email", data_type: "text not null" }],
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
            vec![
                ("id", Type::INT8),
                ("name", Type::TEXT),
                ("age", Type::INT4),
                ("email", Type::TEXT),
            ]
        }
        RelationSchemaChange::DropColumn => {
            database
                .alter_table(table_name.clone(), &[TableModification::DropColumn { name: "age" }])
                .await
                .unwrap();
            database.insert_values(table_name.clone(), &["name"], &[&"Bob"]).await.unwrap();
            vec![("id", Type::INT8), ("name", Type::TEXT)]
        }
        RelationSchemaChange::RenameColumn => {
            database
                .alter_table(
                    table_name.clone(),
                    &[TableModification::RenameColumn { old_name: "name", new_name: "full_name" }],
                )
                .await
                .unwrap();
            database
                .insert_values(table_name.clone(), &["full_name", "age"], &[&"Carol", &41])
                .await
                .unwrap();
            vec![("id", Type::INT8), ("full_name", Type::TEXT), ("age", Type::INT4)]
        }
        RelationSchemaChange::ChangeColumnType => {
            database
                .alter_table(
                    table_name.clone(),
                    &[TableModification::AlterColumn { name: "age", alteration: "type bigint" }],
                )
                .await
                .unwrap();
            database
                .insert_values(table_name.clone(), &["name", "age"], &[&"Dave", &45_i64])
                .await
                .unwrap();
            vec![("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT8)]
        }
        RelationSchemaChange::ChangeColumnDefault => {
            database
                .alter_table(
                    table_name.clone(),
                    &[TableModification::AlterColumn { name: "age", alteration: "set default 42" }],
                )
                .await
                .unwrap();
            database.insert_values(table_name.clone(), &["name"], &[&"Eve"]).await.unwrap();
            vec![("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4)]
        }
        RelationSchemaChange::ChangeColumnNullability => {
            database
                .alter_table(
                    table_name.clone(),
                    &[TableModification::AlterColumn { name: "age", alteration: "drop not null" }],
                )
                .await
                .unwrap();
            database
                .run_sql(&format!(
                    "insert into {} (name, age) values ('Frank', null)",
                    table_name.as_quoted_identifier()
                ))
                .await
                .unwrap();
            vec![("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4)]
        }
    };

    ready_notify.notified().await;
    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);

    assert_eq!(grouped.get(&(EventType::Relation, table_id)).unwrap().len(), 1);
    assert_eq!(grouped.get(&(EventType::Insert, table_id)).unwrap().len(), 1);

    let Event::Relation(r) = get_last_relation_event(&events, table_id) else {
        panic!("expected relation event");
    };
    assert_replicated_schema_column_names_types(&r.replicated_table_schema, &expected_columns);
    let Event::Insert(i) = get_last_insert_event(&events, table_id) else {
        panic!("expected insert event");
    };
    assert_eq!(i.table_row.values().len(), expected_columns.len());
    match change {
        RelationSchemaChange::ChangeColumnDefault => {
            assert_eq!(i.table_row.values()[2], Cell::I32(42));
        }
        RelationSchemaChange::ChangeColumnNullability => {
            assert_eq!(i.table_row.values()[2], Cell::Null);
        }
        _ => {}
    }
    assert_eq!(
        i.replicated_table_schema.inner().snapshot_id,
        r.replicated_table_schema.inner().snapshot_id
    );

    let relation_age =
        r.replicated_table_schema.column_schemas().find(|column| column.name == "age");
    match change {
        RelationSchemaChange::DropColumn => assert!(relation_age.is_none()),
        RelationSchemaChange::ChangeColumnDefault => {
            assert_eq!(relation_age.unwrap().default_expression.as_deref(), Some("42"));
        }
        RelationSchemaChange::ChangeColumnNullability => {
            assert!(relation_age.unwrap().nullable);
        }
        _ => {}
    }

    let table_schemas = store.get_table_schemas().await;
    let snapshots = table_schemas.get(&table_id).unwrap();
    let stored_schema = assert_only_schema_snapshot(snapshots, &expected_columns);
    let stored_age = stored_schema.column_schemas.iter().find(|column| column.name == "age");
    match change {
        RelationSchemaChange::DropColumn => assert!(stored_age.is_none()),
        RelationSchemaChange::ChangeColumnDefault => {
            assert_eq!(stored_age.unwrap().default_expression.as_deref(), Some("42"));
        }
        RelationSchemaChange::ChangeColumnNullability => {
            assert!(stored_age.unwrap().nullable);
        }
        _ => {}
    }
    assert_eq!(snapshots[0].0, r.replicated_table_schema.inner().snapshot_id);
}

#[tokio::test(flavor = "multi_thread")]
async fn relation_message_updates_when_column_is_added() {
    run_relation_schema_change(RelationSchemaChange::AddColumn).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn relation_message_updates_when_column_is_removed() {
    run_relation_schema_change(RelationSchemaChange::DropColumn).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn relation_message_updates_when_column_is_renamed() {
    run_relation_schema_change(RelationSchemaChange::RenameColumn).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn relation_message_updates_when_column_type_changes() {
    run_relation_schema_change(RelationSchemaChange::ChangeColumnType).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn relation_message_updates_when_column_default_changes() {
    run_relation_schema_change(RelationSchemaChange::ChangeColumnDefault).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn relation_message_updates_when_column_nullability_changes() {
    run_relation_schema_change(RelationSchemaChange::ChangeColumnNullability).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn replayed_table_ddl_emits_ordered_relations_before_any_row() {
    init_test_tracing();

    for explicit_columns in [false, true] {
        let mut database = spawn_source_database().await;
        if explicit_columns && below_version!(database.server_version(), POSTGRES_15) {
            break;
        }

        let name = test_table_name("idle_table_ddl");
        let table_id =
            database.create_table(name.clone(), true, &[("value", "integer")]).await.unwrap();
        let table = name.as_quoted_identifier();
        let column_list = if explicit_columns { " (id, value)" } else { "" };
        let publication = "idle_table_ddl_pub";
        database
            .run_sql(&format!("create publication {publication} for table {table}{column_list}"))
            .await
            .unwrap();

        let store = NotifyingStore::new();
        let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
        let pipeline_id = random_pipeline_id();
        let mut pipeline = create_pipeline(
            &database.config,
            pipeline_id.as_str(),
            publication.to_owned(),
            store.clone(),
            destination.clone(),
        );
        let synced = store.notify_on_table_sync_complete(table_id).await;
        let ready = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;
        let warm = destination
            .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
            .await;

        pipeline.start().await.unwrap();

        synced.notified().await;

        database.run_sql(&format!("insert into {table} (value) values (1)")).await.unwrap();

        warm.notified().await;
        ready.notified().await;

        pipeline.shutdown_and_wait().await.unwrap();

        let previous_events = destination.get_events().await.len();
        let announced = destination
            .wait_for_events(vec![EventCondition::TableCount(EventType::Relation, table_id, 2)])
            .await;
        let insert = destination
            .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 2)])
            .await;

        let ddl = database.begin_transaction().await;
        ddl.run_sql(&format!("alter table {table} add column score integer default 7"))
            .await
            .unwrap();
        ddl.run_sql(&format!("alter table {table} alter column score set default 8"))
            .await
            .unwrap();
        ddl.commit_transaction().await;

        let mut pipeline = create_pipeline(
            &database.config,
            pipeline_id,
            publication.to_owned(),
            store,
            destination.clone(),
        );
        pipeline.start().await.unwrap();
        // There is no row to trigger a real pgoutput relation on this
        // connection.
        announced.notified().await;

        database.run_sql(&format!("insert into {table} (value) values (2)")).await.unwrap();

        insert.notified().await;

        pipeline.shutdown_and_wait().await.unwrap();

        let events = destination.get_events().await;
        let schemas: Vec<_> = events[previous_events..]
            .iter()
            .filter_map(|event| match event {
                Event::Relation(relation) => Some(&relation.replicated_table_schema),
                _ => None,
            })
            .collect();
        assert_eq!(schemas.len(), 2);
        assert!(schemas[0].inner().snapshot_id < schemas[1].inner().snapshot_id);
        for (schema, default) in schemas.iter().zip(["7", "8"]) {
            assert_column_default_contains(&schema.inner().column_schemas, "score", &[default]);
            assert_eq!(schema.replication_mask().as_slice(), &[1, 1, u8::from(!explicit_columns)]);
            assert_eq!(schema.identity_mask().as_slice(), &[1, 0, 0]);
        }
        let Event::Insert(insert) = get_last_insert_event(&events, table_id) else {
            unreachable!("expected insert");
        };
        assert_eq!(insert.replicated_table_schema.inner(), schemas[1].inner());
        assert_eq!(
            insert.replicated_table_schema.replication_mask(),
            schemas[1].replication_mask()
        );
        assert_eq!(insert.tx_ordinal, 1);
    }
}

/// Checks stable snapshots through maintenance and truncate, then new snapshots
/// from no-op DDL before both rows and truncate.
#[tokio::test(flavor = "multi_thread")]
async fn noop_table_ddl_announces_schema_before_insert_and_truncate() {
    init_test_tracing();

    let (database, table_name, table_id, store, destination, pipeline, _, _) =
        create_database_and_sync_done_pipeline_with_table(
            "relationless_noop_schema_changes",
            &[("name", "text not null"), ("age", "integer")],
        )
        .await;

    let ready_notify = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;
    let warm_insert_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    database.insert_values(table_name.clone(), &["name", "age"], &[&"Before", &1]).await.unwrap();

    ready_notify.notified().await;
    warm_insert_notify.notified().await;

    // Maintenance resends metadata while preserving the current snapshot.
    let quoted_table = table_name.as_quoted_identifier();
    let maintenance = [
        format!("analyze {quoted_table}"),
        format!("create index maintenance_name_idx on {quoted_table} (name)"),
        format!("vacuum {quoted_table}"),
    ];
    for (index, command) in maintenance.iter().enumerate() {
        let inserted = destination
            .wait_for_events(vec![EventCondition::TableCount(
                EventType::Insert,
                table_id,
                u64::try_from(index + 2).unwrap(),
            )])
            .await;

        database.run_sql(command).await.unwrap();
        let age = i32::try_from(index + 2).unwrap();
        database
            .insert_values(table_name.clone(), &["name", "age"], &[&"Before", &age])
            .await
            .unwrap();

        inserted.notified().await;
    }

    // Plain truncate also resends metadata without an ETL DDL snapshot.
    let truncated = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Truncate, table_id, 1)])
        .await;

    database.truncate_table(table_name.clone()).await.unwrap();

    truncated.notified().await;

    let insert_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 5)])
        .await;

    // Both commands are no-op DDL: they store schema snapshots but do not
    // invalidate pgoutput's relation cache, so the following insert has no
    // protocol relation.
    database
        .run_sql(&format!(
            "alter table {} owner to current_user",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "alter table {} alter column age drop not null",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database.insert_values(table_name.clone(), &["name", "age"], &[&"Alice", &25]).await.unwrap();

    insert_notify.notified().await;

    // Truncate after no-op DDL still needs a destination schema barrier.
    // pgoutput emits a protocol relation before truncate, unlike insert.
    let truncate_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Truncate, table_id, 2)])
        .await;

    database
        .run_sql(&format!(
            "alter table {} owner to current_user",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database.truncate_table(table_name).await.unwrap();

    truncate_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let mut table_events = events.iter().filter(|event| event.has_table_id(&table_id));

    // The warmup and the three maintenance commands all use the copy decoder.
    for expected_age in 1..=4 {
        let Some(Event::Insert(row)) = table_events.next() else {
            panic!("expected an insert without a preceding schema change");
        };
        assert_eq!(row.replicated_table_schema.inner().snapshot_id, SnapshotId::initial());
        assert_eq!(row.tx_ordinal, 1);
        assert_eq!(row.table_row.values()[2], Cell::I32(expected_age));
    }

    let remaining: Vec<_> = table_events.collect();
    let [
        Event::Truncate(before),
        Event::Relation(first),
        Event::Relation(second),
        Event::Insert(row),
        Event::Relation(third),
        Event::Truncate(after),
    ] = remaining.as_slice()
    else {
        panic!("unexpected schema and row order after maintenance: {remaining:?}");
    };
    let [initial_schema] = before.truncated_tables.as_slice() else {
        panic!("expected to truncate one table");
    };
    let [final_schema] = after.truncated_tables.as_slice() else {
        panic!("expected to truncate one table");
    };
    assert_eq!(initial_schema.inner().snapshot_id, SnapshotId::initial());
    assert_eq!((before.tx_ordinal, row.tx_ordinal, after.tx_ordinal), (1, 1, 1));
    assert_eq!(&row.table_row.values()[1..], &[Cell::String("Alice".to_owned()), Cell::I32(25)]);

    let versions =
        [first, second, third].map(|relation| relation.replicated_table_schema.inner().snapshot_id);
    assert!(
        versions[0] > initial_schema.inner().snapshot_id
            && versions[0] < versions[1]
            && versions[1] < versions[2]
    );
    for (decoder, announced) in [(&row.replicated_table_schema, second), (final_schema, third)] {
        assert_eq!(decoder.inner(), announced.replicated_table_schema.inner());
        assert_eq!(decoder.replication_mask(), initial_schema.replication_mask());
        assert_eq!(decoder.identity_mask(), initial_schema.identity_mask());
        assert_eq!(
            decoder.replication_mask(),
            announced.replicated_table_schema.replication_mask()
        );
        assert_eq!(decoder.identity_mask(), announced.replicated_table_schema.identity_mask());
    }
    let latest = store.get_latest_table_schemas().await;
    assert_eq!(final_schema.inner(), &latest[&table_id]);
}

#[tokio::test(flavor = "multi_thread")]
async fn alter_table_without_dml_stores_schema_snapshot() {
    init_test_tracing();

    let (database, table_name, table_id, store, destination, pipeline, pipeline_id, publication) =
        create_database_and_sync_done_pipeline_with_table(
            "schema_add_column_no_dml",
            &[("name", "text not null"), ("age", "integer not null")],
        )
        .await;

    let schema_applied_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Relation, table_id, 1)])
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

    schema_applied_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_schemas = store.get_table_schemas().await;
    let snapshots = table_schemas.get(&table_id).unwrap();
    // A durable synthetic relation lets the store prune the copy snapshot.
    assert_eq!(snapshots.len(), 1);
    assert_table_schema_column_names_types(
        &snapshots[0].1,
        &[("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4), ("email", Type::TEXT)],
    );

    // We take the relation events count after we applied the schema change so
    // that we can use that for the next assertion.
    let events_before_restart = destination.get_events().await;
    let grouped_events_before_restart = group_events_by_type_and_table_id(&events_before_restart);
    let relation_count_before_restart =
        grouped_events_before_restart.get(&(EventType::Relation, table_id)).map_or(0, Vec::len);

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id,
        publication,
        store.clone(),
        destination.clone(),
    );

    pipeline.start().await.unwrap();

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(
                EventType::Relation,
                table_id,
                (relation_count_before_restart + 1) as u64,
            ),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
        ])
        .await;

    database
        .insert_values(
            table_name.clone(),
            &["name", "age", "email"],
            &[&"Alice", &25, &"alice@example.com"],
        )
        .await
        .unwrap();

    events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);
    assert_eq!(
        grouped.get(&(EventType::Relation, table_id)).unwrap().len(),
        relation_count_before_restart + 1
    );
    assert_eq!(grouped.get(&(EventType::Insert, table_id)).unwrap().len(), 1);

    let Event::Relation(relation) = get_last_relation_event(&events, table_id) else {
        panic!("expected relation event");
    };
    assert_replicated_schema_column_names_types(
        &relation.replicated_table_schema,
        &[("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4), ("email", Type::TEXT)],
    );
    let relation_email_column = relation
        .replicated_table_schema
        .column_schemas()
        .find(|column| column.name == "email")
        .unwrap();
    assert_eq!(
        relation_email_column.default_expression.as_deref(),
        Some("'unknown@example.com'::text")
    );

    let Event::Insert(insert) = get_last_insert_event(&events, table_id) else {
        panic!("expected insert event");
    };
    assert_eq!(insert.table_row.values().len(), 4);
    assert_eq!(
        insert.replicated_table_schema.inner().snapshot_id,
        relation.replicated_table_schema.inner().snapshot_id
    );

    let table_schemas = store.get_table_schemas().await;
    let snapshots = table_schemas.get(&table_id).unwrap();
    assert_only_schema_snapshot(
        snapshots,
        &[("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4), ("email", Type::TEXT)],
    );
    assert_eq!(snapshots[0].0, relation.replicated_table_schema.inner().snapshot_id);
}

#[tokio::test(flavor = "multi_thread")]
async fn default_expressions_round_trip_through_schema_changes_and_defaulted_insert() {
    init_test_tracing();

    let (database, table_name, table_id, store, destination, pipeline, _pipeline_id, _publication) =
        create_database_and_sync_done_pipeline_with_table(
            "schema_default_shapes",
            &[("name", "text not null")],
        )
        .await;

    let ready_notify = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 1),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
        ])
        .await;

    database
        .alter_table(
            table_name.clone(),
            &[
                TableModification::AddColumn {
                    name: "status_text",
                    data_type: "text not null default 'pending'::text",
                },
                TableModification::AddColumn {
                    name: "score",
                    data_type: "integer not null default (10 + 5)",
                },
                TableModification::AddColumn {
                    name: "active",
                    data_type: "boolean not null default true",
                },
                TableModification::AddColumn {
                    name: "created_at",
                    data_type: "timestamptz not null default now()",
                },
                TableModification::AddColumn {
                    name: "created_on",
                    data_type: "date not null default date '2026-01-01'",
                },
                TableModification::AddColumn {
                    name: "payload",
                    data_type: "jsonb not null default jsonb_build_object('source', 'api')",
                },
                TableModification::AddColumn {
                    name: "lower_name",
                    data_type: "text not null default lower('USER'::text)",
                },
                TableModification::AddColumn {
                    name: "label",
                    data_type: "text not null default coalesce(null::text, 'fallback'::text)",
                },
                TableModification::AddColumn {
                    name: "tags",
                    data_type: "text[] not null default array['alpha'::text, 'beta'::text]",
                },
                TableModification::AddColumn {
                    name: "fixed_uuid",
                    data_type: "uuid not null default '00000000-0000-0000-0000-000000000001'::uuid",
                },
                TableModification::AddColumn {
                    name: "expires_at",
                    data_type: "timestamptz not null default (now() + interval '30 days')",
                },
            ],
        )
        .await
        .unwrap();

    database
        .run_sql(&format!(
            "insert into {} (name) values ('Alice')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    ready_notify.notified().await;
    events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);
    assert_eq!(grouped.get(&(EventType::Relation, table_id)).unwrap().len(), 1);
    assert_eq!(grouped.get(&(EventType::Insert, table_id)).unwrap().len(), 1);

    let Event::Relation(relation) = get_last_relation_event(&events, table_id) else {
        panic!("expected relation event");
    };
    assert_replicated_schema_column_names_types(
        &relation.replicated_table_schema,
        &[
            ("id", Type::INT8),
            ("name", Type::TEXT),
            ("status_text", Type::TEXT),
            ("score", Type::INT4),
            ("active", Type::BOOL),
            ("created_at", Type::TIMESTAMPTZ),
            ("created_on", Type::DATE),
            ("payload", Type::JSONB),
            ("lower_name", Type::TEXT),
            ("label", Type::TEXT),
            ("tags", Type::TEXT_ARRAY),
            ("fixed_uuid", Type::UUID),
            ("expires_at", Type::TIMESTAMPTZ),
        ],
    );

    let relation_columns = relation.replicated_table_schema.column_schemas().collect::<Vec<_>>();
    assert_column_default_contains(relation_columns.iter().copied(), "status_text", &["pending"]);
    assert_column_default_contains(relation_columns.iter().copied(), "score", &["10", "5"]);
    assert_column_default_contains(relation_columns.iter().copied(), "active", &["true"]);
    assert_column_default_contains(relation_columns.iter().copied(), "created_at", &["now"]);
    assert_column_default_contains(relation_columns.iter().copied(), "created_on", &["2026-01-01"]);
    assert_column_default_contains(
        relation_columns.iter().copied(),
        "payload",
        &["jsonb_build_object", "source", "api"],
    );
    assert_column_default_contains(
        relation_columns.iter().copied(),
        "lower_name",
        &["lower", "user"],
    );
    assert_column_default_contains(
        relation_columns.iter().copied(),
        "label",
        &["coalesce", "fallback"],
    );
    assert_column_default_contains(
        relation_columns.iter().copied(),
        "tags",
        &["array", "alpha", "beta"],
    );
    assert_column_default_contains(
        relation_columns.iter().copied(),
        "fixed_uuid",
        &["00000000-0000-0000-0000-000000000001"],
    );
    assert_column_default_contains(
        relation_columns.iter().copied(),
        "expires_at",
        &["now", "30 days"],
    );

    let Event::Insert(insert) = get_last_insert_event(&events, table_id) else {
        panic!("expected insert event");
    };
    let values = insert.table_row.values();
    assert_eq!(values.len(), 13);
    assert!(matches!(values[0], Cell::I64(_)));
    assert_eq!(values[1], Cell::String("Alice".to_owned()));
    assert_eq!(values[2], Cell::String("pending".to_owned()));
    assert_eq!(values[3], Cell::I32(15));
    assert_eq!(values[4], Cell::Bool(true));
    assert!(matches!(values[5], Cell::TimestampTz(_)));
    assert!(
        matches!(&values[6], Cell::Date(Date::Value(date)) if date.to_string() == "2026-01-01")
    );
    assert_eq!(values[7], Cell::Json(serde_json::json!({ "source": "api" })));
    assert_eq!(values[8], Cell::String("user".to_owned()));
    assert_eq!(values[9], Cell::String("fallback".to_owned()));
    assert_eq!(
        values[10],
        Cell::Array(ArrayCell::String(vec![Some("alpha".to_owned()), Some("beta".to_owned())]))
    );
    assert!(
        matches!(&values[11], Cell::Uuid(uuid) if uuid.to_string() == "00000000-0000-0000-0000-000000000001")
    );
    assert!(matches!(values[12], Cell::TimestampTz(_)));
    assert_eq!(
        insert.replicated_table_schema.inner().snapshot_id,
        relation.replicated_table_schema.inner().snapshot_id
    );

    let table_schemas = store.get_table_schemas().await;
    let snapshots = table_schemas.get(&table_id).unwrap();
    let schema = assert_only_schema_snapshot(
        snapshots,
        &[
            ("id", Type::INT8),
            ("name", Type::TEXT),
            ("status_text", Type::TEXT),
            ("score", Type::INT4),
            ("active", Type::BOOL),
            ("created_at", Type::TIMESTAMPTZ),
            ("created_on", Type::DATE),
            ("payload", Type::JSONB),
            ("lower_name", Type::TEXT),
            ("label", Type::TEXT),
            ("tags", Type::TEXT_ARRAY),
            ("fixed_uuid", Type::UUID),
            ("expires_at", Type::TIMESTAMPTZ),
        ],
    );
    assert_column_default_contains(&schema.column_schemas, "status_text", &["pending"]);
    assert_column_default_contains(&schema.column_schemas, "score", &["10", "5"]);
    assert_column_default_contains(&schema.column_schemas, "active", &["true"]);
    assert_column_default_contains(&schema.column_schemas, "created_at", &["now"]);
    assert_column_default_contains(&schema.column_schemas, "created_on", &["2026-01-01"]);
    assert_column_default_contains(
        &schema.column_schemas,
        "payload",
        &["jsonb_build_object", "source", "api"],
    );
    assert_column_default_contains(&schema.column_schemas, "lower_name", &["lower", "user"]);
    assert_column_default_contains(&schema.column_schemas, "label", &["coalesce", "fallback"]);
    assert_column_default_contains(&schema.column_schemas, "tags", &["array", "alpha", "beta"]);
    assert_column_default_contains(
        &schema.column_schemas,
        "fixed_uuid",
        &["00000000-0000-0000-0000-000000000001"],
    );
    assert_column_default_contains(&schema.column_schemas, "expires_at", &["now", "30 days"]);
    assert_eq!(snapshots[0].0, relation.replicated_table_schema.inner().snapshot_id);
}

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_recovers_after_multiple_schema_changes_and_restart() {
    init_test_tracing();

    let (database, table_name, table_id, store, destination, pipeline, pipeline_id, publication) =
        create_database_and_sync_done_pipeline_with_table(
            "schema_multi_change_restart",
            &[("name", "text not null"), ("age", "integer not null"), ("status", "text not null")],
        )
        .await;

    // Add column + insert, then restart.
    let ready_notify = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 1),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
        ])
        .await;
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn { name: "email", data_type: "text not null" }],
        )
        .await
        .unwrap();

    database
        .insert_values(
            table_name.clone(),
            &["name", "age", "status", "email"],
            &[&"Alice", &25, &"active", &"alice@example.com"],
        )
        .await
        .unwrap();

    ready_notify.notified().await;
    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    // Rename column + change type + insert, then restart.
    let mut pipeline = create_pipeline(
        &database.config,
        &pipeline_id,
        publication.clone(),
        store.clone(),
        destination.clone(),
    );

    pipeline.start().await.unwrap();

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 3),
            EventCondition::TableCount(EventType::Insert, table_id, 2),
        ])
        .await;
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::RenameColumn { old_name: "age", new_name: "years" }],
        )
        .await
        .unwrap();

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AlterColumn { name: "years", alteration: "type bigint" }],
        )
        .await
        .unwrap();

    database
        .insert_values(
            table_name.clone(),
            &["name", "years", "status", "email"],
            &[&"Bob", &30_i64, &"pending", &"bob@example.com"],
        )
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    // Drop column + insert, then restart.
    let mut pipeline = create_pipeline(
        &database.config,
        &pipeline_id,
        publication.clone(),
        store.clone(),
        destination.clone(),
    );

    pipeline.start().await.unwrap();

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 4),
            EventCondition::TableCount(EventType::Insert, table_id, 3),
        ])
        .await;
    database
        .alter_table(table_name.clone(), &[TableModification::DropColumn { name: "status" }])
        .await
        .unwrap();

    database
        .insert_values(
            table_name.clone(),
            &["name", "years", "email"],
            &[&"Carol", &35_i64, &"carol@example.com"],
        )
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    // Add another column + rename existing + insert, then verify.
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id,
        publication,
        store.clone(),
        destination.clone(),
    );

    pipeline.start().await.unwrap();

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 6),
            EventCondition::TableCount(EventType::Insert, table_id, 4),
        ])
        .await;
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn {
                name: "created_at",
                data_type: "timestamp not null default now()",
            }],
        )
        .await
        .unwrap();

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::RenameColumn { old_name: "email", new_name: "contact_email" }],
        )
        .await
        .unwrap();

    database
        .insert_values(
            table_name.clone(),
            &["name", "years", "contact_email"],
            &[&"Dave", &40_i64, &"dave@example.com"],
        )
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;

    let Event::Relation(r) = get_last_relation_event(&events, table_id) else {
        panic!("expected relation event");
    };
    assert_replicated_schema_column_names_types(
        &r.replicated_table_schema,
        &[
            ("id", Type::INT8),
            ("name", Type::TEXT),
            ("years", Type::INT8),
            ("contact_email", Type::TEXT),
            ("created_at", Type::TIMESTAMP),
        ],
    );
    let Event::Insert(i) = get_last_insert_event(&events, table_id) else {
        panic!("expected insert event");
    };
    assert_eq!(i.table_row.values().len(), 5);
    assert_eq!(
        i.replicated_table_schema.inner().snapshot_id,
        r.replicated_table_schema.inner().snapshot_id
    );

    // Verify cleanup across restarts retained only the current schema.
    let table_schemas = store.get_table_schemas().await;
    let snapshots = table_schemas.get(&table_id).unwrap();
    assert_only_schema_snapshot(
        snapshots,
        &[
            ("id", Type::INT8),
            ("name", Type::TEXT),
            ("years", Type::INT8),
            ("contact_email", Type::TEXT),
            ("created_at", Type::TIMESTAMP),
        ],
    );
    assert_eq!(snapshots[0].0, r.replicated_table_schema.inner().snapshot_id);
}

#[tokio::test(flavor = "multi_thread")]
async fn partitioned_table_schema_change_updates_relation_message() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("partitioned_schema_change");
    let partition_specs = [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")];

    let (parent_table_id, _partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &partition_specs).await.unwrap();

    // Insert initial data into partitions.
    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event1', 50), ('event2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let publication_name = "test_partitioned_schema_change_pub".to_owned();
    database
        .create_publication(&publication_name, std::slice::from_ref(&table_name))
        .await
        .unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name,
        state_store.clone(),
        destination.clone(),
    );

    let parent_sync_complete_notify =
        state_store.notify_on_table_sync_complete(parent_table_id).await;
    let parent_ready_notify =
        state_store.notify_on_table_state_type(parent_table_id, TableStateType::Ready).await;

    pipeline.start().await.unwrap();

    parent_sync_complete_notify.notified().await;

    // Wait for the Relation event (schema change) and Insert event.
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, parent_table_id, 1),
            EventCondition::TableCount(EventType::Insert, parent_table_id, 1),
        ])
        .await;

    // Add a new column to the partitioned table.
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn {
                name: "category",
                data_type: "text not null default 'default_category'",
            }],
        )
        .await
        .unwrap();

    // Insert a row with the new column into one of the partitions.
    database
        .run_sql(&format!(
            "insert into {} (data, partition_key, category) values ('event3', 75, 'test_category')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    parent_ready_notify.notified().await;
    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);

    // Verify we received exactly 1 Relation event for the parent table.
    assert_eq!(grouped.get(&(EventType::Relation, parent_table_id)).unwrap().len(), 1);
    assert_eq!(grouped.get(&(EventType::Insert, parent_table_id)).unwrap().len(), 1);

    // Verify the Relation event has the updated schema with the new column.
    let Event::Relation(r) = get_last_relation_event(&events, parent_table_id) else {
        panic!("expected relation event");
    };
    assert_replicated_schema_column_names_types(
        &r.replicated_table_schema,
        &[
            ("id", Type::INT8),
            ("data", Type::TEXT),
            ("partition_key", Type::INT4),
            ("category", Type::TEXT),
        ],
    );

    // Verify the Insert event has 4 columns.
    let Event::Insert(i) = get_last_insert_event(&events, parent_table_id) else {
        panic!("expected insert event");
    };
    assert_eq!(i.table_row.values().len(), 4);
    assert_eq!(
        i.replicated_table_schema.inner().snapshot_id,
        r.replicated_table_schema.inner().snapshot_id
    );

    // Verify cleanup retained the current schema.
    let table_schemas = state_store.get_table_schemas().await;
    let snapshots = table_schemas.get(&parent_table_id).unwrap();
    assert_only_schema_snapshot(
        snapshots,
        &[
            ("id", Type::INT8),
            ("data", Type::TEXT),
            ("partition_key", Type::INT4),
            ("category", Type::TEXT),
        ],
    );
    assert_eq!(snapshots[0].0, r.replicated_table_schema.inner().snapshot_id);
}

/// Verifies bounded DDL metric labels without changing schema application or
/// publication filtering, using real trigger output and crafted logical
/// messages.
#[tokio::test(flavor = "multi_thread")]
async fn ddl_metric_labels_preserve_supported_tags_and_bound_unknown_tags() {
    /// Counter for DDL handling outcomes.
    const DDL_COUNTER: &str = "etl_ddl_schema_changes_total";
    /// Exported observation count for the DDL column histogram.
    const DDL_COLUMN_COUNT: &str = "etl_ddl_schema_change_columns_count";

    init_test_tracing();
    let metrics_handle = init_metrics_handle().unwrap();
    let (mut database, table_name, table_id, store, destination, pipeline, _, publication_name) =
        create_database_and_sync_done_pipeline_with_table(
            "ddl_metric_labels",
            &[("value", "integer not null")],
        )
        .await;
    let ready = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;

    // A new supported trigger tag must also be added to the metric mapping.
    let mut trigger_tags: Vec<String> = database
        .client
        .as_ref()
        .unwrap()
        .query_one(
            "select evttags from pg_catalog.pg_event_trigger
             where evtname = 'supabase_etl_ddl_message_trigger'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    trigger_tags.sort();
    assert_eq!(trigger_tags, ["ALTER PUBLICATION", "ALTER TABLE"]);

    // Exercise both tags through the installed trigger with unchanged columns.
    database
        .run_sql(&format!(
            "alter table {} alter column value set default 7",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "alter publication {} set (publish = 'insert')",
            quote_identifier(&publication_name)
        ))
        .await
        .unwrap();

    let client = database.client.as_mut().unwrap();
    let mut payload: serde_json::Value = client
        .query_one(
            "select pg_catalog.jsonb_build_object(
                'nspname', n.nspname,
                'relname', c.relname,
                'oid', c.oid::bigint,
                'identity', etl.describe_table_identity(c.oid),
                'columns', (
                    select pg_catalog.jsonb_agg(
                        pg_catalog.jsonb_build_object(
                            'attname', s.attname,
                            'attnum', s.attnum,
                            'atttypid', s.atttypid::bigint,
                            'atttypmod', s.atttypmod,
                            'formatted_type', s.formatted_type,
                            'attnotnull', s.attnotnull,
                            'default_expression', s.default_expression
                        ) order by s.attnum
                    )
                    from etl.describe_table_schema(c.oid) s
                )
             )
             from pg_catalog.pg_class c
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace
             where c.oid = $1",
            &[&table_id.into_inner()],
        )
        .await
        .unwrap()
        .get(0);

    payload["publication_column_attnums"] = serde_json::json!({ &publication_name: null });
    let unexpected_tags = ["unexpected_a".to_owned(), "unexpected_b".to_owned(), "x".repeat(4096)];
    let transaction = client.transaction().await.unwrap();
    for command_tag in &unexpected_tags {
        payload["command_tag"] = command_tag.clone().into();
        // Unknown tags retain existing behavior for tracked and untracked
        // tables.
        for oid in [table_id.into_inner(), 0] {
            payload["oid"] = oid.into();
            transaction
                .query_one(
                    "select pg_catalog.pg_logical_emit_message(true, 'supabase_etl_ddl', $1::text)",
                    &[&payload.to_string()],
                )
                .await
                .unwrap();
        }
    }

    payload["oid"] = table_id.into_inner().into();
    payload["command_tag"] = "ALTER PUBLICATION".into();
    payload["publication_name"] = "other_publication".into();
    // A foreign publication must be skipped before validating its projection.
    payload["columns"] = serde_json::json!([]);
    payload["publication_column_attnums"] = serde_json::json!({});
    transaction
        .query_one(
            "select pg_catalog.pg_logical_emit_message(true, 'supabase_etl_ddl', $1::text)",
            &[&payload.to_string()],
        )
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    // A subsequent row proves that all preceding messages have been handled.
    let inserted = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;
    database.insert_values(table_name, &["value"], &[&7_i32]).await.unwrap();

    inserted.notified().await;
    ready.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let Event::Insert(insert) = get_last_insert_event(&events, table_id) else {
        panic!("expected insert event");
    };
    assert_eq!(insert.table_row.values(), &[Cell::I64(1), Cell::I32(7)]);

    let metrics = metrics_handle.render();
    let samples: Vec<_> = metrics
        .lines()
        .filter(|line| {
            (line.starts_with(&format!("{DDL_COUNTER}{{"))
                || line.starts_with(&format!("{DDL_COLUMN_COUNT}{{")))
                && line.contains("worker_type=\"apply\"")
        })
        .collect();
    let unknown_count = u64::try_from(unexpected_tags.len()).unwrap();
    let expected = [
        (DDL_COUNTER, "ALTER TABLE", Some("applied"), 1),
        (DDL_COUNTER, "ALTER PUBLICATION", Some("applied"), 1),
        (DDL_COUNTER, "ALTER PUBLICATION", Some("skipped_publication"), 1),
        (DDL_COUNTER, "unknown", Some("applied"), unknown_count),
        (DDL_COUNTER, "unknown", Some("skipped"), unknown_count),
        (DDL_COLUMN_COUNT, "ALTER TABLE", None, 1),
        (DDL_COLUMN_COUNT, "ALTER PUBLICATION", None, 1),
        (DDL_COLUMN_COUNT, "unknown", None, unknown_count),
    ];
    assert_eq!(samples.len(), expected.len());
    for (metric, command_tag, outcome, count) in expected {
        let matching: Vec<_> = samples
            .iter()
            .filter(|line| {
                line.starts_with(&format!("{metric}{{"))
                    && line.contains(&format!("command_tag=\"{command_tag}\""))
                    && outcome
                        .is_none_or(|outcome| line.contains(&format!("outcome=\"{outcome}\"")))
            })
            .collect();
        assert_eq!(matching.len(), 1);
        let value: u64 = matching[0].rsplit_once(' ').unwrap().1.parse().unwrap();
        assert_eq!(value, count);
    }
}

/// An overlapping writer can commit after publication DDL and still send its
/// first row under the old projection. Equal-width integer tuples must fail
/// closed.
#[tokio::test(flavor = "multi_thread")]
async fn overlapping_publication_change_stops_before_writing_an_old_projection() {
    init_test_tracing();

    let (database, table, table_id, _, destination, pipeline, _, publication) =
        create_database_and_sync_done_pipeline_with_table(
            "overlapping_projection",
            &[("a", "integer"), ("b", "integer")],
        )
        .await;
    if below_version!(database.server_version(), POSTGRES_15) {
        pipeline.shutdown_and_wait().await.unwrap();
        return;
    }

    let table = table.as_quoted_identifier();
    let publication = quote_identifier(&publication);
    let warmup = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    database
        .run_sql(&format!("alter publication {publication} set table {table} (id, a)"))
        .await
        .unwrap();
    database.run_sql(&format!("insert into {table} (a, b) values (10, 100)")).await.unwrap();

    warmup.notified().await;

    let (mut client, _) = connect_to_pg_database(&database.config).await;
    let writer = client.transaction().await.unwrap();
    writer
        .batch_execute(&format!(
            "set transaction isolation level repeatable read; insert into {table} (a, b) values \
             (20, 200)"
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!("alter publication {publication} set table {table} (id, b)"))
        .await
        .unwrap();
    writer.batch_execute(&format!("insert into {table} (a, b) values (30, 300)")).await.unwrap();
    writer.commit().await.unwrap();

    let error = wait_for_pipeline_error(&pipeline).await;
    assert_eq!(error.kind(), ErrorKind::CorruptedTableSchema);
    let events = destination.get_events().await;
    let rows: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            Event::Insert(row) if row.replicated_table_schema.id() == table_id => {
                Some(row.table_row.values())
            }
            _ => None,
        })
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][1], Cell::I32(10));
}

/// Invalid or missing publication projections must stop both snapshot
/// persistence and delivery of subsequent rows.
#[tokio::test(flavor = "multi_thread")]
async fn invalid_ddl_projection_fails_before_storing_a_snapshot() {
    init_test_tracing();

    for (command_tag, missing) in
        [("ALTER TABLE", false), ("ALTER TABLE", true), ("ALTER PUBLICATION", true)]
    {
        let (mut database, table, table_id, store, destination, pipeline, _, publication) =
            create_database_and_sync_done_pipeline_with_table(
                "invalid_projection",
                &[("value", "integer")],
            )
            .await;
        let before = store.get_table_schemas().await;
        let projections = if missing {
            serde_json::json!({ "other_publication": null })
        } else {
            serde_json::json!({ &publication: [99] })
        };
        let payload = serde_json::json!({
            "command_tag": command_tag,
            "publication_name": (command_tag == "ALTER PUBLICATION").then_some(&publication),
            "oid": table_id.into_inner(),
            "nspname": table.schema,
            "relname": table.name,
            "columns": [],
            "identity": { "primary_key_attnums": [], "relreplident": "n" },
            "publication_column_attnums": projections
        });
        let transaction = database.client.as_mut().unwrap().transaction().await.unwrap();
        transaction
            .query_one(
                "select pg_logical_emit_message(true, 'supabase_etl_ddl', $1::text)",
                &[&payload.to_string()],
            )
            .await
            .unwrap();
        transaction
            .batch_execute(&format!(
                "insert into {} (value) values (42)",
                table.as_quoted_identifier()
            ))
            .await
            .unwrap();
        transaction.commit().await.unwrap();

        let error = wait_for_pipeline_error(&pipeline).await;
        assert_eq!(error.kind(), ErrorKind::CorruptedTableSchema);
        let expected = if missing {
            "DDL message is missing the publication projection"
        } else {
            "DDL publication projection references unknown columns"
        };
        assert!(error.to_string().contains(expected), "{error}");
        assert_eq!(store.get_table_schemas().await, before);
        assert!(destination.get_events().await.iter().all(|event| !matches!(
            event, Event::Insert(row) if row.replicated_table_schema.id() == table_id
        )));
    }
}

/// An uncaptured column swap stops both a running decoder and a fresh
/// bootstrap, even when a harmless width change precedes the swapped columns.
#[tokio::test(flavor = "multi_thread")]
async fn uncaptured_column_swap_stops_replication_before_writing_rows() {
    init_test_tracing();

    for restart in [false, true] {
        // GIVEN: a synced pipeline replicating a table whose swapped columns
        // follow a varchar column.
        let (
            database,
            table_name,
            table_id,
            store,
            destination,
            mut pipeline,
            pipeline_id,
            publication,
        ) = create_database_and_sync_done_pipeline_with_table(
            "uncaptured_swap",
            &[("label", "varchar(10)"), ("col_a", "integer"), ("col_b", "integer")],
        )
        .await;
        let table = table_name.as_quoted_identifier();
        // A captured DDL installs the decoder. Restarting after Ready instead
        // exercises the native bootstrap without a saved handoff.
        let ready = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;
        database
            .run_sql(&format!("alter table {table} alter column id set not null"))
            .await
            .unwrap();

        ready.notified().await;

        if restart {
            pipeline.shutdown_and_wait().await.unwrap();
            pipeline = create_pipeline(
                &database.config,
                pipeline_id,
                publication,
                store,
                destination.clone(),
            );
            pipeline.start().await.unwrap();
        }

        // WHEN: col_a and col_b are swapped, after widening the
        // earlier column, while DDL capture fails open, then a row is
        // inserted. Renaming a helper makes capture fail open.
        database
            .run_sql(
                "alter function etl.describe_table_publication_columns(oid, text) rename to \
                 describe_table_publication_columns_moved",
            )
            .await
            .unwrap();
        database
            .client
            .as_ref()
            .unwrap()
            .batch_execute(&format!(
                "begin;
                 alter table {table} alter column label type varchar(20);
                 alter table {table} rename column col_a to col_tmp;
                 alter table {table} rename column col_b to col_a;
                 alter table {table} rename column col_tmp to col_b;
                 commit"
            ))
            .await
            .unwrap();
        database
            .run_sql(
                "alter function etl.describe_table_publication_columns_moved(oid, text) rename to \
                 describe_table_publication_columns",
            )
            .await
            .unwrap();
        database
            .run_sql(&format!("insert into {table} (label, col_a, col_b) values ('x', 111, 222)"))
            .await
            .unwrap();

        // THEN: replication fails with CorruptedTableSchema before writing the
        // inserted row.
        let error = wait_for_pipeline_error(&pipeline).await;

        assert_eq!(error.kind(), ErrorKind::CorruptedTableSchema, "restart: {restart}");
        let inserted_rows = destination
            .get_events()
            .await
            .into_iter()
            .filter(|event| {
                matches!(event, Event::Insert(insert) if insert.replicated_table_schema.id() == table_id)
            })
            .count();
        assert_eq!(inserted_rows, 0, "restart: {restart}");
    }
}

/// A primary-key change whose snapshot was never captured stops replication
/// before key-based destinations deduplicate rows on the old key.
#[tokio::test(flavor = "multi_thread")]
async fn uncaptured_primary_key_change_stops_replication_before_writing_rows() {
    init_test_tracing();

    // GIVEN: a synced pipeline replicating a table keyed on `id`.
    let (database, table_name, table_id, _store, destination, pipeline, _pipeline_id, _pub) =
        create_database_and_sync_done_pipeline_with_table(
            "uncaptured_key",
            &[("region", "text not null")],
        )
        .await;
    let table = table_name.as_quoted_identifier();
    let client = database.client.as_ref().unwrap();
    let primary_key: String = client
        .query_one(
            "select conname::text from pg_catalog.pg_constraint where conrelid = \
             $1::text::regclass and contype = 'p'",
            &[&table],
        )
        .await
        .unwrap()
        .get(0);

    // WHEN: the key becomes `(id, region)` while DDL capture fails open, then
    // two rows that share an `id` are inserted.
    client
        .batch_execute(&format!(
            "alter function etl.describe_table_publication_columns(oid, text) rename to \
             describe_table_publication_columns_moved;
             alter table {table} drop constraint {}, add primary key (id, region);
             alter function etl.describe_table_publication_columns_moved(oid, text) rename to \
             describe_table_publication_columns;
             insert into {table} (id, region) values (1, 'eu'), (1, 'us')",
            quote_identifier(&primary_key)
        ))
        .await
        .unwrap();

    // THEN: replication fails with CorruptedTableSchema before writing either
    // row.
    let error = wait_for_pipeline_error(&pipeline).await;

    assert_eq!(error.kind(), ErrorKind::CorruptedTableSchema);
    let inserted_rows = destination
        .get_events()
        .await
        .into_iter()
        .filter(|event| {
            matches!(event, Event::Insert(insert) if insert.replicated_table_schema.id() == table_id)
        })
        .count();
    assert_eq!(inserted_rows, 0);
}
