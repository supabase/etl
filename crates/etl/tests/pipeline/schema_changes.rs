#![cfg(feature = "test-utils")]

//! Schema snapshot capture, replay, and pruning during DDL and CDC. The
//! destination must see the right relation before its rows and stop if a
//! required schema change was never captured.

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
        pipeline::{create_pipeline, random_pipeline_id, wait_for_pipeline_error},
        schema::{
            assert_replicated_schema_column_names_types, assert_schema_snapshots_ordering,
            assert_table_schema_column_names_types,
        },
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::create_partitioned_table,
    },
};
use etl_postgres::tokio::test_utils::TableModification;
use etl_telemetry::{metrics::init_metrics_handle, tracing::init_test_tracing};
use pg_escape::quote_identifier;
use tokio_postgres::types::Type;

use crate::synced_pipeline::SyncedPipeline;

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

/// Returns the nearest preceding relation for `table_id` before `index`.
fn get_relation_before_index(events: &[Event], table_id: TableId, index: usize) -> &Event {
    events[..index]
        .iter()
        .rev()
        .find(|event| {
            matches!(
                event,
                Event::Relation(relation) if relation.replicated_table_schema.id() == table_id
            )
        })
        .expect("no relation event before the target event")
}

/// Returns the nearest preceding relation for `table_id` before its last
/// insert.
fn get_relation_before_last_insert(events: &[Event], table_id: TableId) -> &Event {
    let last_insert_index = events
        .iter()
        .rposition(|event| {
            matches!(event, Event::Insert(insert) if insert.replicated_table_schema.id() == table_id)
        })
        .expect("no insert events for table");

    get_relation_before_index(events, table_id, last_insert_index)
}

/// Returns the last truncate event that includes `table_id`.
fn get_last_truncate_event(events: &[Event], table_id: TableId) -> &Event {
    events
        .iter()
        .rev()
        .find(|event| {
            matches!(
                event,
                Event::Truncate(truncate)
                    if truncate.truncated_tables.iter().any(|schema| schema.id() == table_id)
            )
        })
        .expect("no truncate events for table")
}

/// Returns the nearest preceding relation for `table_id` before its last
/// truncate.
fn get_relation_before_last_truncate(events: &[Event], table_id: TableId) -> &Event {
    let last_truncate_index = events
        .iter()
        .rposition(|event| {
            matches!(
                event,
                Event::Truncate(truncate)
                    if truncate.truncated_tables.iter().any(|schema| schema.id() == table_id)
            )
        })
        .expect("no truncate events for table");

    get_relation_before_index(events, table_id, last_truncate_index)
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
    let SyncedPipeline { database, table_name, table_id, store, destination, pipeline, .. } =
        SyncedPipeline::start(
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

    let table_schemas = store.table_schema_snapshots().await;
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

/// Checks stable snapshots through maintenance and truncate, then new snapshots
/// from no-op DDL before both rows and truncate.
#[tokio::test(flavor = "multi_thread")]
async fn relationless_noop_schema_changes_reuse_previous_relation_masks() {
    init_test_tracing();

    let SyncedPipeline { database, table_name, table_id, store, destination, pipeline, .. } =
        SyncedPipeline::start(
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

    let schemas_stored_notify = store.notify_on_table_schema_count(table_id, 3).await;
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

    schemas_stored_notify.notified().await;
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
    let grouped = group_events_by_type_and_table_id(&events);
    let relations = grouped.get(&(EventType::Relation, table_id)).unwrap();
    assert!(relations.len() > 3);
    assert_eq!(grouped.get(&(EventType::Truncate, table_id)).unwrap().len(), 2);

    let Event::Insert(insert) = get_last_insert_event(&events, table_id) else {
        panic!("expected insert event");
    };
    let Event::Truncate(truncate) = get_last_truncate_event(&events, table_id) else {
        panic!("expected truncate event");
    };
    let Event::Relation(warm_relation) = &relations[0] else {
        panic!("expected warm relation event");
    };
    let Event::Relation(insert_relation) = get_relation_before_last_insert(&events, table_id)
    else {
        panic!("expected relation event before last insert");
    };
    let Event::Relation(truncate_relation) = get_relation_before_last_truncate(&events, table_id)
    else {
        panic!("expected relation event before last truncate");
    };
    assert_eq!(insert.table_row.values()[1], Cell::String("Alice".to_owned()));
    assert_eq!(truncate.truncated_tables.len(), 1);
    assert_eq!(truncate.truncated_tables[0].id(), table_id);

    // Every event through the first truncate retains the original decoder.
    let initial = &warm_relation.replicated_table_schema;
    let first_truncate =
        events.iter().position(|event| matches!(event, Event::Truncate(_))).unwrap();
    for event in &events[..=first_truncate] {
        let schema = match event {
            Event::Relation(relation) => &relation.replicated_table_schema,
            Event::Insert(insert) => {
                assert_eq!(insert.tx_ordinal, 1);
                &insert.replicated_table_schema
            }
            Event::Truncate(truncate) => {
                assert_eq!(truncate.tx_ordinal, 1);
                assert_eq!(truncate.truncated_tables.len(), 1);
                &truncate.truncated_tables[0]
            }
            _ => continue,
        };
        assert_eq!(schema.inner(), initial.inner());
        assert_eq!(schema.replication_mask(), initial.replication_mask());
        assert_eq!(schema.identity_mask(), initial.identity_mask());
    }
    let ages = grouped[&(EventType::Insert, table_id)]
        .iter()
        .map(|event| match event {
            Event::Insert(insert) => insert.table_row.values()[2].clone(),
            _ => unreachable!("the group contains only inserts"),
        })
        .collect::<Vec<_>>();
    assert_eq!(ages, vec![Cell::I32(1), Cell::I32(2), Cell::I32(3), Cell::I32(4), Cell::I32(25)]);

    // Insert after no-op DDL has no protocol relation, so apply emits the
    // relation event from the pending schema snapshot. Truncate after no-op DDL
    // receives a protocol relation first; apply does not synthesize one.
    let insert_schema = &insert.replicated_table_schema;
    let truncate_schema = &truncate.truncated_tables[0];
    assert!(insert_schema.inner().snapshot_id > initial.inner().snapshot_id);
    assert!(truncate_schema.inner().snapshot_id > insert_schema.inner().snapshot_id);
    assert_eq!(insert.tx_ordinal, 1);
    assert_eq!(truncate.tx_ordinal, 1);

    for (schema, relation_schema) in [
        (insert_schema, &insert_relation.replicated_table_schema),
        (truncate_schema, &truncate_relation.replicated_table_schema),
    ] {
        assert_eq!(schema.inner(), relation_schema.inner());
        assert_eq!(schema.replication_mask(), relation_schema.replication_mask());
        assert_eq!(schema.identity_mask(), relation_schema.identity_mask());
        assert_eq!(schema.replication_mask(), initial.replication_mask());
        assert_eq!(schema.identity_mask(), initial.identity_mask());
    }

    let table_schemas = store.table_schema_snapshots().await;
    let snapshots = table_schemas.get(&table_id).unwrap();
    let (_, newest_table_schema) =
        snapshots.iter().max_by_key(|(snapshot_id, _)| *snapshot_id).unwrap();
    assert_eq!(truncate_schema.inner(), newest_table_schema);
}

#[tokio::test(flavor = "multi_thread")]
async fn alter_table_without_dml_stores_schema_snapshot() {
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
    } = SyncedPipeline::start(
        "schema_add_column_no_dml",
        &[("name", "text not null"), ("age", "integer not null")],
    )
    .await;

    let schema_stored_notify = store.notify_on_table_schema_count(table_id, 2).await;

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

    schema_stored_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_schemas = store.table_schema_snapshots().await;
    let snapshots = table_schemas.get(&table_id).unwrap();
    assert_eq!(snapshots.len(), 2);
    assert_schema_snapshots_ordering(snapshots, true);
    assert_table_schema_column_names_types(
        &snapshots[0].1,
        &[("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4)],
    );
    assert_table_schema_column_names_types(
        &snapshots[1].1,
        &[("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4), ("email", Type::TEXT)],
    );

    // Count the relations before the next DML to distinguish DDL from the row's
    // relation.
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

    let table_schemas = store.table_schema_snapshots().await;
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

    let SyncedPipeline { database, table_name, table_id, store, destination, pipeline, .. } =
        SyncedPipeline::start("schema_default_shapes", &[("name", "text not null")]).await;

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

    let table_schemas = store.table_schema_snapshots().await;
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

    let SyncedPipeline {
        database,
        table_name,
        table_id,
        store,
        destination,
        pipeline,
        pipeline_id,
        publication,
    } = SyncedPipeline::start(
        "schema_multi_change_restart",
        &[("name", "text not null"), ("age", "integer not null"), ("status", "text not null")],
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
            EventCondition::TableCount(EventType::Relation, table_id, 2),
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
            EventCondition::TableCount(EventType::Relation, table_id, 4),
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

    let table_schemas = store.table_schema_snapshots().await;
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

    let parent_sync_complete_notify =
        state_store.notify_on_table_sync_complete(parent_table_id).await;
    let parent_ready_notify =
        state_store.notify_on_table_state_type(parent_table_id, TableStateType::Ready).await;

    pipeline.start().await.unwrap();

    parent_sync_complete_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, parent_table_id, 1),
            EventCondition::TableCount(EventType::Insert, parent_table_id, 1),
        ])
        .await;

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

    assert_eq!(grouped.get(&(EventType::Relation, parent_table_id)).unwrap().len(), 1);
    assert_eq!(grouped.get(&(EventType::Insert, parent_table_id)).unwrap().len(), 1);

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

    let Event::Insert(i) = get_last_insert_event(&events, parent_table_id) else {
        panic!("expected insert event");
    };
    assert_eq!(i.table_row.values().len(), 4);
    assert_eq!(
        i.replicated_table_schema.inner().snapshot_id,
        r.replicated_table_schema.inner().snapshot_id
    );

    let table_schemas = state_store.table_schema_snapshots().await;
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

    let SyncedPipeline {
        mut database,
        table_name,
        table_id,
        store,
        destination,
        pipeline,
        publication: publication_name,
        ..
    } = SyncedPipeline::start("ddl_metric_labels", &[("value", "integer not null")]).await;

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
    // An invalid schema would break the following row if publication filtering
    // were accidentally bypassed while normalizing labels.
    payload["columns"] = serde_json::json!([]);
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

/// DDL in a transaction whose snapshot predates another transaction's DDL
/// keeps both transactions' changes, including a default the stale snapshot
/// never saw, and later rows decode with the combined schema.
#[tokio::test(flavor = "multi_thread")]
async fn stale_snapshot_ddl_keeps_concurrent_schema_changes() {
    init_test_tracing();

    let SyncedPipeline { database, table_name, table_id, store, destination, pipeline, .. } =
        SyncedPipeline::start(
            "stale_snapshot_ddl",
            &[("name", "text"), ("age", "integer default 5")],
        )
        .await;
    let table = table_name.as_quoted_identifier();

    // Initial schema, two concurrent statements and two stale statements.
    let schema_stored_notify = store.notify_on_table_schema_count(table_id, 5).await;
    let insert_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    // The first statement takes the repeatable read snapshot before the
    // concurrent DDL commits.
    let stale = database.duplicate().await;
    let stale_client = stale.client.as_ref().unwrap();
    stale_client.batch_execute("begin isolation level repeatable read; select 1").await.unwrap();

    database.run_sql(&format!("alter table {table} add column email text")).await.unwrap();
    database.run_sql(&format!("alter table {table} alter column age set default 7")).await.unwrap();

    stale_client
        .batch_execute(&format!(
            "alter table {table} rename column name to full_name;
             alter table {table} alter column age drop default;
             commit"
        ))
        .await
        .unwrap();

    schema_stored_notify.notified().await;

    database
        .run_sql(&format!(
            "insert into {table} (full_name, age, email) values ('Alice', 25, 'alice@example.com')"
        ))
        .await
        .unwrap();

    // A stale stored schema stops the pipeline at this row instead.
    insert_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_schemas = store.table_schema_snapshots().await;
    let latest = &table_schemas.get(&table_id).unwrap().last().unwrap().1;
    assert_table_schema_column_names_types(
        latest,
        &[
            ("id", Type::INT8),
            ("full_name", Type::TEXT),
            ("age", Type::INT4),
            ("email", Type::TEXT),
        ],
    );
    let age = latest.column_schemas.iter().find(|column| column.name == "age").unwrap();
    assert_eq!(age.default_expression, None);

    let events = destination.get_events().await;
    let Event::Insert(insert) = get_last_insert_event(&events, table_id) else {
        panic!("expected insert event");
    };
    assert_eq!(insert.table_row.values().len(), 4);
}

/// A column swap whose snapshot was never captured stops replication before
/// the stale decoder writes source values into the wrong columns, including
/// when a harmless width change precedes the swapped columns.
#[tokio::test(flavor = "multi_thread")]
async fn uncaptured_column_swap_stops_replication_before_writing_rows() {
    init_test_tracing();

    for widen_earlier_column in [false, true] {
        let SyncedPipeline { database, table_name, table_id, destination, pipeline, .. } =
            SyncedPipeline::start(
                "uncaptured_swap",
                &[("label", "varchar(10)"), ("col_a", "integer"), ("col_b", "integer")],
            )
            .await;

        let table = table_name.as_quoted_identifier();
        let widen = if widen_earlier_column {
            format!("alter table {table} alter column label type varchar(20);")
        } else {
            String::new()
        };

        // Rename the helper so DDL capture fails open during the column swap.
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
                 {widen}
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

        let error = wait_for_pipeline_error(&pipeline).await;

        assert_eq!(error.kind(), ErrorKind::CorruptedTableSchema, "widen: {widen_earlier_column}");
        let inserted_rows = destination
            .get_events()
            .await
            .into_iter()
            .filter(|event| {
                matches!(event, Event::Insert(insert) if insert.replicated_table_schema.id() == table_id)
            })
            .count();
        assert_eq!(inserted_rows, 0, "widen: {widen_earlier_column}");
    }
}

/// A primary-key change whose snapshot was never captured stops replication
/// before key-based destinations deduplicate rows on the old key.
#[tokio::test(flavor = "multi_thread")]
async fn uncaptured_primary_key_change_stops_replication_before_writing_rows() {
    init_test_tracing();

    let SyncedPipeline { database, table_name, table_id, destination, pipeline, .. } =
        SyncedPipeline::start("uncaptured_key", &[("region", "text not null")]).await;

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

    // Rename the helper so DDL capture fails open during the key change.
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
