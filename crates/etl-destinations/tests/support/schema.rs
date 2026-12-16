//! Shared schema transitions for direct destination writes and PostgreSQL
//! pipelines. The calling tests check each destination's physical schema and
//! stored rows.

use std::slice::from_ref;

use etl::{
    data::{Cell, TableRow},
    destination::{Destination, PipelineDestination, WriteEventsDurability},
    error::{ErrorKind, Retryability},
    event::{Event, InsertEvent, RelationEvent},
    schema::{
        ColumnSchema, PgLsn, ReplicatedTableSchema, SnapshotId, TableId, TableName, TableSchema,
        Type,
    },
    store::{SchemaStore, StateStore},
    test_utils::{
        database::spawn_source_database,
        destination::{write_events, write_table_rows},
        schema::assert_replicated_schema_column_names_types,
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
    },
};
#[cfg(any(feature = "bigquery", feature = "clickhouse", feature = "ducklake"))]
use etl_postgres::tokio::test_utils::PgDatabase;
use etl_postgres::tokio::test_utils::TableModification;
#[cfg(any(feature = "bigquery", feature = "clickhouse", feature = "ducklake"))]
use tokio_postgres::Client;

use crate::support::pipeline::{notify_on_relation_and_insert, start_synced_pipeline};

/// The first insert after a schema change carries the new relation.
pub(crate) fn relation_and_insert(
    schema: ReplicatedTableSchema,
    commit_lsn: u64,
    row: TableRow,
) -> Vec<Event> {
    vec![
        Event::Relation(RelationEvent { replicated_table_schema: schema.clone() }),
        Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(commit_lsn),
            tx_ordinal: 0,
            replicated_table_schema: schema,
            table_row: row,
        }),
    ]
}

/// Simulates an older writer advancing metadata without altering storage.
pub(crate) async fn record_legacy_skipped_type_change(
    store: &impl StateStore,
    schema: &ReplicatedTableSchema,
) {
    let metadata = store.get_destination_table_metadata(schema.id()).await.unwrap().unwrap();
    let applied = metadata
        .with_schema_change(schema.inner().snapshot_id, schema.replication_mask().clone())
        .unwrap()
        .to_applied();
    store.store_destination_table_metadata(schema.id(), applied).await.unwrap();
}

/// A stored text column is physically an integer or missing. A compatible
/// rename and type change must fail before DDL or pending metadata.
pub(crate) async fn reject_type_change_on_drift(
    destination: &impl Destination,
    store: &TestStore,
    table: TableName,
    missing: bool,
) -> ReplicatedTableSchema {
    let id = TableId::new(1);
    let mut physical = TableSchema::new(
        id,
        table,
        vec![
            ColumnSchema::new("id".into(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("amount".into(), Type::INT4, -1, 2, true),
        ],
    );
    let mut before = physical.clone();
    let mut row = vec![Cell::I32(1), Cell::I32(12)];
    if missing {
        physical.column_schemas.pop();
        row.pop();
    }
    let physical = ReplicatedTableSchema::all(store.store_table_schema(physical).await.unwrap());
    write_table_rows(destination, &physical, vec![TableRow::new(row)]).await.unwrap();
    write_table_rows(destination, &physical, vec![]).await.unwrap();

    before.snapshot_id = SnapshotId::new(PgLsn::from(2_u64), PgLsn::from(2_u64));
    before.column_schemas[1].typ = Type::TEXT;
    let mut after = before.clone();
    after.snapshot_id = SnapshotId::new(PgLsn::from(3_u64), PgLsn::from(3_u64));
    after.column_schemas[1].name = "description".into();
    after.column_schemas[1].typ = Type::VARCHAR;
    let before = ReplicatedTableSchema::all(store.store_table_schema(before).await.unwrap());
    let after = ReplicatedTableSchema::all(store.store_table_schema(after).await.unwrap());
    record_legacy_skipped_type_change(store, &before).await;
    let applied = store.get_destination_table_metadata(id).await.unwrap().unwrap();

    let events = relation_and_insert(
        after.clone(),
        4,
        TableRow::new(vec![Cell::I32(2), Cell::String("new".into())]),
    );
    let error =
        write_events(destination, WriteEventsDurability::RequireDurable, events).await.unwrap_err();
    destination.shutdown().await.unwrap();

    assert_eq!(error.kind(), ErrorKind::CorruptedTableSchema);
    assert_eq!(error.retryability(), Retryability::Permanent);
    assert_eq!(store.get_destination_table_metadata(id).await.unwrap(), Some(applied));

    after
}

/// The destination string types do not track PostgreSQL varchar limits.
/// Widening must advance the snapshot, but narrowing must reject the entire
/// batch, including the earlier rename and the insert that follows the
/// relation.
pub(crate) async fn write_varchar_changes(
    destination: &impl Destination,
    store: &TestStore,
    table: &TableName,
) {
    let id = TableId::new(1);
    let schema = |lsn: u64, name: &str, limit| {
        let lsn = PgLsn::from(lsn);
        TableSchema::with_snapshot_id(
            id,
            table.clone(),
            vec![
                ColumnSchema::new("id".into(), Type::INT4, -1, 1, false).with_primary_key(1),
                // PostgreSQL includes the four-byte varlena header in the modifier.
                ColumnSchema::new(name.into(), Type::VARCHAR, limit + 4, 2, false),
            ],
            SnapshotId::new(lsn, lsn),
        )
    };
    let row = |key, value: &str| TableRow::new(vec![Cell::I32(key), Cell::String(value.into())]);

    let initial = store.store_table_schema(schema(100, "description", 4)).await.unwrap();
    let initial = ReplicatedTableSchema::all(initial);

    write_table_rows(destination, &initial, vec![row(1, "old")]).await.unwrap();
    write_table_rows(destination, &initial, vec![]).await.unwrap();

    let wider = store.store_table_schema(schema(200, "description", 16)).await.unwrap();
    let snapshot_id = wider.snapshot_id;
    let events = relation_and_insert(ReplicatedTableSchema::all(wider), 201, row(2, "longer"));
    write_events(destination, WriteEventsDurability::RequireDurable, events).await.unwrap();

    let applied = store.get_destination_table_metadata(id).await.unwrap().unwrap();

    assert!(applied.is_applied());
    assert_eq!(applied.snapshot_id(), snapshot_id);

    let narrower = store.store_table_schema(schema(300, "renamed", 4)).await.unwrap();
    let events = relation_and_insert(ReplicatedTableSchema::all(narrower), 301, row(3, "new"));
    let error =
        write_events(destination, WriteEventsDurability::RequireDurable, events).await.unwrap_err();

    destination.shutdown().await.unwrap();

    assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
    assert_eq!(error.retryability(), Retryability::Permanent);
    assert_eq!(store.get_destination_table_metadata(id).await.unwrap().unwrap(), applied);
}

/// The copied value fits both source types. Only the new type can hold
/// the streamed value. Check the actual decoded event and durable snapshot
/// so a destination that already had enough capacity cannot mask stale DDL.
pub(crate) async fn replicate_type_change(
    destination: TestDestinationWrapper<impl PipelineDestination>,
    store: TestStore,
    pipeline_id: &str,
    table: &TableName,
    from: &str,
    to: Type,
) {
    let database = spawn_source_database().await;
    let id = database.create_table(table.clone(), true, &[("amount", from)]).await.unwrap();
    let publication = "type_change_pub";
    database.create_publication(publication, from_ref(table)).await.unwrap();
    let quoted = table.as_quoted_identifier();
    database.run_sql(&format!("insert into {quoted} (amount) values ('1')")).await.unwrap();

    let pipeline = start_synced_pipeline(
        &database.config,
        pipeline_id,
        publication,
        store.clone(),
        destination.clone(),
        &[id],
    )
    .await;

    let initial = store.get_destination_table_metadata(id).await.unwrap().unwrap();
    let streamed = notify_on_relation_and_insert(&destination, id).await;

    database
        .alter_table(
            table.clone(),
            &[TableModification::AlterColumn {
                name: "amount",
                alteration: &format!("type {}", to.name()),
            }],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!("insert into {quoted} (amount) values ('5000000000')"))
        .await
        .unwrap();

    streamed.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let applied = store.get_destination_table_metadata(id).await.unwrap().unwrap();
    let events = destination.get_events().await;
    let schema = events
        .iter()
        .find_map(|event| match event {
            Event::Insert(insert) => Some(&insert.replicated_table_schema),
            _ => None,
        })
        .expect("expected a CDC insert after the type change");

    assert_replicated_schema_column_names_types(schema, &[("id", Type::INT8), ("amount", to)]);
    assert!(applied.is_applied());
    assert!(applied.snapshot_id() > initial.snapshot_id());
    assert_eq!(applied.snapshot_id(), schema.inner().snapshot_id);
}

/// Add both a nullable column and a required column with a default, then
/// stream a row that supplies both values.
#[cfg(any(feature = "clickhouse", feature = "ducklake"))]
pub(crate) async fn add_email_and_score(database: &PgDatabase<Client>, table: &TableName) {
    database
        .alter_table(
            table.clone(),
            &[
                TableModification::AddColumn { name: "email", data_type: "text" },
                TableModification::AddColumn {
                    name: "score",
                    data_type: "integer not null default 0",
                },
            ],
        )
        .await
        .unwrap();

    database
        .insert_values(
            table.clone(),
            &["name", "age", "email", "score"],
            &[&"Bob", &30, &"bob@example.com", &7],
        )
        .await
        .unwrap();
}

/// Let PostgreSQL populate all three defaults on the streamed row.
#[cfg(all(feature = "test-utils", any(feature = "bigquery", feature = "clickhouse")))]
pub(crate) async fn add_columns_with_defaults(database: &PgDatabase<Client>, table: &TableName) {
    database
        .alter_table(
            table.clone(),
            &[
                TableModification::AddColumn {
                    name: "status",
                    data_type: "text default 'new'::text",
                },
                TableModification::AddColumn { name: "score", data_type: "integer default 15" },
                TableModification::AddColumn { name: "active", data_type: "boolean default true" },
            ],
        )
        .await
        .unwrap();

    database.insert_values(table.clone(), &["name"], &[&"Bob"]).await.unwrap();
}

/// PostgreSQL operations for the rename-cycle tests. BigQuery streams the first
/// row, while ClickHouse and DuckLake include it in the initial copy.
#[cfg(any(
    feature = "ducklake",
    all(feature = "test-utils", any(feature = "bigquery", feature = "clickhouse"))
))]
pub(crate) mod name_reuse {
    #[cfg(feature = "clickhouse")]
    use clickhouse::Row;
    use etl::schema::TableName;
    use etl_postgres::tokio::test_utils::{PgDatabase, TableModification};
    #[cfg(feature = "clickhouse")]
    use serde::Deserialize;
    use tokio_postgres::Client;

    pub(crate) const COLUMNS: &[(&str, &str)] =
        &[("name", "text not null"), ("age", "integer not null"), ("status", "text")];

    /// Final columns in source ordinal order. The new age has no historical
    /// value.
    #[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
    #[cfg_attr(feature = "clickhouse", derive(Row, Deserialize))]
    pub(crate) struct NameReuseRow {
        id: i64,
        status: String,
        name: Option<String>,
        age: Option<String>,
    }

    impl NameReuseRow {
        pub(crate) fn new(
            id: i64,
            status: String,
            name: Option<String>,
            age: Option<String>,
        ) -> Self {
            Self { id, status, name, age }
        }
    }

    pub(crate) fn expected_rows() -> [NameReuseRow; 2] {
        [
            NameReuseRow::new(1, "Alice".into(), Some("active".into()), None),
            NameReuseRow::new(2, "Bob".into(), Some("pending".into()), Some("thirty".into())),
        ]
    }

    pub(crate) async fn insert_before(database: &PgDatabase<Client>, table: &TableName) {
        database
            .insert_values(table.clone(), &["name", "age", "status"], &[&"Alice", &25, &"active"])
            .await
            .unwrap();
    }

    pub(crate) async fn swap_names_and_replace_age(
        database: &PgDatabase<Client>,
        table: &TableName,
    ) {
        // Each rename needs a separate statement. Without intervening DML,
        // pgoutput delivers only the final relation, exposing a rename cycle.
        let temporary = "supabase_etl_source_swap";
        for (old_name, new_name) in [("name", temporary), ("status", "name"), (temporary, "status")]
        {
            database
                .alter_table(
                    table.clone(),
                    &[TableModification::RenameColumn { old_name, new_name }],
                )
                .await
                .unwrap();
        }

        // Reuse the name in one ALTER TABLE so the new column has a fresh
        // attnum.
        database
            .alter_table(
                table.clone(),
                &[
                    TableModification::DropColumn { name: "age" },
                    TableModification::AddColumn { name: "age", data_type: "text" },
                ],
            )
            .await
            .unwrap();
        database
            .insert_values(
                table.clone(),
                &["status", "name", "age"],
                &[&"Bob", &"pending", &"thirty"],
            )
            .await
            .unwrap();
    }
}
