//! Table metadata read from copy-slot snapshots.
//!
//! These cases cover key order, domain defaults, replica identity, partition-
//! local metadata, and agreement with captured DDL.

use std::error::Error;

use etl::{
    error::ErrorKind,
    postgres::client::PgReplicationClient,
    schema::TableId,
    test_utils::{
        database::{spawn_source_database, test_table_name},
        pipeline::test_slot_name,
        schema::assert_table_schema_columns,
    },
};
use etl_postgres::tokio::test_utils::{TableModification, id_column_schema};
use etl_telemetry::tracing::init_test_tracing;
use serde_json::Value as JsonValue;
use tokio_postgres::types::Type;

use crate::{
    replication::messages::{collect_ddl_messages, column_schemas_from_ddl_message},
    support::schema::test_column,
};

/// Invalid identity metadata fails copy setup while retaining its parse error.
#[tokio::test(flavor = "multi_thread")]
async fn table_schema_identity_parse_error_preserves_source() {
    let database = spawn_source_database().await;
    let table_id = database
        .create_table(test_table_name("invalid_identity"), true, &[("value", "integer")])
        .await
        .unwrap();
    database
        .run_sql(
            "create or replace function etl.describe_table_identity(p_table oid) returns jsonb
             language sql stable strict set search_path = pg_catalog as $$
                 select '{\"primary_key_attnums\": [1], \"relreplident\": \"i\"}'::jsonb
             $$",
        )
        .await
        .unwrap();

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let (transaction, _) = client
        .create_table_copy_slot(&test_slot_name("invalid_identity"), table_id, &Default::default())
        .await
        .unwrap();
    let error = transaction.get_table_schema_with_identity(table_id).await.unwrap_err();

    assert_eq!(error.kind(), ErrorKind::DeserializationError);
    assert!(error.source().unwrap().downcast_ref::<serde_json::Error>().is_some());
}

#[tokio::test(flavor = "multi_thread")]
async fn new_copy_slot_snapshot_sees_schema_changes() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let mut first_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let mut second_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let age_schema = test_column("age", Type::INT4, 2, true, false);
    let year_schema = test_column("year", Type::INT4, 3, true, false);

    let table_1_id = database
        .create_table(test_table_name("table_1"), true, &[("age", "integer")])
        .await
        .unwrap();

    let (transaction, _) = first_client
        .create_table_copy_slot(&test_slot_name("my_slot"), table_1_id, &Default::default())
        .await
        .unwrap();

    let (table_1_schema, _) = transaction.get_table_schema_with_identity(table_1_id).await.unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(table_1_schema.id, table_1_id);
    assert_eq!(table_1_schema.name, test_table_name("table_1"));
    assert_table_schema_columns(&table_1_schema, &[id_column_schema(), age_schema.clone()]);

    let table_2_id = database
        .create_table(test_table_name("table_2"), true, &[("year", "integer")])
        .await
        .unwrap();
    database
        .alter_table(
            test_table_name("table_1"),
            &[TableModification::AddColumn { name: "year", data_type: "integer" }],
        )
        .await
        .unwrap();

    let (transaction, _) = second_client
        .create_table_copy_slot(&test_slot_name("my_slot"), table_1_id, &Default::default())
        .await
        .unwrap();

    let (table_1_schema, _) = transaction.get_table_schema_with_identity(table_1_id).await.unwrap();
    let (table_2_schema, _) = transaction.get_table_schema_with_identity(table_2_id).await.unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(table_1_schema.id, table_1_id);
    assert_eq!(table_1_schema.name, test_table_name("table_1"));
    assert_table_schema_columns(
        &table_1_schema,
        &[id_column_schema(), age_schema.clone(), year_schema.clone()],
    );
    assert_eq!(table_2_schema.id, table_2_id);
    assert_eq!(table_2_schema.name, test_table_name("table_2"));
    assert_table_schema_columns(&table_2_schema, &[id_column_schema(), year_schema]);
}

#[tokio::test(flavor = "multi_thread")]
async fn table_schema_preserves_primary_key_constraint_order() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("composite_pk_order");
    let quoted_table_name = table_name.as_quoted_identifier();
    database
        .run_sql(&format!(
            "create table {quoted_table_name} (
                id integer not null,
                tenant_id integer not null,
                name text,
                primary key (tenant_id, id)
            )"
        ))
        .await
        .unwrap();

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let table_id = database
        .client
        .as_ref()
        .unwrap()
        .query_one(
            "select c.oid from pg_class c join pg_namespace n on n.oid = c.relnamespace where \
             n.nspname = $1 and c.relname = $2",
            &[&table_name.schema, &table_name.name],
        )
        .await
        .unwrap()
        .get(0);
    let (transaction, _) = client
        .create_table_copy_slot(
            &test_slot_name("composite_pk_order"),
            table_id,
            &Default::default(),
        )
        .await
        .unwrap();

    let (table_schema, _) = transaction.get_table_schema_with_identity(table_id).await.unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(table_schema.id, table_id);
    assert_eq!(table_schema.name, table_name);

    let id_column = &table_schema.column_schemas[0];
    assert_eq!(id_column.name, "id");
    assert_eq!(id_column.ordinal_position, 1);
    assert_eq!(id_column.primary_key_ordinal_position, Some(2));

    let tenant_id_column = &table_schema.column_schemas[1];
    assert_eq!(tenant_id_column.name, "tenant_id");
    assert_eq!(tenant_id_column.ordinal_position, 2);
    assert_eq!(tenant_id_column.primary_key_ordinal_position, Some(1));
}

#[tokio::test(flavor = "multi_thread")]
async fn ddl_message_primary_key_order_matches_loaded_table_schema() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("ddl_composite_pk_order");
    let quoted_table_name = table_name.as_quoted_identifier();
    database
        .run_sql(&format!(
            "create table {quoted_table_name} (
                id integer not null,
                tenant_id integer not null,
                name text,
                primary key (tenant_id, id)
            )"
        ))
        .await
        .unwrap();

    let table_id = database
        .client
        .as_ref()
        .unwrap()
        .query_one(
            "select c.oid from pg_class c join pg_namespace n on n.oid = c.relnamespace where \
             n.nspname = $1 and c.relname = $2",
            &[&table_name.schema, &table_name.name],
        )
        .await
        .unwrap()
        .get(0);

    let publication_name = "ddl_composite_pk_order_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_composite_pk_order_slot");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();
    let (stream, _) = client
        .start_logical_replication(publication_name, &slot_name, slot.consistent_point, None)
        .await
        .unwrap();

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn { name: "email", data_type: "text" }],
        )
        .await
        .unwrap();

    let messages = collect_ddl_messages(stream, 1).await;
    let message = &messages[0];
    assert_eq!(message["identity"]["primary_key_attnums"], serde_json::json!([2, 1]));

    let columns = message["columns"].as_array().unwrap();
    let id_column = columns.iter().find(|column| column["attname"] == "id").unwrap();
    assert_eq!(id_column["attnum"], 1);

    let tenant_id_column = columns.iter().find(|column| column["attname"] == "tenant_id").unwrap();
    assert_eq!(tenant_id_column["attnum"], 2);

    let mut introspection_client =
        PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let (transaction, _) = introspection_client
        .create_table_copy_slot(
            &test_slot_name("ddl_composite_pk_order_read"),
            table_id,
            &Default::default(),
        )
        .await
        .unwrap();
    let (table_schema, _) = transaction.get_table_schema_with_identity(table_id).await.unwrap();
    transaction.commit().await.unwrap();
    let streamed_column_schemas = column_schemas_from_ddl_message(message);

    assert_eq!(streamed_column_schemas, table_schema.column_schemas);
}

/// The bootstrap snapshot resolves domain base types with its own query, so
/// domain defaults survive without the source migration's helper.
#[tokio::test(flavor = "multi_thread")]
async fn bootstrap_schema_resolves_domain_defaults_through_base_types() {
    init_test_tracing();
    let database = spawn_source_database().await;
    database
        .client
        .as_ref()
        .unwrap()
        .batch_execute(
            "create domain test.d_text as text; create domain test.d_int as integer; create \
             domain test.d_bool as boolean; create domain test.d_date as date; create domain \
             test.d_nested as test.d_text; create domain test.price as numeric(10,2); create \
             domain test.nested_price as test.price; create type test.status as enum ('pending', \
             'done');",
        )
        .await
        .unwrap();
    let table_id = database
        .create_table(
            test_table_name("domain_defaults"),
            true,
            &[
                ("a", "test.d_text default 'x'"),
                ("b", "test.d_int default 5"),
                ("c", "test.d_bool default true"),
                ("d", "test.d_date default '2026-01-02'"),
                ("e", "test.d_nested default 'y'"),
                ("f", "test.price default 9.999"),
                ("g", "test.nested_price default 1.239"),
                ("h", "test.status default 'pending'"),
            ],
        )
        .await
        .unwrap();

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let (transaction, _) = client
        .create_table_copy_slot(
            &test_slot_name("domain_defaults_read"),
            table_id,
            &Default::default(),
        )
        .await
        .unwrap();
    let (table_schema, _) = transaction.get_table_schema_with_identity(table_id).await.unwrap();
    transaction.commit().await.unwrap();

    let defaults: Vec<_> = table_schema
        .column_schemas
        .iter()
        .filter(|column| column.name != "id")
        .map(|column| (column.name.as_str(), column.default_expression.as_deref()))
        .collect();
    // Domains whose base type has a modifier round or pad the stored value.
    assert_eq!(
        defaults,
        [
            ("a", Some("'x'")),
            ("b", Some("'5'")),
            ("c", Some("'t'")),
            ("d", Some("'2026-01-02'")),
            ("e", Some("'y'")),
            ("f", None),
            ("g", None),
            ("h", Some("'pending'::test.status")),
        ]
    );
}

/// Protocol replica-identity keys exclude included index columns and
/// deferrable primary keys.
#[tokio::test(flavor = "multi_thread")]
async fn replica_identity_excludes_include_columns_and_deferrable_primary_keys() {
    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let include_table = test_table_name("replident_include");
    let deferrable_table = test_table_name("replident_deferrable");
    let include_sql = include_table.as_quoted_identifier();
    let deferrable_sql = deferrable_table.as_quoted_identifier();

    client
        .batch_execute(&format!(
            "create table {include_sql} (id integer not null, key_col integer not null, extra \
             text);
             create unique index replident_include_idx on {include_sql} (key_col) include (extra);
             alter table {include_sql} replica identity using index replident_include_idx;
             create table {deferrable_sql} (id integer primary key deferrable, value text)"
        ))
        .await
        .unwrap();

    let include_identity: JsonValue = client
        .query_one("select etl.describe_table_identity($1::text::regclass)", &[&include_sql])
        .await
        .unwrap()
        .get(0);
    let deferrable_identity: JsonValue = client
        .query_one("select etl.describe_table_identity($1::text::regclass)", &[&deferrable_sql])
        .await
        .unwrap()
        .get(0);

    assert_eq!(include_identity["relreplident"], "i");
    assert_eq!(include_identity["replica_identity_attnums"], serde_json::json!([2]));

    assert_eq!(deferrable_identity["relreplident"], "d");
    assert_eq!(deferrable_identity["primary_key_attnums"], serde_json::json!([1]));
    assert_eq!(deferrable_identity["primary_key_condeferrable"], true);
    assert_eq!(deferrable_identity["replica_identity_attnums"], serde_json::json!([]));
}

/// Partitioned tables store no rows and report no missing-value hints, while
/// their leaf partitions retain the captured add-time literal.
#[tokio::test(flavor = "multi_thread")]
async fn partitioned_table_reports_no_missing_value_expression() {
    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let root = test_table_name("partitioned_missing_root");
    let leaf = test_table_name("partitioned_missing_leaf");
    let root_sql = root.as_quoted_identifier();
    let leaf_sql = leaf.as_quoted_identifier();

    client
        .batch_execute(&format!(
            "create table {root_sql} (id integer not null) partition by range (id);
             create table {leaf_sql} partition of {root_sql} for values from (0) to (10);
             insert into {root_sql} values (1);
             alter table {root_sql}
                 add column score integer default 1,
                 alter column score set default 2"
        ))
        .await
        .unwrap();

    let root_missing: Option<String> = client
        .query_one(
            "select missing_value_expression from etl.describe_table_columns($1::text::regclass) \
             where attname = 'score'",
            &[&root_sql],
        )
        .await
        .unwrap()
        .get(0);
    let leaf_missing: Option<String> = client
        .query_one(
            "select missing_value_expression from etl.describe_table_columns($1::text::regclass) \
             where attname = 'score'",
            &[&leaf_sql],
        )
        .await
        .unwrap()
        .get(0);

    assert_eq!(root_missing, None);
    assert_eq!(leaf_missing.as_deref(), Some("1"));
}

/// A partition's schema reports only its own primary key, in key order over its
/// own physical layout, even when an invalid parent-only primary key exists.
#[tokio::test(flavor = "multi_thread")]
async fn partition_primary_key_metadata_is_table_local() {
    for parent_only in [false, true] {
        let database = spawn_source_database().await;
        let root = test_table_name("local_partition_pk");
        let leaf = test_table_name("local_partition_pk_leaf");
        let only = if parent_only { "only " } else { "" };
        database
            .client
            .as_ref()
            .unwrap()
            .batch_execute(&format!(
                "create table {} (id integer not null, data text, part integer not null) \
                 partition by range(part); create table {} (part integer not null, id integer not \
                 null, data text); alter table {} attach partition {} for values from (0) to \
                 (10); alter table {only}{} add primary key (id, part)",
                root.as_quoted_identifier(),
                leaf.as_quoted_identifier(),
                root.as_quoted_identifier(),
                leaf.as_quoted_identifier(),
                root.as_quoted_identifier(),
            ))
            .await
            .unwrap();
        let leaf_id = TableId::new(
            database
                .client
                .as_ref()
                .unwrap()
                .query_one("select $1::text::regclass::oid", &[&leaf.as_quoted_identifier()])
                .await
                .unwrap()
                .get(0),
        );

        let mut replication = PgReplicationClient::connect(database.config.clone()).await.unwrap();
        let (transaction, _) = replication
            .create_table_copy_slot(
                &test_slot_name("local_partition_pk"),
                leaf_id,
                &Default::default(),
            )
            .await
            .unwrap();
        let (schema, _) = transaction.get_table_schema_with_identity(leaf_id).await.unwrap();
        transaction.commit().await.unwrap();

        let mut primary_key = schema
            .column_schemas
            .iter()
            .filter_map(|column| {
                column.primary_key_ordinal_position.map(|position| (position, column.name.as_str()))
            })
            .collect::<Vec<_>>();
        primary_key.sort();
        let primary_key = primary_key.into_iter().map(|(_, name)| name).collect::<Vec<_>>();
        let expected: &[&str] = if parent_only { &[] } else { &["id", "part"] };
        assert_eq!(primary_key, expected);
        assert!(!schema.primary_key_deferrable);

        let replica_identity: JsonValue = database
            .client
            .as_ref()
            .unwrap()
            .query_one(
                "select etl.describe_table_identity($1::text::regclass) -> \
                 'replica_identity_attnums'",
                &[&leaf.as_quoted_identifier()],
            )
            .await
            .unwrap()
            .get(0);
        let expected_identity =
            if parent_only { serde_json::json!([]) } else { serde_json::json!([2, 1]) };
        assert_eq!(replica_identity, expected_identity);
    }
}
