//! DuckLake replication through an [`etl::pipeline::Pipeline`].
//!
//! Source writes exercise snapshots, CDC, schema changes, and recovery.
//! Test-only DuckDB connections then check the committed lake contents.

use std::{
    num::{NonZeroU16, NonZeroU64},
    time::Duration,
};

use duckdb::Connection;
#[cfg(feature = "test-utils")]
use etl::pipeline::PipelineId;
use etl::{
    config::BatchConfig,
    event::EventType,
    store::{StateStore, TableRetryPolicy, TableState, TableStateType},
    test_utils::{
        database::{spawn_source_database, test_table_name},
        event::EventCondition,
        pipeline::{
            PipelineBuilder, create_pipeline, create_pipeline_with_batch_config, random_pipeline_id,
        },
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{TableSelection, insert_mock_data, setup_test_database_schema},
    },
};
use etl_config::shared::DuckLakeCopyBufferConfig;
use etl_destinations::ducklake::{
    DuckLakeDestination, DuckLakeTableName, table_name_to_ducklake_table_name,
};
use etl_maintenance::ducklake::RedactedDuckDbError;
use etl_postgres::{below_version, tokio::test_utils::TableModification, version::POSTGRES_15};
use etl_telemetry::tracing::init_test_tracing;
use pg_escape::{quote_identifier, quote_literal};
use rust_decimal::Decimal;
use tokio::time::timeout;
use url::Url;

use crate::support::ducklake::{
    checkpoint_lake, create_test_lake, open_lake_conn, qualified_lake_table_name,
};

/// Row size that exceeds the test's preferred 8 MiB batch limit.
const OVERSIZED_COPY_ROW_BYTES: i32 = 9_000_000;

/// Stages the first row, fails on the second, and checks that maintenance can
/// acquire the session fence while the table waits for a manual retry.
async fn assert_failed_copy_releases_session(
    payload_type: &str,
    source_values: &str,
    expected_error: &str,
) {
    let database = spawn_source_database().await;
    let table = test_table_name("failed_copy");
    let table_id =
        database.create_table(table.clone(), false, &[("payload", payload_type)]).await.unwrap();
    let publication = "failed_copy_pub";
    database.create_publication(publication, std::slice::from_ref(&table)).await.unwrap();
    database
        .run_sql(&format!("insert into {} values {source_values}", table.as_quoted_identifier()))
        .await
        .unwrap();

    let lake = create_test_lake("failed_copy_session").await;
    let store = TestStore::new();
    let destination = DuckLakeDestination::builder(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        NonZeroU16::MIN,
        store.clone(),
    )
    .copy_buffer(DuckLakeCopyBufferConfig {
        enabled: true,
        target_bytes: NonZeroU64::new(1024).unwrap(),
        max_total_bytes: 4096,
    })
    .build()
    .await
    .unwrap();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        random_pipeline_id(),
        publication.to_owned(),
        store.clone(),
        destination.clone(),
    )
    .with_batch_config(BatchConfig {
        max_fill_ms: 1000,
        memory_budget_ratio: 0.2,
        max_bytes: NonZeroU64::MIN,
    })
    .with_max_copy_connections_per_table(1)
    .build();

    let errored = store.notify_on_table_state_type(table_id, TableStateType::Errored).await;

    pipeline.start().await.unwrap();

    timeout(Duration::from_secs(30), errored.notified()).await.unwrap();

    let Some(TableState::Errored { retry_policy, source_err, .. }) =
        store.get_table_state(table_id).await.unwrap()
    else {
        panic!("expected a table error");
    };
    assert_eq!(retry_policy, TableRetryPolicy::ManualRetry);
    assert!(source_err.to_string().to_ascii_lowercase().contains(expected_error));
    assert!(destination.copy_buffer_peak_staged_bytes() > 0);

    let pause = timeout(Duration::from_secs(5), destination.acquire_external_maintenance_pause())
        .await
        .unwrap();
    drop(pause);

    pipeline.shutdown_and_wait().await.unwrap();

    let table_name = table_name_to_ducklake_table_name(&table).unwrap();
    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    assert_eq!(count_applied_batches(&conn, &table_name, "copy"), 0);
    assert_eq!(count_applied_batches(&conn, &table_name, "copy_complete"), 0);
}

/// Expected row shape after adding columns during replication.
#[derive(Debug, Eq, PartialEq)]
struct SchemaAddRow {
    id: i64,
    name: String,
    age: i32,
    email: Option<String>,
    score: Option<i32>,
}

/// Expected row shape after a rename cycle and same-name replacement.
#[derive(Debug, Eq, PartialEq)]
struct SchemaMultiRow {
    id: i64,
    status: String,
    name: Option<String>,
    age: Option<String>,
}

/// Expected row shape after schema evolution followed by mutations.
#[derive(Debug, Eq, PartialEq)]
struct SchemaMutationRow {
    id: i64,
    full_name: String,
    visits: i32,
    email: Option<String>,
}

/// Expected row shape after generated-column rotation.
#[derive(Debug, Eq, PartialEq)]
struct DdlRotationRow {
    id: i64,
    text_col: String,
    ddl_col_0_0: Option<String>,
}

/// Expected row shape after generated-column type changes.
#[derive(Debug, Eq, PartialEq)]
struct DdlTypeRow {
    id: i64,
    text_col: String,
    ddl_col_0_0: Option<String>,
    ddl_col_1_0: Option<i32>,
    ddl_col_2_0: Option<bool>,
    ddl_col_3_0_is_present: bool,
    ddl_col_4_0: Option<Decimal>,
}

/// Counts one applied-marker kind for a destination table.
fn count_applied_batches(
    conn: &Connection,
    table_name: &DuckLakeTableName,
    batch_kind: &str,
) -> i64 {
    let sql = format!(
        "select count(*) from {}.{} where table_name = {} and batch_kind = {}",
        quote_identifier("lake"),
        quote_identifier("__etl_applied_table_batches"),
        quote_literal(&table_name.id()),
        quote_literal(batch_kind),
    );
    conn.query_row(&sql, [], |row| row.get(0)).map_err(RedactedDuckDbError::from).unwrap()
}

/// Summarizes copied payload rows without loading their contents into the test
/// process.
fn query_payload_summary(conn: &Connection, table_name: &DuckLakeTableName) -> (i64, i64, i64) {
    let sql = format!(
        "select count(*), count(distinct payload), min(length(payload)) from {}",
        qualified_lake_table_name(table_name)
    );
    conn.query_row(&sql, [], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
}

fn query_user_rows(conn: &Connection, table_name: &DuckLakeTableName) -> Vec<(i64, String, i32)> {
    let sql =
        format!("select id, name, age from {} order by id", qualified_lake_table_name(table_name));
    let mut statement = conn.prepare(&sql).map_err(RedactedDuckDbError::from).unwrap();
    let mut rows = statement.query([]).map_err(RedactedDuckDbError::from).unwrap();
    let mut result = Vec::new();

    while let Some(row) = rows.next().map_err(RedactedDuckDbError::from).unwrap() {
        result.push((row.get(0).unwrap(), row.get(1).unwrap(), row.get(2).unwrap()));
    }

    result
}

fn query_order_rows(conn: &Connection, table_name: &DuckLakeTableName) -> Vec<(i64, String)> {
    let sql = format!(
        "select id, description from {} order by id",
        qualified_lake_table_name(table_name)
    );
    let mut statement = conn.prepare(&sql).map_err(RedactedDuckDbError::from).unwrap();
    let mut rows = statement.query([]).map_err(RedactedDuckDbError::from).unwrap();
    let mut result = Vec::new();

    while let Some(row) = rows.next().map_err(RedactedDuckDbError::from).unwrap() {
        result.push((row.get(0).unwrap(), row.get(1).unwrap()));
    }

    result
}

/// Returns DuckLake's column names in catalog order.
fn query_table_columns(conn: &Connection, table_name: &DuckLakeTableName) -> Vec<String> {
    let sql = format!(
        "select column_name from information_schema.columns where table_catalog = {} and \
         table_schema = {} and table_name = {} order by ordinal_position",
        quote_literal("lake"),
        quote_literal(table_name.schema()),
        quote_literal(table_name.table())
    );
    let mut statement = conn.prepare(&sql).map_err(RedactedDuckDbError::from).unwrap();
    let mut rows = statement.query([]).map_err(RedactedDuckDbError::from).unwrap();
    let mut result = Vec::new();

    while let Some(row) = rows.next().map_err(RedactedDuckDbError::from).unwrap() {
        result.push(row.get(0).unwrap());
    }

    result
}

/// Queries rows written before and after a case-only source rename.
fn query_case_mapped_rows(conn: &Connection, table_name: &DuckLakeTableName) -> Vec<(i64, String)> {
    let sql = format!(
        "select id, display_name from {} order by id",
        qualified_lake_table_name(table_name)
    );
    let mut statement = conn.prepare(&sql).map_err(RedactedDuckDbError::from).unwrap();
    let mut rows = statement.query([]).map_err(RedactedDuckDbError::from).unwrap();
    let mut result = Vec::new();

    while let Some(row) = rows.next().map_err(RedactedDuckDbError::from).unwrap() {
        result.push((row.get(0).unwrap(), row.get(1).unwrap()));
    }

    result
}

/// Queries rows after adding columns.
fn query_schema_add_rows(conn: &Connection, table_name: &DuckLakeTableName) -> Vec<SchemaAddRow> {
    let sql = format!(
        "select id, name, age, email, score from {} order by id",
        qualified_lake_table_name(table_name)
    );
    let mut statement = conn.prepare(&sql).map_err(RedactedDuckDbError::from).unwrap();
    let mut rows = statement.query([]).map_err(RedactedDuckDbError::from).unwrap();
    let mut result = Vec::new();

    while let Some(row) = rows.next().map_err(RedactedDuckDbError::from).unwrap() {
        result.push(SchemaAddRow {
            id: row.get(0).unwrap(),
            name: row.get(1).unwrap(),
            age: row.get(2).unwrap(),
            email: row.get(3).unwrap(),
            score: row.get(4).unwrap(),
        });
    }

    result
}

/// Queries rows after an existing source column enters the replication mask.
fn query_publication_add_rows(
    conn: &Connection,
    table_name: &DuckLakeTableName,
) -> Vec<(i64, String, Option<String>)> {
    let sql = format!(
        "select id, name, status from {} order by id",
        qualified_lake_table_name(table_name)
    );
    let mut statement = conn.prepare(&sql).map_err(RedactedDuckDbError::from).unwrap();
    let mut rows = statement.query([]).map_err(RedactedDuckDbError::from).unwrap();
    let mut result = Vec::new();

    while let Some(row) = rows.next().map_err(RedactedDuckDbError::from).unwrap() {
        result.push((row.get(0).unwrap(), row.get(1).unwrap(), row.get(2).unwrap()));
    }

    result
}

/// Queries rows after a rename cycle and same-name replacement.
fn query_schema_multi_rows(
    conn: &Connection,
    table_name: &DuckLakeTableName,
) -> Vec<SchemaMultiRow> {
    let sql = format!(
        "select id, status, name, age from {} order by id",
        qualified_lake_table_name(table_name)
    );
    let mut statement = conn.prepare(&sql).map_err(RedactedDuckDbError::from).unwrap();
    let mut rows = statement.query([]).map_err(RedactedDuckDbError::from).unwrap();
    let mut result = Vec::new();

    while let Some(row) = rows.next().map_err(RedactedDuckDbError::from).unwrap() {
        result.push(SchemaMultiRow {
            id: row.get(0).unwrap(),
            status: row.get(1).unwrap(),
            name: row.get(2).unwrap(),
            age: row.get(3).unwrap(),
        });
    }

    result
}

/// Queries rows after mutations against the evolved schema.
fn query_schema_mutation_rows(
    conn: &Connection,
    table_name: &DuckLakeTableName,
) -> Vec<SchemaMutationRow> {
    let sql = format!(
        "select id, full_name, visits, email from {} order by id",
        qualified_lake_table_name(table_name)
    );
    let mut statement = conn.prepare(&sql).map_err(RedactedDuckDbError::from).unwrap();
    let mut rows = statement.query([]).map_err(RedactedDuckDbError::from).unwrap();
    let mut result = Vec::new();

    while let Some(row) = rows.next().map_err(RedactedDuckDbError::from).unwrap() {
        result.push(SchemaMutationRow {
            id: row.get(0).unwrap(),
            full_name: row.get(1).unwrap(),
            visits: row.get(2).unwrap(),
            email: row.get(3).unwrap(),
        });
    }

    result
}

/// Queries rows after generated-column rotation.
fn query_ddl_rotation_rows(
    conn: &Connection,
    table_name: &DuckLakeTableName,
) -> Vec<DdlRotationRow> {
    let sql = format!(
        "select id, text_col, ddl_col_0_0 from {} order by id",
        qualified_lake_table_name(table_name)
    );
    let mut statement = conn.prepare(&sql).map_err(RedactedDuckDbError::from).unwrap();
    let mut rows = statement.query([]).map_err(RedactedDuckDbError::from).unwrap();
    let mut result = Vec::new();

    while let Some(row) = rows.next().map_err(RedactedDuckDbError::from).unwrap() {
        result.push(DdlRotationRow {
            id: row.get(0).unwrap(),
            text_col: row.get(1).unwrap(),
            ddl_col_0_0: row.get(2).unwrap(),
        });
    }

    result
}

/// Queries the final row after generated-column type changes.
fn query_ddl_type_row(conn: &Connection, table_name: &DuckLakeTableName) -> DdlTypeRow {
    let sql = format!(
        "select id, text_col, ddl_col_0_0, ddl_col_1_0, ddl_col_2_0, ddl_col_3_0 is not null, \
         ddl_col_4_0 from {} where id = 5",
        qualified_lake_table_name(table_name)
    );
    let mut statement = conn.prepare(&sql).map_err(RedactedDuckDbError::from).unwrap();
    let row = statement.query_row([], |row| {
        Ok(DdlTypeRow {
            id: row.get(0)?,
            text_col: row.get(1)?,
            ddl_col_0_0: row.get(2)?,
            ddl_col_1_0: row.get(3)?,
            ddl_col_2_0: row.get(4)?,
            ddl_col_3_0_is_present: row.get(5)?,
            ddl_col_4_0: row.get(6)?,
        })
    });

    row.map_err(RedactedDuckDbError::from).unwrap()
}

async fn build_destination(
    catalog_url: &Url,
    data_url: &Url,
    store: TestStore,
) -> TestDestinationWrapper<DuckLakeDestination<TestStore>> {
    let raw_destination = DuckLakeDestination::new(
        catalog_url.clone(),
        data_url.clone(),
        NonZeroU16::MIN,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    TestDestinationWrapper::wrap(raw_destination)
}

/// Builds each restart with a cold, persistent state store and a new DuckDB
/// instance, matching the resources reconstructed by the replicator process.
#[cfg(feature = "test-utils")]
async fn build_shutdown_replay_pipeline(
    config: &etl::config::PgConnectionConfig,
    pipeline_id: PipelineId,
    publication: String,
    catalog: &Url,
    data: &Url,
) -> (
    etl::pipeline::Pipeline<
        etl::store::PostgresStore,
        DuckLakeDestination<etl::store::PostgresStore>,
    >,
    etl::store::PostgresStore,
) {
    let store = etl::store::PostgresStore::new(&pipeline_id, config.clone()).await.unwrap();
    let destination = DuckLakeDestination::new(
        catalog.clone(),
        data.clone(),
        NonZeroU16::MIN,
        None,
        None,
        None,
        None,
        store.clone(),
    )
    .await
    .unwrap();
    let pipeline = etl::test_utils::pipeline::PipelineBuilder::new(
        config.clone(),
        pipeline_id,
        publication,
        store.clone(),
        destination,
    )
    .with_shutdown_drain_timeout_ms(250)
    .with_batch_config(BatchConfig { max_fill_ms: 100, ..BatchConfig::default() })
    .build();
    (pipeline, store)
}

/// Generates mixed CDC with repeated updates, deletes, key reuse, and two
/// tables. Every cycle is a short source transaction; the initial burst is
/// committed together to force a partially applied destination sequence.
#[cfg(feature = "test-utils")]
fn shutdown_traffic_sql(users: &str, orders: &str, id: i64) -> String {
    let existing = id % 100 + 1;
    format!(
        "insert into {users} (id, name, age) values ({id}, repeat('payload', 64), 1);
         update {users} set age = age + 1, name = 'updated_' || age where id = {existing};
         delete from {users} where id = {id};
         insert into {users} (id, name, age) values ({id}, 'reused', 2);
         insert into {orders} (id, description) values ({id}, 'new_order');
         update {orders} set description = 'updated_{id}' where id = {existing};
         delete from {orders} where id = {id};"
    )
}

/// A source decode error must release staging before the pipeline reports it.
#[tokio::test(flavor = "multi_thread")]
async fn source_copy_failure_releases_ducklake_session() {
    assert_failed_copy_releases_session(
        "text[]",
        "(array['valid']), (array[['two'], ['dimensions']])",
        "multidimensional",
    )
    .await;
}

/// A rejected destination batch must release rows accepted earlier in the copy.
#[tokio::test(flavor = "multi_thread")]
async fn ducklake_copy_failure_releases_ducklake_session() {
    assert_failed_copy_releases_session(
        "text",
        "('valid'), (repeat('x', 8192))",
        "ducklake copy batch exceeds the configured buffer maximum",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_and_streaming_with_restart() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::Both).await;
    let lake = create_test_lake("table_copy_and_streaming_with_restart").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let users_table_name =
        table_name_to_ducklake_table_name(&database_schema.users_schema().name).unwrap();
    let orders_table_name =
        table_name_to_ducklake_table_name(&database_schema.orders_schema().name).unwrap();

    insert_mock_data(
        &mut database,
        &database_schema.users_schema().name,
        &database_schema.orders_schema().name,
        1..=2,
        false,
    )
    .await;

    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();

    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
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
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(
        query_user_rows(&conn, &users_table_name),
        vec![(1, "user_1".to_owned(), 1), (2, "user_2".to_owned(), 2),]
    );
    assert_eq!(
        query_order_rows(&conn, &orders_table_name),
        vec![(1, "description_1".to_owned()), (2, "description_2".to_owned()),]
    );
    assert_eq!(count_applied_batches(&conn, &users_table_name, "copy_complete"), 1);
    assert_eq!(count_applied_batches(&conn, &orders_table_name, "copy_complete"), 1);
    drop(conn);

    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    pipeline.start().await.unwrap();

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Insert, database_schema.users_schema().id, 2),
            EventCondition::TableCount(EventType::Insert, database_schema.orders_schema().id, 2),
        ])
        .await;

    insert_mock_data(
        &mut database,
        &database_schema.users_schema().name,
        &database_schema.orders_schema().name,
        3..=4,
        false,
    )
    .await;

    events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(
        query_user_rows(&conn, &users_table_name),
        vec![
            (1, "user_1".to_owned(), 1),
            (2, "user_2".to_owned(), 2),
            (3, "user_3".to_owned(), 3),
            (4, "user_4".to_owned(), 4),
        ]
    );
    assert_eq!(
        query_order_rows(&conn, &orders_table_name),
        vec![
            (1, "description_1".to_owned()),
            (2, "description_2".to_owned()),
            (3, "description_3".to_owned()),
            (4, "description_4".to_owned()),
        ]
    );
}

/// Copy chunks with identical contents must not collapse to one applied marker.
/// Each row exceeds the test's 8 MiB batch limit, forcing the source copy
/// stream to emit two separate batches.
#[tokio::test(flavor = "multi_thread")]
async fn table_copy_preserves_identical_oversized_rows_across_batches() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let source_table_name = test_table_name("ducklake_identical_copy_batches");
    let table_id = database
        .create_table(source_table_name.clone(), false, &[("payload", "text not null")])
        .await
        .unwrap();
    let publication_name = "test_pub_ducklake_identical_copy_batches";
    database
        .create_publication(publication_name, std::slice::from_ref(&source_table_name))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (payload) select repeat('a', {OVERSIZED_COPY_ROW_BYTES}) from \
             generate_series(1, 2)",
            source_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let source_summary: (i64, i64, i32) = database
        .client
        .as_ref()
        .unwrap()
        .query_one(
            &format!(
                "select count(*), count(distinct payload), min(octet_length(payload)) from {}",
                source_table_name.as_quoted_identifier()
            ),
            &[],
        )
        .await
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .unwrap();
    assert_eq!(source_summary, (2, 1, OVERSIZED_COPY_ROW_BYTES));

    let lake =
        create_test_lake("table_copy_preserves_identical_oversized_rows_across_batches").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let ducklake_table_name = table_name_to_ducklake_table_name(&source_table_name).unwrap();
    let store = TestStore::new();
    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline_with_batch_config(
        &database.config,
        random_pipeline_id(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
        BatchConfig {
            max_fill_ms: 1000,
            memory_budget_ratio: 0.2,
            max_bytes: NonZeroU64::new(8 * 1024 * 1024).unwrap(),
        },
    );
    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();
    table_sync_complete_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(
        query_payload_summary(&conn, &ducklake_table_name),
        (2, 1, i64::from(OVERSIZED_COPY_ROW_BYTES))
    );
    assert_eq!(count_applied_batches(&conn, &ducklake_table_name, "copy"), 2);
    assert_eq!(count_applied_batches(&conn, &ducklake_table_name, "copy_complete"), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_reset_drops_destination_table_before_recopy() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let lake = create_test_lake("table_copy_reset_drops_destination_table_before_recopy").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let users_schema = database_schema.users_schema();
    let users_table_name = table_name_to_ducklake_table_name(&users_schema.name).unwrap();
    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();

    database
        .insert_values(users_schema.name.clone(), &["name", "age"], &[&"before_1", &1])
        .await
        .unwrap();
    database
        .insert_values(users_schema.name.clone(), &["name", "age"], &[&"before_2", &2])
        .await
        .unwrap();

    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let users_sync_complete_notify = store.notify_on_table_sync_complete(users_schema.id).await;

    pipeline.start().await.unwrap();

    users_sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(
        query_user_rows(&conn, &users_table_name),
        vec![(1, "before_1".to_owned(), 1), (2, "before_2".to_owned(), 2)]
    );
    drop(conn);
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    database
        .run_sql(&format!("delete from {} where true", users_schema.name.as_quoted_identifier()))
        .await
        .unwrap();
    database
        .insert_values(users_schema.name.clone(), &["name", "age"], &[&"after", &3])
        .await
        .unwrap();
    store.reset_table_state(users_schema.id).await.unwrap();

    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let users_sync_complete_notify = store.notify_on_table_sync_complete(users_schema.id).await;

    pipeline.start().await.unwrap();

    users_sync_complete_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    assert!(destination.was_table_dropped_for_copy(users_schema.id).await);
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(query_user_rows(&conn, &users_table_name), vec![(3, "after".to_owned(), 3)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_and_streaming_without_restart() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::Both).await;
    let lake = create_test_lake("table_copy_and_streaming_without_restart").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let users_table_name =
        table_name_to_ducklake_table_name(&database_schema.users_schema().name).unwrap();
    let orders_table_name =
        table_name_to_ducklake_table_name(&database_schema.orders_schema().name).unwrap();

    insert_mock_data(
        &mut database,
        &database_schema.users_schema().name,
        &database_schema.orders_schema().name,
        1..=2,
        false,
    )
    .await;

    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();

    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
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

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Insert, database_schema.users_schema().id, 2),
            EventCondition::TableCount(EventType::Insert, database_schema.orders_schema().id, 2),
        ])
        .await;

    insert_mock_data(
        &mut database,
        &database_schema.users_schema().name,
        &database_schema.orders_schema().name,
        3..=4,
        false,
    )
    .await;

    events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(
        query_user_rows(&conn, &users_table_name),
        vec![
            (1, "user_1".to_owned(), 1),
            (2, "user_2".to_owned(), 2),
            (3, "user_3".to_owned(), 3),
            (4, "user_4".to_owned(), 4),
        ]
    );
    assert_eq!(
        query_order_rows(&conn, &orders_table_name),
        vec![
            (1, "description_1".to_owned()),
            (2, "description_2".to_owned()),
            (3, "description_3".to_owned()),
            (4, "description_4".to_owned()),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn table_insert_update_delete() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let lake = create_test_lake("table_insert_update_delete").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let users_table_name =
        table_name_to_ducklake_table_name(&database_schema.users_schema().name).unwrap();

    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();
    let users_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;

    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    pipeline.start().await.unwrap();
    users_sync_complete_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(
            EventType::Insert,
            database_schema.users_schema().id,
            1,
        )])
        .await;

    database
        .insert_values(
            database_schema.users_schema().name.clone(),
            &["name", "age"],
            &[&"user_1", &1],
        )
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(query_user_rows(&conn, &users_table_name), vec![(1, "user_1".to_owned(), 1)]);
    drop(conn);

    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    pipeline.start().await.unwrap();

    let events_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(
            EventType::Update,
            database_schema.users_schema().id,
            1,
        )])
        .await;

    database
        .update_values(
            database_schema.users_schema().name.clone(),
            &["name", "age"],
            &[&"user_10", &10i32],
        )
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(query_user_rows(&conn, &users_table_name), vec![(1, "user_10".to_owned(), 10)]);
    drop(conn);

    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    pipeline.start().await.unwrap();

    let events_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(
            EventType::Delete,
            database_schema.users_schema().id,
            1,
        )])
        .await;

    database
        .delete_values(database_schema.users_schema().name.clone(), &["id"], &["1"], "")
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert!(query_user_rows(&conn, &users_table_name).is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn cdc_streaming_with_truncate() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::Both).await;
    let lake = create_test_lake("cdc_streaming_with_truncate").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let users_table_name =
        table_name_to_ducklake_table_name(&database_schema.users_schema().name).unwrap();
    let orders_table_name =
        table_name_to_ducklake_table_name(&database_schema.orders_schema().name).unwrap();

    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();
    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;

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

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Insert, database_schema.users_schema().id, 2),
            EventCondition::TableCount(EventType::Insert, database_schema.orders_schema().id, 2),
        ])
        .await;

    insert_mock_data(
        &mut database,
        &database_schema.users_schema().name,
        &database_schema.orders_schema().name,
        1..=2,
        false,
    )
    .await;

    events_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Truncate, database_schema.users_schema().id, 1),
            EventCondition::TableCount(EventType::Truncate, database_schema.orders_schema().id, 1),
        ])
        .await;

    database.truncate_table(database_schema.users_schema().name.clone()).await.unwrap();
    database.truncate_table(database_schema.orders_schema().name.clone()).await.unwrap();

    events_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Insert, database_schema.users_schema().id, 4),
            EventCondition::TableCount(EventType::Insert, database_schema.orders_schema().id, 4),
        ])
        .await;

    insert_mock_data(
        &mut database,
        &database_schema.users_schema().name,
        &database_schema.orders_schema().name,
        3..=4,
        false,
    )
    .await;

    events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(
        query_user_rows(&conn, &users_table_name),
        vec![(3, "user_3".to_owned(), 3), (4, "user_4".to_owned(), 4),]
    );
    assert_eq!(
        query_order_rows(&conn, &orders_table_name),
        vec![(3, "description_3".to_owned()), (4, "description_4".to_owned()),]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_change_add_column() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let table_name = test_table_name("ducklake_schema_add_col");
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[("name", "text not null"), ("age", "integer not null")],
        )
        .await
        .unwrap();
    let publication_name = "test_pub_ducklake_schema_add";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();
    database
        .run_sql(&format!(
            "insert into {} (name, age) values ('Alice', 25)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let lake = create_test_lake("schema_change_add_column").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let ducklake_table_name = table_name_to_ducklake_table_name(&table_name).unwrap();
    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();
    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );
    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();
    table_sync_complete_notify.notified().await;

    let initial_metadata = store.get_destination_table_metadata(table_id).await.unwrap().unwrap();
    assert!(initial_metadata.is_applied());
    let initial_snapshot_id = initial_metadata.snapshot_id();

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
        .run_sql(&format!(
            "insert into {} (name, age, email, score) values ('Bob', 30, 'bob@example.com', 7)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let final_metadata = store.get_destination_table_metadata(table_id).await.unwrap().unwrap();
    assert!(final_metadata.is_applied());
    assert!(final_metadata.snapshot_id() > initial_snapshot_id);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(
        query_schema_add_rows(&conn, &ducklake_table_name),
        vec![
            SchemaAddRow { id: 1, name: "Alice".to_owned(), age: 25, email: None, score: Some(0) },
            SchemaAddRow {
                id: 2,
                name: "Bob".to_owned(),
                age: 30,
                email: Some("bob@example.com".to_owned()),
                score: Some(7),
            },
        ]
    );
}

/// Ordered and combined DDL retain historical values while native defaults
/// follow the final source default, including removal.
#[tokio::test(flavor = "multi_thread")]
async fn ddl_defaults_preserve_existing_rows_and_future_defaults() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let table_name = test_table_name("ordered_ddl_defaults");
    let table_id =
        database.create_table(table_name.clone(), true, &[("value", "integer")]).await.unwrap();
    let table = table_name.as_quoted_identifier();
    database.run_sql(&format!("insert into {table} default values")).await.unwrap();
    let publication = "ordered_ddl_defaults_pub";
    database.create_publication(publication, std::slice::from_ref(&table_name)).await.unwrap();
    let lake = create_test_lake("ordered_ddl_defaults").await;
    let store = TestStore::new();
    let destination = build_destination(&lake.catalog_url, &lake.data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id().as_str(),
        publication.to_owned(),
        store.clone(),
        destination.clone(),
    );
    let synced = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    synced.notified().await;

    let applied = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    let transaction = database.begin_transaction().await;
    for clauses in [
        "add column ordered_value integer default 1",
        "alter column ordered_value set default 2",
        "add column combined_value integer default 1, alter column combined_value set default 2",
        "add column dropped_default integer default 1",
        "alter column dropped_default drop default",
    ] {
        transaction.run_sql(&format!("alter table {table} {clauses}")).await.unwrap();
    }
    transaction.run_sql(&format!("insert into {table} default values")).await.unwrap();
    transaction.commit_transaction().await;

    applied.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&lake.catalog_url, &lake.data_url);

    // Compare replicated and native inserts to check the default that
    // subsequent writes see.
    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    let target =
        qualified_lake_table_name(&table_name_to_ducklake_table_name(&table_name).unwrap());
    conn.execute_batch(&format!("insert into {target} (id) values (3)")).unwrap();
    let mut statement = conn
        .prepare(&format!(
            "select id, ordered_value, combined_value, dropped_default from {target} order by id"
        ))
        .unwrap();
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Option<i32>>(1)?,
                row.get::<_, Option<i32>>(2)?,
                row.get::<_, Option<i32>>(3)?,
            ))
        })
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(
        rows,
        [(1, Some(1), Some(1), Some(1)), (2, Some(2), Some(2), None), (3, Some(2), Some(2), None),]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn case_only_rename_keeps_canonical_ducklake_column() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let table_name = test_table_name("ducklake_case_only_rename");
    let table_id = database
        .create_table(table_name.clone(), true, &[("display_name", "text not null")])
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "alter table {} rename column {} to {}",
            table_name.as_quoted_identifier(),
            quote_identifier("display_name"),
            quote_identifier("DISPLAY_NAME")
        ))
        .await
        .unwrap();
    let publication_name = "test_pub_ducklake_case_only_rename";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();
    database
        .run_sql(&format!(
            "insert into {} ({}) values ('Alice')",
            table_name.as_quoted_identifier(),
            quote_identifier("DISPLAY_NAME")
        ))
        .await
        .unwrap();

    let lake = create_test_lake("case_only_rename_keeps_canonical_ducklake_column").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let ducklake_table_name = table_name_to_ducklake_table_name(&table_name).unwrap();
    let store = TestStore::new();
    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );
    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();
    table_sync_complete_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 1),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
        ])
        .await;
    database
        .run_sql(&format!(
            "alter table {} rename column {} to {}",
            table_name.as_quoted_identifier(),
            quote_identifier("DISPLAY_NAME"),
            quote_identifier("display_name")
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} ({}) values ('Bob')",
            table_name.as_quoted_identifier(),
            quote_identifier("display_name")
        ))
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(query_table_columns(&conn, &ducklake_table_name), ["id", "display_name"]);
    assert_eq!(
        query_case_mapped_rows(&conn, &ducklake_table_name),
        [(1, "Alice".to_owned()), (2, "Bob".to_owned())]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_mask_adds_existing_defaulted_column_without_backfill() {
    init_test_tracing();

    let database = spawn_source_database().await;
    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for publication column lists");
        return;
    }

    let table_name = test_table_name("ducklake_publication_add_col");
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[("name", "text not null"), ("status", "text not null default 'pending'::text")],
        )
        .await
        .unwrap();
    let publication_name = "test_pub_ducklake_publication_add";
    database
        .run_sql(&format!(
            "create publication {} for table {} (id, name)",
            quote_identifier(publication_name),
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (name) values ('Alice')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let lake = create_test_lake("publication_mask_adds_existing_defaulted_column").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let ducklake_table_name = table_name_to_ducklake_table_name(&table_name).unwrap();
    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();
    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );
    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();
    table_sync_complete_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 1),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
        ])
        .await;

    database
        .run_sql(&format!(
            "alter publication {} set table {} (id, name, status)",
            quote_identifier(publication_name),
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (name, status) values ('Bob', 'replicated')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(
        query_publication_add_rows(&conn, &ducklake_table_name),
        vec![(1, "Alice".to_owned(), None), (2, "Bob".to_owned(), Some("replicated".to_owned())),]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_change_is_visible_to_already_open_connection() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let table_name = test_table_name("ducklake_schema_open_conn");
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[("name", "text not null"), ("age", "integer not null")],
        )
        .await
        .unwrap();
    let publication_name = "test_pub_ducklake_schema_open_conn";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();
    database
        .run_sql(&format!(
            "insert into {} (name, age) values ('Alice', 25)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let lake = create_test_lake("schema_change_is_visible_to_already_open_connection").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let ducklake_table_name = table_name_to_ducklake_table_name(&table_name).unwrap();
    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();
    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );
    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();
    table_sync_complete_notify.notified().await;

    checkpoint_lake(&catalog_url, &data_url);
    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(query_table_columns(&conn, &ducklake_table_name), vec!["id", "name", "age"]);

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 1),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
        ])
        .await;

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn { name: "email", data_type: "text" }],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (name, age, email) values ('Bob', 30, 'bob@example.com')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    assert_eq!(
        query_table_columns(&conn, &ducklake_table_name),
        vec!["id", "name", "age", "email"]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_change_ordered_name_reuse() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let table_name = test_table_name("ducklake_schema_multi");
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[("name", "text not null"), ("age", "integer not null"), ("status", "text")],
        )
        .await
        .unwrap();
    let publication_name = "test_pub_ducklake_schema_multi";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();
    database
        .run_sql(&format!(
            "insert into {} (name, age, status) values ('Alice', 25, 'active')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let lake = create_test_lake("schema_change_ordered_name_reuse").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let ducklake_table_name = table_name_to_ducklake_table_name(&table_name).unwrap();
    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();
    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );
    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();
    table_sync_complete_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 1),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
        ])
        .await;

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::RenameColumn {
                old_name: "name",
                new_name: "supabase_etl_source_swap",
            }],
        )
        .await
        .unwrap();
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::RenameColumn { old_name: "status", new_name: "name" }],
        )
        .await
        .unwrap();
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::RenameColumn {
                old_name: "supabase_etl_source_swap",
                new_name: "status",
            }],
        )
        .await
        .unwrap();
    database
        .alter_table(
            table_name.clone(),
            &[
                TableModification::DropColumn { name: "age" },
                TableModification::AddColumn { name: "age", data_type: "text" },
            ],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (status, name, age) values ('Bob', 'pending', 'thirty')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(
        query_table_columns(&conn, &ducklake_table_name),
        vec!["id", "status", "name", "age"]
    );
    assert_eq!(
        query_schema_multi_rows(&conn, &ducklake_table_name),
        vec![
            SchemaMultiRow {
                id: 1,
                status: "Alice".to_owned(),
                name: Some("active".to_owned()),
                age: None,
            },
            SchemaMultiRow {
                id: 2,
                status: "Bob".to_owned(),
                name: Some("pending".to_owned()),
                age: Some("thirty".to_owned()),
            },
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_change_then_update_and_delete() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let table_name = test_table_name("ducklake_schema_mutation");
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[("name", "text not null"), ("visits", "integer not null")],
        )
        .await
        .unwrap();
    let publication_name = "test_pub_ducklake_schema_mutation";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();
    database
        .run_sql(&format!(
            "insert into {} (name, visits) values ('Alice', 1)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let lake = create_test_lake("schema_change_then_update_and_delete").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let ducklake_table_name = table_name_to_ducklake_table_name(&table_name).unwrap();
    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();
    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );
    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();
    table_sync_complete_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 1),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
            EventCondition::TableCount(EventType::Update, table_id, 1),
            EventCondition::TableCount(EventType::Delete, table_id, 1),
        ])
        .await;

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::RenameColumn { old_name: "name", new_name: "full_name" }],
        )
        .await
        .unwrap();
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn { name: "email", data_type: "text" }],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (full_name, visits, email) values ('Bob', 1, 'bob@example.com')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "update {} set full_name = 'Alice Smith', visits = 2, email = 'alice@example.com' \
             where id = 1",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "delete from {} where full_name = 'Bob'",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(
        query_table_columns(&conn, &ducklake_table_name),
        vec!["id", "full_name", "visits", "email"]
    );
    assert_eq!(
        query_schema_mutation_rows(&conn, &ducklake_table_name),
        vec![SchemaMutationRow {
            id: 1,
            full_name: "Alice Smith".to_owned(),
            visits: 2,
            email: Some("alice@example.com".to_owned()),
        }]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_change_handles_generated_column_rotation() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let table_name = test_table_name("ducklake_schema_rotation");
    let table_id = database
        .create_table(table_name.clone(), true, &[("text_col", "text not null")])
        .await
        .unwrap();
    let publication_name = "test_pub_ducklake_schema_rotation";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let lake = create_test_lake("schema_change_handles_generated_column_rotation").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let ducklake_table_name = table_name_to_ducklake_table_name(&table_name).unwrap();
    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();
    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );
    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();
    table_sync_complete_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 1),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
        ])
        .await;
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn { name: "ddl_col_0_0", data_type: "text" }],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (text_col, ddl_col_0_0) values ('after_add', 'slot0_v0')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    events_notify.notified().await;
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 2),
            EventCondition::TableCount(EventType::Insert, table_id, 2),
        ])
        .await;
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::RenameColumn { old_name: "ddl_col_0_0", new_name: "ddl_col_0_1" }],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (text_col, ddl_col_0_1) values ('after_rename', 'slot0_v1')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    events_notify.notified().await;
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 3),
            EventCondition::TableCount(EventType::Insert, table_id, 3),
        ])
        .await;
    database
        .alter_table(table_name.clone(), &[TableModification::DropColumn { name: "ddl_col_0_1" }])
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (text_col) values ('after_drop')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    events_notify.notified().await;
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 4),
            EventCondition::TableCount(EventType::Insert, table_id, 4),
        ])
        .await;
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn { name: "ddl_col_0_0", data_type: "text" }],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (text_col, ddl_col_0_0) values ('after_readd', 'slot0_readded')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(
        query_table_columns(&conn, &ducklake_table_name),
        vec!["id", "text_col", "ddl_col_0_0"]
    );
    assert_eq!(
        query_ddl_rotation_rows(&conn, &ducklake_table_name),
        vec![
            DdlRotationRow { id: 1, text_col: "after_add".to_owned(), ddl_col_0_0: None },
            DdlRotationRow { id: 2, text_col: "after_rename".to_owned(), ddl_col_0_0: None },
            DdlRotationRow { id: 3, text_col: "after_drop".to_owned(), ddl_col_0_0: None },
            DdlRotationRow {
                id: 4,
                text_col: "after_readd".to_owned(),
                ddl_col_0_0: Some("slot0_readded".to_owned()),
            },
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_change_handles_generated_column_types() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let table_name = test_table_name("ducklake_schema_types");
    let table_id = database
        .create_table(table_name.clone(), true, &[("text_col", "text not null")])
        .await
        .unwrap();
    let publication_name = "test_pub_ducklake_schema_types";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let lake = create_test_lake("schema_change_handles_generated_column_types").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let ducklake_table_name = table_name_to_ducklake_table_name(&table_name).unwrap();
    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();
    let destination = build_destination(&catalog_url, &data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.to_owned(),
        store.clone(),
        destination.clone(),
    );
    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();
    table_sync_complete_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 1),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
        ])
        .await;
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn { name: "ddl_col_0_0", data_type: "text" }],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (text_col, ddl_col_0_0) values ('after_text', 'text_0')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    events_notify.notified().await;
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 2),
            EventCondition::TableCount(EventType::Insert, table_id, 2),
        ])
        .await;
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn { name: "ddl_col_1_0", data_type: "integer" }],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (text_col, ddl_col_0_0, ddl_col_1_0) values ('after_integer', \
             'text_1', 11)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    events_notify.notified().await;
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 3),
            EventCondition::TableCount(EventType::Insert, table_id, 3),
        ])
        .await;
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn { name: "ddl_col_2_0", data_type: "boolean" }],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (text_col, ddl_col_0_0, ddl_col_1_0, ddl_col_2_0) values \
             ('after_boolean', 'text_2', 22, true)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    events_notify.notified().await;
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 4),
            EventCondition::TableCount(EventType::Insert, table_id, 4),
        ])
        .await;
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn { name: "ddl_col_3_0", data_type: "timestamptz" }],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (text_col, ddl_col_0_0, ddl_col_1_0, ddl_col_2_0, ddl_col_3_0) values \
             ('after_timestamptz', 'text_3', 33, false, '2026-01-02 03:04:05+00'::timestamptz)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    events_notify.notified().await;
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 5),
            EventCondition::TableCount(EventType::Insert, table_id, 5),
        ])
        .await;
    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn { name: "ddl_col_4_0", data_type: "numeric(10, 2)" }],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (text_col, ddl_col_0_0, ddl_col_1_0, ddl_col_2_0, ddl_col_3_0, \
             ddl_col_4_0) values ('after_numeric', 'text_4', 44, true, '2026-01-02 \
             03:04:05+00'::timestamptz, 12345.67)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn(&catalog_url, &data_url);
    assert_eq!(
        query_table_columns(&conn, &ducklake_table_name),
        vec![
            "id",
            "text_col",
            "ddl_col_0_0",
            "ddl_col_1_0",
            "ddl_col_2_0",
            "ddl_col_3_0",
            "ddl_col_4_0",
        ]
    );
    assert_eq!(
        query_ddl_type_row(&conn, &ducklake_table_name),
        DdlTypeRow {
            id: 5,
            text_col: "after_numeric".to_owned(),
            ddl_col_0_0: Some("text_4".to_owned()),
            ddl_col_1_0: Some(44),
            ddl_col_2_0: Some(true),
            ddl_col_3_0_is_present: true,
            ddl_col_4_0: Some(Decimal::new(1234567, 2)),
        }
    );
}

/// Verifies COPY and CDC preserve special temporal values in persisted DuckLake
/// data.
#[tokio::test(flavor = "multi_thread")]
async fn special_temporal_values_survive_copy_and_cdc() {
    init_test_tracing();
    let database = spawn_source_database().await;
    let table_name = test_table_name("special_temporal_values");
    let table_id = database
        .create_table(
            table_name.clone(),
            false,
            &[
                ("id", "bigint primary key"),
                ("d", "date"),
                ("t", "time"),
                ("tz", "timetz"),
                ("ts", "timestamp"),
                ("tsz", "timestamptz"),
                ("da", "date[]"),
                ("ta", "time[]"),
                ("tsa", "timestamp[]"),
                ("tsza", "timestamptz[]"),
            ],
        )
        .await
        .unwrap();
    let publication = "special_temporal_values_pub";
    database.create_publication(publication, std::slice::from_ref(&table_name)).await.unwrap();
    let source = database.client.as_ref().unwrap();
    let source_table = table_name.as_quoted_identifier();
    // Check that infinity and SQL NULL remain distinct inside arrays.
    let values = "'-infinity', '24:00:00', '24:00:00+02', '0044-02-01 11:12:13 BC', 'infinity',
        array['-infinity'::date, null, 'infinity'::date, '0001-01-01 BC'::date],
        array['24:00:00'::time, null, '00:00:00'::time],
        array['infinity'::timestamp, null, '-infinity'::timestamp, '0044-02-01 11:12:13 \
                  BC'::timestamp],
        array['-infinity'::timestamptz, null, 'infinity'::timestamptz]";
    source
        .batch_execute(&format!(
            "alter table {source_table} replica identity full; insert into {source_table} values \
             (1, {values}), (2, {values})"
        ))
        .await
        .unwrap();

    let lake = create_test_lake("special_temporal_values").await;
    let store = TestStore::new();
    let synced = store.notify_on_table_sync_complete(table_id).await;
    let destination = build_destination(&lake.catalog_url, &lake.data_url, store.clone()).await;
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id(),
        publication.to_owned(),
        store,
        destination.clone(),
    );
    pipeline.start().await.unwrap();
    synced.notified().await;
    let applied = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Insert, table_id, 1),
            EventCondition::TableCount(EventType::Update, table_id, 1),
            EventCondition::TableCount(EventType::Delete, table_id, 1),
        ])
        .await;
    source
        .batch_execute(&format!(
            "insert into {source_table} values (3, {values});
        update {source_table} set d = 'infinity', tsz = '-infinity' where id = 2;
        delete from {source_table} where id = 3;"
        ))
        .await
        .unwrap();
    applied.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();
    drop(destination);
    checkpoint_lake(&lake.catalog_url, &lake.data_url);

    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    let destination_table =
        qualified_lake_table_name(&table_name_to_ducklake_table_name(&table_name).unwrap());
    let total: i64 = conn
        .query_row(&format!("select count(*) from {destination_table}"), [], |row| row.get(0))
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(total, 2);
    for (name, predicate) in [
        (
            "date and timestamptz",
            "(id = 1 and d = date '-infinity' and tsz = timestamptz 'infinity') or (id = 2 and d \
             = date 'infinity' and tsz = timestamptz '-infinity')",
        ),
        ("time", "t = time '24:00:00' and t <> time '00:00:00'"),
        ("timetz", "tz = '24:00:00+02'"),
        ("timestamp", "ts = timestamp '-0043-02-01 11:12:13'"),
        ("date array", "da = [date '-infinity', null, date 'infinity', date '0000-01-01']"),
        ("time array", "ta = [time '24:00:00', null, time '00:00:00']"),
        (
            "timestamp array",
            "tsa = [timestamp 'infinity', null, timestamp '-infinity', timestamp '-0043-02-01 \
             11:12:13']",
        ),
        ("timestamptz array", "tsza = [timestamptz '-infinity', null, timestamptz 'infinity']"),
    ] {
        let valid: i64 = conn
            .query_row(
                &format!("select count(*) from {destination_table} where {predicate}"),
                [],
                |row| row.get(0),
            )
            .map_err(RedactedDuckDbError::from)
            .unwrap();
        assert_eq!(valid, 2, "{name}");
    }
}

/// Keeps credentials out of verification panics while preserving the DuckDB
/// error.
#[test]
fn verification_query_errors_redact_credentials() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("attach ':memory:' as lake").unwrap();
    let table_name = DuckLakeTableName::new("main", "password='placeholder-password'");
    let sql =
        format!("select id, name, age from {} order by id", qualified_lake_table_name(&table_name));
    let error = conn.prepare(&sql).err().unwrap();
    assert!(error.to_string().contains("placeholder-password"));

    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        query_user_rows(&conn, &table_name)
    }))
    .unwrap_err();

    let message = panic.downcast_ref::<String>().unwrap();
    assert!(!message.contains("placeholder-password"));
    assert!(message.contains("[redacted]"));
    assert!(message.contains("Catalog Error"));
}

/// A bounded stop during a partially committed sequence must preserve both
/// source checkpoints and DuckLake replay watermarks. Traffic continues during
/// shutdown and while stopped, then two cold restarts verify every row.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn bounded_shutdown_replays_partial_commits_under_mixed_traffic() {
    use std::{
        sync::Arc,
        time::{Duration, Instant},
    };

    use etl::{
        store::{PostgresStore, TableState, WorkerType},
        test_utils::database::{replication_slot_state, wait_for_replication_slot_flush_lsn},
    };
    use etl_destinations::ducklake::pause_after_atomic_batch_commit_for_tests;
    use etl_postgres::slots::EtlReplicationSlot;
    use tokio_postgres::types::PgLsn;

    init_test_tracing();
    let mut database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::Both).await;
    let lake = create_test_lake("bounded_shutdown_replay").await;
    let pipeline_id = random_pipeline_id();
    let slot: String = EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
    // Scope the test hook to this table even when another test uses the same
    // fixture table names in a different database concurrently.
    let mut users_name = schema.users_schema().name;
    users_name.name = format!("shutdown_users_{pipeline_id}");
    database
        .client
        .as_ref()
        .unwrap()
        .batch_execute(&format!(
            "alter table {} rename to {}",
            schema.users_schema().name.as_quoted_identifier(),
            quote_identifier(&users_name.name),
        ))
        .await
        .unwrap();
    let users = users_name.as_quoted_identifier();
    let orders = schema.orders_schema().name.as_quoted_identifier();
    let lake_users = table_name_to_ducklake_table_name(&users_name).unwrap();
    let lake_orders = table_name_to_ducklake_table_name(&schema.orders_schema().name).unwrap();
    let client = Arc::new(database.client.take().unwrap());
    client
        .batch_execute(&format!(
            "insert into {users} (id, name, age) select i, 'seed_' || i, 0 from \
             generate_series(1,100) i;
         insert into {orders} (id, description) select i, 'seed_' || i from generate_series(1,100) \
             i;"
        ))
        .await
        .unwrap();

    let (mut pipeline, store) = build_shutdown_replay_pipeline(
        &database.config,
        pipeline_id.as_str().into(),
        schema.publication_name(),
        &lake.catalog_url,
        &lake.data_url,
    )
    .await;
    pipeline.start().await.unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            if store
                .get_table_state(schema.users_schema().id)
                .await
                .unwrap()
                .is_some_and(|state| state.as_type().has_completed_table_sync())
                && store
                    .get_table_state(schema.orders_schema().id)
                    .await
                    .unwrap()
                    .is_some_and(|state| state.as_type().has_completed_table_sync())
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    drop(store);
    println!("initial copy completed");

    for round in 0..2 {
        let (committed, release) = pause_after_atomic_batch_commit_for_tests(&lake_users.id());
        let base = 1000 + round * 1000;
        let mut burst = "begin;".to_owned();
        // Consecutive operations on one table form a sequence longer than one
        // atomic destination batch, without relation changes splitting it.
        for id in base..base + 64 {
            let existing = id % 100 + 1;
            burst.push_str(&format!(
                "insert into {users} (id, name, age) values ({id}, repeat('payload', 64), 1);
                 update {users} set age = age + 1 where id = {existing};
                 delete from {users} where id = {id};
                 insert into {users} (id, name, age) values ({id}, 'reused', 2);"
            ));
        }
        burst.push_str("commit;");
        client.batch_execute(&burst).await.unwrap();
        let burst_lsn: PgLsn =
            client.query_one("select pg_current_wal_lsn()", &[]).await.unwrap().get(0);
        tokio::time::timeout(Duration::from_secs(60), committed).await.unwrap().unwrap();

        // Keep producing through shutdown. Cancellation releases the barrier.
        let producer_client = Arc::clone(&client);
        let producer_users = users.clone();
        let producer_orders = orders.clone();
        let producer = tokio::spawn(async move {
            for id in base + 64..base + 128 {
                producer_client
                    .batch_execute(&format!(
                        "begin;{}commit;",
                        shutdown_traffic_sql(&producer_users, &producer_orders, id)
                    ))
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        let started = Instant::now();
        tokio::time::timeout(Duration::from_secs(5), pipeline.shutdown_and_wait())
            .await
            .unwrap()
            .unwrap();
        let shutdown_elapsed = started.elapsed();
        println!("round={round} stopped after {} ms", shutdown_elapsed.as_millis());
        assert!(shutdown_elapsed >= Duration::from_millis(250));
        assert!(release.is_closed(), "the partial sequence must be cancelled and joined");
        producer.await.unwrap();
        drop(release);

        let cold_store =
            PostgresStore::new(pipeline_id.as_str(), database.config.clone()).await.unwrap();
        assert!(
            cold_store.get_replication_checkpoint(WorkerType::Apply).await.unwrap()
                < Some(burst_lsn)
        );
        tokio::time::timeout(Duration::from_secs(5), async {
            while replication_slot_state(&client, &slot).await.1.is_some() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert!(replication_slot_state(&client, &slot).await.0 < burst_lsn);
        drop(cold_store);

        // The committed rows show that part of the sequence reached DuckLake.
        checkpoint_lake(&lake.catalog_url, &lake.data_url);
        let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
        let partial = query_user_rows(&conn, &lake_users);
        assert!(partial.iter().any(|(id, _, _)| *id >= base));
        assert!(!partial.iter().any(|(id, _, _)| *id == base + 63));
        drop(conn);

        let restart_started = Instant::now();
        let (mut restarted, restarted_store) = build_shutdown_replay_pipeline(
            &database.config,
            pipeline_id.as_str().into(),
            schema.publication_name(),
            &lake.catalog_url,
            &lake.data_url,
        )
        .await;
        restarted.start().await.unwrap();
        // New traffic after restart proves the pipeline resumes live CDC too.
        client
            .batch_execute(&format!(
                "begin;{}commit;",
                shutdown_traffic_sql(&users, &orders, base + 128)
            ))
            .await
            .unwrap();
        let target: PgLsn =
            client.query_one("select pg_current_wal_lsn()", &[]).await.unwrap().get(0);
        wait_for_replication_slot_flush_lsn(&client, &slot, target).await;
        let catchup_elapsed = restart_started.elapsed();
        restarted.shutdown_and_wait().await.unwrap();
        assert!(matches!(
            restarted_store.get_table_state(schema.users_schema().id).await.unwrap(),
            Some(TableState::Ready)
        ));
        drop(restarted_store);

        let expected_users: Vec<(i64, String, i32)> = client
            .query(&format!("select id::bigint, name, age from {users} order by id"), &[])
            .await
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2)))
            .collect();
        let expected_orders: Vec<(i64, String)> = client
            .query(&format!("select id::bigint, description from {orders} order by id"), &[])
            .await
            .unwrap()
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        checkpoint_lake(&lake.catalog_url, &lake.data_url);
        let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
        assert_eq!(query_user_rows(&conn, &lake_users), expected_users);
        assert_eq!(query_order_rows(&conn, &lake_orders), expected_orders);
        assert_eq!(count_applied_batches(&conn, &lake_users, "copy_complete"), 1);
        // Each table entered initial copy exactly once. Marker counts alone
        // cannot prove this because resetting a table also clears its markers.
        let copies: i64 = client
            .query_one(
                "select count(*) from etl.replication_state where pipeline_id_v2 = $1 and state = \
                 'data_sync'",
                &[&pipeline_id],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(copies, 2, "restart must replay rather than re-copy either table");
        println!(
            "round={round} shutdown_ms={} restart_and_catchup_ms={} users={} orders={} \
             full_rows_match=true",
            shutdown_elapsed.as_millis(),
            catchup_elapsed.as_millis(),
            expected_users.len(),
            expected_orders.len()
        );
        drop(conn);
        let (mut next, _) = build_shutdown_replay_pipeline(
            &database.config,
            pipeline_id.as_str().into(),
            schema.publication_name(),
            &lake.catalog_url,
            &lake.data_url,
        )
        .await;
        next.start().await.unwrap();
        pipeline = next;
    }
    pipeline.shutdown_and_wait().await.unwrap();
}

/// A cold restart consumes a durable detach request before a fresh copy is
/// added.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn detached_cleanup_restarts_and_recopies_publication_table() {
    use etl::test_utils::store::wait_for_table_sync_complete;

    let mut database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::Both).await;
    let target = schema.users_schema();
    let sibling = schema.orders_schema();
    insert_mock_data(&mut database, &target.name, &sibling.name, 1..=1, true).await;
    let lake = create_test_lake("detached_cleanup_restart").await;
    let pipeline_id = random_pipeline_id();
    let build = || {
        build_shutdown_replay_pipeline(
            &database.config,
            pipeline_id.as_str().into(),
            schema.publication_name(),
            &lake.catalog_url,
            &lake.data_url,
        )
    };
    let (mut original, store) = build().await;
    original.start().await.unwrap();
    let limit = Duration::from_secs(30);
    for id in [target.id, sibling.id] {
        wait_for_table_sync_complete(&store, id, limit).await.unwrap();
    }
    let copy: String = open_lake_conn(&lake.catalog_url, &lake.data_url)
        .query_row(
            "select table_uuid::varchar from lake.table_info() where table_name = ?",
            [&target.name.name],
            |row| row.get(0),
        )
        .unwrap();
    let client = database.client.as_ref().unwrap();
    let publication = quote_identifier(&schema.publication_name()).into_owned();
    let relation = target.name.as_quoted_identifier();
    client.batch_execute("begin").await.unwrap();
    client
        .execute(
            "insert into etl.detached_table_cleanup
        (pipeline_id_v2, operation_id, table_id, source_schema, source_table, schema_selection, \
             destination_table_id, destination_table_uuid)
        select pipeline_id_v2, gen_random_uuid(), table_id, $3, $4, false, destination_table_id, \
             $5::text::uuid
        from etl.destination_tables_metadata where pipeline_id_v2 = $1 and table_id = $2",
            &[&pipeline_id.as_str(), &target.id.0, &target.name.schema, &target.name.name, &copy],
        )
        .await
        .unwrap();
    client
        .batch_execute(&format!("alter publication {publication} drop table {relation}; commit"))
        .await
        .unwrap();
    original.shutdown_and_wait().await.unwrap();

    let (mut detached, store) = build().await;
    detached.start().await.unwrap();
    assert!(store.get_table_state(target.id).await.unwrap().is_none());
    let complete: bool = client
        .query_one(
            "select completed_at is not null and not superseded from etl.detached_table_cleanup
        where pipeline_id_v2 = $1 and table_id = $2",
            &[&pipeline_id.as_str(), &target.id.0],
        )
        .await
        .unwrap()
        .get(0);
    assert!(complete);
    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    let count = |name: &str| {
        conn.query_row("select count(*) from lake.table_info() where table_name = ?", [name], |r| {
            r.get::<_, i64>(0)
        })
        .unwrap()
    };
    assert_eq!(count(&target.name.name), 0);
    assert_eq!(count(&sibling.name.name), 1);
    drop(conn);
    detached.shutdown_and_wait().await.unwrap();

    client
        .batch_execute(&format!("alter publication {publication} add table {relation}"))
        .await
        .unwrap();
    let (mut reattached, store) = build().await;
    reattached.start().await.unwrap();
    wait_for_table_sync_complete(&store, target.id, limit).await.unwrap();
    let fresh_rows: i64 = open_lake_conn(&lake.catalog_url, &lake.data_url)
        .query_row(
            &format!(
                "select count(*) from {}",
                qualified_lake_table_name(
                    &table_name_to_ducklake_table_name(&target.name).unwrap()
                )
            ),
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(fresh_rows, 1);
    reattached.shutdown_and_wait().await.unwrap();
}
