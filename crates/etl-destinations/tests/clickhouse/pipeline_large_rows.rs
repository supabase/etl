//! Large JSONB rows exercise initial copy and streaming on both engines.
//! PostgreSQL generates the payloads and ClickHouse returns counts and
//! boundary slices, keeping assertion readbacks small.

use etl::{
    event::EventType,
    schema::TableName,
    test_utils::{
        database::{spawn_source_database, test_table_name},
        event::EventCondition,
        pipeline::{create_pipeline, random_pipeline_id},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
    },
};
use etl_config::shared::ClickHouseEngine;
use etl_destinations::clickhouse::test_utils::setup_clickhouse_database;
use etl_telemetry::tracing::init_test_tracing;

use crate::support::{clickhouse::current_state_query, crypto::install_crypto_provider};

const KIB: usize = 1024;
const MIB: usize = 1024 * 1024;

/// ClickHouse-side table name after `try_stringify_table_name` escaping of
/// `test.large_rows`.
const LARGE_ROW_TABLE: &str = "test_large__rows";

const PUBLICATION_NAME: &str = "test_pub_ch_large_rows";

/// Byte count of the JSON object framing as ClickHouse receives it.
///
/// Postgres `jsonb_out` emits a canonical form with spaces after `:` and `,`
/// (e.g. `{"x": "", "y": ""}` = 18 bytes), but ETL parses jsonb through
/// `serde_json` (see `crates/etl/src/conversions/text.rs`) and re-serialises in
/// compact form (`{"x":"","y":""}` = 15 bytes). The destination only ever sees
/// the compact representation, so byte-exact assertions key off 15.
const PAYLOAD_OVERHEAD: usize = 15;

/// First 16 bytes of the payload as ClickHouse sees it: 6 framing bytes
/// (`{"x":"`) followed by 10 `'a'`s from the first field value.
const EXPECTED_HEAD: &str = r#"{"x":"aaaaaaaaaa"#;

/// Last 16 bytes of the payload: 14 `'a'`s from the second field value followed
/// by the 2-byte closer `"}`.
const EXPECTED_TAIL: &str = r#"aaaaaaaaaaaaaa"}"#;

/// Returns lengths, counts, and fixed-size slices for bounded readback.
const SUMMARY_PROJECTION: &str = concat!(
    "id, ",
    "toUInt64(length(payload)) AS len, ",
    "toUInt64(countSubstrings(payload, 'a')) AS a_count, ",
    "substring(payload, 1, 16) AS head, ",
    "substring(payload, length(payload) - 15, 16) AS tail",
);

/// Payload summary read back from ClickHouse for assertions.
#[derive(clickhouse::Row, serde::Deserialize, Debug)]
struct LargeRowSummary {
    id: i64,
    len: u64,
    a_count: u64,
    head: String,
    tail: String,
}

/// Builds the INSERT for one row of `{"x":"<N 'a's>","y":"<N 'a's>"}`. The
/// large value is constructed server-side via `repeat('a', N)` so the SQL we
/// send stays small.
///
/// Produces SQL of the shape:
///
/// ```sql
/// INSERT INTO "test"."large_rows" (payload) VALUES (
///   ('{"x":"' || repeat('a', N) || '","y":"' || repeat('a', N) || '"}')::jsonb
/// )
/// ```
fn insert_two_field_payload_sql(table_name: &TableName, field_chars: usize) -> String {
    format!(
        r#"INSERT INTO {table} (payload) VALUES (('{{"x":"' || repeat('a', {n}) || '","y":"' || repeat('a', {n}) || '"}}')::jsonb)"#,
        table = table_name.as_quoted_identifier(),
        n = field_chars,
    )
}

/// Sends one large JSONB row through copy and another through CDC.
/// Length, character count, and boundary slices check for truncation and
/// encoding drift.
async fn large_row_inner(engine: ClickHouseEngine, field_chars: usize) {
    init_test_tracing();
    install_crypto_provider();

    let database = spawn_source_database().await;
    let table_name = test_table_name("large_rows");

    let table_id = database
        .create_table(table_name.clone(), true, &[("payload", "jsonb not null")])
        .await
        .expect("Failed to create large_rows table");

    database
        .create_publication(PUBLICATION_NAME, std::slice::from_ref(&table_name))
        .await
        .expect("Failed to create large_rows publication");

    database
        .run_sql(&insert_two_field_payload_sql(&table_name, field_chars))
        .await
        .expect("Failed to insert large JSONB row");

    let clickhouse_db = setup_clickhouse_database().await;
    let store = TestStore::new();
    let pipeline_id = random_pipeline_id();
    let destination = TestDestinationWrapper::wrap(
        clickhouse_db.build_destination_with_engine(store.clone(), engine).await,
    );

    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        PUBLICATION_NAME.to_owned(),
        store,
        destination.clone(),
    );

    pipeline.start().await.unwrap();
    table_sync_complete_notify.notified().await;

    let events_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    database
        .run_sql(&insert_two_field_payload_sql(&table_name, field_chars))
        .await
        .expect("Failed to insert large JSONB row");

    events_notify.notified().await;

    let query = current_state_query(engine, LARGE_ROW_TABLE, SUMMARY_PROJECTION, &["id"], "id");
    let rows: Vec<LargeRowSummary> = clickhouse_db.query(&query).await;

    pipeline.shutdown_and_wait().await.unwrap();

    assert_eq!(rows.len(), 2, "expected 2 current-state rows (copy + streaming)");

    let expected_len = (PAYLOAD_OVERHEAD + 2 * field_chars) as u64;
    let expected_a_count = (2 * field_chars) as u64;

    for row in &rows {
        assert_eq!(
            row.len, expected_len,
            "row id={} payload length {} != expected {expected_len}",
            row.id, row.len,
        );
        assert_eq!(
            row.a_count, expected_a_count,
            "row id={} count of 'a' bytes {} != expected {expected_a_count}",
            row.id, row.a_count,
        );
        assert_eq!(row.head, EXPECTED_HEAD, "row id={} payload head mismatch", row.id);
        assert_eq!(row.tail, EXPECTED_TAIL, "row id={} payload tail mismatch", row.id);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn large_row_1mib_merge_tree() {
    large_row_inner(ClickHouseEngine::MergeTree, 512 * KIB).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn large_row_1mib_replacing_merge_tree() {
    large_row_inner(ClickHouseEngine::ReplacingMergeTree, 512 * KIB).await;
}

/// Validates a 16 MiB row through both initial-copy and streaming paths.
#[tokio::test(flavor = "multi_thread")]
async fn large_row_16mib_merge_tree() {
    large_row_inner(ClickHouseEngine::MergeTree, 8 * MIB).await;
}

/// 64 MiB exceeds `ClickHouseInserterConfig::DEFAULT_MAX_BYTES_PER_INSERT` (64
/// MiB), validating the one-row-per-INSERT path in `insert_rows`.
#[tokio::test(flavor = "multi_thread")]
async fn large_row_64mib_merge_tree() {
    large_row_inner(ClickHouseEngine::MergeTree, 32 * MIB).await;
}

/// 256 MiB stress test with two ~128 MiB fields. Each row allocates ~256 MiB
/// peak in Postgres, ETL, and ClickHouse roughly concurrently.
///
/// `134_217_716` is the largest per-field byte count that still fits within
/// Postgres's JSONB object element-size ceiling (`2^28 - 1 = 268_435_455`
/// bytes; see `convertJsonbObject` in `jsonb_util.c`). Empirically,
/// `134_217_717` rejects and `134_217_716` accepts, so the materialised row
/// lands ~9 bytes shy of a clean 256 MiB.
#[tokio::test(flavor = "multi_thread")]
async fn large_row_256mib_merge_tree() {
    large_row_inner(ClickHouseEngine::MergeTree, 134_217_716).await;
}
