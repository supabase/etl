use etl_postgres::source::connect_to_source_database;
use etl_telemetry::metrics::init_metrics_handle;
use futures::TryStreamExt;
use sqlx::{Executor, Statement};

use crate::{
    observability::{ETL_POSTGRES_QUERY_DURATION_SECONDS, POOL_LABEL},
    postgres::pool::InstrumentedPgPool,
    test_utils::database::spawn_source_database,
};

/// Distinct fixed pool names used to verify metric attribution.
const TEST_STORE_POOL: &str = "test_store";

/// Second pool name sharing the same underlying SQLx pool.
const TEST_OUT_OF_BAND_POOL: &str = "test_out_of_band";

/// Pool name used for failed and abandoned requests.
const TEST_QUERY_POOL: &str = "test_queries";

/// Reads a pool's query count without depending on Prometheus label
/// ordering. Returns zero when the pool has not emitted a sample.
fn query_count(rendered: &str, pool: &str) -> u64 {
    let metric_prefix = format!("{ETL_POSTGRES_QUERY_DURATION_SECONDS}_count{{");
    let pool_label = format!("{POOL_LABEL}=\"{pool}\"");

    rendered
        .lines()
        .find(|line| line.starts_with(&metric_prefix) && line.contains(&pool_label))
        .map_or(0, |line| line.rsplit_once(' ').unwrap().1.parse().unwrap())
}

/// Query methods and transactions retain SQLx behavior while counting
/// requests.
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_named_pools_count_queries_and_transactions() {
    let handle = init_metrics_handle().unwrap();
    let database = spawn_source_database().await;
    let raw = connect_to_source_database(&database.config, 0, 1, None).await.unwrap();
    let pool = InstrumentedPgPool::new(raw.clone(), TEST_STORE_POOL);
    let other = InstrumentedPgPool::new(raw, TEST_OUT_OF_BAND_POOL);

    let mut conn = pool.acquire().await.unwrap();
    sqlx::query("create table test.query_metrics (id integer primary key, value text)")
        .execute(conn.executor())
        .await
        .unwrap();
    conn.release();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("insert into test.query_metrics values ($1, $2)")
        .bind(1)
        .bind("first")
        .execute(tx.executor())
        .await
        .unwrap();
    sqlx::query("update test.query_metrics set value = $1 where id = $2")
        .bind("updated")
        .bind(1)
        .execute(tx.executor())
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let mut conn = pool.acquire().await.unwrap();
    let statement = conn
        .executor()
        .prepare(sqlx::SqlStr::from_static("select value from test.query_metrics where id = $1"))
        .await
        .unwrap();
    let value: String = statement.query_scalar().bind(1).fetch_one(conn.executor()).await.unwrap();
    assert_eq!(value, "updated");

    let missing: Option<String> =
        sqlx::query_scalar("select value from test.query_metrics where id = $1")
            .bind(2)
            .persistent(false)
            .fetch_optional(conn.executor())
            .await
            .unwrap();
    assert_eq!(missing, None);
    conn.release();

    let mut conn = other.acquire().await.unwrap();
    let values: Vec<String> = sqlx::query_scalar("select value from test.query_metrics")
        .fetch_all(conn.executor())
        .await
        .unwrap();
    assert_eq!(values, ["updated"]);
    conn.release();

    let mut tx = pool.begin().await.unwrap();
    sqlx::query("delete from test.query_metrics").execute(tx.executor()).await.unwrap();
    drop(tx);

    // With one connection, this also waits for the dropped transaction's
    // connection to close.
    let mut conn = pool.acquire().await.unwrap();
    let count: i64 = sqlx::query_scalar("select count(*) from test.query_metrics")
        .fetch_one(conn.executor())
        .await
        .unwrap();
    assert_eq!(count, 1);
    conn.release();

    let rendered = handle.render();
    assert_eq!(query_count(&rendered, TEST_STORE_POOL), 11);
    assert_eq!(query_count(&rendered, TEST_OUT_OF_BAND_POOL), 1);
    let sum_prefix = format!("{ETL_POSTGRES_QUERY_DURATION_SECONDS}_sum{{");
    let pool_label = format!("{POOL_LABEL}=\"{TEST_STORE_POOL}\"");
    let duration: f64 = rendered
        .lines()
        .find(|line| line.starts_with(&sum_prefix) && line.contains(&pool_label))
        .unwrap()
        .rsplit_once(' ')
        .unwrap()
        .1
        .parse()
        .unwrap();
    assert!(duration.is_finite() && duration > 0.0);
    assert!(!rendered.contains("query_metrics"));
}

/// Errors and abandoned result streams count once; unpolled queries do not
/// count.
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_failed_and_abandoned_queries_are_counted_once() {
    let handle = init_metrics_handle().unwrap();
    let database = spawn_source_database().await;
    let raw = connect_to_source_database(&database.config, 0, 1, None).await.unwrap();
    let pool = InstrumentedPgPool::new(raw, TEST_QUERY_POOL);
    let mut conn = pool.acquire().await.unwrap();

    sqlx::query("select 1 / 0").execute(conn.executor()).await.unwrap_err();
    assert_eq!(query_count(&handle.render(), TEST_QUERY_POOL), 1);

    let unpolled = sqlx::query("select 1").execute(conn.executor());
    drop(unpolled);
    assert_eq!(query_count(&handle.render(), TEST_QUERY_POOL), 1);

    let mut stream = sqlx::query("select generate_series(1, 3)").fetch(conn.executor());
    assert!(stream.try_next().await.unwrap().is_some());
    drop(stream);
    assert_eq!(query_count(&handle.render(), TEST_QUERY_POOL), 2);

    let rows =
        sqlx::query("select generate_series(1, 3)").fetch_all(conn.executor()).await.unwrap();
    assert_eq!(rows.len(), 3);
    let rendered = handle.render();
    assert_eq!(query_count(&rendered, TEST_QUERY_POOL), 3);
}
