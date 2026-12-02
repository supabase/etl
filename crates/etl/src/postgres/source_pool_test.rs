use std::time::Duration;

use etl_postgres::source::connect_to_source_database;
use uuid::Uuid;

use crate::{
    config::PgConnectionConfig,
    error::ErrorKind,
    postgres::{
        client::SlotState,
        source_pool::{OutOfBandSourcePool, QUERY_TIMEOUT},
    },
    test_utils::{
        database::{local_pg_read_replica_connection_config, spawn_source_database},
        source_relay::SourceRelay,
    },
};

/// Monitor cadence used by source-pool tests.
const TEST_MONITOR_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// Builds a pool through `relay` whose one connection has answered a
/// query and sits idle, so the next query reuses it.
async fn pool_with_open_connection(
    relay: &SourceRelay,
    upstream: &PgConnectionConfig,
) -> OutOfBandSourcePool {
    let pool = OutOfBandSourcePool::new(&relay.config(upstream), TEST_MONITOR_REFRESH_INTERVAL);
    let error = pool.get_slot_state("test_missing_slot").await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ReplicationSlotNotFound);
    // SQLx pings a connection as it returns to the pool, in the
    // background. Let that finish so a stall hits the next query instead.
    tokio::time::sleep(Duration::from_millis(200)).await;

    pool
}

/// Asserts that the pool answers promptly, well before an acquire held up
/// by an abandoned connection would time out.
async fn assert_pool_answers_promptly(pool: &OutOfBandSourcePool) {
    let error =
        tokio::time::timeout(Duration::from_secs(5), pool.get_slot_state("test_missing_slot"))
            .await
            .unwrap()
            .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ReplicationSlotNotFound);
}

/// Slot validity distinguishes missing slots, including bound hostile
/// names.
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_slot_state_detects_missing_slot() {
    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let pool = OutOfBandSourcePool::new(&database.config, TEST_MONITOR_REFRESH_INTERVAL);
    for reserve_wal in [false, true] {
        let name = format!("test_sample_{}", Uuid::new_v4().simple());
        client
            .query_one(
                "select * from pg_create_physical_replication_slot($1, $2, true)",
                &[&name, &reserve_wal],
            )
            .await
            .unwrap();
        let state = pool.get_slot_state(&name).await.unwrap();
        assert!(matches!(state, SlotState::NotInvalidated));
        assert!(
            pool.sample_pipeline_lag(&"1".into(), || ())
                .await
                .1
                .unwrap()
                .source_wal
                .decoding_lsn()
                .is_some()
        );
        client.query_one("select pg_drop_replication_slot($1)", &[&name]).await.unwrap();
    }
    for name in ["test_missing_slot", r"slot'; select 1; --\"] {
        let error = pool.get_slot_state(name).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ReplicationSlotNotFound);
    }
}

/// A standby reports slot validity and uses replayed WAL for lag.
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_lag_sample_works_on_read_replica() {
    let database = spawn_source_database().await;
    let mut config = local_pg_read_replica_connection_config(&database.config);
    config.name = "postgres".to_owned();
    let raw = connect_to_source_database(&config, 0, 1, None).await.unwrap();
    let mut conn = raw.acquire().await.unwrap();
    let in_recovery: bool =
        sqlx::query_scalar("select pg_is_in_recovery()").fetch_one(&mut *conn).await.unwrap();
    assert!(in_recovery);
    let name = format!("test_sample_{}", Uuid::new_v4().simple());
    sqlx::query("select * from pg_create_physical_replication_slot($1, false, true)")
        .bind(&name)
        .execute(&mut *conn)
        .await
        .unwrap();
    let pool = OutOfBandSourcePool::new(&config, TEST_MONITOR_REFRESH_INTERVAL);
    let state = pool.get_slot_state(&name).await.unwrap();
    assert!(matches!(state, SlotState::NotInvalidated));
    let (_, sample) = pool.sample_pipeline_lag(&"1".into(), || ()).await;
    let sample = sample.unwrap();
    assert!(sample.source_wal.decoding_lsn().is_some());
    assert!(sample.source_wal.write_lsn().is_none());
    sqlx::query("select pg_drop_replication_slot($1)")
        .bind(&name)
        .execute(&mut *conn)
        .await
        .unwrap();
}

/// A query the server stops answering fails at its client deadline, and
/// the next query does not wait on the abandoned connection.
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_unanswered_query_times_out_without_holding_the_pool() {
    let database = spawn_source_database().await;
    let relay = SourceRelay::start(&database.config, Duration::ZERO).await;
    let pool = pool_with_open_connection(&relay, &database.config).await;

    relay.stall_existing_connections();

    let error = tokio::time::timeout(
        QUERY_TIMEOUT + Duration::from_secs(5),
        pool.get_slot_state("test_missing_slot"),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SourceConnectionFailed);
    assert_pool_answers_promptly(&pool).await;
}

/// Cancelling a query the server stops answering, as a copy owner does
/// when it stops its slot monitor, does not leave the pool waiting on that
/// connection.
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_cancelled_query_does_not_hold_the_pool() {
    let database = spawn_source_database().await;
    let relay = SourceRelay::start(&database.config, Duration::ZERO).await;
    let pool = pool_with_open_connection(&relay, &database.config).await;

    relay.stall_existing_connections();

    tokio::time::timeout(Duration::from_secs(1), pool.get_slot_state("test_missing_slot"))
        .await
        .unwrap_err();
    assert_pool_answers_promptly(&pool).await;
}
