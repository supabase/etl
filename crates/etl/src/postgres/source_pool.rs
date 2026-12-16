//! Shared source database pool for out-of-band ETL queries.

use std::{sync::LazyLock, time::Duration};

use sqlx::postgres::PgPoolOptions;

use crate::{
    config::{IntoConnectOptions, PgConnectionConfig, PgConnectionOptions, PipelineConfig},
    error::{ErrorKind, EtlResult},
    etl_error,
    observability::OUT_OF_BAND_POOL,
    pipeline::PipelineId,
    postgres::{
        client::SlotState,
        pool::{InstrumentedPgConnection, InstrumentedPgPool},
    },
};

/// Maximum number of connections in the out-of-band pool.
const MAX_POOL_CONNECTIONS: u32 = 1;
/// Minimum duration after which idle out-of-band connections are closed.
const MIN_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Extra idle time kept beyond the configured lag refresh interval.
const IDLE_TIMEOUT_REFRESH_PADDING: Duration = Duration::from_secs(30);
/// Application name for ETL out-of-band source database connections.
const APP_NAME_REPLICATOR_OUT_OF_BAND: &str = "supabase_etl_replicator_out_of_band";
/// Upper bound on acquiring a connection, including a lazy connect.
///
/// Kept separate from [`QUERY_TIMEOUT`]: cancelling the acquire also cancels
/// the connect, so a connect slower than the query budget would never finish.
const ACQUIRE_TIMEOUT: Duration = Duration::from_secs(30);
/// Upper bound on one out-of-band query once a connection is held.
///
/// Stays below the default refresh interval so a slow sample does not skip
/// the next tick.
pub(crate) const QUERY_TIMEOUT: Duration = Duration::from_secs(5);
const _: () = assert!(
    QUERY_TIMEOUT.as_millis()
        < PipelineConfig::DEFAULT_REPLICATION_LAG_REFRESH_INTERVAL_MS.get() as u128
);
/// Server-side statement timeout for out-of-band queries, in milliseconds.
///
/// Below [`QUERY_TIMEOUT`] so a healthy server cancels a slow query first and
/// the pool's only connection stays usable.
const STATEMENT_TIMEOUT_MS: u32 = 4_000;
const _: () = assert!((STATEMENT_TIMEOUT_MS as u128) < QUERY_TIMEOUT.as_millis());

/// Connection options for out-of-band source database queries.
///
/// Lag sampling and slot state queries should be quick and should not block
/// source database work.
static OUT_OF_BAND_OPTIONS: LazyLock<PgConnectionOptions> = LazyLock::new(|| {
    PgConnectionOptions::builder(APP_NAME_REPLICATOR_OUT_OF_BAND)
        .statement_timeout(STATEMENT_TIMEOUT_MS)
        .build()
});

/// Shared lazy pool for out-of-band source database queries.
#[derive(Debug, Clone)]
pub(crate) struct OutOfBandSourcePool {
    pool: InstrumentedPgPool,
}

impl OutOfBandSourcePool {
    /// Creates a new lazy out-of-band source pool.
    pub(crate) fn new(
        connection_config: &PgConnectionConfig,
        lag_refresh_interval: Duration,
    ) -> Self {
        let connect_options = connection_config.with_db(Some(&OUT_OF_BAND_OPTIONS));
        let idle_timeout =
            lag_refresh_interval.saturating_add(IDLE_TIMEOUT_REFRESH_PADDING).max(MIN_IDLE_TIMEOUT);
        let pool = PgPoolOptions::new()
            .min_connections(0)
            .max_connections(MAX_POOL_CONNECTIONS)
            .idle_timeout(Some(idle_timeout))
            .acquire_timeout(ACQUIRE_TIMEOUT)
            // SQLx pings an idle connection before reuse, bounded only by
            // ACQUIRE_TIMEOUT, so a source that stopped responding would stall
            // each query for that long. Queries carry their own deadline and
            // close an abandoned connection instead.
            .test_before_acquire(false)
            .connect_lazy_with(connect_options);

        Self { pool: InstrumentedPgPool::new(pool, OUT_OF_BAND_POOL) }
    }

    /// Samples the source WAL heads and all slots of one pipeline.
    ///
    /// Calls `before_query` once the connection is held, or once acquisition
    /// fails, and returns its result with the sample. Local progress captured
    /// there stays close to the source heads even when a connect is slow.
    pub(crate) async fn sample_pipeline_lag<T>(
        &self,
        pipeline_id: &PipelineId,
        before_query: impl FnOnce() -> T,
    ) -> (T, EtlResult<etl_postgres::lag::PipelineLagMetrics>) {
        self.run_bounded("pipeline lag sample", before_query, async |connection| {
            etl_postgres::lag::get_pipeline_lag_metrics(connection.executor(), pipeline_id).await
        })
        .await
    }

    /// Checks whether a copy slot exists and remains usable.
    pub(crate) async fn get_slot_state(&self, slot_name: &str) -> EtlResult<SlotState> {
        let (_, status) = self
            .run_bounded(
                "replication slot state",
                || (),
                async |connection| {
                    sqlx::query_scalar::<_, Option<String>>(
                        "select wal_status from pg_replication_slots where slot_name = $1",
                    )
                    .bind(slot_name)
                    .fetch_optional(connection.executor())
                    .await
                },
            )
            .await;

        match status? {
            None => Err(etl_error!(
                ErrorKind::ReplicationSlotNotFound,
                "Replication slot not found",
                slot_name.to_owned()
            )),
            Some(Some(status)) if status == "lost" => Ok(SlotState::Invalidated),
            Some(_) => Ok(SlotState::NotInvalidated),
        }
    }

    /// Drops only inactive, permanent pgoutput slots in this database, while
    /// the apply slot is also idle and available for reuse. Unlike worker
    /// teardown, this never waits for a slot to be released.
    pub(crate) async fn drop_inactive_table_sync_slots(
        &self,
        apply_slot: &str,
        table_slots: &[String],
    ) -> EtlResult<()> {
        let query = sqlx::query(
            r#"
            with inactive_slots as (
                select slot_name, wal_status
                from pg_catalog.pg_replication_slots
                where database = current_database()
                  and plugin = 'pgoutput'
                  and not temporary
                  and not active
            )
            select pg_catalog.pg_drop_replication_slot(slot_name)
            from inactive_slots
            where slot_name::text = any($1::text[])
              and exists (
                  select 1 from inactive_slots
                  where slot_name = $2 and wal_status <> 'lost'
              )
            "#,
        )
        .bind(table_slots)
        .bind(apply_slot);

        let (_, result) = self
            .run_bounded(
                "retired table sync slot cleanup",
                || (),
                async move |connection| query.execute(connection.executor()).await,
            )
            .await;

        result?;
        Ok(())
    }

    /// Runs one query on the pool's only connection.
    ///
    /// Calls `before_query` once the connection is held, or once acquisition
    /// fails. Acquisition is bounded by [`ACQUIRE_TIMEOUT`] and the query by
    /// [`QUERY_TIMEOUT`]. The connection returns to the pool only after its
    /// query completes. A query abandoned by its deadline or by cancellation
    /// closes the connection, so an unresponsive server cannot hold the slot.
    async fn run_bounded<T, R>(
        &self,
        operation: &'static str,
        before_query: impl FnOnce() -> T,
        query: impl AsyncFnOnce(&mut InstrumentedPgConnection) -> sqlx::Result<R>,
    ) -> (T, EtlResult<R>) {
        let mut connection = match self.pool.acquire().await {
            Ok(connection) => connection,
            Err(error) => {
                return (
                    before_query(),
                    Err(etl_error!(
                        ErrorKind::SourceConnectionFailed,
                        "Out-of-band source connection failed",
                        operation,
                        source: error
                    )),
                );
            }
        };
        let captured = before_query();
        let Ok(result) = tokio::time::timeout(QUERY_TIMEOUT, query(&mut connection)).await else {
            return (
                captured,
                Err(etl_error!(
                    ErrorKind::SourceConnectionFailed,
                    "Out-of-band source query timed out",
                    operation
                )),
            );
        };
        connection.release();

        let result = result.map_err(|error| {
            etl_error!(
                ErrorKind::SourceConnectionFailed,
                "Out-of-band source query failed",
                operation,
                source: error
            )
        });

        (captured, result)
    }
}

#[cfg(all(test, feature = "test-utils"))]
mod tests {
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
}
