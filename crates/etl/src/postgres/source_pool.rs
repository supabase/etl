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
#[path = "source_pool_test.rs"]
mod tests;
