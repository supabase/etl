#[cfg(unix)]
use std::mem::MaybeUninit;
#[cfg(any(feature = "bigquery", feature = "clickhouse", feature = "snowflake"))]
use std::sync::Once;
use std::{
    fs,
    num::{NonZeroU16, NonZeroU64},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, bail};
use clap::{Args, ValueEnum};
use etl::{
    data::{SizeHint, TableRow},
    destination::{
        Destination, DestinationWriteStatus, DropTableForCopyResult, PipelineDestination,
        ReplicationSource, TableCopyBatchId, UpdateRowRequirement, WriteEventsDurability,
        WriteEventsResult, WriteTableRowsResult,
    },
    error::EtlResult,
    event::Event,
    pipeline::PipelineId,
    schema::{PgLsn, ReplicatedTableSchema, TableId},
    test_utils::store::TestStore,
};
use etl_config::{
    Environment,
    shared::{
        BatchConfig, DuckLakeCopyBufferConfig, InvalidatedSlotBehavior, MemoryBackpressureConfig,
        PgConnectionConfig, PipelineConfig, TableSyncCopyConfig, TcpKeepaliveConfig, TlsConfig,
    },
};
#[cfg(feature = "bigquery")]
use etl_destinations::bigquery::BigQueryDestination;
#[cfg(feature = "clickhouse")]
use etl_destinations::clickhouse::{
    ClickHouseClientConfig, ClickHouseDestination, ClickHouseInserterConfig,
};
#[cfg(feature = "ducklake")]
use etl_destinations::ducklake::DuckLakeDestination;
#[cfg(feature = "snowflake")]
use etl_destinations::snowflake::{
    AuthManager, Client as SnowflakeClient, Config as SnowflakeConfig,
    Destination as SnowflakeDestination, SqlClient as SnowflakeSqlClient, test_utils::query_rows,
};
use etl_telemetry::tracing::{LogFlusher, init_tracing_for_environment};
use serde::Serialize;
use sqlx::{
    Connection, Executor, PgConnection, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions, PgSslMode},
};
use tokio::sync::Notify;
use tracing::{info, warn};
#[cfg(any(feature = "clickhouse", feature = "ducklake"))]
use url::Url;

/// Default batch fill time for benchmark runs.
pub const BENCHMARK_DEFAULT_BATCH_MAX_FILL_MS: u64 = 1_000;

/// Default pipeline ID for the table-copy benchmark.
pub(crate) const DEFAULT_COPY_PIPELINE_ID: &str = "03dg2o5teb2eucxr9ggh3uie6";

/// Default pipeline ID for the table-streaming benchmark.
pub(crate) const DEFAULT_STREAMING_PIPELINE_ID: &str = "03dg2o5teb2eucxr9ggh3uie7";

/// Age after which a leftover Snowflake run schema is dropped.
#[cfg(feature = "snowflake")]
const SNOWFLAKE_STALE_RUN_SCHEMA_DAYS: u32 = 1;

/// Ensures crypto provider is only initialized once.
#[cfg(any(feature = "bigquery", feature = "clickhouse", feature = "snowflake"))]
static INIT_CRYPTO: Once = Once::new();

/// Where benchmark logs should be written.
#[derive(ValueEnum, Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LogTarget {
    /// Send logs to terminal with colors and pretty formatting.
    Terminal,
    /// Send logs to files in the logs directory.
    File,
}

impl From<LogTarget> for Environment {
    fn from(log_target: LogTarget) -> Self {
        match log_target {
            LogTarget::Terminal => Environment::Dev,
            LogTarget::File => Environment::Prod,
        }
    }
}

/// Destination used by benchmark runs.
#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DestinationType {
    /// Use a null destination that acknowledges all writes.
    Null,
    /// Use BigQuery as the destination.
    #[value(name = "bigquery")]
    BigQuery,
    /// Use ClickHouse as the destination.
    #[value(name = "clickhouse")]
    ClickHouse,
    /// Use DuckLake as the destination.
    #[value(name = "ducklake")]
    DuckLake,
    /// Use Snowflake as the destination.
    #[value(name = "snowflake")]
    Snowflake,
}

/// Postgres connection arguments shared by benchmark commands.
#[derive(Args, Clone)]
pub struct PgConnectionArgs {
    /// Postgres host.
    #[arg(long, default_value = "localhost")]
    pub host: String,
    /// Postgres port.
    #[arg(long, default_value_t = 5432)]
    pub port: u16,
    /// Database name.
    #[arg(long, default_value = "bench")]
    pub database: String,
    /// Postgres username.
    #[arg(long, default_value = "postgres")]
    pub username: String,
    /// Postgres password.
    #[arg(long)]
    pub password: Option<String>,
    /// Enable TLS.
    #[arg(long, default_value_t = false)]
    pub tls_enabled: bool,
    /// TLS trusted root certificates.
    #[arg(long, default_value = "")]
    pub tls_certs: String,
}

/// Pipeline tuning arguments shared by benchmark commands.
#[derive(Args, Debug, Clone)]
pub struct PipelineTuningArgs {
    /// Maximum batch fill time in milliseconds.
    #[arg(long, default_value_t = BENCHMARK_DEFAULT_BATCH_MAX_FILL_MS)]
    pub batch_max_fill_ms: u64,
    /// Maximum ratio of detected memory targeted for decoded batches.
    #[arg(long, default_value_t = BatchConfig::DEFAULT_MEMORY_BUDGET_RATIO)]
    pub memory_budget_ratio: f32,
    /// Maximum number of table sync workers.
    #[arg(long, default_value_t = PipelineConfig::DEFAULT_MAX_TABLE_SYNC_WORKERS)]
    pub max_table_sync_workers: NonZeroU16,
    /// Maximum number of parallel copy connections per table.
    #[arg(long, default_value_t = PipelineConfig::DEFAULT_MAX_COPY_CONNECTIONS_PER_TABLE)]
    pub max_copy_connections_per_table: NonZeroU16,
    /// Disable memory backpressure.
    #[arg(long, default_value_t = false)]
    pub disable_memory_backpressure: bool,
}

/// Parses a ClickHouse database prefix for `--clickhouse-database`.
///
/// Each run appends `_<pipeline_id>` and uses the result as an unquoted
/// ClickHouse identifier, so the prefix must start with an ASCII letter or
/// underscore and contain only ASCII letters, digits, and underscores. An
/// all-digit name such as `123_456` would parse as a number.
fn parse_clickhouse_database_prefix(value: &str) -> Result<String, String> {
    let mut bytes = value.bytes();
    let starts_like_identifier =
        bytes.next().is_some_and(|byte| byte.is_ascii_alphabetic() || byte == b'_');
    if starts_like_identifier && bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_') {
        Ok(value.to_owned())
    } else {
        Err("Must start with an ASCII letter or underscore and contain only ASCII letters, \
             digits, and underscores"
            .to_owned())
    }
}

/// Destination arguments shared by benchmark commands.
#[derive(Args, Clone)]
pub struct DestinationArgs {
    /// Destination type to use.
    #[arg(long, value_enum, default_value = "null")]
    pub destination: DestinationType,
    /// BigQuery project ID.
    #[arg(long)]
    pub bq_project_id: Option<String>,
    /// BigQuery dataset ID.
    #[arg(long)]
    pub bq_dataset_id: Option<String>,
    /// BigQuery service account key file path.
    #[arg(long)]
    pub bq_sa_key_file: Option<String>,
    /// BigQuery maximum staleness in minutes.
    #[arg(long)]
    pub bq_max_staleness_mins: Option<u16>,
    /// BigQuery connection pool size.
    #[arg(long, default_value = "32")]
    pub bq_connection_pool_size: NonZeroU16,
    /// ClickHouse HTTP URL (for example, `http://localhost:8123`).
    #[arg(long)]
    pub clickhouse_url: Option<String>,
    /// ClickHouse username.
    #[arg(long)]
    pub clickhouse_user: Option<String>,
    /// ClickHouse password.
    #[arg(long)]
    pub clickhouse_password: Option<String>,
    /// ClickHouse database prefix. Each run writes to a new
    /// `<database>_<pipeline_id>` database, dropped when the run cleans up.
    /// Must start with an ASCII letter or underscore and contain only ASCII
    /// letters, digits, and underscores.
    #[arg(long, value_parser = parse_clickhouse_database_prefix)]
    pub clickhouse_database: Option<String>,
    /// DuckLake PostgreSQL catalog URL.
    #[arg(long)]
    pub ducklake_catalog_url: Option<String>,
    /// DuckLake local or object-store data URL.
    #[arg(long)]
    pub ducklake_data_path: Option<String>,
    /// Size of the DuckDB connection pool.
    #[arg(long, default_value = "4")]
    pub ducklake_pool_size: NonZeroU16,
    /// Enable deferred initial-copy buffering.
    #[arg(long, default_value_t = false)]
    pub ducklake_copy_buffer_enabled: bool,
    /// Approximate staged row bytes per buffered DuckLake commit.
    #[arg(long, default_value_t = DuckLakeCopyBufferConfig::DEFAULT_TARGET_BYTES)]
    pub ducklake_copy_buffer_target_bytes: NonZeroU64,
    /// Maximum staged row bytes accepted across DuckLake copy sessions.
    #[arg(long, default_value_t = DuckLakeCopyBufferConfig::DEFAULT_MAX_TOTAL_BYTES)]
    pub ducklake_copy_buffer_max_total_bytes: u64,
}

/// Snapshot of destination-side benchmark counters.
#[derive(Debug, Clone, Serialize)]
pub struct DestinationStatsSnapshot {
    /// Rows written through the table-copy path.
    pub table_rows: u64,
    /// Estimated bytes written through the table-copy path.
    pub table_row_bytes: u64,
    /// Number of table-row batches written.
    pub table_row_batches: u64,
    /// Row-level CDC mutation events observed.
    pub cdc_data_events: u64,
    /// Estimated bytes for row-level CDC mutation events.
    pub cdc_data_event_bytes: u64,
    /// Insert events observed.
    pub inserts: u64,
    /// Update events observed.
    pub updates: u64,
    /// Delete events observed.
    pub deletes: u64,
    /// Truncate events observed.
    pub truncates: u64,
    /// Relation events observed.
    pub relations: u64,
    /// Begin and commit events observed.
    pub transaction_events: u64,
    /// Total logical replication events observed.
    pub total_events: u64,
    /// Estimated bytes for all observed logical replication events.
    pub total_event_bytes: u64,
    /// Number of event batches written.
    pub event_batches: u64,
    /// Largest event batch observed.
    pub max_event_batch_size: u64,
}

#[derive(Debug, Default)]
struct DestinationStats {
    table_rows: AtomicU64,
    table_row_bytes: AtomicU64,
    table_row_batches: AtomicU64,
    cdc_data_events: AtomicU64,
    cdc_data_event_bytes: AtomicU64,
    inserts: AtomicU64,
    updates: AtomicU64,
    deletes: AtomicU64,
    truncates: AtomicU64,
    relations: AtomicU64,
    transaction_events: AtomicU64,
    total_events: AtomicU64,
    total_event_bytes: AtomicU64,
    event_batches: AtomicU64,
    max_event_batch_size: AtomicU64,
    cdc_target: AtomicU64,
}

impl DestinationStats {
    fn snapshot(&self) -> DestinationStatsSnapshot {
        DestinationStatsSnapshot {
            table_rows: self.table_rows.load(Ordering::Relaxed),
            table_row_bytes: self.table_row_bytes.load(Ordering::Relaxed),
            table_row_batches: self.table_row_batches.load(Ordering::Relaxed),
            cdc_data_events: self.cdc_data_events.load(Ordering::Relaxed),
            cdc_data_event_bytes: self.cdc_data_event_bytes.load(Ordering::Relaxed),
            inserts: self.inserts.load(Ordering::Relaxed),
            updates: self.updates.load(Ordering::Relaxed),
            deletes: self.deletes.load(Ordering::Relaxed),
            truncates: self.truncates.load(Ordering::Relaxed),
            relations: self.relations.load(Ordering::Relaxed),
            transaction_events: self.transaction_events.load(Ordering::Relaxed),
            total_events: self.total_events.load(Ordering::Relaxed),
            total_event_bytes: self.total_event_bytes.load(Ordering::Relaxed),
            event_batches: self.event_batches.load(Ordering::Relaxed),
            max_event_batch_size: self.max_event_batch_size.load(Ordering::Relaxed),
        }
    }

    fn reset_cdc(&self) {
        self.cdc_data_events.store(0, Ordering::Relaxed);
        self.cdc_data_event_bytes.store(0, Ordering::Relaxed);
        self.inserts.store(0, Ordering::Relaxed);
        self.updates.store(0, Ordering::Relaxed);
        self.deletes.store(0, Ordering::Relaxed);
        self.truncates.store(0, Ordering::Relaxed);
        self.relations.store(0, Ordering::Relaxed);
        self.transaction_events.store(0, Ordering::Relaxed);
        self.total_events.store(0, Ordering::Relaxed);
        self.total_event_bytes.store(0, Ordering::Relaxed);
        self.event_batches.store(0, Ordering::Relaxed);
        self.max_event_batch_size.store(0, Ordering::Relaxed);
    }
}

#[derive(Debug, Default)]
struct EventBatchCounts {
    data_events: u64,
    data_event_bytes: u64,
    inserts: u64,
    updates: u64,
    deletes: u64,
    truncates: u64,
    relations: u64,
    transaction_events: u64,
    total_events: u64,
    total_event_bytes: u64,
}

/// Destination that forwards writes while keeping lightweight counters.
#[derive(Clone)]
pub struct CountingDestination<D> {
    inner: D,
    stats: Arc<DestinationStats>,
    notify: Arc<Notify>,
}

impl<D> CountingDestination<D> {
    /// Wraps a destination in lightweight benchmark counters.
    pub fn new(inner: D) -> Self {
        Self {
            inner,
            stats: Arc::new(DestinationStats::default()),
            notify: Arc::new(Notify::new()),
        }
    }

    /// Returns the current destination counter snapshot.
    pub fn stats(&self) -> DestinationStatsSnapshot {
        self.stats.snapshot()
    }

    /// Resets CDC counters without touching table-copy counters.
    pub fn reset_cdc_stats(&self) {
        self.stats.reset_cdc();
    }

    /// Sets the CDC row-event target used by [`Self::wait_for_cdc_target`].
    pub fn set_cdc_target(&self, target: u64) {
        self.stats.cdc_target.store(target, Ordering::Release);
        if self.stats.cdc_data_events.load(Ordering::Acquire) >= target {
            self.notify.notify_waiters();
        }
    }

    /// Waits until the configured CDC target has been observed.
    pub async fn wait_for_cdc_target(&self) {
        loop {
            let target = self.stats.cdc_target.load(Ordering::Acquire);
            if self.stats.cdc_data_events.load(Ordering::Acquire) >= target {
                return;
            }

            self.notify.notified().await;
        }
    }

    fn count_events(stats: &DestinationStats, counts: &EventBatchCounts) {
        if counts.total_events > 0 {
            stats.event_batches.fetch_add(1, Ordering::Relaxed);
        }
        stats.total_events.fetch_add(counts.total_events, Ordering::Relaxed);
        stats.total_event_bytes.fetch_add(counts.total_event_bytes, Ordering::Relaxed);
        stats.cdc_data_events.fetch_add(counts.data_events, Ordering::Release);
        stats.cdc_data_event_bytes.fetch_add(counts.data_event_bytes, Ordering::Relaxed);
        stats.inserts.fetch_add(counts.inserts, Ordering::Relaxed);
        stats.updates.fetch_add(counts.updates, Ordering::Relaxed);
        stats.deletes.fetch_add(counts.deletes, Ordering::Relaxed);
        stats.truncates.fetch_add(counts.truncates, Ordering::Relaxed);
        stats.relations.fetch_add(counts.relations, Ordering::Relaxed);
        stats.transaction_events.fetch_add(counts.transaction_events, Ordering::Relaxed);
        let maximum = &stats.max_event_batch_size;
        if counts.total_events > maximum.load(Ordering::Relaxed) {
            maximum.fetch_max(counts.total_events, Ordering::Relaxed);
        }
    }
}

impl<D> Destination for CountingDestination<D>
where
    D: PipelineDestination,
{
    fn name() -> &'static str {
        D::name()
    }

    async fn verify_source(
        &self,
        pipeline_id: &PipelineId,
        source: ReplicationSource<'_>,
    ) -> EtlResult<()> {
        self.inner.verify_source(pipeline_id, source).await
    }

    async fn verify_apply_slot(&self, confirmed: Option<PgLsn>) -> EtlResult<()> {
        self.inner.verify_apply_slot(confirmed).await
    }

    fn update_row_requirement() -> UpdateRowRequirement {
        D::update_row_requirement()
    }

    async fn begin_table_copy(
        &self,
        schema: &ReplicatedTableSchema,
        consistent_point: PgLsn,
    ) -> EtlResult<()> {
        self.inner.begin_table_copy(schema, consistent_point).await
    }

    async fn shutdown(&self) -> EtlResult<()> {
        self.inner.shutdown().await
    }

    async fn abort_table_copy(&self, table_id: TableId) {
        self.inner.abort_table_copy(table_id).await;
    }

    async fn drop_table_for_copy(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        self.inner.drop_table_for_copy(replicated_table_schema, async_result).await
    }

    async fn write_table_rows(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        batch_id: Option<TableCopyBatchId>,
        table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        let row_count = table_rows.len() as u64;
        let row_bytes = table_rows.iter().map(SizeHint::size_hint).sum::<usize>() as u64;
        self.inner
            .write_table_rows(replicated_table_schema, batch_id, table_rows, async_result)
            .await?;

        self.stats.table_rows.fetch_add(row_count, Ordering::Relaxed);
        self.stats.table_row_bytes.fetch_add(row_bytes, Ordering::Relaxed);
        if row_count > 0 {
            self.stats.table_row_batches.fetch_add(1, Ordering::Relaxed);
        }

        Ok(())
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        let counts = classify_events(&events);
        self.inner.write_events(events, durability, async_result).await?;

        Self::count_events(&self.stats, &counts);
        let target = self.stats.cdc_target.load(Ordering::Acquire);
        if self.stats.cdc_data_events.load(Ordering::Acquire) >= target {
            self.notify.notify_waiters();
        }

        Ok(())
    }
}

/// Destination that acknowledges and discards all writes.
#[derive(Clone)]
pub struct NullDestination;

impl Destination for NullDestination {
    fn name() -> &'static str {
        "null"
    }

    async fn drop_table_for_copy(
        &self,
        _replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        async_result.send(Ok(()));
        Ok(())
    }

    async fn write_table_rows(
        &self,
        _replicated_table_schema: &ReplicatedTableSchema,
        _batch_id: Option<TableCopyBatchId>,
        _table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        async_result.send(Ok(DestinationWriteStatus::Durable));
        Ok(())
    }

    async fn write_events(
        &self,
        _events: Vec<Event>,
        _durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        async_result.send(Ok(DestinationWriteStatus::Durable));
        Ok(())
    }
}

/// Benchmark destination variants.
#[derive(Clone)]
pub enum BenchDestination {
    /// Null destination variant.
    Null(CountingDestination<NullDestination>),
    /// BigQuery destination variant.
    #[cfg(feature = "bigquery")]
    BigQuery(Box<CountingDestination<BigQueryDestination<TestStore>>>),
    /// ClickHouse destination variant.
    #[cfg(feature = "clickhouse")]
    ClickHouse(CountingDestination<ClickHouseDestination<TestStore>>),
    /// DuckLake destination variant.
    #[cfg(feature = "ducklake")]
    DuckLake(Box<CountingDestination<DuckLakeDestination<TestStore>>>),
    /// Snowflake destination variant.
    #[cfg(feature = "snowflake")]
    Snowflake(CountingDestination<SnowflakeDestination<TestStore>>),
}

impl BenchDestination {
    /// Creates a benchmark destination from CLI arguments.
    #[cfg_attr(
        not(any(
            feature = "bigquery",
            feature = "clickhouse",
            feature = "ducklake",
            feature = "snowflake"
        )),
        expect(clippy::unused_async)
    )]
    #[cfg_attr(
        not(any(feature = "bigquery", feature = "clickhouse", feature = "snowflake")),
        expect(
            unused_variables,
            reason = "pipeline_id is only used by BigQuery, ClickHouse and Snowflake"
        )
    )]
    pub async fn new(
        destination_args: &DestinationArgs,
        pipeline_id: &str,
        store: TestStore,
    ) -> Result<Self> {
        match destination_args.destination {
            DestinationType::Null => Ok(Self::Null(CountingDestination::new(NullDestination))),
            #[cfg(feature = "bigquery")]
            DestinationType::BigQuery => {
                install_crypto_provider();

                let project_id = destination_args
                    .bq_project_id
                    .clone()
                    .filter(|project_id| !project_id.trim().is_empty())
                    .context("BigQuery project ID is required for BigQuery benchmarks")?;
                let dataset_id = destination_args
                    .bq_dataset_id
                    .clone()
                    .filter(|dataset_id| !dataset_id.trim().is_empty())
                    .context("BigQuery dataset ID is required for BigQuery benchmarks")?;
                let sa_key_file = destination_args
                    .bq_sa_key_file
                    .clone()
                    .filter(|sa_key_file| !sa_key_file.trim().is_empty())
                    .context("BigQuery service account key file is required")?;

                let destination = BigQueryDestination::new_with_key_path(
                    project_id,
                    dataset_id,
                    &sa_key_file,
                    destination_args.bq_max_staleness_mins,
                    destination_args.bq_connection_pool_size,
                    pipeline_id.into(),
                    store,
                )
                .await?;

                Ok(Self::BigQuery(Box::new(CountingDestination::new(destination))))
            }
            #[cfg(not(feature = "bigquery"))]
            DestinationType::BigQuery => {
                bail!("BigQuery benchmarks require the etl-benchmarks bigquery feature")
            }
            #[cfg(feature = "clickhouse")]
            DestinationType::ClickHouse => {
                install_crypto_provider();

                let url = destination_args
                    .clickhouse_url
                    .clone()
                    .filter(|u| !u.trim().is_empty())
                    .context("ClickHouse URL is required for ClickHouse benchmarks")?;
                let url = Url::parse(&url).context("invalid ClickHouse URL")?;
                let user = destination_args
                    .clickhouse_user
                    .clone()
                    .filter(|u| !u.trim().is_empty())
                    .context("ClickHouse user is required for ClickHouse benchmarks")?;
                let database = destination_args
                    .clickhouse_database
                    .clone()
                    .filter(|d| !d.trim().is_empty())
                    .context("ClickHouse database is required for ClickHouse benchmarks")?;
                let password =
                    destination_args.clickhouse_password.clone().filter(|p| !p.is_empty());

                let database = clickhouse_run_database(&database, pipeline_id);
                clickhouse_root_client(&url, &user, password.as_deref())
                    .query(&format!("create database if not exists {database}"))
                    .execute()
                    .await
                    .with_context(|| format!("failed to create ClickHouse database {database}"))?;

                let destination = ClickHouseDestination::new(
                    url,
                    user,
                    password,
                    database,
                    ClickHouseInserterConfig::default(),
                    ClickHouseClientConfig::default(),
                    store,
                )?;
                destination.validate_engine_support().await?;

                Ok(Self::ClickHouse(CountingDestination::new(destination)))
            }
            #[cfg(not(feature = "clickhouse"))]
            DestinationType::ClickHouse => {
                bail!("ClickHouse benchmarks require the etl-benchmarks clickhouse feature")
            }
            #[cfg(feature = "ducklake")]
            DestinationType::DuckLake => {
                let catalog_url = destination_args
                    .ducklake_catalog_url
                    .as_deref()
                    .filter(|url| !url.trim().is_empty())
                    .context("DuckLake catalog URL is required for DuckLake benchmarks")?;
                let data_path = destination_args
                    .ducklake_data_path
                    .as_deref()
                    .filter(|path| !path.trim().is_empty())
                    .context("DuckLake data path is required for DuckLake benchmarks")?;
                let copy_buffer = DuckLakeCopyBufferConfig {
                    enabled: destination_args.ducklake_copy_buffer_enabled,
                    target_bytes: destination_args.ducklake_copy_buffer_target_bytes,
                    max_total_bytes: destination_args.ducklake_copy_buffer_max_total_bytes,
                };
                let destination = DuckLakeDestination::builder(
                    Url::parse(catalog_url).context("Invalid DuckLake catalog URL")?,
                    Url::parse(data_path).context("Invalid DuckLake data path")?,
                    destination_args.ducklake_pool_size,
                    store,
                )
                .copy_buffer(copy_buffer)
                .build()
                .await?;

                Ok(Self::DuckLake(Box::new(CountingDestination::new(destination))))
            }
            #[cfg(not(feature = "ducklake"))]
            DestinationType::DuckLake => {
                bail!("DuckLake benchmarks require the etl-benchmarks ducklake feature")
            }
            #[cfg(feature = "snowflake")]
            DestinationType::Snowflake => {
                install_crypto_provider();

                let target = snowflake_run_target(pipeline_id)?;
                // Housekeeping only: a failed sweep must not fail the run.
                if let Err(error) = drop_stale_snowflake_run_schemas(&target).await {
                    warn!(error = %error, "failed to drop stale snowflake run schemas");
                }
                // Replace, not reuse: a crashed run with this pipeline id
                // leaves tables that this run's fresh store does not own.
                target
                    .sql
                    .execute_ddl(&format!(
                        "create or replace schema {}",
                        quote_snowflake_identifier(&target.schema)
                    ))
                    .await
                    .with_context(|| {
                        format!("failed to create Snowflake schema {}", target.schema)
                    })?;

                let client = SnowflakeClient::new(target.auth, pipeline_id.into());
                let destination = SnowflakeDestination::new(client, store);

                Ok(Self::Snowflake(CountingDestination::new(destination)))
            }
            #[cfg(not(feature = "snowflake"))]
            DestinationType::Snowflake => {
                bail!("Snowflake benchmarks require the etl-benchmarks snowflake feature")
            }
        }
    }

    /// Returns destination counter snapshots.
    pub fn stats(&self) -> DestinationStatsSnapshot {
        match self {
            Self::Null(destination) => destination.stats(),
            #[cfg(feature = "bigquery")]
            Self::BigQuery(destination) => destination.stats(),
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(destination) => destination.stats(),
            #[cfg(feature = "ducklake")]
            Self::DuckLake(destination) => destination.stats(),
            #[cfg(feature = "snowflake")]
            Self::Snowflake(destination) => destination.stats(),
        }
    }

    /// Returns peak deferred-copy bytes for a DuckLake benchmark.
    pub fn ducklake_copy_buffer_peak_staged_bytes(&self) -> Option<u64> {
        #[cfg(feature = "ducklake")]
        if let Self::DuckLake(destination) = self {
            return Some(destination.inner.copy_buffer_peak_staged_bytes());
        }

        None
    }

    /// Resets CDC counters.
    pub fn reset_cdc_stats(&self) {
        match self {
            Self::Null(destination) => destination.reset_cdc_stats(),
            #[cfg(feature = "bigquery")]
            Self::BigQuery(destination) => destination.reset_cdc_stats(),
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(destination) => destination.reset_cdc_stats(),
            #[cfg(feature = "ducklake")]
            Self::DuckLake(destination) => destination.reset_cdc_stats(),
            #[cfg(feature = "snowflake")]
            Self::Snowflake(destination) => destination.reset_cdc_stats(),
        }
    }

    /// Sets the target number of CDC mutation events.
    pub fn set_cdc_target(&self, target: u64) {
        match self {
            Self::Null(destination) => destination.set_cdc_target(target),
            #[cfg(feature = "bigquery")]
            Self::BigQuery(destination) => destination.set_cdc_target(target),
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(destination) => destination.set_cdc_target(target),
            #[cfg(feature = "ducklake")]
            Self::DuckLake(destination) => destination.set_cdc_target(target),
            #[cfg(feature = "snowflake")]
            Self::Snowflake(destination) => destination.set_cdc_target(target),
        }
    }

    /// Waits for the configured CDC target.
    pub async fn wait_for_cdc_target(&self) {
        match self {
            Self::Null(destination) => destination.wait_for_cdc_target().await,
            #[cfg(feature = "bigquery")]
            Self::BigQuery(destination) => destination.wait_for_cdc_target().await,
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(destination) => destination.wait_for_cdc_target().await,
            #[cfg(feature = "ducklake")]
            Self::DuckLake(destination) => destination.wait_for_cdc_target().await,
            #[cfg(feature = "snowflake")]
            Self::Snowflake(destination) => destination.wait_for_cdc_target().await,
        }
    }
}

impl Destination for BenchDestination {
    fn name() -> &'static str {
        "bench_destination"
    }

    async fn verify_source(
        &self,
        pipeline_id: &PipelineId,
        source: ReplicationSource<'_>,
    ) -> EtlResult<()> {
        match self {
            Self::Null(destination) => destination.verify_source(pipeline_id, source).await,
            #[cfg(feature = "bigquery")]
            Self::BigQuery(destination) => destination.verify_source(pipeline_id, source).await,
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(destination) => destination.verify_source(pipeline_id, source).await,
            #[cfg(feature = "ducklake")]
            Self::DuckLake(destination) => destination.verify_source(pipeline_id, source).await,
            #[cfg(feature = "snowflake")]
            Self::Snowflake(destination) => destination.verify_source(pipeline_id, source).await,
        }
    }

    async fn begin_table_copy(
        &self,
        schema: &ReplicatedTableSchema,
        consistent_point: PgLsn,
    ) -> EtlResult<()> {
        match self {
            Self::Null(destination) => destination.begin_table_copy(schema, consistent_point).await,
            #[cfg(feature = "bigquery")]
            Self::BigQuery(destination) => {
                destination.begin_table_copy(schema, consistent_point).await
            }
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(destination) => {
                destination.begin_table_copy(schema, consistent_point).await
            }
            #[cfg(feature = "ducklake")]
            Self::DuckLake(destination) => {
                destination.begin_table_copy(schema, consistent_point).await
            }
            #[cfg(feature = "snowflake")]
            Self::Snowflake(destination) => {
                destination.begin_table_copy(schema, consistent_point).await
            }
        }
    }

    async fn verify_apply_slot(&self, confirmed: Option<PgLsn>) -> EtlResult<()> {
        match self {
            Self::Null(destination) => destination.verify_apply_slot(confirmed).await,
            #[cfg(feature = "bigquery")]
            Self::BigQuery(destination) => destination.verify_apply_slot(confirmed).await,
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(destination) => destination.verify_apply_slot(confirmed).await,
            #[cfg(feature = "ducklake")]
            Self::DuckLake(destination) => destination.verify_apply_slot(confirmed).await,
            #[cfg(feature = "snowflake")]
            Self::Snowflake(destination) => destination.verify_apply_slot(confirmed).await,
        }
    }

    async fn shutdown(&self) -> EtlResult<()> {
        match self {
            Self::Null(destination) => destination.shutdown().await,
            #[cfg(feature = "bigquery")]
            Self::BigQuery(destination) => destination.shutdown().await,
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(destination) => destination.shutdown().await,
            #[cfg(feature = "ducklake")]
            Self::DuckLake(destination) => destination.shutdown().await,
            #[cfg(feature = "snowflake")]
            Self::Snowflake(destination) => destination.shutdown().await,
        }
    }

    async fn abort_table_copy(&self, table_id: TableId) {
        match self {
            Self::Null(destination) => destination.abort_table_copy(table_id).await,
            #[cfg(feature = "bigquery")]
            Self::BigQuery(destination) => destination.abort_table_copy(table_id).await,
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(destination) => destination.abort_table_copy(table_id).await,
            #[cfg(feature = "ducklake")]
            Self::DuckLake(destination) => destination.abort_table_copy(table_id).await,
            #[cfg(feature = "snowflake")]
            Self::Snowflake(destination) => destination.abort_table_copy(table_id).await,
        }
    }

    async fn drop_table_for_copy(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        match self {
            Self::Null(destination) => {
                destination.drop_table_for_copy(replicated_table_schema, async_result).await
            }
            #[cfg(feature = "bigquery")]
            Self::BigQuery(destination) => {
                destination.drop_table_for_copy(replicated_table_schema, async_result).await
            }
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(destination) => {
                destination.drop_table_for_copy(replicated_table_schema, async_result).await
            }
            #[cfg(feature = "ducklake")]
            Self::DuckLake(destination) => {
                destination.drop_table_for_copy(replicated_table_schema, async_result).await
            }
            #[cfg(feature = "snowflake")]
            Self::Snowflake(destination) => {
                destination.drop_table_for_copy(replicated_table_schema, async_result).await
            }
        }
    }

    async fn write_table_rows(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        batch_id: Option<TableCopyBatchId>,
        table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        match self {
            Self::Null(destination) => {
                destination
                    .write_table_rows(replicated_table_schema, batch_id, table_rows, async_result)
                    .await
            }
            #[cfg(feature = "bigquery")]
            Self::BigQuery(destination) => {
                destination
                    .write_table_rows(replicated_table_schema, batch_id, table_rows, async_result)
                    .await
            }
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(destination) => {
                destination
                    .write_table_rows(replicated_table_schema, batch_id, table_rows, async_result)
                    .await
            }
            #[cfg(feature = "ducklake")]
            Self::DuckLake(destination) => {
                destination
                    .write_table_rows(replicated_table_schema, batch_id, table_rows, async_result)
                    .await
            }
            #[cfg(feature = "snowflake")]
            Self::Snowflake(destination) => {
                destination
                    .write_table_rows(replicated_table_schema, batch_id, table_rows, async_result)
                    .await
            }
        }
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        match self {
            Self::Null(destination) => {
                destination.write_events(events, durability, async_result).await
            }
            #[cfg(feature = "bigquery")]
            Self::BigQuery(destination) => {
                destination.write_events(events, durability, async_result).await
            }
            #[cfg(feature = "clickhouse")]
            Self::ClickHouse(destination) => {
                destination.write_events(events, durability, async_result).await
            }
            #[cfg(feature = "ducklake")]
            Self::DuckLake(destination) => {
                destination.write_events(events, durability, async_result).await
            }
            #[cfg(feature = "snowflake")]
            Self::Snowflake(destination) => {
                destination.write_events(events, durability, async_result).await
            }
        }
    }
}

/// Initializes benchmark logging.
pub fn init_benchmark_tracing(log_target: LogTarget, name: &str) -> Result<LogFlusher> {
    Ok(init_tracing_for_environment(name, log_target.into())?)
}

/// Builds Postgres connection options for benchmark helpers.
fn pg_connect_options(args: &PgConnectionArgs) -> PgConnectOptions {
    let mut options = PgConnectOptions::new()
        .host(&args.host)
        .clear_hostaddr()
        .port(args.port)
        .database(&args.database)
        .username(&args.username)
        .ssl_mode(if args.tls_enabled { PgSslMode::Require } else { PgSslMode::Disable });

    if let Some(password) = &args.password {
        options = options.password(password);
    }

    options
}

/// Minimum number of connections for benchmark helper Postgres pools.
const MIN_POSTGRES_POOL_CONNECTIONS: u32 = 0;
/// Maximum number of connections for benchmark helper Postgres pools.
const MAX_POSTGRES_POOL_CONNECTIONS: u32 = 16;

/// Opens a Postgres pool for benchmark helpers.
pub async fn pg_pool(args: &PgConnectionArgs) -> Result<PgPool> {
    PgPoolOptions::new()
        .min_connections(MIN_POSTGRES_POOL_CONNECTIONS)
        .max_connections(MAX_POSTGRES_POOL_CONNECTIONS)
        .connect_with(pg_connect_options(args))
        .await
        .context("failed to connect to Postgres")
}

/// Applies ETL source-side migrations required by replication triggers/state.
pub async fn run_etl_migrations(args: &PgConnectionArgs) -> Result<()> {
    let mut connection = PgConnection::connect_with(&pg_connect_options(args))
        .await
        .context("failed to connect to Postgres for ETL migrations")?;

    connection
        .execute("set client_min_messages = warning;")
        .await
        .context("failed to set migration client message level")?;
    connection
        .execute("create schema if not exists etl;")
        .await
        .context("failed to create etl schema")?;
    connection
        .execute("set search_path = 'etl';")
        .await
        .context("failed to set migration search path")?;

    let mut migrator = sqlx::migrate!("../etl/migrations/source");
    migrator.set_ignore_missing(true);
    migrator
        .run_direct(None, &mut connection, false)
        .await
        .context("failed to run ETL migrations")?;

    Ok(())
}

/// Builds an ETL pipeline config for a benchmark.
pub fn pipeline_config(
    pipeline_id: &str,
    publication_name: String,
    pg: &PgConnectionArgs,
    tuning: &PipelineTuningArgs,
    table_sync_copy: TableSyncCopyConfig,
) -> PipelineConfig {
    PipelineConfig {
        id: pipeline_id.into(),
        publication_name,
        replication_slot: Default::default(),
        pg_connection: PgConnectionConfig {
            host: pg.host.clone(),
            hostaddr: None,
            port: pg.port,
            name: pg.database.clone(),
            username: pg.username.clone(),
            password: pg.password.clone().map(Into::into),
            tls: TlsConfig { trusted_root_certs: pg.tls_certs.clone(), enabled: pg.tls_enabled },
            keepalive: TcpKeepaliveConfig::default(),
        },
        store_pg_connection: None,
        batch: BatchConfig {
            max_fill_ms: tuning.batch_max_fill_ms,
            memory_budget_ratio: tuning.memory_budget_ratio,
            max_bytes: BatchConfig::DEFAULT_MAX_BYTES,
        },
        table_error_retry_delay_ms: PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_DELAY_MS,
        table_error_retry_max_attempts: PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_MAX_ATTEMPTS,
        max_table_sync_workers: tuning.max_table_sync_workers,
        memory_refresh_interval_ms: PipelineConfig::DEFAULT_MEMORY_REFRESH_INTERVAL_MS,
        table_sync_monitor_refresh_interval_ms:
            PipelineConfig::DEFAULT_TABLE_SYNC_MONITOR_REFRESH_INTERVAL_MS,
        replication_lag_refresh_interval_ms:
            PipelineConfig::DEFAULT_REPLICATION_LAG_REFRESH_INTERVAL_MS,
        settle_durable_interval_ms: None,
        memory_backpressure: if tuning.disable_memory_backpressure {
            None
        } else {
            Some(MemoryBackpressureConfig::default())
        },
        table_sync_copy,
        invalidated_slot_behavior: InvalidatedSlotBehavior::Error,
        max_copy_connections_per_table: tuning.max_copy_connections_per_table,
        run_source_migrations: true,
        drain_on_shutdown: true,
        shutdown_drain_timeout_ms: PipelineConfig::DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS,
        emit_egress_metrics: PipelineConfig::DEFAULT_EMIT_EGRESS_METRICS,
    }
}

/// Drops replication slots created by a benchmark pipeline.
pub async fn cleanup_replication_slots(
    pg: &PgConnectionArgs,
    pipeline_id: &str,
    table_ids: &[u32],
) -> Result<()> {
    let pool = pg_pool(pg).await?;

    drop_replication_slot(&pool, &format!("supabase_etl_apply_{pipeline_id}")).await;
    for table_id in table_ids {
        drop_replication_slot(&pool, &format!("supabase_etl_table_sync_{pipeline_id}_{table_id}"))
            .await;
    }

    pool.close().await;
    Ok(())
}

/// Drops the destination state created by a benchmark run.
#[cfg_attr(
    not(any(feature = "clickhouse", feature = "snowflake")),
    expect(
        unused_variables,
        reason = "only ClickHouse and Snowflake runs create destination state"
    )
)]
pub async fn cleanup_destination(
    destination_args: &DestinationArgs,
    pipeline_id: &str,
) -> Result<()> {
    #[cfg(feature = "clickhouse")]
    if matches!(destination_args.destination, DestinationType::ClickHouse) {
        let url = destination_args
            .clickhouse_url
            .as_deref()
            .context("ClickHouse URL is required for ClickHouse benchmarks")?;
        let url = Url::parse(url).context("invalid ClickHouse URL")?;
        let user = destination_args
            .clickhouse_user
            .as_deref()
            .context("ClickHouse user is required for ClickHouse benchmarks")?;
        let database = destination_args
            .clickhouse_database
            .as_deref()
            .context("ClickHouse database is required for ClickHouse benchmarks")?;
        let password = destination_args.clickhouse_password.as_deref().filter(|p| !p.is_empty());
        let database = clickhouse_run_database(database, pipeline_id);
        clickhouse_root_client(&url, user, password)
            .query(&format!("drop database if exists {database}"))
            .execute()
            .await
            .with_context(|| format!("failed to drop ClickHouse database {database}"))?;
    }

    #[cfg(feature = "snowflake")]
    if matches!(destination_args.destination, DestinationType::Snowflake) {
        let target = snowflake_run_target(pipeline_id)?;
        target
            .sql
            .execute_ddl(&format!(
                "drop schema if exists {} cascade",
                quote_snowflake_identifier(&target.schema)
            ))
            .await
            .with_context(|| format!("failed to drop Snowflake schema {}", target.schema))?;
    }

    Ok(())
}

/// Combines a benchmark run result with the results of cleanup steps that ran
/// after it, such as pipeline shutdown or slot and destination cleanup.
///
/// Returns the run error first, then the first cleanup error. Cleanup errors
/// hidden by an earlier error are logged so the root cause is returned and
/// leaked slots or destination state stay visible.
pub fn finish_run<T>(
    run_result: Result<T>,
    cleanup_results: impl IntoIterator<Item = Result<()>>,
) -> Result<T> {
    let mut result = run_result;
    for cleanup_result in cleanup_results {
        if let Err(error) = cleanup_result {
            if result.is_ok() {
                result = Err(error);
            } else {
                warn!(error = %error, "benchmark cleanup failed after an earlier error");
            }
        }
    }

    result
}

#[cfg(feature = "clickhouse")]
fn clickhouse_run_database(database: &str, pipeline_id: &str) -> String {
    format!("{database}_{pipeline_id}")
}

#[cfg(feature = "clickhouse")]
fn clickhouse_root_client(url: &Url, user: &str, password: Option<&str>) -> clickhouse::Client {
    let client = clickhouse::Client::default().with_url(url.as_str()).with_user(user);
    match password {
        Some(password) => client.with_password(password),
        None => client,
    }
}

/// Snowflake benchmark target for one run.
#[cfg(feature = "snowflake")]
struct SnowflakeRunTarget {
    /// Credentials whose config targets the run schema.
    auth: Arc<AuthManager>,
    /// SQL client on the configured base schema, which must exist, for
    /// creating and dropping run schemas.
    sql: SnowflakeSqlClient<AuthManager>,
    /// Configured base schema that names every run schema.
    base_schema: String,
    /// This run's schema, `{base_schema}_{pipeline_id}`.
    schema: String,
}

/// Connects to the Snowflake benchmark target for one run.
///
/// Each run writes to its own schema, `{schema}_{pipeline_id}`, so tables left
/// by earlier runs never collide with a new pipeline.
#[cfg(feature = "snowflake")]
fn snowflake_run_target(pipeline_id: &str) -> Result<SnowflakeRunTarget> {
    let config = SnowflakeConfig::require_bench_env()?;
    let base_config = config.clone_without_credentials();
    let base_schema = config.schema().to_owned();
    let schema = format!("{base_schema}_{pipeline_id}");
    let auth = Arc::new(AuthManager::new(config.with_schema(&schema))?);
    let sql = SnowflakeSqlClient::new(base_config, Arc::clone(&auth), reqwest::Client::new());

    Ok(SnowflakeRunTarget { auth, sql, base_schema, schema })
}

/// Drops run schemas that earlier runs left behind.
///
/// Failed runs drop their own schema, but cancelled, killed, or timed-out runs
/// never reach cleanup, so each run sweeps schemas named with numeric or
/// default benchmark IDs older than [`SNOWFLAKE_STALE_RUN_SCHEMA_DAYS`]. The
/// age bound leaves schemas of runs that are still in progress alone.
#[cfg(feature = "snowflake")]
async fn drop_stale_snowflake_run_schemas(target: &SnowflakeRunTarget) -> Result<()> {
    let prefix = format!("{}_", target.base_schema);
    let rows = query_rows(
        &target.sql,
        &format!(
            "select schema_name from information_schema.schemata where startswith(schema_name, \
             {}) and created < dateadd(day, -{SNOWFLAKE_STALE_RUN_SCHEMA_DAYS}, \
             current_timestamp())",
            snowflake_string_literal(&prefix)
        ),
    )
    .await
    .context("failed to list stale Snowflake run schemas")?;

    for name in rows.iter().filter_map(|row| row.first()?.as_str()) {
        // Only drop names this benchmark generates.
        if !is_snowflake_run_schema(name, &prefix) {
            continue;
        }

        info!(schema = name, "dropping stale snowflake run schema");
        target
            .sql
            .execute_ddl(&format!(
                "drop schema if exists {} cascade",
                quote_snowflake_identifier(name)
            ))
            .await
            .with_context(|| format!("failed to drop stale Snowflake schema {name}"))?;
    }

    Ok(())
}

/// Recognizes schema names reserved for numeric runs and default benchmark IDs.
#[cfg(feature = "snowflake")]
fn is_snowflake_run_schema(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix).is_some_and(|id| {
        id == DEFAULT_COPY_PIPELINE_ID
            || id == DEFAULT_STREAMING_PIPELINE_ID
            || (!id.is_empty() && id.bytes().all(|byte| byte.is_ascii_digit()))
    })
}

/// Quotes a Snowflake identifier without changing its case.
///
/// The destination quotes its schema, so the run schema must be created with
/// the same exact-case name.
#[cfg(feature = "snowflake")]
fn quote_snowflake_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Quotes a Snowflake string literal.
///
/// Snowflake single-quoted strings treat backslash as an escape character, so
/// both backslashes and quotes are escaped.
#[cfg(feature = "snowflake")]
fn snowflake_string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "''"))
}

/// Writes a machine-readable benchmark report.
pub fn write_report<T>(report: &T, path: &Path) -> Result<()>
where
    T: Serialize,
{
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create report directory {}", parent.display()))?;
    }
    let json = serde_json::to_string_pretty(report)?;
    fs::write(path, format!("{json}\n"))
        .with_context(|| format!("failed to write benchmark report to {}", path.display()))
}

/// Formats an integer with thousands separators.
pub fn format_integer(value: u128) -> String {
    let value = value.to_string();
    let mut formatted = String::with_capacity(value.len() + value.len() / 3);
    let first_group_len = value.len() % 3;

    for (idx, ch) in value.chars().enumerate() {
        if idx > 0
            && (idx == first_group_len
                || (idx > first_group_len && (idx - first_group_len).is_multiple_of(3)))
        {
            formatted.push(',');
        }
        formatted.push(ch);
    }

    formatted
}

/// Formats a floating-point value with thousands separators.
pub fn format_decimal(value: f64, digits: usize) -> String {
    let raw = format!("{value:.digits$}");
    let Some((integer, fraction)) = raw.split_once('.') else {
        return raw;
    };
    format!("{}.{}", format_integer_str(integer), fraction)
}

/// Formats a millisecond duration for terminal output.
pub fn format_duration_ms(ms: u128) -> String {
    if ms >= 1_000 {
        format!("{} s", format_decimal(ms as f64 / 1_000.0, 2))
    } else {
        format!("{} ms", format_integer(ms))
    }
}

fn format_integer_str(value: &str) -> String {
    let Some(unsigned) = value.strip_prefix('-') else {
        return format_integer(value.parse::<u128>().unwrap_or(0));
    };
    format!("-{}", format_integer(unsigned.parse::<u128>().unwrap_or(0)))
}

/// Returns duration as milliseconds.
pub fn duration_millis(duration: Duration) -> u128 {
    duration.as_millis()
}

/// Calculates per-second throughput.
pub fn per_second(count: u64, duration: Duration) -> f64 {
    let seconds = duration.as_secs_f64();
    if seconds == 0.0 {
        return 0.0;
    }

    count as f64 / seconds
}

/// Converts a `getrusage` time value to a duration.
#[cfg(unix)]
fn timeval_duration(value: libc::timeval) -> Option<Duration> {
    let seconds = u64::try_from(value.tv_sec).ok()?;
    let microseconds = u64::try_from(value.tv_usec).ok()?;

    Some(Duration::from_secs(seconds) + Duration::from_micros(microseconds))
}

/// Returns the CPU time this process has used so far, in user and kernel mode,
/// summed over all of its threads.
///
/// Throughput in these benchmarks is often bounded by Postgres or the workload
/// generator. CPU time per row shows what the pipeline itself costs.
///
/// `None` means the call failed.
#[cfg(unix)]
pub fn process_cpu_time() -> Option<Duration> {
    let mut usage = MaybeUninit::<libc::rusage>::uninit();

    // SAFETY: `usage` is writable storage for one `rusage`, which is exactly
    // what `getrusage` fills.
    let status = unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) };
    if status != 0 {
        return None;
    }

    // SAFETY: a zero status means the kernel initialized the whole structure.
    let usage = unsafe { usage.assume_init() };

    Some(timeval_duration(usage.ru_utime)? + timeval_duration(usage.ru_stime)?)
}

/// Returns the CPU time this process has used so far.
///
/// Always `None`: only Unix platforms report it.
#[cfg(not(unix))]
pub fn process_cpu_time() -> Option<Duration> {
    None
}

/// Returns the CPU time used since an earlier [`process_cpu_time`] reading.
pub fn process_cpu_time_since(started: Option<Duration>) -> Option<Duration> {
    Some(process_cpu_time()?.saturating_sub(started?))
}

/// Calculates microseconds spent per unit of work.
pub fn micros_per_unit(duration: Duration, count: u64) -> f64 {
    if count == 0 {
        return 0.0;
    }

    duration.as_secs_f64() * 1_000_000.0 / count as f64
}

/// Converts bytes to mebibytes.
pub fn bytes_to_mib(bytes: u64) -> f64 {
    bytes as f64 / 1024.0 / 1024.0
}

/// Calculates estimated mebibytes per second.
pub fn mib_per_second(bytes: u64, duration: Duration) -> f64 {
    let seconds = duration.as_secs_f64();
    if seconds == 0.0 {
        return 0.0;
    }

    bytes_to_mib(bytes) / seconds
}

/// Quotes a simple SQL identifier.
pub fn quote_identifier(identifier: &str) -> Result<String> {
    if identifier.is_empty() {
        bail!("identifier cannot be empty");
    }

    if !identifier.chars().all(|c| c == '_' || c.is_ascii_alphanumeric()) {
        bail!("identifier '{identifier}' contains unsupported characters");
    }

    Ok(format!("\"{}\"", identifier.replace('"', "\"\"")))
}

/// Quotes a schema-qualified table name.
pub fn quote_qualified_table_name(table_name: &str) -> Result<String> {
    table_name
        .split('.')
        .map(quote_identifier)
        .collect::<Result<Vec<_>>>()
        .map(|parts| parts.join("."))
}

/// Splits a schema-qualified table name into schema and table components.
pub fn split_table_name(table_name: &str) -> Result<(String, String)> {
    let parts = table_name.split('.').collect::<Vec<_>>();
    match parts.as_slice() {
        [table] => Ok(("public".to_owned(), (*table).to_owned())),
        [schema, table] => Ok(((*schema).to_owned(), (*table).to_owned())),
        _ => bail!("table name must be either table or schema.table"),
    }
}

fn classify_events(events: &[Event]) -> EventBatchCounts {
    let mut counts = EventBatchCounts { total_events: events.len() as u64, ..Default::default() };
    for event in events {
        let event_bytes = event.size_hint() as u64;
        counts.total_event_bytes += event_bytes;
        match event {
            Event::Insert(_) => {
                counts.inserts += 1;
                counts.data_events += 1;
                counts.data_event_bytes += event_bytes;
            }
            Event::Update(_) => {
                counts.updates += 1;
                counts.data_events += 1;
                counts.data_event_bytes += event_bytes;
            }
            Event::Delete(_) => {
                counts.deletes += 1;
                counts.data_events += 1;
                counts.data_event_bytes += event_bytes;
            }
            Event::Truncate(_) => {
                counts.truncates += 1;
            }
            Event::Relation(_) => {
                counts.relations += 1;
            }
            Event::Begin(_) | Event::Commit(_) => {
                counts.transaction_events += 1;
            }
        }
    }

    counts
}

async fn drop_replication_slot(pool: &PgPool, slot_name: &str) {
    info!(slot_name, "dropping replication slot");
    let _ = sqlx::query(
        "select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name = $1",
    )
    .bind(slot_name)
    .execute(pool)
    .await;
}

#[cfg(any(feature = "bigquery", feature = "clickhouse", feature = "snowflake"))]
fn install_crypto_provider() {
    INIT_CRYPTO.call_once(|| {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .expect("failed to install default crypto provider");
    });
}

#[cfg(test)]
mod tests {
    //! Benchmark CLI contracts and per-run resource cleanup.

    use anyhow::anyhow;
    use clap::ValueEnum;

    use crate::common::{DestinationType, finish_run, parse_clickhouse_database_prefix};

    #[cfg(feature = "snowflake")]
    #[test]
    fn snowflake_sweep_recognizes_reserved_run_schemas() {
        use crate::common::{
            DEFAULT_COPY_PIPELINE_ID, DEFAULT_STREAMING_PIPELINE_ID, is_snowflake_run_schema,
        };

        for id in ["1", "150", DEFAULT_COPY_PIPELINE_ID, DEFAULT_STREAMING_PIPELINE_ID] {
            assert!(is_snowflake_run_schema(&format!("bench_{id}"), "bench_"));
        }
        for name in ["bench_", "bench_manual", "bench_1_archive", "other_150"] {
            assert!(!is_snowflake_run_schema(name, "bench_"));
        }
    }

    #[test]
    fn bigquery_destination_uses_bigquery_for_cli() {
        assert_eq!(DestinationType::from_str("bigquery", false), Ok(DestinationType::BigQuery));
    }

    #[test]
    fn bigquery_destination_uses_snake_case_for_serde() {
        let value = serde_json::to_value(DestinationType::BigQuery).unwrap();
        assert_eq!(value, "big_query");
    }

    #[test]
    fn clickhouse_database_prefix_accepts_only_unquoted_identifiers() {
        for value in ["bench", "_bench", "Bench_2"] {
            assert_eq!(parse_clickhouse_database_prefix(value).as_deref(), Ok(value));
        }

        for value in ["", "123", "1bench", "a`b", "x\\x41", "bench-1", "bé", "a b", "bench;drop"] {
            assert!(parse_clickhouse_database_prefix(value).is_err(), "{value:?}");
        }
    }

    #[test]
    fn finish_run_returns_run_error_before_cleanup_errors() {
        assert_eq!(finish_run(Ok(1), [Ok(()), Ok(())]).unwrap(), 1);

        let error = finish_run(Ok(1), [Err(anyhow!("slots")), Ok(())]).unwrap_err();
        assert_eq!(error.to_string(), "slots");

        let error =
            finish_run(Ok(1), [Err(anyhow!("slots")), Err(anyhow!("destination"))]).unwrap_err();
        assert_eq!(error.to_string(), "slots");

        let error = finish_run::<()>(Err(anyhow!("run")), [Err(anyhow!("slots"))]).unwrap_err();
        assert_eq!(error.to_string(), "run");
    }
}
