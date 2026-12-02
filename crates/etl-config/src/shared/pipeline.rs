use std::{
    collections::HashSet,
    num::{NonZeroU16, NonZeroU64},
};

use serde::{Deserialize, Serialize};
#[cfg(feature = "utoipa")]
use utoipa::ToSchema;

use crate::shared::{
    PgConnectionConfig, PgConnectionConfigWithoutSecrets, TlsConfig, Validate, ValidationError,
};

/// Batch processing configuration for pipelines.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
#[serde(rename_all = "snake_case")]
pub struct BatchConfig {
    /// Maximum time, in milliseconds, to wait before flushing a partially
    /// filled batch.
    ///
    /// This is the latency bound for stream batching: once the first item
    /// enters a batch, the batch is flushed when this timer elapses, even if
    /// the byte target was not met.
    ///
    /// In practice, flush happens on the first trigger between this timeout and
    /// the memory-based byte target driven by [`Self::memory_budget_ratio`].
    #[serde(default = "default_batch_max_fill_ms")]
    #[cfg_attr(feature = "utoipa", schema(example = 0))]
    pub max_fill_ms: u64,
    /// Maximum ratio of memory capacity targeted for decoded source batches.
    ///
    /// This value is expressed as a ratio in the `(0.0, 1.0]` interval. The
    /// resulting global target is divided across registered batch slots.
    ///
    /// Together with [`Self::max_fill_ms`], this controls stream flushes:
    /// batches flush either when their accumulated size estimate reaches the
    /// advisory per-batch byte target or when the fill timeout elapses,
    /// whichever happens first.
    ///
    /// This is a batching heuristic, not a memory allocator or a hard bound.
    /// ETL compares decoded size estimates with the target after each item, so
    /// actual allocations can differ and one indivisible item can overshoot it.
    /// Changes in the detected memory capacity or registered batch slots update
    /// the effective target. A slot represents one position that may own an
    /// accumulating or in-flight decoded batch. The configured ratio leaves the
    /// rest of the detected capacity for destination batch building,
    /// serialization, and other allocations.
    #[serde(default = "default_memory_budget_ratio")]
    #[cfg_attr(feature = "utoipa", schema(example = 0.2))]
    pub memory_budget_ratio: f32,
    /// Maximum preferred byte size for one source batch.
    ///
    /// This bounds multi-row accumulation within one memory sampling interval,
    /// even when a large pod has enough headroom to derive a much larger
    /// dynamic target. It also limits destination batch latency and
    /// serialization work. The runtime chooses the smaller value between this
    /// ceiling and the target computed from [`Self::memory_budget_ratio`]. A
    /// single source row may exceed it because rows cannot be split safely
    /// after decoding.
    #[serde(default = "default_batch_max_bytes")]
    #[cfg_attr(feature = "utoipa", schema(value_type = u64, example = 33554432))]
    pub max_bytes: NonZeroU64,
}

impl BatchConfig {
    /// Default maximum fill time in milliseconds.
    pub const DEFAULT_MAX_FILL_MS: u64 = 10000;

    /// Default fraction used to calculate the global batch target.
    ///
    /// The governor targets at most 20% of the detected system capacity or
    /// cgroup memory limit for decoded batches. An indivisible row can exceed
    /// the target after it has already been decoded.
    pub const DEFAULT_MEMORY_BUDGET_RATIO: f32 = 0.2;

    /// Default maximum preferred source batch size in bytes.
    ///
    /// The 32 MiB cap supplies substantial destination work while bounding
    /// multi-row accumulation before reactive memory backpressure can observe
    /// new allocations. An indivisible source row can exceed the cap.
    pub const DEFAULT_MAX_BYTES: NonZeroU64 = NonZeroU64::new(32 * 1024 * 1024).unwrap();
}

impl Validate for BatchConfig {
    /// Validates batch configuration settings.
    fn validate(&self) -> Result<(), ValidationError> {
        if !(0.0..=1.0).contains(&self.memory_budget_ratio) || self.memory_budget_ratio == 0.0 {
            return Err(ValidationError::InvalidFieldValue {
                field: "batch.memory_budget_ratio".to_owned(),
                constraint: "must be in the (0.0, 1.0] interval".to_owned(),
            });
        }

        Ok(())
    }
}

impl Default for BatchConfig {
    fn default() -> Self {
        Self {
            max_fill_ms: default_batch_max_fill_ms(),
            memory_budget_ratio: default_memory_budget_ratio(),
            max_bytes: default_batch_max_bytes(),
        }
    }
}

const fn default_batch_max_fill_ms() -> u64 {
    BatchConfig::DEFAULT_MAX_FILL_MS
}

const fn default_memory_budget_ratio() -> f32 {
    BatchConfig::DEFAULT_MEMORY_BUDGET_RATIO
}

const fn default_batch_max_bytes() -> NonZeroU64 {
    BatchConfig::DEFAULT_MAX_BYTES
}

/// Behavior when the main replication slot is found to be invalidated.
///
/// A replication slot can become invalidated when it falls too far behind the
/// current WAL position (e.g., when `max_slot_wal_keep_size` is exceeded) or
/// when PostgreSQL explicitly invalidates it. This enum controls how the
/// pipeline responds to such situations.
#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq, Default)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum InvalidatedSlotBehavior {
    /// Prevents pipeline startup when the slot is invalidated.
    ///
    /// The pipeline will fail with an error indicating that the slot needs to
    /// be manually addressed before replication can continue. This is the
    /// safest option as it requires explicit operator intervention.
    #[default]
    Error,
    /// Automatically recreates the slot and restarts replication from scratch.
    ///
    /// When an invalidated slot is detected, the pipeline will:
    /// 1. Reset all table states to `Init`
    /// 2. Delete all existing replication slots for the pipeline
    /// 3. Create a new replication slot
    /// 4. Run table sync for all tables, respecting [`TableSyncCopyConfig`]
    ///    rules
    ///
    /// This option allows the pipeline to restart replication and automatically
    /// recover.
    Recreate,
}

/// Controls which tables are eligible for initial table copy and streaming.
#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
#[serde(rename_all = "snake_case")]
#[serde(tag = "type")]
#[derive(Default)]
pub enum TableSyncCopyConfig {
    /// Performs the initial copy for all tables.
    #[default]
    IncludeAllTables,
    /// Skips the initial copy for all tables.
    SkipAllTables,
    /// Performs the initial copy for the specified table ids.
    IncludeTables {
        /// Table ids of the table for which copy should be performed.
        table_ids: Vec<u32>,
    },
    /// Skips the initial copy for the specified table ids.
    SkipTables {
        /// Table ids of the table for which copy should be skipped.
        table_ids: Vec<u32>,
    },
}

impl TableSyncCopyConfig {
    /// Returns `true` if the table should be copied during initial sync,
    /// `false` otherwise.
    pub fn should_copy_table(&self, table_id: u32) -> bool {
        match self {
            TableSyncCopyConfig::IncludeAllTables => true,
            TableSyncCopyConfig::SkipAllTables => false,
            TableSyncCopyConfig::IncludeTables { table_ids } => table_ids.contains(&table_id),
            TableSyncCopyConfig::SkipTables { table_ids } => !table_ids.contains(&table_id),
        }
    }
}

impl Validate for TableSyncCopyConfig {
    fn validate(&self) -> Result<(), ValidationError> {
        let table_ids = match self {
            TableSyncCopyConfig::IncludeAllTables | TableSyncCopyConfig::SkipAllTables => {
                return Ok(());
            }
            TableSyncCopyConfig::IncludeTables { table_ids }
            | TableSyncCopyConfig::SkipTables { table_ids } => table_ids,
        };

        let mut seen_table_ids = HashSet::with_capacity(table_ids.len());
        for table_id in table_ids {
            if !seen_table_ids.insert(table_id) {
                return Err(ValidationError::InvalidFieldValue {
                    field: "table_sync_copy.table_ids".to_owned(),
                    constraint: format!(
                        "must be unique; table id {table_id} is configured more than once"
                    ),
                });
            }
        }

        Ok(())
    }
}

/// Emergency memory backpressure configuration.
///
/// Capacity-derived batch sizing limits decoded batch growth, while this signal
/// remains the whole-workload safety boundary for destination allocations,
/// allocator retention, an oversized source row, or a cgroup limit reduction.
/// Its resume threshold provides recovery headroom before source polling
/// restarts.
///
/// Activating backpressure stops source polling but does not cancel destination
/// work or prevent already buffered ETL batches from being flushed. This lets
/// governed memory drain without introducing a lock cycle. If measured usage
/// remains at or above the resume threshold after every ETL-owned batch has
/// drained, polling intentionally remains paused: allocator-retained pages,
/// destination work, database-driver queues, page cache, or another part of the
/// measured memory domain is still consuming the recovery headroom. Resuming
/// speculatively in that state would weaken the OOM safety boundary.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
pub struct MemoryBackpressureConfig {
    /// Memory usage ratio at or above which source polling is paused.
    ///
    /// Valid range is `(0.0, 1.0]`.
    pub activate_threshold: f32,
    /// Memory usage ratio below which source polling resumes.
    ///
    /// Valid range is `[0.0, 1.0)`, and this value must be lower than
    /// [`Self::activate_threshold`].
    pub resume_threshold: f32,
}

impl MemoryBackpressureConfig {
    /// Default memory usage ratio to activate backpressure.
    ///
    /// Activating at 85% leaves a margin before the cgroup or system capacity
    /// is exhausted.
    pub const DEFAULT_ACTIVATE_THRESHOLD: f32 = 0.85;
    /// Default memory usage ratio to release backpressure.
    ///
    /// Resuming below 75% provides a 10% hysteresis band that absorbs allocator
    /// lag and allocations that appear between samples.
    pub const DEFAULT_RESUME_THRESHOLD: f32 = 0.75;
}

impl Validate for MemoryBackpressureConfig {
    /// Validates memory backpressure thresholds.
    fn validate(&self) -> Result<(), ValidationError> {
        if !(0.0..=1.0).contains(&self.activate_threshold) || self.activate_threshold == 0.0 {
            return Err(ValidationError::InvalidFieldValue {
                field: "memory_backpressure.activate_threshold".to_owned(),
                constraint: "must be in the (0.0, 1.0] interval".to_owned(),
            });
        }

        if !(0.0..=1.0).contains(&self.resume_threshold) || self.resume_threshold == 1.0 {
            return Err(ValidationError::InvalidFieldValue {
                field: "memory_backpressure.resume_threshold".to_owned(),
                constraint: "must be in the [0.0, 1.0) interval".to_owned(),
            });
        }

        if self.resume_threshold >= self.activate_threshold {
            return Err(ValidationError::InvalidFieldValue {
                field: "memory_backpressure.resume_threshold".to_owned(),
                constraint: "must be lower than memory_backpressure.activate_threshold".to_owned(),
            });
        }

        Ok(())
    }
}

impl Default for MemoryBackpressureConfig {
    fn default() -> Self {
        Self {
            activate_threshold: Self::DEFAULT_ACTIVATE_THRESHOLD,
            resume_threshold: Self::DEFAULT_RESUME_THRESHOLD,
        }
    }
}

/// Persistence of a pipeline's PostgreSQL logical replication slots.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, Eq, PartialEq)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
#[serde(rename_all = "snake_case")]
#[serde(tag = "type")]
pub enum ReplicationSlotPersistence {
    /// Keeps slots after their creating sessions end, allowing replication to
    /// resume from retained WAL.
    #[default]
    Permanent,
    /// Drops slots on an error or when their creating sessions end.
    ///
    /// Resynchronizes tables on every pipeline start. Losing the apply
    /// connection during a run stops the pipeline until it is started again.
    Temporary,
}

/// Configuration for a pipeline's PostgreSQL logical replication slots.
#[derive(Clone, Debug, Default, Deserialize, Serialize, Eq, PartialEq)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
pub struct ReplicationSlotConfig {
    /// Whether apply and table-sync slots persist beyond their sessions.
    #[serde(default)]
    pub persistence: ReplicationSlotPersistence,
    /// Enables PostgreSQL failover support for logical replication slots.
    ///
    /// On PostgreSQL 17 or newer, ETL creates new slots with the `FAILOVER`
    /// option and upgrades an existing apply-worker slot that is not already
    /// failover-enabled. Standbys must still be configured to synchronize
    /// failover slots before those slots can be used after promotion.
    #[serde(default)]
    #[cfg_attr(feature = "utoipa", schema(example = false))]
    pub failover: bool,
}

impl Validate for ReplicationSlotConfig {
    /// Rejects failover for temporary slots, which PostgreSQL disallows
    /// for client-created replication slots.
    fn validate(&self) -> Result<(), ValidationError> {
        if self.failover && self.persistence == ReplicationSlotPersistence::Temporary {
            return Err(ValidationError::InvalidFieldValue {
                field: "replication_slot.failover".to_owned(),
                constraint: "requires permanent replication slots".to_owned(),
            });
        }

        Ok(())
    }
}

/// Configuration for an ETL pipeline.
///
/// Contains all settings required to run a replication pipeline including
/// source database connection, optional store database connection, batching
/// parameters, and worker limits.
///
/// This intentionally does not implement [`Serialize`] to avoid accidentally
/// leaking secrets in the config into serialized forms.
#[derive(Clone, Debug, Deserialize)]
pub struct PipelineConfig {
    /// The unique string identifier for this pipeline.
    ///
    /// A pipeline id determines isolation between pipelines, in terms of
    /// replication slots and state store.
    pub id: String,
    /// Name of the Postgres publication to use for logical replication.
    pub publication_name: String,
    /// The connection configuration for the Postgres instance to which the
    /// pipeline connects for replication. TLS requires a nonblank trusted
    /// root certificate bundle.
    pub pg_connection: PgConnectionConfig,
    /// Optional Postgres connection configuration for pipeline state storage.
    ///
    /// When `None`, the pipeline state store should use
    /// [`Self::pg_connection`]. This allows logical replication and table copy
    /// to read from a standby while keeping the Postgres-backed state store on
    /// a writable endpoint.
    #[serde(default)]
    pub store_pg_connection: Option<PgConnectionConfig>,
    /// Configuration for the pipeline's logical replication slots.
    #[serde(default)]
    pub replication_slot: ReplicationSlotConfig,
    /// Batch processing configuration.
    #[serde(default)]
    pub batch: BatchConfig,
    /// Number of milliseconds between one retry and another for timed worker
    /// retries.
    ///
    /// This setting is shared by table sync and apply workers. It must be
    /// between 1,000 and 86,400,000 milliseconds (one second through 24 hours),
    /// inclusive. The default is 10,000 milliseconds.
    #[serde(default = "default_table_error_retry_delay_ms")]
    pub table_error_retry_delay_ms: u64,
    /// Maximum number of automatic timed retry attempts before failing the
    /// worker.
    ///
    /// This setting is shared by table sync and apply workers.
    #[serde(default = "default_table_error_retry_max_attempts")]
    pub table_error_retry_max_attempts: NonZeroU16,
    /// Maximum number of table sync workers that can run at a time.
    ///
    /// Must be positive. The product with
    /// [`Self::max_copy_connections_per_table`] must not exceed
    /// [`PipelineConfig::MAX_TOTAL_COPY_CONNECTIONS`].
    #[serde(default = "default_max_table_sync_workers")]
    pub max_table_sync_workers: NonZeroU16,
    /// Maximum worker connections per table during initial copy.
    ///
    /// Must be positive. The product with [`Self::max_table_sync_workers`]
    /// must not exceed [`PipelineConfig::MAX_TOTAL_COPY_CONNECTIONS`].
    ///
    /// Initial copy always uses ctid range work items, including when this is
    /// set to 1. ETL may plan more ctid ranges than worker connections so
    /// workers can pull new ranges as they finish.
    #[serde(default = "default_max_copy_connections_per_table")]
    pub max_copy_connections_per_table: NonZeroU16,
    /// Number of milliseconds between coherent memory snapshots.
    ///
    /// One shared sampler drives dynamic batch targets and emergency
    /// backpressure. Batch hot paths reuse each snapshot instead of reading
    /// operating-system or cgroup files per row. Must be positive; defaults to
    /// 100 milliseconds.
    #[serde(default = "default_memory_refresh_interval_ms")]
    pub memory_refresh_interval_ms: NonZeroU64,
    /// Milliseconds between replication-slot validity checks during table copy.
    ///
    /// Must be positive; defaults to 10,000 milliseconds. Controls how quickly
    /// an unusable copy slot is detected, independently of lag sampling.
    #[serde(default = "default_table_sync_monitor_refresh_interval_ms")]
    pub table_sync_monitor_refresh_interval_ms: NonZeroU64,
    /// Milliseconds between pipeline-wide replication lag samples.
    ///
    /// One sampler measures all apply, table-copy, and table-sync CDC workers.
    /// Must be positive; defaults to 10,000 milliseconds. Independent of copy
    /// slot validity checks and Prometheus scraping.
    #[serde(default = "default_replication_lag_refresh_interval_ms")]
    pub replication_lag_refresh_interval_ms: NonZeroU64,
    /// Optional window, in milliseconds, before an idle keepalive may force
    /// durability of an accepted streaming write.
    ///
    /// Defaults to `None`, allowing forced durability at any keepalive. `Some`
    /// guarantees at least this window before a later keepalive can force
    /// durability. This is a minimum age, not a periodic flush timer.
    /// Independently, active apply loops request cumulative durability after
    /// at most 60 seconds of deferral, even during traffic or backpressure.
    /// That maximum takes precedence over a longer idle window; destination
    /// completion can take longer, including an in-flight write's remaining
    /// time before the required-durability write can be dispatched.
    ///
    /// Terminal table-sync completion forces durability without this wait.
    /// Shutdown drains buffered and pending writes but does not start a new
    /// durability barrier for writes that already returned `Accepted`.
    /// Writes not confirmed durable remain uncheckpointed for replay after
    /// restart.
    #[serde(default)]
    pub settle_durable_interval_ms: Option<u64>,
    /// Optional memory-based backpressure configuration.
    ///
    /// `None` disables memory backpressure. When omitted, this defaults to
    /// `Some(MemoryBackpressureConfig::default())`.
    #[serde(default = "default_memory_backpressure")]
    pub memory_backpressure: Option<MemoryBackpressureConfig>,
    /// Selection rules for tables participating in replication.
    #[serde(default)]
    pub table_sync_copy: TableSyncCopyConfig,
    /// Behavior when the main replication slot is found to be invalidated.
    #[serde(default)]
    pub invalidated_slot_behavior: InvalidatedSlotBehavior,
    /// Whether `Pipeline::start` should run the source migrations that install
    /// the schema helper functions and the `ddl_command_end` event trigger.
    ///
    /// Defaults to `true`, preserving the existing behavior. Set to `false`
    /// when the replication role is intentionally de-elevated and lacks the
    /// superuser privilege required to `CREATE EVENT TRIGGER`; in that case the
    /// source objects must be installed out-of-band by an admin (see the source
    /// migrations under `crates/etl/migrations/source`). Pipelines that do not
    /// rely on DDL-change propagation can safely run with this disabled.
    #[serde(default = "default_run_source_migrations")]
    pub run_source_migrations: bool,
    /// Whether shutdown drains buffered apply work before the apply loop
    /// exits.
    ///
    /// Defaults to `true`: a shutdown request stops new intake, then the apply
    /// loop flushes its buffered batch and waits for the pending destination
    /// write result under the usual error policies, up to
    /// [`Self::shutdown_drain_timeout_ms`]. At expiry the pipeline cancels and
    /// joins workers, preserving the last durable checkpoint for replay.
    ///
    /// Set to `false` when the destination stops together with the process
    /// that embeds ETL and cannot complete writes once shutdown is requested.
    /// The apply loop then discards its buffered batch, stops waiting for the
    /// pending write result, and exits paused. Nothing that was not already
    /// durable is checkpointed, so PostgreSQL replays those events on the next
    /// start. Initial table copies are not affected, and
    /// `Destination::shutdown` still runs: the abandoned write is the
    /// destination's to complete or drop, so that hook must not wait for
    /// it, or the wait only moves there.
    #[serde(default = "default_drain_on_shutdown")]
    pub drain_on_shutdown: bool,
    /// Maximum time in milliseconds to drain workers after the first shutdown
    /// request. Defaults to 30 seconds. Zero skips the drain phase.
    ///
    /// At expiry the owner cancels and joins workers before shutting down the
    /// destination. Unacknowledged work replays from the last durable source
    /// checkpoint. Destination teardown has its own native-operation bounds;
    /// this budget does not include that cleanup time.
    #[serde(default = "default_shutdown_drain_timeout_ms")]
    pub shutdown_drain_timeout_ms: u64,
    /// Whether acknowledged source bytes are logged as egress metrics.
    ///
    /// Defaults to `true`. Set to `false` to stop logging egress metrics for
    /// this pipeline. This has no effect unless ETL is built with the `egress`
    /// feature, and Prometheus metrics are recorded either way.
    #[serde(default = "default_emit_egress_metrics")]
    pub emit_egress_metrics: bool,
}

impl PipelineConfig {
    /// Minimum retry delay in milliseconds, limiting rapid automatic retries.
    pub const MIN_TABLE_ERROR_RETRY_DELAY_MS: u64 = 1_000;

    /// Maximum retry delay in milliseconds, keeping automatic recovery within
    /// one day.
    pub const MAX_TABLE_ERROR_RETRY_DELAY_MS: u64 = 86_400_000;

    /// Default retry delay in milliseconds between table error retries.
    pub const DEFAULT_TABLE_ERROR_RETRY_DELAY_MS: u64 = 10000;

    /// Default maximum number of retry attempts for table errors.
    ///
    /// With the default delay this retries for 80 seconds, longer than
    /// PostgreSQL's default 60 second `wal_sender_timeout`, so a slot held by
    /// a dead connection is released before retries run out.
    pub const DEFAULT_TABLE_ERROR_RETRY_MAX_ATTEMPTS: NonZeroU16 = NonZeroU16::new(8).unwrap();

    /// Maximum aggregate copy worker connections configured for one pipeline.
    ///
    /// Parent replication connections and other database connections are
    /// additional to this ceiling.
    pub const MAX_TOTAL_COPY_CONNECTIONS: u16 = 256;

    /// Default maximum number of concurrent table sync workers.
    pub const DEFAULT_MAX_TABLE_SYNC_WORKERS: NonZeroU16 = NonZeroU16::new(4).unwrap();

    /// Default maximum worker connections per table during initial copy.
    pub const DEFAULT_MAX_COPY_CONNECTIONS_PER_TABLE: NonZeroU16 = NonZeroU16::new(4).unwrap();

    /// Default interval in milliseconds between coherent memory snapshots.
    ///
    /// A 100 ms interval reacts quickly to allocation bursts and cgroup limit
    /// changes without moving operating-system reads into per-row hot paths.
    pub const DEFAULT_MEMORY_REFRESH_INTERVAL_MS: NonZeroU64 = NonZeroU64::new(100).unwrap();

    /// Default interval in milliseconds between copy-slot validity checks.
    pub const DEFAULT_TABLE_SYNC_MONITOR_REFRESH_INTERVAL_MS: NonZeroU64 =
        NonZeroU64::new(10_000).unwrap();

    /// Default for whether shutdown drains buffered apply work.
    pub const DEFAULT_DRAIN_ON_SHUTDOWN: bool = true;

    /// Default maximum worker drain time after shutdown, in milliseconds.
    pub const DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS: u64 = 30_000;

    /// Default for whether acknowledged source bytes are logged as egress
    /// metrics.
    pub const DEFAULT_EMIT_EGRESS_METRICS: bool = true;

    /// Default interval in milliseconds between pipeline-wide lag samples.
    pub const DEFAULT_REPLICATION_LAG_REFRESH_INTERVAL_MS: NonZeroU64 =
        NonZeroU64::new(10_000).unwrap();

    /// Returns the Postgres connection configuration for state storage.
    pub fn store_pg_connection(&self) -> &PgConnectionConfig {
        self.store_pg_connection.as_ref().unwrap_or(&self.pg_connection)
    }
}

/// Rejects a blank trust bundle when source TLS is enabled.
///
/// Replication trusts only the certificates supplied in
/// [`crate::shared::TlsConfig::trusted_root_certs`]. This source-specific check
/// does not apply to SQLx store connections, which also load default roots.
/// Certificate parsing and the requirement for at least one trust anchor are
/// checked when the replication TLS config is built.
pub fn validate_source_tls_config(tls: &TlsConfig) -> Result<(), ValidationError> {
    if tls.enabled && tls.trusted_root_certs.trim().is_empty() {
        return Err(ValidationError::InvalidFieldValue {
            field: "pg_connection.tls.trusted_root_certs".to_owned(),
            constraint: "must not be blank when source TLS is enabled".to_owned(),
        });
    }

    Ok(())
}

impl Validate for PipelineConfig {
    /// Validates pipeline configuration settings.
    fn validate(&self) -> Result<(), ValidationError> {
        validate_pipeline_settings(
            &self.batch,
            self.max_table_sync_workers,
            self.max_copy_connections_per_table,
            self.memory_backpressure.as_ref(),
        )?;
        validate_source_tls_config(&self.pg_connection.tls)?;
        validate_table_error_retry_delay_ms(self.table_error_retry_delay_ms)?;
        self.replication_slot.validate()?;
        self.table_sync_copy.validate()
    }
}

/// Validates the aggregate initial-copy connection ceiling.
///
/// The configured worker count times the per-table copy connection count must
/// not exceed [`PipelineConfig::MAX_TOTAL_COPY_CONNECTIONS`].
pub fn validate_copy_concurrency(
    max_table_sync_workers: NonZeroU16,
    max_copy_connections_per_table: NonZeroU16,
) -> Result<(), ValidationError> {
    let total_copy_connections =
        u32::from(max_table_sync_workers.get()) * u32::from(max_copy_connections_per_table.get());
    if total_copy_connections > u32::from(PipelineConfig::MAX_TOTAL_COPY_CONNECTIONS) {
        return Err(ValidationError::InvalidFieldValue {
            field: "max_copy_connections_per_table".to_owned(),
            constraint: format!(
                "multiplied by `max_table_sync_workers` must not exceed {}",
                PipelineConfig::MAX_TOTAL_COPY_CONNECTIONS,
            ),
        });
    }

    Ok(())
}

/// Validates pipeline settings shared by secret and without-secret configs.
fn validate_pipeline_settings(
    batch: &BatchConfig,
    max_table_sync_workers: NonZeroU16,
    max_copy_connections_per_table: NonZeroU16,
    memory_backpressure: Option<&MemoryBackpressureConfig>,
) -> Result<(), ValidationError> {
    batch.validate()?;

    validate_copy_concurrency(max_table_sync_workers, max_copy_connections_per_table)?;

    if let Some(memory_backpressure) = memory_backpressure {
        memory_backpressure.validate()?;
    }

    Ok(())
}

/// Validates the delay shared by automatic table sync and apply retries.
///
/// Accepts one second through 24 hours, inclusive.
pub fn validate_table_error_retry_delay_ms(delay_ms: u64) -> Result<(), ValidationError> {
    if !(PipelineConfig::MIN_TABLE_ERROR_RETRY_DELAY_MS
        ..=PipelineConfig::MAX_TABLE_ERROR_RETRY_DELAY_MS)
        .contains(&delay_ms)
    {
        return Err(ValidationError::InvalidFieldValue {
            field: "table_error_retry_delay_ms".to_owned(),
            constraint: format!(
                "must be between {} and {} milliseconds (inclusive)",
                PipelineConfig::MIN_TABLE_ERROR_RETRY_DELAY_MS,
                PipelineConfig::MAX_TABLE_ERROR_RETRY_DELAY_MS,
            ),
        });
    }

    Ok(())
}

const fn default_table_error_retry_delay_ms() -> u64 {
    PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_DELAY_MS
}

const fn default_table_error_retry_max_attempts() -> NonZeroU16 {
    PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_MAX_ATTEMPTS
}

const fn default_max_table_sync_workers() -> NonZeroU16 {
    PipelineConfig::DEFAULT_MAX_TABLE_SYNC_WORKERS
}

const fn default_max_copy_connections_per_table() -> NonZeroU16 {
    PipelineConfig::DEFAULT_MAX_COPY_CONNECTIONS_PER_TABLE
}

const fn default_memory_refresh_interval_ms() -> NonZeroU64 {
    PipelineConfig::DEFAULT_MEMORY_REFRESH_INTERVAL_MS
}

const fn default_table_sync_monitor_refresh_interval_ms() -> NonZeroU64 {
    PipelineConfig::DEFAULT_TABLE_SYNC_MONITOR_REFRESH_INTERVAL_MS
}

/// Returns the default interval between pipeline-wide lag samples.
const fn default_replication_lag_refresh_interval_ms() -> NonZeroU64 {
    PipelineConfig::DEFAULT_REPLICATION_LAG_REFRESH_INTERVAL_MS
}

fn default_memory_backpressure() -> Option<MemoryBackpressureConfig> {
    Some(MemoryBackpressureConfig::default())
}

const fn default_run_source_migrations() -> bool {
    true
}

/// Returns the default bound on graceful worker draining.
const fn default_shutdown_drain_timeout_ms() -> u64 {
    PipelineConfig::DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS
}

const fn default_drain_on_shutdown() -> bool {
    PipelineConfig::DEFAULT_DRAIN_ON_SHUTDOWN
}

/// Returns the default for logging egress metrics.
const fn default_emit_egress_metrics() -> bool {
    PipelineConfig::DEFAULT_EMIT_EGRESS_METRICS
}

/// Same as [`PipelineConfig`] but without secrets. This type implements
/// [`Serialize`] because it does not contains secrets so is safe to serialize.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PipelineConfigWithoutSecrets {
    /// The unique string identifier for this pipeline.
    ///
    /// A pipeline id determines isolation between pipelines, in terms of
    /// replication slots and state store.
    pub id: String,
    /// Name of the Postgres publication to use for logical replication.
    pub publication_name: String,
    /// The connection configuration for the Postgres instance to which the
    /// pipeline connects for replication. TLS requires a nonblank trusted
    /// root certificate bundle.
    pub pg_connection: PgConnectionConfigWithoutSecrets,
    /// Optional Postgres connection configuration for pipeline state storage.
    ///
    /// When `None`, state storage uses [`Self::pg_connection`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub store_pg_connection: Option<PgConnectionConfigWithoutSecrets>,
    /// Configuration for the pipeline's logical replication slots.
    #[serde(default)]
    pub replication_slot: ReplicationSlotConfig,
    /// Batch processing configuration.
    #[serde(default)]
    pub batch: BatchConfig,
    /// Number of milliseconds between one retry and another for timed worker
    /// retries.
    ///
    /// This setting is shared by table sync and apply workers. It must be
    /// between 1,000 and 86,400,000 milliseconds (one second through 24 hours),
    /// inclusive. The default is 10,000 milliseconds.
    #[serde(default = "default_table_error_retry_delay_ms")]
    pub table_error_retry_delay_ms: u64,
    /// Maximum number of automatic timed retry attempts before failing the
    /// worker.
    ///
    /// This setting is shared by table sync and apply workers.
    #[serde(default = "default_table_error_retry_max_attempts")]
    pub table_error_retry_max_attempts: NonZeroU16,
    /// Maximum number of table sync workers that can run at a time.
    ///
    /// Must be positive. The product with
    /// [`Self::max_copy_connections_per_table`] must not exceed
    /// [`PipelineConfig::MAX_TOTAL_COPY_CONNECTIONS`].
    #[serde(default = "default_max_table_sync_workers")]
    pub max_table_sync_workers: NonZeroU16,
    /// Maximum worker connections per table during initial copy.
    ///
    /// Must be positive. The product with [`Self::max_table_sync_workers`]
    /// must not exceed [`PipelineConfig::MAX_TOTAL_COPY_CONNECTIONS`].
    ///
    /// Initial copy always uses ctid range work items, including when this is
    /// set to 1. ETL may plan more ctid ranges than worker connections so
    /// workers can pull new ranges as they finish.
    #[serde(default = "default_max_copy_connections_per_table")]
    pub max_copy_connections_per_table: NonZeroU16,
    /// Number of milliseconds between coherent memory snapshots.
    ///
    /// One shared sampler drives dynamic batch targets and emergency
    /// backpressure. Batch hot paths reuse each snapshot instead of reading
    /// operating-system or cgroup files per row. Must be positive; defaults to
    /// 100 milliseconds.
    #[serde(default = "default_memory_refresh_interval_ms")]
    pub memory_refresh_interval_ms: NonZeroU64,
    /// Milliseconds between replication-slot validity checks during table copy.
    ///
    /// Must be positive; defaults to 10,000 milliseconds. Controls how quickly
    /// an unusable copy slot is detected, independently of lag sampling.
    #[serde(default = "default_table_sync_monitor_refresh_interval_ms")]
    pub table_sync_monitor_refresh_interval_ms: NonZeroU64,
    /// Milliseconds between pipeline-wide replication lag samples.
    ///
    /// One sampler measures all apply, table-copy, and table-sync CDC workers.
    /// Must be positive; defaults to 10,000 milliseconds. Independent of copy
    /// slot validity checks and Prometheus scraping.
    #[serde(default = "default_replication_lag_refresh_interval_ms")]
    pub replication_lag_refresh_interval_ms: NonZeroU64,
    /// Optional window, in milliseconds, before an idle keepalive may force
    /// durability of an accepted streaming write.
    ///
    /// Defaults to `None`, allowing forced durability at any keepalive. `Some`
    /// guarantees at least this window before a later keepalive can force
    /// durability. This is a minimum age, not a periodic flush timer.
    /// See the field of the same name on [`PipelineConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settle_durable_interval_ms: Option<u64>,
    /// Optional memory-based backpressure configuration.
    ///
    /// `None` disables memory backpressure. When omitted, this defaults to
    /// `Some(MemoryBackpressureConfig::default())`.
    #[serde(default = "default_memory_backpressure")]
    pub memory_backpressure: Option<MemoryBackpressureConfig>,
    /// Selection rules for tables participating in replication.
    #[serde(default)]
    pub table_sync_copy: TableSyncCopyConfig,
    /// Behavior when the main replication slot is found to be invalidated.
    #[serde(default)]
    pub invalidated_slot_behavior: InvalidatedSlotBehavior,
    /// Whether `Pipeline::start` should run the source migrations. See the
    /// field of the same name on [`PipelineConfig`].
    #[serde(default = "default_run_source_migrations")]
    pub run_source_migrations: bool,
    /// Whether shutdown drains buffered apply work. See the field of the same
    /// name on [`PipelineConfig`].
    #[serde(default = "default_drain_on_shutdown")]
    pub drain_on_shutdown: bool,
    /// Maximum time in milliseconds to drain workers after the first shutdown
    /// request. Defaults to 30 seconds. Zero skips the drain phase.
    ///
    /// At expiry the owner cancels and joins workers before shutting down the
    /// destination. Unacknowledged work replays from the last durable source
    /// checkpoint. Destination teardown has its own native-operation bounds;
    /// this budget does not include that cleanup time.
    #[serde(default = "default_shutdown_drain_timeout_ms")]
    pub shutdown_drain_timeout_ms: u64,
    /// Whether acknowledged source bytes are logged as egress metrics. See the
    /// field of the same name on [`PipelineConfig`].
    #[serde(default = "default_emit_egress_metrics")]
    pub emit_egress_metrics: bool,
}

impl Validate for PipelineConfigWithoutSecrets {
    /// Validates pipeline configuration settings.
    fn validate(&self) -> Result<(), ValidationError> {
        validate_pipeline_settings(
            &self.batch,
            self.max_table_sync_workers,
            self.max_copy_connections_per_table,
            self.memory_backpressure.as_ref(),
        )?;
        validate_source_tls_config(&self.pg_connection.tls)?;
        validate_table_error_retry_delay_ms(self.table_error_retry_delay_ms)?;
        self.replication_slot.validate()?;
        self.table_sync_copy.validate()
    }
}

impl From<PipelineConfig> for PipelineConfigWithoutSecrets {
    fn from(value: PipelineConfig) -> Self {
        PipelineConfigWithoutSecrets {
            id: value.id,
            publication_name: value.publication_name,
            pg_connection: value.pg_connection.into(),
            store_pg_connection: value.store_pg_connection.map(Into::into),
            replication_slot: value.replication_slot,
            batch: value.batch,
            table_error_retry_delay_ms: value.table_error_retry_delay_ms,
            table_error_retry_max_attempts: value.table_error_retry_max_attempts,
            max_table_sync_workers: value.max_table_sync_workers,
            max_copy_connections_per_table: value.max_copy_connections_per_table,
            memory_refresh_interval_ms: value.memory_refresh_interval_ms,
            table_sync_monitor_refresh_interval_ms: value.table_sync_monitor_refresh_interval_ms,
            replication_lag_refresh_interval_ms: value.replication_lag_refresh_interval_ms,
            settle_durable_interval_ms: value.settle_durable_interval_ms,
            memory_backpressure: value.memory_backpressure,
            table_sync_copy: value.table_sync_copy,
            invalidated_slot_behavior: value.invalidated_slot_behavior,
            run_source_migrations: value.run_source_migrations,
            drain_on_shutdown: value.drain_on_shutdown,
            shutdown_drain_timeout_ms: value.shutdown_drain_timeout_ms,
            emit_egress_metrics: value.emit_egress_metrics,
        }
    }
}

#[cfg(test)]
#[path = "pipeline_test.rs"]
mod tests;
