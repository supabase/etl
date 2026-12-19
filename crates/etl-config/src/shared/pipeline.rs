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

/// Behavior when a streamed row holds a value that Postgres accepts but ETL
/// can't decode.
///
/// Retrying can't fix such a row, so with the default the pipeline keeps
/// stopping on it until the row is no longer streamed.
#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq, Default)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum UnsupportedSourceValueBehavior {
    /// Stops the pipeline with an error.
    ///
    /// No change is skipped, so the destination keeps the full history of
    /// every table.
    #[default]
    StopPipeline,
    /// Marks only the affected table as errored and keeps replicating the
    /// other tables.
    ///
    /// The errored table stops receiving changes, and its changes from the
    /// failing row on are lost, including earlier changes of the same batch
    /// that were not yet written to the destination. Since the destination
    /// misses part of the table's history, the table can only recover with a
    /// new initial copy: reset it to `Init` with the initial copy enabled in
    /// [`TableSyncCopyConfig`]. That copy restores the table's current rows,
    /// not the changes made while it was errored.
    StopTable,
}

/// Selects which published tables get an initial copy of existing rows.
/// All published tables still stream subsequent changes.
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
    /// Performs the initial copy for the specified tables.
    IncludeTables {
        /// PostgreSQL relation OIDs to copy.
        table_ids: Vec<u32>,
    },
    /// Skips the initial copy for the specified tables.
    SkipTables {
        /// PostgreSQL relation OIDs to skip.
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
    /// Stable identifier used in slot names and stored replication state.
    ///
    /// Choose a unique ID per pipeline on the source cluster, even across
    /// databases. Use lowercase ASCII letters, digits, and underscores.
    pub id: String,
    /// Name of the source publication. Select application tables explicitly
    /// to exclude the `etl` schema and avoid replicating ETL's own writes.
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
    /// Rules for copying existing rows during table sync.
    #[serde(default)]
    pub table_sync_copy: TableSyncCopyConfig,
    /// Behavior when the main replication slot is found to be invalidated.
    #[serde(default)]
    pub invalidated_slot_behavior: InvalidatedSlotBehavior,
    /// Behavior when a streamed row holds a value that ETL can't decode.
    #[serde(default)]
    pub unsupported_source_value_behavior: UnsupportedSourceValueBehavior,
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

    /// Configures a publication with the same defaults as a configuration file.
    ///
    /// Keep `id` stable across restarts. By default ETL runs source migrations
    /// and uses permanent replication slots, which can retain WAL while the
    /// pipeline is stopped. For disposable runs, set the slot persistence to
    /// [`ReplicationSlotPersistence::Temporary`].
    pub fn new(
        id: impl Into<String>,
        publication_name: impl Into<String>,
        pg_connection: PgConnectionConfig,
    ) -> Self {
        Self {
            id: id.into(),
            publication_name: publication_name.into(),
            pg_connection,
            store_pg_connection: None,
            replication_slot: ReplicationSlotConfig::default(),
            batch: BatchConfig::default(),
            table_error_retry_delay_ms: Self::DEFAULT_TABLE_ERROR_RETRY_DELAY_MS,
            table_error_retry_max_attempts: Self::DEFAULT_TABLE_ERROR_RETRY_MAX_ATTEMPTS,
            max_table_sync_workers: Self::DEFAULT_MAX_TABLE_SYNC_WORKERS,
            max_copy_connections_per_table: Self::DEFAULT_MAX_COPY_CONNECTIONS_PER_TABLE,
            memory_refresh_interval_ms: Self::DEFAULT_MEMORY_REFRESH_INTERVAL_MS,
            table_sync_monitor_refresh_interval_ms:
                Self::DEFAULT_TABLE_SYNC_MONITOR_REFRESH_INTERVAL_MS,
            replication_lag_refresh_interval_ms: Self::DEFAULT_REPLICATION_LAG_REFRESH_INTERVAL_MS,
            settle_durable_interval_ms: None,
            memory_backpressure: default_memory_backpressure(),
            table_sync_copy: TableSyncCopyConfig::default(),
            invalidated_slot_behavior: InvalidatedSlotBehavior::default(),
            unsupported_source_value_behavior: UnsupportedSourceValueBehavior::default(),
            run_source_migrations: default_run_source_migrations(),
            drain_on_shutdown: Self::DEFAULT_DRAIN_ON_SHUTDOWN,
            shutdown_drain_timeout_ms: Self::DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS,
            emit_egress_metrics: Self::DEFAULT_EMIT_EGRESS_METRICS,
        }
    }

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
    /// Rules for copying existing rows during table sync.
    #[serde(default)]
    pub table_sync_copy: TableSyncCopyConfig,
    /// Behavior when the main replication slot is found to be invalidated.
    #[serde(default)]
    pub invalidated_slot_behavior: InvalidatedSlotBehavior,
    /// Behavior when a streamed row holds a value that ETL can't decode.
    #[serde(default)]
    pub unsupported_source_value_behavior: UnsupportedSourceValueBehavior,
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
            unsupported_source_value_behavior: value.unsupported_source_value_behavior,
            run_source_migrations: value.run_source_migrations,
            drain_on_shutdown: value.drain_on_shutdown,
            shutdown_drain_timeout_ms: value.shutdown_drain_timeout_ms,
            emit_egress_metrics: value.emit_egress_metrics,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shared::TcpKeepaliveConfig;

    fn pg_connection(host: &str, port: u16) -> PgConnectionConfig {
        PgConnectionConfig {
            host: host.to_owned(),
            hostaddr: None,
            port,
            name: "postgres".to_owned(),
            username: "postgres".to_owned(),
            password: None,
            tls: TlsConfig::disabled(),
            keepalive: TcpKeepaliveConfig::default(),
        }
    }

    /// Builds a pipeline configuration through its external JSON
    /// representation.
    fn pipeline_config_json() -> serde_json::Value {
        serde_json::json!({
            "id": "1",
            "publication_name": "publication",
            "pg_connection": {
                "host": "127.0.0.1",
                "port": 5432,
                "name": "postgres",
                "username": "postgres",
                "tls": { "enabled": false, "trusted_root_certs": "" }
            }
        })
    }

    #[test]
    fn constructor_matches_minimal_configuration_file() {
        let config = PipelineConfig::new("1", "publication", pg_connection("127.0.0.1", 5432));
        let parsed: PipelineConfig = serde_json::from_value(pipeline_config_json()).unwrap();

        assert_eq!(
            serde_json::to_value(PipelineConfigWithoutSecrets::from(config)).unwrap(),
            serde_json::to_value(PipelineConfigWithoutSecrets::from(parsed)).unwrap()
        );
    }

    /// Pipeline identities retain their exact string contents in both forms.
    #[test]
    fn pipeline_id_requires_a_string() {
        for id in ["150", "00150", "03dg2o5teb2eucxr9ggh3uie6"] {
            let mut json = pipeline_config_json();
            json["id"] = serde_json::json!(id);
            let config: PipelineConfig = serde_json::from_value(json.clone()).unwrap();
            assert_eq!(config.id, id);
            let public: PipelineConfigWithoutSecrets = serde_json::from_value(json).unwrap();
            assert_eq!(serde_json::to_value(public).unwrap()["id"], id);
        }
        let mut json = pipeline_config_json();
        json["id"] = serde_json::json!(150);
        assert!(serde_json::from_value::<PipelineConfig>(json.clone()).is_err());
        assert!(serde_json::from_value::<PipelineConfigWithoutSecrets>(json).is_err());
    }

    /// Both config representations reject blank source trust bundles when
    /// TLS is enabled.
    #[test]
    fn pipeline_source_tls_rejects_blank_trust_bundle() {
        for trusted_root_certs in ["", " \t\r\n"] {
            let mut json = pipeline_config_json();
            json["pg_connection"]["tls"] = serde_json::json!({
                "enabled": true,
                "trusted_root_certs": trusted_root_certs,
            });
            let config: PipelineConfig = serde_json::from_value(json).unwrap();
            let without_secrets = PipelineConfigWithoutSecrets::from(config.clone());

            for result in [config.validate(), without_secrets.validate()] {
                let ValidationError::InvalidFieldValue { field, constraint } = result.unwrap_err();
                assert_eq!(field, "pg_connection.tls.trusted_root_certs");
                assert_eq!(constraint, "must not be blank when source TLS is enabled");
            }
        }
    }

    /// Disabled TLS permits blank roots, and validation leaves certificate
    /// parsing to connection setup.
    #[test]
    fn pipeline_source_tls_accepts_disabled_or_nonblank_trust_bundle() {
        for (enabled, trusted_root_certs) in
            [(false, ""), (false, " \t\r\n"), (true, "placeholder-certificate")]
        {
            let mut json = pipeline_config_json();
            json["pg_connection"]["tls"] = serde_json::json!({
                "enabled": enabled,
                "trusted_root_certs": trusted_root_certs,
            });
            let config: PipelineConfig = serde_json::from_value(json).unwrap();

            config.validate().unwrap();
            PipelineConfigWithoutSecrets::from(config).validate().unwrap();
        }
    }

    /// SQLx store connections may use default trust roots independently of
    /// the source's explicit bundle.
    #[test]
    fn pipeline_store_tls_accepts_empty_custom_trust_bundle() {
        let mut config: PipelineConfig = serde_json::from_value(pipeline_config_json()).unwrap();
        config.pg_connection.tls =
            TlsConfig { enabled: true, trusted_root_certs: "placeholder-certificate".to_owned() };
        let mut store_pg_connection = pg_connection("127.0.0.1", 6432);
        store_pg_connection.tls.enabled = true;
        config.store_pg_connection = Some(store_pg_connection);

        config.validate().unwrap();
        PipelineConfigWithoutSecrets::from(config).validate().unwrap();
    }

    /// Both config representations enforce the aggregate copy connection
    /// ceiling.
    #[test]
    fn pipeline_copy_concurrency_validation() {
        for (workers, connections, expected_field) in [
            (1, 1, None),
            (4, 4, None),
            (1, 256, None),
            (256, 1, None),
            (8, 32, None),
            (3, 85, None),
            (1, 257, Some("max_copy_connections_per_table")),
            (257, 1, Some("max_copy_connections_per_table")),
            (3, 86, Some("max_copy_connections_per_table")),
            (256, 256, Some("max_copy_connections_per_table")),
            (u16::MAX, u16::MAX, Some("max_copy_connections_per_table")),
        ] {
            let mut json = pipeline_config_json();
            json["max_table_sync_workers"] = workers.into();
            json["max_copy_connections_per_table"] = connections.into();
            let config: PipelineConfig = serde_json::from_value(json).unwrap();
            let without_secrets = PipelineConfigWithoutSecrets::from(config.clone());

            for result in [config.validate(), without_secrets.validate()] {
                let field =
                    result.err().map(|ValidationError::InvalidFieldValue { field, .. }| field);
                assert_eq!(field.as_deref(), expected_field, "{workers} x {connections}");
            }
        }
    }

    /// Zero counts and intervals cannot be represented, so both config
    /// representations reject them while deserializing.
    #[test]
    fn pipeline_rejects_zero_counts_and_intervals() {
        for field in [
            "max_table_sync_workers",
            "max_copy_connections_per_table",
            "table_error_retry_max_attempts",
            "memory_refresh_interval_ms",
            "table_sync_monitor_refresh_interval_ms",
            "replication_lag_refresh_interval_ms",
        ] {
            for value in [0, 1] {
                let mut json = pipeline_config_json();
                json[field] = value.into();

                let config = serde_json::from_value::<PipelineConfig>(json.clone());
                let without_secrets = serde_json::from_value::<PipelineConfigWithoutSecrets>(json);

                assert_eq!(config.is_err(), value == 0, "{field} = {value}");
                assert_eq!(without_secrets.is_err(), value == 0, "{field} = {value}");
            }
        }
    }

    /// Both runtime config representations enforce the same inclusive retry
    /// bounds.
    #[test]
    fn pipeline_retry_delay_validation() {
        for (delay_ms, valid) in [
            (0, false),
            (999, false),
            (1_000, true),
            (10_000, true),
            (86_400_000, true),
            (86_400_001, false),
            (u64::try_from(i64::MAX).unwrap(), false),
            (u64::try_from(i64::MAX).unwrap() + 1, false),
            (u64::MAX, false),
        ] {
            let mut json = pipeline_config_json();
            json["table_error_retry_delay_ms"] = delay_ms.into();
            // Deserialization remains available so invalid stored values can be
            // repaired.
            let config: PipelineConfig = serde_json::from_value(json).unwrap();
            let without_secrets = PipelineConfigWithoutSecrets::from(config.clone());
            for result in [config.validate(), without_secrets.validate()] {
                assert_eq!(result.is_ok(), valid, "delay_ms={delay_ms}");
                if let Err(ValidationError::InvalidFieldValue { field, .. }) = result {
                    assert_eq!(field, "table_error_retry_delay_ms");
                }
            }
        }
    }

    /// Missing lag intervals use their own default even with custom copy
    /// checks.
    #[test]
    fn pipeline_refresh_interval_defaults_and_overrides() {
        for (copy_ms, lag_ms) in [(None, None), (Some(1_000), None), (Some(1_000), Some(30_000))] {
            let mut json = pipeline_config_json();
            if let Some(copy_ms) = copy_ms {
                json["table_sync_monitor_refresh_interval_ms"] = copy_ms.into();
            }
            if let Some(lag_ms) = lag_ms {
                json["replication_lag_refresh_interval_ms"] = lag_ms.into();
            }
            let config: PipelineConfig = serde_json::from_value(json.clone()).unwrap();
            let without_secrets: PipelineConfigWithoutSecrets =
                serde_json::from_value(json).unwrap();
            let converted = PipelineConfigWithoutSecrets::from(config.clone());

            assert_eq!(config.memory_refresh_interval_ms.get(), 100);
            assert_eq!(
                config.table_sync_monitor_refresh_interval_ms.get(),
                copy_ms.unwrap_or(10_000)
            );
            assert_eq!(config.replication_lag_refresh_interval_ms.get(), lag_ms.unwrap_or(10_000));
            for without_secrets in [without_secrets, converted] {
                assert_eq!(
                    without_secrets.memory_refresh_interval_ms,
                    config.memory_refresh_interval_ms
                );
                assert_eq!(
                    without_secrets.table_sync_monitor_refresh_interval_ms,
                    config.table_sync_monitor_refresh_interval_ms
                );
                assert_eq!(
                    without_secrets.replication_lag_refresh_interval_ms,
                    config.replication_lag_refresh_interval_ms
                );
                without_secrets.validate().unwrap();
            }
            config.validate().unwrap();
        }
    }

    /// Omitting the durability interval leaves idle settlement immediate.
    #[test]
    fn pipeline_settle_durable_interval_defaults_to_none() {
        let config: PipelineConfig = serde_json::from_value(pipeline_config_json()).unwrap();
        assert_eq!(config.settle_durable_interval_ms, None);
        let without_secrets = PipelineConfigWithoutSecrets::from(config);
        assert_eq!(without_secrets.settle_durable_interval_ms, None);
        assert!(
            serde_json::to_value(without_secrets)
                .unwrap()
                .get("settle_durable_interval_ms")
                .is_none()
        );
    }

    /// An explicit interval is preserved, including zero.
    #[test]
    fn pipeline_settle_durable_interval_accepts_explicit_value() {
        for interval_ms in [0, 1_000] {
            let mut json = pipeline_config_json();
            json["settle_durable_interval_ms"] = interval_ms.into();
            let config: PipelineConfig = serde_json::from_value(json).unwrap();
            assert_eq!(config.settle_durable_interval_ms, Some(interval_ms));
            config.validate().unwrap();
            let without_secrets = PipelineConfigWithoutSecrets::from(config);
            assert_eq!(without_secrets.settle_durable_interval_ms, Some(interval_ms));
            without_secrets.validate().unwrap();
        }
    }

    /// Omitting the retry delay retains the valid ten-second default.
    #[test]
    fn pipeline_retry_delay_default() {
        let config: PipelineConfig = serde_json::from_value(pipeline_config_json()).unwrap();
        assert_eq!(config.table_error_retry_delay_ms, 10_000);
        config.validate().unwrap();
        PipelineConfigWithoutSecrets::from(config).validate().unwrap();
    }

    #[test]
    fn batch_config_deserializes_defaults_overrides_and_unknown_fields() {
        for (json, expected_max_bytes) in [
            (r#"{"max_fill_ms":5000,"memory_budget_ratio":0.2}"#, BatchConfig::DEFAULT_MAX_BYTES),
            (
                r#"{"max_fill_ms":5000,"memory_budget_ratio":0.2,"max_bytes":4194304}"#,
                NonZeroU64::new(4 * 1024 * 1024).unwrap(),
            ),
            (
                r#"{"max_fill_ms":5000,"memory_budget_ratio":0.2,"max_bytes":4194304,"future_field":true}"#,
                NonZeroU64::new(4 * 1024 * 1024).unwrap(),
            ),
        ] {
            let config: BatchConfig = serde_json::from_str(json).unwrap();

            assert_eq!(config.max_fill_ms, 5000);
            assert_eq!(config.memory_budget_ratio, 0.2);
            assert_eq!(config.max_bytes, expected_max_bytes);
            config.validate().unwrap();
        }
    }

    /// Existing slot configurations keep permanent persistence.
    #[test]
    fn replication_slot_config_defaults_to_permanent() {
        for json in [r#"{}"#, r#"{"failover":false}"#, r#"{"failover":true}"#] {
            let config: ReplicationSlotConfig = serde_json::from_str(json).unwrap();

            assert_eq!(config.persistence, ReplicationSlotPersistence::Permanent);
            config.validate().unwrap();
        }
    }

    /// Both persistence modes round-trip through the public configuration.
    #[test]
    fn replication_slot_config_roundtrips_persistence() {
        for (persistence, name) in [
            (ReplicationSlotPersistence::Permanent, "permanent"),
            (ReplicationSlotPersistence::Temporary, "temporary"),
        ] {
            let config = ReplicationSlotConfig { persistence, ..Default::default() };
            let json = serde_json::to_value(&config).unwrap();

            assert_eq!(json["persistence"], serde_json::json!({ "type": name }));
            assert_eq!(serde_json::from_value::<ReplicationSlotConfig>(json).unwrap(), config);
            config.validate().unwrap();
        }

        let config: ReplicationSlotConfig =
            serde_json::from_str(r#"{"persistence":{"type":"temporary"}}"#).unwrap();
        assert!(!config.failover);
    }

    /// YAML uses the same tagged persistence shape as JSON.
    #[test]
    fn replication_slot_config_deserializes_tagged_yaml() {
        let config = config::Config::builder()
            .add_source(config::File::from_str(
                "persistence:\n  type: temporary\n",
                config::FileFormat::Yaml,
            ))
            .build()
            .unwrap()
            .try_deserialize::<ReplicationSlotConfig>()
            .unwrap();

        assert_eq!(config.persistence, ReplicationSlotPersistence::Temporary);
        assert!(!config.failover);
    }

    /// Validation rejects temporary failover slots with or without secrets.
    #[test]
    fn pipeline_configs_reject_temporary_slot_failover() {
        let mut json = pipeline_config_json();
        json["replication_slot"] = serde_json::json!({
            "persistence": { "type": "temporary" },
            "failover": true,
        });
        let config: PipelineConfig = serde_json::from_value(json).unwrap();
        let expected = ValidationError::InvalidFieldValue {
            field: "replication_slot.failover".to_owned(),
            constraint: "requires permanent replication slots".to_owned(),
        };

        assert_eq!(config.validate().unwrap_err().to_string(), expected.to_string());
        let without_secrets = PipelineConfigWithoutSecrets::from(config);
        assert_eq!(
            without_secrets.replication_slot.persistence,
            ReplicationSlotPersistence::Temporary
        );
        assert_eq!(without_secrets.validate().unwrap_err().to_string(), expected.to_string());
    }

    #[test]
    fn pipeline_config_deserializes_missing_run_source_migrations_as_true() {
        let json = pipeline_config_json();
        let config: PipelineConfig = serde_json::from_value(json).unwrap();

        assert!(config.run_source_migrations);
        assert_eq!(config.replication_slot, ReplicationSlotConfig::default());
    }

    #[test]
    fn pipeline_config_deserializes_run_source_migrations_false() {
        let mut json = pipeline_config_json();
        json["replication_slot"] = serde_json::json!({ "failover": true });
        json["run_source_migrations"] = false.into();
        let config: PipelineConfig = serde_json::from_value(json).unwrap();

        assert!(!config.run_source_migrations);
        assert!(config.replication_slot.failover);

        let without_secrets = PipelineConfigWithoutSecrets::from(config);
        assert!(!without_secrets.run_source_migrations);
        assert!(without_secrets.replication_slot.failover);
    }

    #[test]
    fn pipeline_config_deserializes_drain_on_shutdown() {
        // A configuration written before the field existed keeps draining.
        let json = pipeline_config_json();
        let config: PipelineConfig = serde_json::from_value(json).unwrap();
        assert!(config.drain_on_shutdown);
        assert_eq!(config.shutdown_drain_timeout_ms, 30_000);
        let public = PipelineConfigWithoutSecrets::from(config);
        assert!(public.drain_on_shutdown);
        assert_eq!(public.shutdown_drain_timeout_ms, 30_000);

        for timeout in [0, 250, 60_000] {
            let mut json = pipeline_config_json();
            json["shutdown_drain_timeout_ms"] = timeout.into();
            let config: PipelineConfig = serde_json::from_value(json).unwrap();
            assert_eq!(config.shutdown_drain_timeout_ms, timeout);
            let public = PipelineConfigWithoutSecrets::from(config);
            assert_eq!(public.shutdown_drain_timeout_ms, timeout);
            let roundtrip: PipelineConfigWithoutSecrets =
                serde_json::from_str(&serde_json::to_string(&public).unwrap()).unwrap();
            assert_eq!(roundtrip.shutdown_drain_timeout_ms, timeout);
        }

        let mut json = pipeline_config_json();
        json["drain_on_shutdown"] = false.into();
        let config: PipelineConfig = serde_json::from_value(json).unwrap();
        assert!(!config.drain_on_shutdown);
        assert!(!PipelineConfigWithoutSecrets::from(config).drain_on_shutdown);
    }

    #[test]
    fn pipeline_config_deserializes_emit_egress_metrics() {
        // A configuration written before the field existed keeps emitting.
        let json = pipeline_config_json();
        let config: PipelineConfig = serde_json::from_value(json).unwrap();
        assert!(config.emit_egress_metrics);
        assert!(PipelineConfigWithoutSecrets::from(config).emit_egress_metrics);

        let mut json = pipeline_config_json();
        json["emit_egress_metrics"] = false.into();
        let config: PipelineConfig = serde_json::from_value(json).unwrap();
        assert!(!config.emit_egress_metrics);

        let public = PipelineConfigWithoutSecrets::from(config);
        assert!(!public.emit_egress_metrics);
        let roundtrip: PipelineConfigWithoutSecrets =
            serde_json::from_str(&serde_json::to_string(&public).unwrap()).unwrap();
        assert!(!roundtrip.emit_egress_metrics);
    }

    #[test]
    fn table_sync_copy_serialization_roundtrips_variants() {
        for selection in [
            TableSyncCopyConfig::SkipAllTables,
            TableSyncCopyConfig::IncludeTables { table_ids: vec![1, 2, 3] },
            TableSyncCopyConfig::SkipTables { table_ids: vec![4, 5] },
        ] {
            let json = serde_json::to_string(&selection).unwrap();
            let decoded: TableSyncCopyConfig = serde_json::from_str(&json).unwrap();

            assert_eq!(selection, decoded);
        }
    }

    #[test]
    fn table_sync_copy_validate_accepts_unique_table_ids() {
        TableSyncCopyConfig::IncludeAllTables.validate().unwrap();
        TableSyncCopyConfig::SkipAllTables.validate().unwrap();
        TableSyncCopyConfig::IncludeTables { table_ids: vec![1, 2, 3] }.validate().unwrap();
        TableSyncCopyConfig::SkipTables { table_ids: vec![4, 5] }.validate().unwrap();
    }

    #[test]
    fn table_sync_copy_validate_rejects_duplicate_table_ids() {
        TableSyncCopyConfig::IncludeTables { table_ids: vec![1, 2, 1] }.validate().unwrap_err();
        TableSyncCopyConfig::SkipTables { table_ids: vec![4, 4] }.validate().unwrap_err();
    }

    #[test]
    fn pipeline_config_store_pg_connection_defaults_to_pg_connection() {
        let mut config: PipelineConfig = serde_json::from_value(pipeline_config_json()).unwrap();
        config.pg_connection = pg_connection("replica.local", 5432);
        config.store_pg_connection = None;

        assert_eq!(config.store_pg_connection().host, "replica.local");
        assert_eq!(config.store_pg_connection().port, 5432);
    }

    #[test]
    fn pipeline_config_store_pg_connection_uses_override() {
        let mut config: PipelineConfig = serde_json::from_value(pipeline_config_json()).unwrap();
        config.pg_connection = pg_connection("replica.local", 5432);
        config.store_pg_connection = Some(pg_connection("primary.local", 6432));

        assert_eq!(config.store_pg_connection().host, "primary.local");
        assert_eq!(config.store_pg_connection().port, 6432);
    }
}
