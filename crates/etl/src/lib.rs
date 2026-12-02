//! <p align="center">
//!   <img src="https://raw.githubusercontent.com/supabase/supabase/master/packages/common/assets/images/supabase-logo-wordmark--light.svg" alt="Supabase" width="480">
//! </p>
//!
//! Supabase ETL is a high-performance Postgres replication engine written in
//! Rust. This crate provides the embeddable runtime for performing an initial
//! sync of published tables, then replicating changes to destination systems
//! through a typed Rust API.
//!
//! # Key Features
//!
//! - **Initial sync and ongoing replication**: Copies existing rows, then
//!   replicates changes with low latency.
//! - **Destination agnostic**: Implement your own custom destinations to which
//!   data will be sent.
//! - **Robust error handling**: Comprehensive error classification with retry
//!   strategies.
//! - **Concurrent processing**: Parallel table synchronization and event
//!   application for increased throughput.
//! - **Suspendable**: Persistent replication checkpoints allow the pipeline to
//!   be safely paused and restarted.
//!
//! # Core Concepts
//!
//! ## Pipeline
//! A [`pipeline::Pipeline`] represents a complete ETL workflow that connects a
//! Postgres publication to a destination. It manages the replication stream,
//! coordinates initial sync and ongoing replication, and handles failures
//! gracefully.
//!
//! [`pipeline::Pipeline::shutdown`] requests shutdown; keep the original
//! [`pipeline::Pipeline::wait`] future alive to finish cleanup. Failures return
//! immediately and drop remaining owned tasks to request cancellation.
//! [`pipeline::Pipeline::shutdown_and_wait`] combines both steps when no wait
//! is in progress. See [`pipeline::Pipeline::wait`] for teardown guarantees.
//!
//! ## Initial sync and source impact
//!
//! Each initial copy holds `ACCESS SHARE` locks and an MVCC snapshot until its
//! source workers finish. On a primary, ordinary reads and writes remain
//! compatible, but queued exclusive DDL can block later application queries.
//! Long copies retain old row versions and WAL; slow destination writes can
//! extend that retention. Copy lock timeouts bound lock acquisition, not the
//! lifetime of already-held locks. An interrupted copy can restart from
//! scratch. `max_slot_wal_keep_size` bounds slot retention at checkpoints; it
//! does not cap total disk usage or snapshot-related bloat. Slot invalidation
//! during copy requires a table reset and a fresh initial sync. Stopping the
//! pipeline releases copy locks after teardown but leaves slots retaining WAL.
//!
//! Schedule migrations outside initial copies and monitor source storage and
//! blocking. See [source operating guidance](https://supabase.github.io/etl/guides/configure-postgres/#planning-long-initial-copies)
//! and [schema-capture cautions](https://supabase.github.io/etl/explanation/schema-changes/#current-limitations).
//!
//! ## Destinations
//! [`destination::Destination`] trait implementations define where replicated
//! data should be sent. Destinations are pluggable and can integrate with
//! external systems.
//!
//! ## Store
//! The [`store::PipelineStore`] trait defines the complete store surface needed
//! by the pipeline runtime. It combines narrower capabilities for table
//! schemas, table state, destination table metadata, and table lifecycle
//! operations. These stores are critical to a pipeline's operation, as they
//! allow it to be safely paused and resumed.
//!
//! The [`store::StateStore`] trait handles table states, persisted replication
//! checkpoints, and destination table metadata, providing a single interface
//! for all state-related storage operations.
//!
//! The [`store::SchemaStore`] trait handles versioned table schemas, and
//! [`store::TableStateLifecycleStore`] handles table-scoped preparation, reset,
//! and deletion operations that must update state, schema, and metadata
//! consistently. [`store::SharedStateStore`], [`store::DestinationStore`], and
//! [`store::PipelineStore`] are facade traits for code that needs common
//! combinations of these capabilities.
//!
//! **Note:** To pause and resume a pipeline after the process is stopped, it
//! must be able to persist data durably. The crate itself provides no
//! durability guarantees as it only transfers data between Postgres and the
//! destination relying on the store traits to provide the required data when
//! needed.
//!
//! ## Error Handling
//! All operations return [`error::EtlResult<T>`] which provides detailed error
//! classification for implementing appropriate retry and recovery strategies.
//!
//! # Basic Usage Example
//!
//! ```rust,no_run
//! use etl::{
//!     config::{
//!         BatchConfig, InvalidatedSlotBehavior, MemoryBackpressureConfig, PgConnectionConfig,
//!         PipelineConfig, TableSyncCopyConfig, TcpKeepaliveConfig, TlsConfig,
//!     },
//!     data::TableRow,
//!     destination::{
//!         Destination, DestinationWriteStatus, DropTableForCopyResult, TableCopyBatchId,
//!         WriteEventsDurability, WriteEventsResult, WriteTableRowsResult,
//!     },
//!     error::EtlResult,
//!     event::Event,
//!     pipeline::Pipeline,
//!     schema::ReplicatedTableSchema,
//!     store::MemoryStore,
//! };
//!
//! #[derive(Clone)]
//! struct NoopDestination;
//!
//! impl Destination for NoopDestination {
//!     fn name() -> &'static str {
//!         "noop"
//!     }
//!     async fn drop_table_for_copy(
//!         &self,
//!         _replicated_table_schema: &ReplicatedTableSchema,
//!         async_result: DropTableForCopyResult<()>,
//!     ) -> EtlResult<()> {
//!         async_result.send(Ok(()));
//!         Ok(())
//!     }
//!     async fn write_table_rows(
//!         &self,
//!         _replicated_table_schema: &ReplicatedTableSchema,
//!         _batch_id: Option<TableCopyBatchId>,
//!         _table_rows: Vec<TableRow>,
//!         async_result: WriteTableRowsResult,
//!     ) -> EtlResult<()> {
//!         async_result.send(Ok(DestinationWriteStatus::Durable));
//!         Ok(())
//!     }
//!     async fn write_events(
//!         &self,
//!         _events: Vec<Event>,
//!         _durability: WriteEventsDurability,
//!         async_result: WriteEventsResult,
//!     ) -> EtlResult<()> {
//!         async_result.send(Ok(DestinationWriteStatus::Durable));
//!         Ok(())
//!     }
//! }
//!
//! #[tokio::main]
//! async fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Configure Postgres connection
//!     let pg_config = PgConnectionConfig {
//!         host: "localhost".to_string(),
//!         hostaddr: None,
//!         port: 5432,
//!         name: "mydb".to_string(),
//!         username: "postgres".to_string(),
//!         password: Some("password".to_string().into()),
//!         tls: TlsConfig { enabled: false, trusted_root_certs: String::new() },
//!         keepalive: TcpKeepaliveConfig::default(),
//!     };
//!
//!     // Create memory-based store and destination for testing.
//!     let store = MemoryStore::new();
//!     let destination = NoopDestination;
//!
//!     // Configure the pipeline
//!     let config = PipelineConfig {
//!         id: "1".into(),
//!         publication_name: "my_publication".to_string(),
//!         pg_connection: pg_config,
//!         store_pg_connection: None,
//!         replication_slot: Default::default(),
//!         batch: BatchConfig {
//!             max_fill_ms: 5000,
//!             memory_budget_ratio: 0.2,
//!             max_bytes: BatchConfig::DEFAULT_MAX_BYTES,
//!         },
//!         table_error_retry_delay_ms: 10_000,
//!         table_error_retry_max_attempts: PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_MAX_ATTEMPTS,
//!         max_table_sync_workers: PipelineConfig::DEFAULT_MAX_TABLE_SYNC_WORKERS,
//!         max_copy_connections_per_table: PipelineConfig::DEFAULT_MAX_COPY_CONNECTIONS_PER_TABLE,
//!         memory_refresh_interval_ms: PipelineConfig::DEFAULT_MEMORY_REFRESH_INTERVAL_MS,
//!         table_sync_monitor_refresh_interval_ms:
//!             PipelineConfig::DEFAULT_TABLE_SYNC_MONITOR_REFRESH_INTERVAL_MS,
//!         replication_lag_refresh_interval_ms:
//!             PipelineConfig::DEFAULT_REPLICATION_LAG_REFRESH_INTERVAL_MS,
//!         settle_durable_interval_ms: None,
//!         memory_backpressure: Some(MemoryBackpressureConfig::default()),
//!         table_sync_copy: TableSyncCopyConfig::default(),
//!         invalidated_slot_behavior: InvalidatedSlotBehavior::default(),
//!         run_source_migrations: true,
//!         drain_on_shutdown: true,
//!         shutdown_drain_timeout_ms: PipelineConfig::DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS,
//!         emit_egress_metrics: PipelineConfig::DEFAULT_EMIT_EGRESS_METRICS,
//!     };
//!
//!     // Create and start the pipeline
//!     let mut pipeline = Pipeline::new(config, store, destination);
//!     pipeline.start().await?;
//!
//!     // Pipeline will run until stopped
//!     pipeline.wait().await?;
//!
//!     Ok(())
//! }
//! ```
//!
//! # Feature Flags
//!
//! - `tls-rustls-ring` (default): Use `ring` as the rustls cryptography backend
//!   for SQLx connections
//! - `tls-rustls-aws-lc-rs`: Use `aws-lc-rs` as the rustls cryptography backend
//!   for SQLx connections
//! - `json-arbitrary-precision` (default): Preserve `json` and `jsonb` numbers
//!   that exceed `f64` precision or range
//! - `egress`: Enable structured billing usage logs
//! - `test-utils`: Enable testing utilities and mock implementations
//! - `failpoints`: Enable fault injection for testing error scenarios
//!
//! At least one TLS backend must be enabled; the build fails when neither is.
//! To link only `aws-lc-rs`, disable default features and enable
//! `tls-rustls-aws-lc-rs`. When both backends are enabled, SQLx uses `ring`.
//!
//! `json-arbitrary-precision` enables `serde_json/arbitrary_precision`, which
//! Cargo unifies across the dependency graph. An application that cannot
//! tolerate that representation can disable default features to opt out, at
//! the cost of source fidelity: a `json` or `jsonb` number outside the `f64`
//! range then fails to decode, and a higher-precision decimal is rounded.
//! Disabling default features for any other reason, such as selecting
//! `tls-rustls-aws-lc-rs`, drops it as well, so re-enable it explicitly unless
//! the application needs it off. Opting out cannot disable the representation
//! when another dependency enables the same `serde_json` feature.

// Fail loudly instead of silently building SQLx without TLS.
#[cfg(not(any(feature = "tls-rustls-ring", feature = "tls-rustls-aws-lc-rs")))]
compile_error!(
    "Either the `tls-rustls-ring` or the `tls-rustls-aws-lc-rs` feature must be enabled."
);

pub mod activity;
#[doc(hidden)]
#[cfg(feature = "benchmarking")]
pub mod benchmarking;
pub mod config;
mod constants;
pub mod data;
pub mod destination;
#[cfg(feature = "egress")]
mod egress;
pub mod error;
pub mod event;
#[doc(hidden)]
#[cfg(feature = "failpoints")]
pub mod failpoints;
#[doc(hidden)]
#[cfg(feature = "fuzzing")]
pub mod fuzzing;
mod macros;
mod observability;
pub mod pipeline;
#[doc(hidden)]
#[cfg(any(test, feature = "test-utils"))]
pub mod postgres;
#[cfg(not(any(test, feature = "test-utils")))]
mod postgres;
pub mod migrations {
    pub use crate::postgres::migrations::{
        postgres_store_migrations_applied, run_migrations, run_source_migrations,
    };
}

mod replication;
mod runtime;
pub mod schema;
mod source_payload_metadata;
pub mod store;
pub mod task;
#[doc(hidden)]
#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;
