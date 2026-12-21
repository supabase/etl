//! Replicate a Postgres publication from a Rust application.
//!
//! A [`pipeline::Pipeline`] connects one publication to a destination. Each
//! table starts with a snapshot copy, catches up with changes committed during
//! the copy, then joins ongoing replication. Tables can reach that point at
//! different times.
//!
//! Follow [First Pipeline](https://supabase.github.io/etl/guides/first-pipeline/)
//! for a runnable example or use a
//! [built-in destination](https://supabase.github.io/etl/reference/destinations/).
//!
//! # Configure a pipeline
//!
//! - Pass a stable ID to [`config::PipelineConfig::new`]. It
//!   identifies the replication slots and stored progress. Keep the `etl`
//!   schema out of the [publication](https://supabase.github.io/etl/guides/configure-postgres/#protected-schemas).
//! - Use [`store::PostgresStore`] with permanent slots to resume after a
//!   restart. [`store::MemoryStore`] loses its checkpoints on process exit. For
//!   disposable copies, consider
//!   [`config::ReplicationSlotPersistence::Temporary`].
//! - Implement [`destination::Destination`] to receive [`data::TableRow`]
//!   batches and [`event::Event`] changes. Delivery is at least once. Make
//!   writes safe to replay and report
//!   [`destination::DestinationWriteStatus::Durable`] only when the
//!   corresponding work survives a restart.
//!
//! # Start and stop
//!
//! [`pipeline::Pipeline::start`] starts workers. Initial sync can still be
//! running when it returns. Keep polling the same [`pipeline::Pipeline::wait`]
//! future after requesting shutdown so workers can drain and the destination
//! can finish cleanup.
//!
//! ```no_run
//! use etl::{
//!     destination::PipelineDestination, error::EtlResult, pipeline::Pipeline,
//!     store::PipelineStore,
//! };
//!
//! async fn run<S: PipelineStore, D: PipelineDestination>(
//!     mut pipeline: Pipeline<S, D>,
//!     stop: impl std::future::Future<Output = ()>,
//! ) -> EtlResult<()> {
//!     pipeline.start().await?;
//!     let completion = pipeline.wait();
//!     tokio::pin!(completion);
//!     tokio::select! {
//!         result = &mut completion => result,
//!
//!         () = stop => {
//!             pipeline.shutdown();
//!             completion.await
//!         }
//!     }
//! }
//! ```
//!
//! If no wait is in progress, [`pipeline::Pipeline::shutdown_and_wait`]
//! combines the request and the wait. Dropping the completion future or
//! returning a worker error can skip asynchronous cleanup.
//!
//! # Source impact
//!
//! Long copies hold snapshots and `ACCESS SHARE` locks. Queued DDL can block
//! later queries, and slow destinations can increase WAL retention even
//! after the copy finishes. Plan for [long initial copies](https://supabase.github.io/etl/guides/configure-postgres/#planning-long-initial-copies)
//! and review [schema change limitations](https://supabase.github.io/etl/explanation/schema-changes/#current-limitations).
//!
//! # Feature Flags
//!
//! - `tls-rustls-ring` (default): Use `ring` as the rustls cryptography backend
//!   for SQLx connections
//! - `tls-rustls-aws-lc-rs`: Use `aws-lc-rs` as the rustls cryptography backend
//!   for SQLx connections
//! - `serde-json-arbitrary-precision` (default) preserves numeric tokens when
//!   converting [`data::Json`] to [`serde_json::Value`]. To avoid enabling this
//!   behavior for other Serde users, disable defaults and select a TLS backend.
//! - `egress`: Log source bytes acknowledged by the destination
//! - `test-utils`: Enable testing utilities and mock implementations
//! - `failpoints`: Enable fault injection for testing error scenarios
//!
//! At least one TLS backend must be enabled; the build fails when neither is.
//! To link only `aws-lc-rs`, disable default features and enable
//! `tls-rustls-aws-lc-rs`. When both backends are enabled, SQLx uses `ring`.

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
/// Install source helpers and check Postgres store migration readiness.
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
