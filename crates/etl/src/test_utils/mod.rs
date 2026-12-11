//! Shared fixtures and assertions for ETL unit tests, integration tests, and
//! benchmarks.

// Gated like `property` because generated workloads need `proptest`.
#[cfg(feature = "test-utils")]
pub mod cdc_workload;
pub mod database;
pub mod destination;
pub mod event;
pub mod faults;
pub mod materialize;
pub mod memory_destination;
pub mod notify;
pub mod pipeline;
// Gated on the feature alone (not `cfg(test)`) because the runner needs the
// optional `proptest` dependency that only the `test-utils` feature enables.
#[cfg(feature = "test-utils")]
pub mod property;
pub mod replication_stream;
pub mod schema;
pub mod source_relay;
pub mod store;
pub mod test_destination_wrapper;
pub mod test_schema;
