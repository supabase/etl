//! Built-in implementations of [`etl::destination::Destination`].
//!
//! Enable the feature for the destination you use (`clickhouse`, `bigquery`,
//! `ducklake`, or `snowflake`). The default feature selects a TLS backend.
//! See the [destination reference](https://supabase.github.io/etl/reference/destinations/)
//! for source key requirements, update handling, and schema change support.
//!
//! When a destination needs a store, give it a clone of the pipeline's store
//! so both observe the same schema and destination metadata.

#[cfg(feature = "bigquery")]
pub mod bigquery;
#[cfg(feature = "clickhouse")]
pub mod clickhouse;
#[cfg(all(test, any(feature = "bigquery", feature = "ducklake", feature = "snowflake")))]
mod default_literals;
#[cfg(feature = "ducklake")]
pub mod ducklake;
#[cfg(any(
    feature = "bigquery",
    feature = "clickhouse",
    feature = "ducklake",
    feature = "snowflake"
))]
mod recovery;
#[cfg(any(
    feature = "bigquery",
    feature = "clickhouse",
    feature = "ducklake",
    feature = "snowflake"
))]
mod retry;
// Expose just the offline credential API when the full connector is disabled.
#[cfg(feature = "snowflake-key-validation")]
#[cfg_attr(not(feature = "snowflake"), path = "snowflake/private_key.rs")]
pub mod snowflake;
#[cfg(any(
    feature = "bigquery",
    feature = "clickhouse",
    feature = "ducklake",
    feature = "snowflake"
))]
mod sql;
#[cfg(any(feature = "bigquery", feature = "clickhouse", feature = "snowflake"))]
mod table_name;
#[cfg(all(test, any(feature = "bigquery", feature = "clickhouse", feature = "snowflake")))]
mod test_server;
#[cfg(all(test, any(feature = "bigquery", feature = "clickhouse", feature = "snowflake")))]
mod test_utils;
#[cfg(any(
    feature = "bigquery",
    feature = "clickhouse",
    feature = "ducklake",
    feature = "snowflake"
))]
mod type_change;
#[cfg(all(test, feature = "ducklake"))]
#[path = "../tests/support/verification_connection.rs"]
mod verification_connection;
