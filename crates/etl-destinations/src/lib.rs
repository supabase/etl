//! ETL destination implementations.
//!
//! Provides implementations of the ETL destination trait for various data
//! warehouses and analytics platforms, enabling data replication from Postgres
//! to cloud services.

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
#[cfg(feature = "snowflake")]
pub mod snowflake;
#[cfg(any(feature = "ducklake", feature = "snowflake"))]
mod sql;
#[cfg(any(feature = "bigquery", feature = "clickhouse", feature = "snowflake"))]
mod table_name;
#[cfg(all(test, feature = "ducklake"))]
#[path = "../tests/support/verification_connection.rs"]
mod verification_connection;
