//! Integration tests for destination clients, writes, and replication
//! pipelines.

mod support;

#[cfg(all(feature = "bigquery", feature = "test-utils"))]
mod bigquery;
#[cfg(all(feature = "clickhouse", feature = "test-utils"))]
mod clickhouse;
#[cfg(feature = "ducklake")]
mod ducklake;
#[cfg(all(feature = "snowflake", feature = "test-utils"))]
mod snowflake;
