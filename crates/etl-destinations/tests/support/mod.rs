//! Fixtures and infrastructure used by destination integration tests.

#[cfg(all(feature = "bigquery", feature = "test-utils"))]
pub(crate) mod bigquery;
#[cfg(all(feature = "clickhouse", feature = "test-utils"))]
pub(crate) mod clickhouse;
#[cfg(any(
    all(
        feature = "test-utils",
        any(feature = "bigquery", feature = "clickhouse", feature = "snowflake")
    ),
    feature = "ducklake"
))]
pub(crate) mod crash_replay;
#[cfg(any(
    all(feature = "bigquery", feature = "test-utils"),
    all(feature = "clickhouse", feature = "test-utils")
))]
pub(crate) mod crypto;
#[cfg(feature = "ducklake")]
pub mod ducklake;
#[cfg(any(
    feature = "ducklake",
    all(
        feature = "test-utils",
        any(feature = "bigquery", feature = "clickhouse", feature = "snowflake")
    )
))]
pub(crate) mod pipeline;
#[cfg(any(
    feature = "ducklake",
    all(
        feature = "test-utils",
        any(feature = "bigquery", feature = "clickhouse", feature = "snowflake")
    )
))]
pub(crate) mod schema;
#[cfg(all(
    feature = "test-utils",
    any(feature = "bigquery", feature = "clickhouse", feature = "snowflake")
))]
pub(crate) mod table_name;
#[cfg(all(feature = "ducklake", feature = "test-utils"))]
pub(crate) mod transaction_pooler;
#[cfg(feature = "ducklake")]
pub(crate) mod verification_connection;
