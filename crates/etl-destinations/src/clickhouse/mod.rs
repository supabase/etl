//! Replicate to ClickHouse. See the [local example](https://github.com/supabase/etl/tree/main/crates/etl-examples#clickhouse) for setup.

#[doc(hidden)]
#[cfg(feature = "benchmarking")]
pub mod benchmarking;
pub mod client;
mod core;
mod diagnostics;
mod encoding;
mod metrics;
mod network;
mod schema;
mod sql;
#[cfg(any(test, feature = "test-utils", feature = "benchmarking"))]
pub mod temporary;
#[cfg(feature = "test-utils")]
pub mod test_utils;

use etl::schema::ColumnNameMapping;

/// Column-name mapping used at every ClickHouse destination boundary.
///
/// ClickHouse quoted identifiers preserve exact source names. Table creation,
/// row writes, schema planning, and recovery must use this same mapping.
/// Changing it for existing tables requires compatibility handling or a resync.
const CLICKHOUSE_COLUMN_NAME_MAPPING: ColumnNameMapping = ColumnNameMapping::Identity;

#[cfg(feature = "test-utils")]
pub use core::arm_fail_drop_table_for_copy_once_for_tests;
pub use core::{
    ClickHouseClientConfig, ClickHouseDestination, ClickHouseInserterConfig, ClickHouseProductInfo,
};

pub use client::ClickHouseClient;
pub use etl_config::shared::ClickHouseEngine;
