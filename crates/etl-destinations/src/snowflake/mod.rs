mod auth;
mod client;
mod config;
mod core;
mod encoding;
mod error;
mod identity;
mod materialization;
mod metrics;
mod private_key;
mod schema;
mod sql;
mod sql_client;
mod streaming;
mod view;

#[cfg(test)]
mod test_server;

#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;

use etl::schema::ColumnNameMapping;

/// Column-name mapping used at every Snowflake destination boundary.
///
/// Snowflake quoted identifiers preserve exact source names, so
/// `QUOTED_IDENTIFIERS_IGNORE_CASE` must remain disabled. Table creation, row
/// writes, schema planning, and recovery must use this same mapping. Changing
/// it for existing tables requires compatibility handling or a resync.
const SNOWFLAKE_COLUMN_NAME_MAPPING: ColumnNameMapping = ColumnNameMapping::Identity;

pub use core::Destination;

pub use auth::{AuthManager, HttpExchanger, TokenProvider};
pub use client::Client;
pub use config::Config;
pub use encoding::{CdcMeta, CdcOperation};
pub use error::{Error, LargestColumn, Result, SnowpipeError};
pub use materialization::materialization_query;
pub use private_key::{PrivateKeyValidationError, validate_private_key};
pub use sql_client::SqlClient;
#[cfg(feature = "test-utils")]
pub use streaming::BuilderFootprint;
pub use streaming::{
    ChannelStatusResponse, Completed, InsertRowsResponse, OffsetToken, OpenChannelResponse,
    RestStreamClient, RowBatch, RowBatchBuilder, StreamClient,
};
