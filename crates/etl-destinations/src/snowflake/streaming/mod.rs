//! Abstraction over the Snowflake Streaming API.
mod batch;
mod channel;
mod offset_token;
mod rest_client;

use std::{future::Future, time::Duration};

#[cfg(feature = "test-utils")]
pub use batch::BuilderFootprint;
pub(super) use batch::REQUEST_LIMIT_BYTES;
pub use batch::{Completed, RowBatch, RowBatchBuilder};
pub(crate) use channel::{
    AcceptedRowBatch, ChannelHandle, DEFAULT_COMMIT_POLL_INTERVAL, DEFAULT_COMMIT_WAIT_TIMEOUT,
    PendingDurabilityTarget,
};
pub use offset_token::OffsetToken;
pub use rest_client::RestStreamClient;

use crate::{retry::RetryPolicy, snowflake::Result};

/// HTTP retry policy and backoff bounds shared with channel replay recovery.
pub(super) const SNOWPIPE_RETRY_POLICY: RetryPolicy = RetryPolicy {
    max_retries: 3,
    initial_delay: Duration::from_millis(500),
    max_delay: Duration::from_secs(10),
};

/// Response from opening or reopening a channel.
#[derive(Debug)]
pub struct OpenChannelResponse {
    /// Server-managed sequencer token.
    ///
    /// Must be passed to subsequent `insert_rows` calls on this channel.
    pub continuation_token: String,

    /// Last committed offset token.
    ///
    /// `None` if the channel has never committed data.
    pub offset_token: Option<OffsetToken>,

    /// Channel status returned by Snowflake when the channel was opened.
    pub status: ChannelStatusResponse,
}

/// Response from inserting rows into a channel.
#[derive(Debug)]
pub struct InsertRowsResponse {
    /// Updated continuation token for the next `insert_rows` call.
    pub continuation_token: String,
}

/// Per-channel status from a bulk status check.
#[derive(Debug, Clone)]
pub struct ChannelStatusResponse {
    /// Channel name.
    pub channel: String,

    /// Snowflake-assigned status code (e.g. `ACTIVE`, `SUCCESS`).
    pub status_code: String,

    /// Last committed offset token, or `None` if no data has been committed.
    pub offset_token: Option<OffsetToken>,

    /// Snowflake's channel creation timestamp, in milliseconds.
    ///
    /// `None` means the channel-status endpoint omitted this field.
    /// Open-channel responses are required to include it.
    pub created_on_ms: Option<u64>,

    /// Total rows successfully inserted through this channel.
    pub rows_inserted: u64,

    /// Total rows parsed through this channel.
    pub rows_parsed: u64,

    /// Total rows rejected by this channel.
    pub rows_error_count: u64,

    /// Upper bound of the offset range containing the latest row error.
    pub last_error_offset_upper_bound: Option<OffsetToken>,

    /// Message for the latest row error, when Snowflake reports one.
    pub last_error_message: Option<String>,
}

/// Abstraction over Snowpipe Streaming ingestion backends.
///
/// Enables swapping between REST API and SDK sidecar (should we decide to
/// implement it to scale ingestion 10x) without changing destination logic.
pub trait StreamClient: Send + Sync + 'static {
    /// Discover the ingest hostname for this account.
    ///
    /// Normally, never changes and is discovered only once per account.
    fn discover_ingest_host(&self) -> impl Future<Output = Result<String>> + Send;

    /// Open or reopen a channel.
    ///
    /// `None` reuses the stored offset token. `Some(offset)` sets it to exactly
    /// `offset`. Offset tokens are caller-owned checkpoint metadata, Snowflake
    /// does not interpret their ordering or use them to prevent duplicate
    /// ingestion.
    ///
    /// Implementations must reject the request rather than discard uncommitted
    /// rows.
    fn open_channel(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        channel: &str,
        offset_token: Option<&OffsetToken>,
    ) -> impl Future<Output = Result<OpenChannelResponse>> + Send;

    /// Drop a channel.
    ///
    /// Committed data remains in the table.
    fn drop_channel(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        channel: &str,
    ) -> impl Future<Output = Result<()>> + Send;

    /// Insert a pre-built batch into a channel.
    ///
    /// The `continuation_token` is the server sequencer from `open_channel` or
    /// the previous `insert_rows` call.
    fn insert_rows(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        channel: &str,
        batch: &RowBatch,
        continuation_token: &str,
    ) -> impl Future<Output = Result<InsertRowsResponse>> + Send;

    /// Check channel status.
    fn channel_status(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        channel: &str,
    ) -> impl Future<Output = Result<ChannelStatusResponse>> + Send;
}
