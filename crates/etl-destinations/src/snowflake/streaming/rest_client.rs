use std::{string::String, sync::Arc};

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::{Client, StatusCode};
use secrecy::zeroize::Zeroizing;
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;
use tracing::{debug, warn};

use crate::{
    retry::retry_with_backoff,
    snowflake::{
        Error, Result, SnowpipeError,
        auth::{TokenProvider, send_with_token_refresh},
        streaming::{
            ChannelStatusResponse, InsertRowsResponse, OffsetToken, OpenChannelResponse, RowBatch,
            SNOWPIPE_RETRY_POLICY, StreamClient,
        },
    },
};

const USER_AGENT: &str = "supabase-etl/0.1.0";

/// Encodes everything except RFC 3986 unreserved characters in path segments.
const PATH_SEGMENT_ENCODE_SET: &AsciiSet =
    &NON_ALPHANUMERIC.remove(b'-').remove(b'.').remove(b'_').remove(b'~');

/// [`StreamClient`] backed by the Snowpipe Streaming REST API.
///
/// Discovers the ingest host on first use and caches it for the lifetime of the
/// client.
///
/// Snowpipe requests other than ingest-host discovery are retried with
/// exponential backoff.
pub struct RestStreamClient<T> {
    account_url: String,
    auth: Arc<T>,
    http: Client,
    ingest_host: OnceCell<String>,
}

impl<T: TokenProvider> RestStreamClient<T> {
    pub fn new(account_url: String, auth: Arc<T>, http: Client) -> Self {
        Self { account_url, auth, http, ingest_host: OnceCell::new() }
    }

    async fn get_or_discover_host(&self) -> Result<&str> {
        self.ingest_host
            .get_or_try_init(|| async {
                let url = format!("{}/v2/streaming/hostname", self.account_url);
                let resp = send_with_token_refresh(self.auth.as_ref(), |token| {
                    self.http.get(&url).bearer_auth(token).header("User-Agent", USER_AGENT)
                })
                .await?;

                let status = resp.status();
                if status != StatusCode::OK {
                    return Err(Error::HttpStatus { status, body: String::new() });
                }

                // Actual server returns plain text (even with Accept:
                // application/json). Docs say JSON: https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-high-performance-rest-api#get-hostname
                let body_text = resp.text().await.unwrap_or_default();
                let hostname = serde_json::from_str::<HostnameResponse>(&body_text)
                    .map_or_else(|_| body_text.trim().to_owned(), |r| r.hostname);

                if hostname.is_empty() {
                    return Err(Error::Channel(
                        "hostname discovery returned empty hostname".into(),
                    ));
                }

                debug!(hostname = %hostname, "discovered ingest host");
                let host = if hostname.starts_with("http://") || hostname.starts_with("https://") {
                    hostname
                } else {
                    format!("https://{hostname}")
                };

                Ok(host)
            })
            .await
            .map(String::as_str)
    }
}

/// Sends one Snowpipe request with the cached token and returns its successful
/// response.
///
/// When Snowflake rejects the token, with a 401 or an expired-token status, the
/// token is invalidated and the request is sent once more with a fresh token.
/// A second rejection is returned as a permanent error, so a bad credential
/// stops for an operator instead of retrying.
async fn send_authenticated<T: TokenProvider>(
    auth: &T,
    request: impl Fn(&str) -> reqwest::RequestBuilder,
) -> Result<reqwest::Response> {
    let mut refreshed = false;
    loop {
        let token = Zeroizing::new(auth.get_token().await?);
        let response = request(&token).send().await.map_err(Error::HttpTransport)?;
        let status = response.status();
        if status == StatusCode::OK {
            return Ok(response);
        }

        let body = response.text().await.unwrap_or_default();
        let error = SnowpipeError::from_response(status, body);
        if status != StatusCode::UNAUTHORIZED && !error.is_authentication_expired() {
            return Err(error.into());
        }

        warn!(status = %status, "snowpipe streaming api rejected the token, invalidating it");
        auth.invalidate_token().await;
        if refreshed {
            return Err(error.into());
        }
        refreshed = true;
    }
}

impl<T: TokenProvider + 'static> StreamClient for RestStreamClient<T> {
    async fn discover_ingest_host(&self) -> Result<String> {
        self.get_or_discover_host().await.map(ToOwned::to_owned)
    }

    async fn open_channel(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        channel: &str,
        offset_token: Option<&OffsetToken>,
    ) -> Result<OpenChannelResponse> {
        let host = self.get_or_discover_host().await?;
        let url = channel_url(host, database, schema, table, channel)?;

        let request_body = ChannelLifecycleRequest::new(offset_token);

        retry_with_backoff(
            SNOWPIPE_RETRY_POLICY,
            |_| false,
            |d| d,
            |attempt| {
                warn!(
                    retry = attempt.retry_index,
                    max = attempt.max_retries,
                    delay_ms = attempt.sleep_delay.as_millis(),
                    error = %attempt.error,
                    "retrying open_channel"
                );
            },
            || async {
                let resp = send_authenticated(self.auth.as_ref(), |token| {
                    self.http
                        .put(&url)
                        .bearer_auth(token)
                        .header("User-Agent", USER_AGENT)
                        .header("Content-Type", "application/json")
                        .json(&request_body)
                })
                .await?;

                let response: OpenChannelApiResponse = resp.json().await.map_err(|e| {
                    Error::Encoding(format!("failed to parse open_channel response: {e}"))
                })?;

                let status = response.channel_status;

                let code = &status.channel_status_code;
                let is_ok = code == "SUCCESS" || code == "ACTIVE" || code == "0";
                if !is_ok {
                    let msg = format!("open_channel returned unexpected status: {code}");
                    return Err(SnowpipeError::ApiStatus { status_code: 1, message: msg }.into());
                }

                let status = status.into_channel_status(channel)?;
                Ok(OpenChannelResponse {
                    continuation_token: response.next_continuation_token,
                    offset_token: status.offset_token.clone(),
                    status,
                })
            },
        )
        .await
    }

    async fn insert_rows(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        channel: &str,
        batch: &RowBatch,
        continuation_token: &str,
    ) -> Result<InsertRowsResponse> {
        let host = self.get_or_discover_host().await?;
        let base_url = insert_url(host, database, schema, table, channel)?;

        let query_params = insert_query_params(batch, continuation_token);

        retry_with_backoff(
            SNOWPIPE_RETRY_POLICY,
            |_| false,
            |d| d,
            |attempt| {
                warn!(
                    retry = attempt.retry_index,
                    max = attempt.max_retries,
                    delay_ms = attempt.sleep_delay.as_millis(),
                    error = %attempt.error,
                    "retrying insert_rows"
                );
            },
            || async {
                let resp = send_authenticated(self.auth.as_ref(), |token| {
                    self.http
                        .post(&base_url)
                        .query(&query_params)
                        .bearer_auth(token)
                        .header("User-Agent", USER_AGENT)
                        .header("Content-Type", "application/x-ndjson")
                        .header("Content-Encoding", "zstd")
                        .body(batch.bytes().clone())
                })
                .await?;

                let response: InsertRowsApiResponse = resp.json().await.map_err(|e| {
                    Error::Encoding(format!("failed to parse insert_rows response: {e}"))
                })?;

                Ok(InsertRowsResponse { continuation_token: response.next_continuation_token })
            },
        )
        .await
    }

    async fn drop_channel(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        channel: &str,
    ) -> Result<()> {
        let host = self.get_or_discover_host().await?;
        let url = channel_url(host, database, schema, table, channel)?;

        let request_body = ChannelLifecycleRequest::new(None);

        let result = retry_with_backoff(
            SNOWPIPE_RETRY_POLICY,
            |_| false,
            |d| d,
            |attempt| {
                warn!(
                    retry = attempt.retry_index,
                    max = attempt.max_retries,
                    delay_ms = attempt.sleep_delay.as_millis(),
                    error = %attempt.error,
                    "retrying drop_channel"
                );
            },
            || async {
                send_authenticated(self.auth.as_ref(), |token| {
                    self.http
                        .delete(&url)
                        .bearer_auth(token)
                        .header("User-Agent", USER_AGENT)
                        .json(&request_body)
                })
                .await?;
                Ok(())
            },
        )
        .await;

        if result.is_ok() || matches!(&result, Err(Error::Snowpipe(SnowpipeError::ChannelNotFound)))
        {
            // Refresh authentication after channel removal to avoid stalled
            // writes when a table is recreated. Treat not-found as
            // an already-completed drop.
            self.auth.invalidate_token().await;
        }
        result
    }

    async fn channel_status(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        channel: &str,
    ) -> Result<ChannelStatusResponse> {
        let host = self.get_or_discover_host().await?;
        let url = channel_status_url(host, database, schema, table)?;

        let channel_names = vec![channel.to_owned()];
        let request_body = BulkStatusRequest { channel_names: &channel_names };

        retry_with_backoff(
            SNOWPIPE_RETRY_POLICY,
            |_| false,
            |d| d,
            |attempt| {
                warn!(
                    retry = attempt.retry_index,
                    max = attempt.max_retries,
                    delay_ms = attempt.sleep_delay.as_millis(),
                    error = %attempt.error,
                    "retrying channel_status"
                );
            },
            || async {
                let resp = send_authenticated(self.auth.as_ref(), |token| {
                    self.http
                        .post(&url)
                        .bearer_auth(token)
                        .header("User-Agent", USER_AGENT)
                        .json(&request_body)
                })
                .await?;

                let mut response: BulkStatusApiResponse = resp.json().await.map_err(|e| {
                    Error::Encoding(format!("failed to parse channel_status response: {e}"))
                })?;

                let channel_status = response
                    .channel_statuses
                    .remove(channel)
                    .ok_or(SnowpipeError::ChannelNotFound)?;
                let status = channel_status.into_channel_status(channel)?;
                if status.status_code == "SUCCESS" {
                    Ok(status)
                } else {
                    Err(SnowpipeError::ChannelInvalidated.into())
                }
            },
        )
        .await
    }
}

/// Builds a Snowpipe endpoint while preserving each raw path segment.
fn streaming_url(host: &str, segments: &[&str]) -> Result<String> {
    let mut url = format!("{host}/v2/streaming");
    for segment in segments {
        // URL parsing normalizes dot-only segments even if their dots are
        // percent-encoded, so these identifiers cannot be represented
        // faithfully.
        if matches!(*segment, "." | "..") {
            return Err(Error::Encoding(
                "Dot-only identifiers cannot be represented in Snowpipe REST paths".into(),
            ));
        }
        url.push('/');
        url.extend(utf8_percent_encode(segment, PATH_SEGMENT_ENCODE_SET));
    }
    Ok(url)
}

/// Returns the managed default pipe name for a table.
fn pipe_name(table: &str) -> String {
    format!("{table}-STREAMING")
}

/// Builds the endpoint shared by channel creation and deletion.
fn channel_url(host: &str, db: &str, schema: &str, table: &str, channel: &str) -> Result<String> {
    let pipe = pipe_name(table);
    streaming_url(host, &["databases", db, "schemas", schema, "pipes", &pipe, "channels", channel])
}

/// Builds the row insertion endpoint without query parameters.
fn insert_url(host: &str, db: &str, schema: &str, table: &str, channel: &str) -> Result<String> {
    let pipe = pipe_name(table);
    streaming_url(
        host,
        &["data", "databases", db, "schemas", schema, "pipes", &pipe, "channels", channel, "rows"],
    )
}

/// Builds the status endpoint with its action suffix outside the encoded name.
fn channel_status_url(host: &str, db: &str, schema: &str, table: &str) -> Result<String> {
    let pipe = pipe_name(table);
    let mut url = streaming_url(host, &["databases", db, "schemas", schema, "pipes", &pipe])?;
    url.push_str(":bulk-channel-status");
    Ok(url)
}

fn insert_query_params(batch: &RowBatch, continuation_token: &str) -> [(&'static str, String); 3] {
    [
        ("continuationToken", continuation_token.to_owned()),
        ("startOffsetToken", batch.start_offset().as_ref().to_owned()),
        ("endOffsetToken", batch.end_offset().as_ref().to_owned()),
    ]
}

#[derive(Deserialize)]
struct HostnameResponse {
    hostname: String,
}

#[derive(Serialize)]
struct ChannelLifecycleRequest<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    offset_token: Option<&'a str>,
    fail_on_uncommitted_rows: bool,
}

impl<'a> ChannelLifecycleRequest<'a> {
    fn new(offset_token: Option<&'a OffsetToken>) -> Self {
        Self { offset_token: offset_token.map(AsRef::as_ref), fail_on_uncommitted_rows: true }
    }
}

#[derive(Deserialize)]
struct OpenChannelApiResponse {
    next_continuation_token: String,
    channel_status: ChannelStatusDetail,
}

#[derive(Deserialize)]
struct ChannelStatusDetail {
    #[serde(default)]
    channel_name: Option<String>,
    channel_status_code: String,
    #[serde(default)]
    last_committed_offset_token: Option<String>,
    created_on_ms: u64,
    rows_inserted: u64,
    rows_parsed: u64,
    #[serde(alias = "rows_errors")]
    rows_error_count: u64,
    #[serde(default)]
    last_error_offset_upper_bound: Option<String>,
    #[serde(default)]
    last_error_message: Option<String>,
}

impl ChannelStatusDetail {
    fn into_channel_status(self, fallback_channel: &str) -> Result<ChannelStatusResponse> {
        Ok(ChannelStatusResponse {
            channel: self.channel_name.unwrap_or_else(|| fallback_channel.to_owned()),
            status_code: self.channel_status_code,
            offset_token: parse_optional_offset_token(self.last_committed_offset_token)?,
            created_on_ms: Some(self.created_on_ms),
            rows_inserted: self.rows_inserted,
            rows_parsed: self.rows_parsed,
            rows_error_count: self.rows_error_count,
            last_error_offset_upper_bound: parse_optional_offset_token(
                self.last_error_offset_upper_bound,
            )?,
            last_error_message: self.last_error_message,
        })
    }
}

#[derive(Deserialize)]
struct InsertRowsApiResponse {
    next_continuation_token: String,
}

#[derive(Serialize)]
struct BulkStatusRequest<'a> {
    channel_names: &'a [String],
}

#[derive(Deserialize)]
struct BulkStatusApiResponse {
    #[serde(default)]
    channel_statuses: std::collections::HashMap<String, BulkStatusChannel>,
}

#[derive(Deserialize)]
struct BulkStatusChannel {
    channel_status_code: String,
    #[serde(default)]
    last_committed_offset_token: Option<String>,
    #[serde(default)]
    channel_name: Option<String>,
    #[serde(default)]
    created_on_ms: Option<u64>,
    rows_inserted: u64,
    rows_parsed: u64,
    #[serde(alias = "rows_errors")]
    rows_error_count: u64,
    #[serde(default)]
    last_error_offset_upper_bound: Option<String>,
    #[serde(default)]
    last_error_message: Option<String>,
}

impl BulkStatusChannel {
    fn into_channel_status(self, fallback_channel: &str) -> Result<ChannelStatusResponse> {
        Ok(ChannelStatusResponse {
            channel: self.channel_name.unwrap_or_else(|| fallback_channel.to_owned()),
            status_code: self.channel_status_code,
            offset_token: parse_optional_offset_token(self.last_committed_offset_token)?,
            created_on_ms: self.created_on_ms,
            rows_inserted: self.rows_inserted,
            rows_parsed: self.rows_parsed,
            rows_error_count: self.rows_error_count,
            last_error_offset_upper_bound: parse_optional_offset_token(
                self.last_error_offset_upper_bound,
            )?,
            last_error_message: self.last_error_message,
        })
    }
}

fn parse_optional_offset_token(token: Option<String>) -> Result<Option<OffsetToken>> {
    token.filter(|token| !token.is_empty()).map(|token| token.parse::<OffsetToken>()).transpose()
}

#[cfg(test)]
#[path = "rest_client_test.rs"]
mod tests;
