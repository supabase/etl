use std::{string::String, sync::Arc};

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use reqwest::{Client, StatusCode, Url};
use secrecy::zeroize::Zeroizing;
use serde::{Deserialize, Serialize};
use tokio::sync::OnceCell;
use tracing::warn;

use crate::{
    retry::retry_with_backoff,
    snowflake::{
        Error, Result, SnowpipeError,
        auth::{TokenProvider, send_with_token_refresh},
        sql::quote_identifier,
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

/// Resolves Snowflake's discovery result to an HTTPS origin.
fn ingest_origin(hostname: &str) -> Result<String> {
    let invalid_origin =
        || Error::Channel("Expected an HTTPS origin from hostname discovery".into());
    let hostname = hostname.trim();
    if hostname
        .bytes()
        .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control() || byte == b'\\')
    {
        return Err(invalid_origin());
    }

    let url = if hostname.contains("://") {
        Url::parse(hostname)
    } else {
        Url::parse(&format!("https://{hostname}"))
    }
    .map_err(|_| invalid_origin())?;

    if url.scheme() != "https"
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(invalid_origin());
    }

    Ok(url.origin().ascii_serialization())
}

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
                let body_text =
                    resp.text().await.map_err(|error| Error::HttpTransport(error.without_url()))?;
                let hostname = serde_json::from_str::<HostnameResponse>(&body_text)
                    .map_or_else(|_| body_text, |r| r.hostname);

                ingest_origin(&hostname)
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

/// Reject dot segments before quoting or encoding. URL parsers normalize
/// even percent-encoded dots.
fn validate_path_segment(segment: &str) -> Result<()> {
    if matches!(segment, "." | "..") {
        return Err(Error::Encoding(
            "Dot-only identifiers cannot be represented in Snowpipe REST paths".into(),
        ));
    }
    Ok(())
}

/// Snowpipe folds unquoted database and schema names to uppercase. Quote
/// them as in SQL before encoding each path segment. The default pipe name
/// and channel identity follow the streaming protocol.
fn pipe_path(db: &str, schema: &str, table: &str) -> Result<String> {
    validate_path_segment(db)?;
    validate_path_segment(schema)?;

    Ok(format!(
        "databases/{}/schemas/{}/pipes/{}-STREAMING",
        utf8_percent_encode(&quote_identifier(db), PATH_SEGMENT_ENCODE_SET),
        utf8_percent_encode(&quote_identifier(schema), PATH_SEGMENT_ENCODE_SET),
        utf8_percent_encode(table, PATH_SEGMENT_ENCODE_SET),
    ))
}

/// The channel name is opaque and must match the name sent in status requests.
fn channel_path(db: &str, schema: &str, table: &str, channel: &str) -> Result<String> {
    validate_path_segment(channel)?;
    let pipe = pipe_path(db, schema, table)?;
    let channel = utf8_percent_encode(channel, PATH_SEGMENT_ENCODE_SET);
    Ok(format!("{pipe}/channels/{channel}"))
}

/// Builds the endpoint shared by channel creation and deletion.
fn channel_url(host: &str, db: &str, schema: &str, table: &str, channel: &str) -> Result<String> {
    let path = channel_path(db, schema, table, channel)?;
    Ok(format!("{host}/v2/streaming/{path}"))
}

/// Builds the row insertion endpoint without query parameters.
fn insert_url(host: &str, db: &str, schema: &str, table: &str, channel: &str) -> Result<String> {
    let path = channel_path(db, schema, table, channel)?;
    Ok(format!("{host}/v2/streaming/data/{path}/rows"))
}

/// Builds the status endpoint with its action suffix outside the encoded name.
fn channel_status_url(host: &str, db: &str, schema: &str, table: &str) -> Result<String> {
    let pipe = pipe_path(db, schema, table)?;
    Ok(format!("{host}/v2/streaming/{pipe}:bulk-channel-status"))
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
mod tests {
    use std::str::from_utf8;

    use etl::{
        data::{Cell, TableRow},
        error::Retryability,
        schema::{ColumnSchema, TableId, Type},
    };
    use serde_json::json;

    use super::*;
    use crate::{
        retry::ClassifiedError,
        snowflake::{
            encoding::{CdcMeta, CdcOperation, serialize_row},
            streaming::{OffsetToken, RowBatchBuilder},
            test_server::{CountingTokenProvider, serve_responses},
        },
        test_server::serve_requests,
    };

    /// Discovery accepts hostnames and HTTPS origins.
    #[test]
    fn ingest_origin_accepts_https_endpoints() {
        assert_eq!(ingest_origin("ingest.example.com").unwrap(), "https://ingest.example.com");
        assert_eq!(
            ingest_origin("https://ingest.example.com:8443/").unwrap(),
            "https://ingest.example.com:8443"
        );
    }

    /// Discovery must return an origin suitable for sending authenticated
    /// requests.
    #[test]
    fn ingest_origin_rejects_non_https_or_non_origin_endpoints() {
        for endpoint in [
            "",
            "http://ingest.example.com",
            "https://ingest.example.com/api",
            "https://ingest.example.com?region=example",
        ] {
            assert!(matches!(ingest_origin(endpoint), Err(Error::Channel(_))));
        }
    }

    /// Schema creation through SQL and all streaming operations must refer to
    /// the same case-sensitive objects, even when a name contains a quote.
    #[test]
    fn streaming_urls_quote_database_and_schema_before_percent_encoding() {
        let host = "https://example.com";
        let db = r#"My"Db"#;
        let schema = r#"Public_etl_benchmarks_a"/b"#;
        let table = "PUBLIC_ORDERS";
        let channel = "etl_MyDb_ch0";

        let pipe = "databases/%22My%22%22Db%22/schemas/%22Public_etl_benchmarks_a%22%22%2Fb%22/\
                    pipes/PUBLIC_ORDERS-STREAMING";

        assert_eq!(
            channel_url(host, db, schema, table, channel).unwrap(),
            format!("{host}/v2/streaming/{pipe}/channels/{channel}")
        );
        assert_eq!(
            insert_url(host, db, schema, table, channel).unwrap(),
            format!("{host}/v2/streaming/data/{pipe}/channels/{channel}/rows")
        );
        assert_eq!(
            channel_status_url(host, db, schema, table).unwrap(),
            format!("{host}/v2/streaming/{pipe}:bulk-channel-status")
        );
    }

    /// Every identifier stays in its own segment after reqwest parses the URL.
    #[test]
    fn streaming_urls_preserve_identifier_segments() {
        let cases = [
            ("MixedCase", "MixedCase"),
            ("plain_A-1.~", "plain_A-1.~"),
            ("a?b", "a%3Fb"),
            ("a#b", "a%23b"),
            ("a/b", "a%2Fb"),
            (r"a\b", "a%5Cb"),
            ("a%b", "a%25b"),
            ("a%2Fb", "a%252Fb"),
            ("a%252Fb", "a%25252Fb"),
            ("%2E%2E", "%252E%252E"),
            (" a b ", "%20a%20b%20"),
            ("café", "caf%C3%A9"),
            ("a\t\n\rb", "a%09%0A%0Db"),
            ("a:bulk-channel-status", "a%3Abulk-channel-status"),
            ("a+b", "a%2Bb"),
        ];
        let http = reqwest::Client::new();
        for (identifier, encoded) in cases {
            for position in 0..4 {
                let mut names = ["DB", "SCHEMA", "TABLE", "CHANNEL"];
                names[position] = identifier;
                let [database, schema, table, channel] = names;
                let mut expected = ["DB", "SCHEMA", "TABLE", "CHANNEL"];
                expected[position] = encoded;
                let [db_path, schema_path, table_path, channel_path] = expected;
                let pipe_path = format!(
                    "databases/%22{db_path}%22/schemas/%22{schema_path}%22/pipes/\
                     {table_path}-STREAMING"
                );
                let channel_path = format!("{pipe_path}/channels/{channel_path}");
                let cases = [
                    (
                        reqwest::Method::PUT,
                        channel_url("https://example.com", database, schema, table, channel),
                        format!("/v2/streaming/{channel_path}"),
                    ),
                    (
                        reqwest::Method::DELETE,
                        channel_url("https://example.com", database, schema, table, channel),
                        format!("/v2/streaming/{channel_path}"),
                    ),
                    (
                        reqwest::Method::POST,
                        insert_url("https://example.com", database, schema, table, channel),
                        format!("/v2/streaming/data/{channel_path}/rows"),
                    ),
                    (
                        reqwest::Method::POST,
                        channel_status_url("https://example.com", database, schema, table),
                        format!("/v2/streaming/{pipe_path}:bulk-channel-status"),
                    ),
                ];
                for (method, url, expected_path) in cases {
                    let request = http.request(method, url.unwrap()).build().unwrap();
                    assert_eq!(request.url().path(), expected_path);
                    assert_eq!(request.url().query(), None);
                    assert_eq!(request.url().fragment(), None);
                }
            }
        }
    }

    /// Dot-only components fail locally instead of changing the endpoint path.
    #[test]
    fn streaming_urls_reject_unrepresentable_dot_segments() {
        for dot in [".", ".."] {
            for (database, schema, channel) in
                [(dot, "SCHEMA", "CHANNEL"), ("DB", dot, "CHANNEL"), ("DB", "SCHEMA", dot)]
            {
                for result in [
                    channel_url("https://example.com", database, schema, "TABLE", channel),
                    insert_url("https://example.com", database, schema, "TABLE", channel),
                ] {
                    let error = result.unwrap_err();
                    assert!(matches!(error, Error::Encoding(_)));
                    assert_eq!(error.retryability(), Retryability::Permanent);
                }
            }
            for (database, schema) in [(dot, "SCHEMA"), ("DB", dot)] {
                let error = channel_status_url("https://example.com", database, schema, "TABLE")
                    .unwrap_err();
                assert!(matches!(error, Error::Encoding(_)));
            }

            // The pipe suffix makes a dot-only table name representable.
            let url = channel_url("https://example.com", "DB", "SCHEMA", dot, "CHANNEL").unwrap();
            let url = reqwest::Url::parse(&url).unwrap();
            assert_eq!(
                url.path(),
                format!(
                    "/v2/streaming/databases/%22DB%22/schemas/%22SCHEMA%22/pipes/{dot}-STREAMING/\
                     channels/CHANNEL"
                )
            );
        }
    }

    /// Percent-encoded identifiers do not consume or re-encode insert tokens.
    #[test]
    fn streaming_insert_url_preserves_query_parameters() {
        let url =
            insert_url("https://example.com", "DB?", "SCHEMA#", "TABLE/", "CHANNEL%2F").unwrap();
        let params = [
            ("continuationToken", "placeholder-token?/#% +"),
            ("startOffsetToken", "000000000000000a/0000000000000001"),
            ("endOffsetToken", "000000000000000a/0000000000000002"),
        ];
        let request = reqwest::Client::new().post(url).query(&params).build().unwrap();
        assert_eq!(
            request.url().path(),
            "/v2/streaming/data/databases/%22DB%3F%22/schemas/%22SCHEMA%23%22/pipes/TABLE%\
             2F-STREAMING/channels/CHANNEL%252F/rows"
        );
        assert_eq!(request.url().fragment(), None);
        assert_eq!(
            request.url().query_pairs().collect::<Vec<_>>(),
            params.map(|(key, value)| (key.into(), value.into())).to_vec()
        );
    }

    /// A rejected token is refreshed, and the request is resent once.
    #[tokio::test]
    async fn rejected_token_is_refreshed_and_resent_once() {
        let (url, server) = serve_responses(vec![(401, "{}"), (200, "{}")]).await;
        let auth = CountingTokenProvider::default();
        let http = Client::builder().no_proxy().build().unwrap();

        let response =
            send_authenticated(&auth, |token| http.get(&url).bearer_auth(token)).await.unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(server.await.unwrap(), vec!["token-0", "token-1"]);
    }

    /// A token rejected again after one refresh, by a 401 or an expired-token
    /// status, is a permanent error.
    #[tokio::test]
    async fn token_rejected_after_refresh_is_permanent() {
        // Snowflake's response body uses status code 3 for expired tokens.
        let (url, server) = serve_responses(vec![(400, r#"{"status_code":3}"#), (401, "{}")]).await;
        let auth = CountingTokenProvider::default();
        let http = Client::builder().no_proxy().build().unwrap();

        let error =
            send_authenticated(&auth, |token| http.get(&url).bearer_auth(token)).await.unwrap_err();

        assert_eq!(error.retryability(), Retryability::Permanent);
        assert_eq!(server.await.unwrap(), vec!["token-0", "token-1"]);
        assert_eq!(auth.invalidations(), 2);
    }

    /// Hostname discovery refreshes a rejected token once, and reports a
    /// second rejection.
    #[tokio::test]
    async fn hostname_discovery_refreshes_rejected_token_once() {
        for (second_status, second_body) in [(200, "ingest.example.com"), (401, "{}")] {
            let (url, server) =
                serve_responses(vec![(401, "{}"), (second_status, second_body)]).await;
            let auth = Arc::new(CountingTokenProvider::default());
            let stream = RestStreamClient::new(
                url,
                Arc::clone(&auth),
                Client::builder().no_proxy().build().unwrap(),
            );

            let discovered = stream.discover_ingest_host().await;

            match second_status {
                200 => assert_eq!(discovered.unwrap(), "https://ingest.example.com"),
                _ => assert!(matches!(
                    discovered,
                    Err(Error::HttpStatus { status: StatusCode::UNAUTHORIZED, .. })
                )),
            }
            assert_eq!(server.await.unwrap(), vec!["token-0", "token-1"]);
            assert_eq!(auth.invalidations(), 1);
        }
    }

    /// A removed channel starts its next incarnation with a fresh token, but
    /// a refused drop keeps the current token.
    #[tokio::test]
    async fn dropped_channel_refreshes_token_before_reopen() {
        let open_response = r#"{
            "next_continuation_token":"placeholder-token",
            "channel_status":{
                "channel_status_code":"SUCCESS",
                "created_on_ms":1,
                "rows_inserted":0,
                "rows_parsed":0,
                "rows_error_count":0
            }
        }"#;
        for (status, body, expected_token) in [
            (200, "{}", "token-1"),
            (404, "{}", "token-1"),
            (409, r#"{"code":"ERR_CHANNEL_HAS_UNCOMMITTED_DATA"}"#, "token-0"),
        ] {
            let (url, server) = serve_responses(vec![(status, body), (200, open_response)]).await;
            let auth = Arc::new(CountingTokenProvider::default());
            let stream = RestStreamClient::new(
                url.clone(),
                auth,
                Client::builder().no_proxy().build().unwrap(),
            );
            stream.ingest_host.set(url).unwrap();

            let dropped = stream.drop_channel("DB", "SCHEMA", "TABLE", "CHANNEL").await;
            match status {
                200 => dropped.unwrap(),
                404 => {
                    assert!(matches!(
                        dropped,
                        Err(Error::Snowpipe(SnowpipeError::ChannelNotFound))
                    ));
                }
                409 => assert!(matches!(
                    dropped,
                    Err(Error::Snowpipe(SnowpipeError::ChannelHasUncommittedRows))
                )),
                _ => unreachable!(),
            }
            stream.open_channel("DB", "SCHEMA", "TABLE", "CHANNEL", None).await.unwrap();
            assert_eq!(server.await.unwrap(), vec!["token-0", expected_token]);
        }
    }

    #[test]
    fn open_channel_request_serializes_optional_offset() {
        let without_offset = serde_json::to_value(ChannelLifecycleRequest::new(None)).unwrap();
        assert_eq!(without_offset, json!({ "fail_on_uncommitted_rows": true }));

        let offset: OffsetToken = "000000000000000a/0000000000000002".parse().unwrap();
        let with_offset =
            serde_json::to_value(ChannelLifecycleRequest::new(Some(&offset))).unwrap();
        assert_eq!(
            with_offset,
            json!({
                "offset_token": "000000000000000a/0000000000000002",
                "fail_on_uncommitted_rows": true,
            })
        );
    }

    #[test]
    fn ndjson_formatting() {
        let cols = [
            ColumnSchema::new("id".into(), Type::INT4, -1, 1, true),
            ColumnSchema::new("name".into(), Type::TEXT, -1, 2, true),
        ];

        let mut buf = Vec::new();
        serialize_row(
            &mut buf,
            &cols,
            &TableRow::new(vec![Cell::I32(1), Cell::String("Alice".into())]),
            CdcMeta::new(CdcOperation::Insert, "0"),
        )
        .unwrap();
        serialize_row(
            &mut buf,
            &cols,
            &TableRow::new(vec![Cell::I32(2), Cell::String("Bob".into())]),
            CdcMeta::new(CdcOperation::Insert, "0"),
        )
        .unwrap();

        let text = std::str::from_utf8(&buf).unwrap();
        let lines: Vec<&str> = text.trim_end().split('\n').collect();
        assert_eq!(lines.len(), 2);

        let row0: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(row0["id"], 1);
        assert_eq!(row0["name"], "Alice");

        let row1: serde_json::Value = serde_json::from_str(lines[1]).unwrap();
        assert_eq!(row1["id"], 2);
        assert_eq!(row1["name"], "Bob");
    }

    #[test]
    fn compressed_roundtrip() {
        let cols = [ColumnSchema::new("id".into(), Type::INT4, -1, 1, true)];
        let mut builder = RowBatchBuilder::new(TableId::new(1));
        let completed = builder
            .push_row(
                &cols,
                &TableRow::new(vec![Cell::I32(42)]),
                CdcMeta::new(CdcOperation::Insert, "0"),
                &OffsetToken::zero(),
            )
            .unwrap();
        assert!(completed.is_empty());

        let batch = builder.finish().unwrap().into_iter().next().unwrap();
        assert!(batch.size() > 0);

        let decompressed = zstd::decode_all(batch.bytes().as_ref()).unwrap();
        let text = String::from_utf8(decompressed).unwrap();
        let line = text.trim();
        let val: serde_json::Value = serde_json::from_str(line).unwrap();
        assert_eq!(val["id"], 42);
    }

    /// Insert retries and token refresh resend the same query and compressed
    /// body.
    #[tokio::test]
    async fn insert_rows_preserves_query_and_body_across_retries() {
        let cols = [ColumnSchema::new("id".into(), Type::INT4, -1, 1, true)];
        let start: OffsetToken = "000000000000000a/0000000000000001".parse().unwrap();
        let end: OffsetToken = "000000000000000a/0000000000000002".parse().unwrap();
        let mut builder = RowBatchBuilder::new(TableId::new(1));

        for (id, offset) in [(1, &start), (2, &end)] {
            let completed = builder
                .push_row(
                    &cols,
                    &TableRow::new(vec![Cell::I32(id)]),
                    CdcMeta::new(CdcOperation::Insert, offset.as_ref()),
                    offset,
                )
                .unwrap();
            assert!(completed.is_empty());
        }

        let batch = builder.finish().unwrap().into_iter().next().unwrap();
        let expected_body = batch.bytes().clone();
        let (url, server) = serve_requests(
            vec![
                (500, "{}".to_owned()),
                (401, "{}".to_owned()),
                (200, r#"{"next_continuation_token":"placeholder-next-token"}"#.to_owned()),
            ],
            move |request, head_end| {
                let head = from_utf8(&request[..head_end]).unwrap();
                let target = head
                    .lines()
                    .next()
                    .unwrap()
                    .strip_prefix("POST ")
                    .unwrap()
                    .strip_suffix(" HTTP/1.1")
                    .unwrap();
                let url = Url::parse(&format!("http://example.com{target}")).unwrap();

                assert_eq!(
                    url.path(),
                    "/v2/streaming/data/databases/%22DB%3F%22/schemas/%22SCHEMA%23%22/pipes/TABLE%\
                     2F-STREAMING/channels/CHANNEL%252F/rows"
                );
                assert_eq!(
                    url.query_pairs().into_owned().collect::<Vec<_>>(),
                    [
                        ("continuationToken", "placeholder-token?/#% +"),
                        ("startOffsetToken", start.as_ref()),
                        ("endOffsetToken", end.as_ref()),
                    ]
                    .map(|(key, value)| (key.to_owned(), value.to_owned()))
                );
                for header in [
                    "user-agent: supabase-etl/0.1.0",
                    "content-type: application/x-ndjson",
                    "content-encoding: zstd",
                ] {
                    assert!(head.lines().any(|line| line.eq_ignore_ascii_case(header)));
                }
                assert_eq!(&request[head_end..], expected_body.as_ref());

                head.lines().find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("authorization: bearer ")
                        .map(str::to_owned)
                })
            },
        )
        .await;
        let auth = Arc::new(CountingTokenProvider::default());
        let stream = RestStreamClient::new(
            url.clone(),
            Arc::clone(&auth),
            Client::builder().no_proxy().build().unwrap(),
        );
        stream.ingest_host.set(url).unwrap();

        let response = stream
            .insert_rows(
                "DB?",
                "SCHEMA#",
                "TABLE/",
                "CHANNEL%2F",
                &batch,
                "placeholder-token?/#% +",
            )
            .await
            .unwrap();

        assert_eq!(response.continuation_token, "placeholder-next-token");
        assert_eq!(server.await.unwrap(), vec!["token-0", "token-0", "token-1"]);
        assert_eq!(auth.invalidations(), 1);
    }

    #[test]
    fn channel_status_parsers_accept_documented_status_fields() {
        // Open Channel has row errors as `rows_error_count` in Snowflake API
        // docs.
        let detail: ChannelStatusDetail = serde_json::from_value(json!({
            "channel_name": "ch0",
            "channel_status_code": "ACTIVE",
            "last_committed_offset_token": "000000000000000a/0000000000000002",
            "created_on_ms": 123,
            "rows_inserted": 12,
            "rows_parsed": 13,
            "rows_error_count": 1,
            "last_error_offset_upper_bound": "000000000000000a/0000000000000003",
            "last_error_message": "row rejected"
        }))
        .unwrap();

        let status = detail.into_channel_status("fallback").unwrap();

        assert_eq!(status.channel, "ch0");
        assert_eq!(status.status_code, "ACTIVE");
        assert_eq!(status.offset_token, Some("000000000000000a/0000000000000002".parse().unwrap()));
        assert_eq!(status.created_on_ms, Some(123));
        assert_eq!(status.rows_inserted, 12);
        assert_eq!(status.rows_parsed, 13);
        assert_eq!(status.rows_error_count, 1);
        assert_eq!(
            status.last_error_offset_upper_bound,
            Some("000000000000000a/0000000000000003".parse().unwrap())
        );
        assert_eq!(status.last_error_message.as_deref(), Some("row rejected"));

        // Bulk Get Channel Status documents the same counter as `rows_errors`.
        let detail: BulkStatusChannel = serde_json::from_value(json!({
            "channel_status_code": "SUCCESS",
            "last_committed_offset_token": "000000000000000a/0000000000000002",
            "rows_inserted": 12,
            "rows_parsed": 13,
            "rows_errors": 2
        }))
        .unwrap();

        let status = detail.into_channel_status("fallback").unwrap();

        assert_eq!(status.channel, "fallback");
        assert_eq!(status.status_code, "SUCCESS");
        assert_eq!(status.created_on_ms, None);
        assert_eq!(status.rows_inserted, 12);
        assert_eq!(status.rows_parsed, 13);
        assert_eq!(status.rows_error_count, 2);
    }

    #[test]
    fn channel_status_parsers_require_correctness_fields() {
        fn assert_required_fields<T: serde::de::DeserializeOwned>(
            fixture: serde_json::Value,
            fields: &[&str],
        ) {
            let parser = std::any::type_name::<T>();
            let parse_error = serde_json::from_value::<T>(fixture.clone()).err();
            assert!(parse_error.is_none(), "parser: {parser}; error: {parse_error:?}");

            for field in fields {
                let mut incomplete = fixture.clone();
                incomplete
                    .as_object_mut()
                    .expect("status fixture should be an object")
                    .remove(*field);

                assert!(
                    serde_json::from_value::<T>(incomplete).is_err(),
                    "{parser}, omitted field: {field}",
                );
            }
        }

        assert_required_fields::<ChannelStatusDetail>(
            json!({
                "channel_status_code": "ACTIVE",
                "created_on_ms": 123,
                "rows_inserted": 0,
                "rows_parsed": 0,
                "rows_error_count": 0,
            }),
            &[
                "channel_status_code",
                "created_on_ms",
                "rows_inserted",
                "rows_parsed",
                "rows_error_count",
            ],
        );

        assert_required_fields::<BulkStatusChannel>(
            json!({
                "channel_status_code": "SUCCESS",
                "rows_inserted": 0,
                "rows_parsed": 0,
                "rows_errors": 0,
            }),
            &["channel_status_code", "rows_inserted", "rows_parsed", "rows_errors"],
        );
    }
}
