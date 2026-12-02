use std::str::from_utf8;

use etl::{
    data::{Cell, TableRow},
    error::Retryability,
    schema::{ColumnSchema, TableId, Type},
};
use reqwest::Url;
use serde_json::json;

use super::*;
use crate::{
    retry::ClassifiedError,
    snowflake::{
        encoding::{CdcMeta, CdcOperation, serialize_row},
        streaming::{OffsetToken, RowBatchBuilder},
        test_server::{CountingTokenProvider, serve_requests, serve_responses},
    },
};

/// Every identifier stays in its own segment after reqwest parses the URL.
#[test]
fn streaming_urls_preserve_identifier_segments() {
    let cases = [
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
            let pipe_path =
                format!("databases/{db_path}/schemas/{schema_path}/pipes/{table_path}-STREAMING");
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
            let error =
                channel_status_url("https://example.com", database, schema, "TABLE").unwrap_err();
            assert!(matches!(error, Error::Encoding(_)));
        }

        // The pipe suffix makes a dot-only table name representable.
        let url = channel_url("https://example.com", "DB", "SCHEMA", dot, "CHANNEL").unwrap();
        let url = reqwest::Url::parse(&url).unwrap();
        assert_eq!(
            url.path(),
            format!(
                "/v2/streaming/databases/DB/schemas/SCHEMA/pipes/{dot}-STREAMING/channels/CHANNEL"
            )
        );
    }
}

/// Percent-encoded identifiers do not consume or re-encode insert tokens.
#[test]
fn streaming_insert_url_preserves_query_parameters() {
    let url = insert_url("https://example.com", "DB?", "SCHEMA#", "TABLE/", "CHANNEL%2F").unwrap();
    let params = [
        ("continuationToken", "placeholder-token?/#% +"),
        ("startOffsetToken", "000000000000000a/0000000000000001"),
        ("endOffsetToken", "000000000000000a/0000000000000002"),
    ];
    let request = reqwest::Client::new().post(url).query(&params).build().unwrap();
    assert_eq!(
        request.url().path(),
        "/v2/streaming/data/databases/DB%3F/schemas/SCHEMA%23/pipes/TABLE%2F-STREAMING/channels/\
         CHANNEL%252F/rows"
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
    // GIVEN: Snowflake rejects the first token and accepts the next
    // request.
    let (url, server) = serve_responses(vec![(401, "{}"), (200, "{}")]).await;
    let auth = CountingTokenProvider::default();
    let http = Client::builder().no_proxy().build().unwrap();

    // WHEN: one request is sent.
    let response =
        send_authenticated(&auth, |token| http.get(&url).bearer_auth(token)).await.unwrap();

    // THEN: it succeeds with the refreshed token.
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(server.await.unwrap(), vec!["token-0", "token-1"]);
}

/// A token rejected again after one refresh, by a 401 or an expired-token
/// status, is a permanent error.
#[tokio::test]
async fn token_rejected_after_refresh_is_permanent() {
    // GIVEN: Snowflake reports an expired token, then rejects the refreshed
    // one.
    let (url, server) = serve_responses(vec![(400, r#"{"status_code":3}"#), (401, "{}")]).await;
    let auth = CountingTokenProvider::default();
    let http = Client::builder().no_proxy().build().unwrap();

    // WHEN: one request is sent.
    let error =
        send_authenticated(&auth, |token| http.get(&url).bearer_auth(token)).await.unwrap_err();

    // THEN: the request was resent once, and the error is permanent.
    assert_eq!(error.retryability(), Retryability::Permanent);
    assert_eq!(server.await.unwrap(), vec!["token-0", "token-1"]);
    assert_eq!(auth.invalidations(), 2);
}

/// Hostname discovery refreshes a rejected token once, and reports a
/// second rejection.
#[tokio::test]
async fn hostname_discovery_refreshes_rejected_token_once() {
    for (second_status, second_body) in [(200, "ingest.example.com"), (401, "{}")] {
        // GIVEN: Snowflake rejects the cached token, then answers the
        // resent request.
        let (url, server) = serve_responses(vec![(401, "{}"), (second_status, second_body)]).await;
        let auth = Arc::new(CountingTokenProvider::default());
        let stream = RestStreamClient::new(
            url,
            Arc::clone(&auth),
            Client::builder().no_proxy().build().unwrap(),
        );

        // WHEN: the ingest host is discovered.
        let discovered = stream.discover_ingest_host().await;

        // THEN: the request was resent once with a fresh token.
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
        let stream =
            RestStreamClient::new(url.clone(), auth, Client::builder().no_proxy().build().unwrap());
        stream.ingest_host.set(url).unwrap();

        let dropped = stream.drop_channel("DB", "SCHEMA", "TABLE", "CHANNEL").await;
        match status {
            200 => dropped.unwrap(),
            404 => {
                assert!(matches!(dropped, Err(Error::Snowpipe(SnowpipeError::ChannelNotFound))));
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
    let with_offset = serde_json::to_value(ChannelLifecycleRequest::new(Some(&offset))).unwrap();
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
                "/v2/streaming/data/databases/DB%3F/schemas/SCHEMA%23/pipes/TABLE%2F-STREAMING/\
                 channels/CHANNEL%252F/rows"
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
                line.to_ascii_lowercase().strip_prefix("authorization: bearer ").map(str::to_owned)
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
        .insert_rows("DB?", "SCHEMA#", "TABLE/", "CHANNEL%2F", &batch, "placeholder-token?/#% +")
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
            incomplete.as_object_mut().expect("status fixture should be an object").remove(*field);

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
