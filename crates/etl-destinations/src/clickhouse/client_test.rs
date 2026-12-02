use etl::{
    data::Cell,
    schema::{ColumnSchema, Type},
};
use rand::Rng;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::Instant as TokioInstant,
};

use super::*;
use crate::clickhouse::encoding::CdcColumns;

/// Bytes a slow fake server reads per read call.
const SLOW_SERVER_READ_BYTES: usize = 64 * 1024;

/// Pause after each read, so the fake server takes in about 8 MiB/s.
const SLOW_SERVER_READ_PAUSE: Duration = Duration::from_millis(8);

/// Accepts one INSERT, reads its body slowly, and answers 200 once the
/// chunked body ends.
async fn serve_slow_insert(listener: TcpListener) {
    let (mut socket, _) = listener.accept().await.unwrap();
    let mut received = Vec::new();
    let mut buf = vec![0; SLOW_SERVER_READ_BYTES];
    loop {
        let read = socket.read(&mut buf).await.unwrap();
        if read == 0 {
            return;
        }
        received.extend_from_slice(&buf[..read]);
        if received.ends_with(b"0\r\n\r\n") {
            break;
        }
        tokio::time::sleep(SLOW_SERVER_READ_PAUSE).await;
    }
    socket.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n").await.unwrap();
}

/// The insert timeout bounds a whole statement, not each chunk: a server
/// that keeps reading slowly cannot hold one statement past the budget.
#[tokio::test]
async fn insert_timeout_bounds_whole_statement_with_slow_body() {
    // GIVEN: a server that reads about 8 MiB/s, so no single network
    // step waits long, and a 16 MiB statement that takes ~2 s to upload.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
    let server = tokio::spawn(serve_slow_insert(listener));
    let config = ClickHouseClientConfig {
        insert_timeout: Duration::from_secs(1),
        client_timeout_epsilon: Duration::ZERO,
        ..Default::default()
    };
    let client = ClickHouseClient::new(url, "default", None, "default", config);
    let layout = RowBinaryLayout::new(&[
        ClickHouseTableColumn { name: "payload".to_owned(), type_name: "String".to_owned() },
        ClickHouseTableColumn { name: "cdc_operation".to_owned(), type_name: "String".to_owned() },
        ClickHouseTableColumn { name: "cdc_lsn".to_owned(), type_name: "UInt64".to_owned() },
        ClickHouseTableColumn { name: "cdc_tx_ordinal".to_owned(), type_name: "UInt64".to_owned() },
    ]);
    // Random text keeps LZ4 from shrinking the body below the chunk size.
    let mut rng = rand::rng();
    let rows = (0..4096)
        .map(|_| {
            let mut bytes = vec![0u8; 4096];
            rng.fill(&mut bytes[..]);
            let text = bytes.iter().map(|byte| char::from(b'0' + byte % 64)).collect();
            ClickHouseRow {
                cells: vec![Cell::String(text)],
                cdc: CdcColumns::MergeTree { operation: "INSERT", commit_lsn: 1, tx_ordinal: 1 },
            }
        })
        .collect();

    // WHEN: the rows are inserted as one statement.
    let started = Instant::now();
    let error =
        client.insert_rows("events", rows, &layout, u64::MAX, None, "cdc").await.unwrap_err().error;

    // THEN: the statement times out near the budget instead of finishing
    // the ~2 s upload.
    assert_eq!(error.kind(), ErrorKind::DestinationTimeout);
    assert!(started.elapsed() < Duration::from_secs(3));
    server.abort();
}

/// Redaction preserves retry and layout classification without retaining
/// row values.
#[tokio::test]
async fn clickhouse_response_errors_omit_source_values() {
    for message in [
        "Code: 117. DB::Exception: placeholder-source-value",
        "Code: 241. DB::Exception: placeholder-source-value",
        "503 placeholder-source-value",
        "Bad Gateway",
        "<html><title>502 Bad Gateway</title>placeholder-source-value</html>",
        "placeholder-source-value",
    ] {
        let raw = clickhouse::error::Error::BadResponse(message.to_owned());
        let expected_retryability = raw.retryability();
        let expected_layout_rejection = is_insert_layout_rejection(&raw);

        let redacted = redact_clickhouse_error(raw);

        assert_eq!(redacted.retryability(), expected_retryability);
        assert_eq!(is_insert_layout_rejection(&redacted), expected_layout_rejection);

        let error = timeout_call(
            ClickHouseOperationKind::Insert,
            &ClickHouseClientConfig::default(),
            None,
            async { Err::<(), _>(redacted) },
        )
        .await
        .unwrap_err();

        assert!(!error.to_string().contains("placeholder-source-value"));
        assert!(!format!("{error:?}").contains("placeholder-source-value"));
    }
}

/// Redaction keeps the HTTP status of a proxy error body, so operators can
/// still tell a gateway failure from an unexplained rejection.
#[test]
fn redacted_proxy_errors_keep_their_status() {
    for (message, expected) in [
        ("Bad Gateway", "bad response: 502 Response body omitted"),
        ("<h1>504 Gateway Timeout</h1>", "bad response: 504 Response body omitted"),
        ("placeholder-source-value", "bad response: Response body omitted"),
    ] {
        let raw = clickhouse::error::Error::BadResponse(message.to_owned());

        assert_eq!(redact_clickhouse_error(raw).to_string(), expected);
    }
}

fn column_schema(name: &str) -> ColumnSchema {
    ColumnSchema {
        missing_value_expression: None,
        name: name.to_owned(),
        typ: Type::INT4,
        modifier: -1,
        ordinal_position: 1,
        primary_key_ordinal_position: Some(1),
        nullable: false,
        default_expression: None,
    }
}

#[test]
fn add_column_sql_quotes_identifiers() {
    let column = column_schema("new\"column");
    let sql = build_add_column_sql("table\"name", &column, Some("old\"column"), true);

    assert_eq!(
        sql,
        "ALTER TABLE \"table\\\"name\" ADD COLUMN IF NOT EXISTS \"new\\\"column\" Nullable(Int32) \
         AFTER \"old\\\"column\""
    );
}

#[test]
fn add_column_sql_uses_first_when_anchor_is_none() {
    let column = column_schema("only_col");
    let sql = build_add_column_sql("test_table", &column, None, true);

    assert_eq!(
        sql,
        "ALTER TABLE \"test_table\" ADD COLUMN IF NOT EXISTS \"only_col\" Nullable(Int32) FIRST"
    );
}

#[test]
fn add_column_sql_includes_supported_default() {
    let column = ColumnSchema::new("score".to_owned(), Type::INT4, -1, 1, false)
        .with_primary_key(1)
        .with_default_expression("42".to_owned());
    let sql = build_add_column_sql("test_table", &column, Some("id"), true);

    assert_eq!(
        sql,
        "ALTER TABLE \"test_table\" ADD COLUMN IF NOT EXISTS \"score\" Nullable(Int32) DEFAULT 42 \
         AFTER \"id\""
    );
}

#[test]
fn add_column_sql_can_preserve_not_null_with_supported_default() {
    let column = ColumnSchema::new("score".to_owned(), Type::INT4, -1, 1, false)
        .with_default_expression("42".to_owned());
    let sql = build_add_column_sql("test_table", &column, Some("id"), false);

    assert_eq!(
        sql,
        "ALTER TABLE \"test_table\" ADD COLUMN IF NOT EXISTS \"score\" Int32 DEFAULT 42 AFTER \
         \"id\""
    );
}

#[test]
fn drop_not_null_sql_uses_actual_type_and_waits_for_mutation() {
    assert_eq!(
        build_drop_not_null_sql("table\"name", "old\"column", "Int32").as_deref(),
        Some(
            "ALTER TABLE \"table\\\"name\" MODIFY COLUMN \"old\\\"column\" Nullable(Int32) \
             SETTINGS mutations_sync = 2"
        )
    );
    assert_eq!(build_drop_not_null_sql("test_table", "value", "Nullable(Int32)"), None);
    // ClickHouse rejects Nullable(Array(...)), so arrays are left as they
    // are.
    assert_eq!(build_drop_not_null_sql("test_table", "tags", "Array(Nullable(Int32))"), None);
}

#[test]
fn drop_column_sql_quotes_identifiers() {
    let sql = build_drop_column_sql("table\"name", "old\"column");

    assert_eq!(sql, "ALTER TABLE \"table\\\"name\" DROP COLUMN IF EXISTS \"old\\\"column\"");
}

#[test]
fn rename_column_sql_quotes_identifiers() {
    let sql = build_rename_column_sql("table\"name", "old\"column", "new\"column");

    assert_eq!(
        sql,
        "ALTER TABLE \"table\\\"name\" RENAME COLUMN IF EXISTS \"old\\\"column\" TO \
         \"new\\\"column\""
    );
}

#[test]
fn truncate_table_sql_quotes_identifiers() {
    let sql = build_truncate_table_sql("table\"name");

    assert_eq!(sql, "TRUNCATE TABLE IF EXISTS \"table\\\"name\"");
}

#[test]
fn drop_table_sql_quotes_identifiers() {
    let sql = build_drop_table_sql("table\"name");

    assert_eq!(sql, "DROP TABLE IF EXISTS \"table\\\"name\"");
}

/// The insert header lists every column name, then every type, matching
/// the quoted column list.
#[test]
fn row_binary_layout_lists_names_before_types() {
    // GIVEN: an identifier that needs quoting and a nullable column.
    let columns = [
        ClickHouseTableColumn { name: "id".to_owned(), type_name: "Int64".to_owned() },
        ClickHouseTableColumn {
            name: "na\"me".to_owned(),
            type_name: "Nullable(String)".to_owned(),
        },
    ];

    // WHEN: the layout is built.
    let layout = RowBinaryLayout::new(&columns);

    // THEN: the SQL, header bytes, and column encodings follow column
    // order.
    assert_eq!(
        build_insert_rows_sql("table\"name", &layout),
        "INSERT INTO \"table\\\"name\" (\"id\", \"na\\\"me\") FORMAT RowBinaryWithNamesAndTypes"
    );
    assert_eq!(
        layout.header,
        [&[2, 2][..], b"id", &[5], b"na\"me", &[5], b"Int64", &[16], b"Nullable(String)",].concat()
    );
    assert_eq!(layout.column_encodings(), [ColumnEncoding::Required, ColumnEncoding::Nullable]);
}

/// The client timeout is the server timeout plus the configured epsilon.
#[test]
fn client_timeout_adds_epsilon_to_server_timeout() {
    // GIVEN: a config with a custom server timeout and epsilon.
    let config = ClickHouseClientConfig {
        connectivity_check_timeout: Duration::from_secs(10),
        client_timeout_epsilon: Duration::from_secs(3),
        ..Default::default()
    };

    // WHEN: the client timeout is queried.
    // THEN: it adds the epsilon to the server timeout.
    assert_eq!(
        config.client_timeout_for(ClickHouseOperationKind::ConnectivityCheck),
        Duration::from_secs(13)
    );

    // GIVEN: a zero server timeout.
    let config = ClickHouseClientConfig {
        connectivity_check_timeout: Duration::ZERO,
        client_timeout_epsilon: Duration::from_secs(3),
        ..Default::default()
    };

    // THEN: the client timeout is the epsilon alone.
    assert_eq!(
        config.client_timeout_for(ClickHouseOperationKind::ConnectivityCheck),
        Duration::from_secs(3)
    );
}

/// Operation kinds display the names interpolated into error messages by
/// `timeout_call`.
#[test]
fn operation_kind_display_matches_error_messages() {
    // GIVEN: each operation kind.
    // WHEN: it is displayed.
    // THEN: it renders the human-readable operation name.
    assert_eq!(ClickHouseOperationKind::ConnectivityCheck.to_string(), "connectivity check");
    assert_eq!(ClickHouseOperationKind::SchemaQuery.to_string(), "schema query");
    assert_eq!(ClickHouseOperationKind::Ddl.to_string(), "DDL");
    assert_eq!(ClickHouseOperationKind::Insert.to_string(), "insert");
}

/// A missed deadline returns `DestinationTimeout` with the operation in the
/// detail.
#[tokio::test(start_paused = true)]
async fn timeout_call_returns_destination_timeout_on_deadline() {
    // GIVEN: a future that never resolves. Tokio's paused clock advances
    // virtual time when all tasks are stalled, so the timeout fires
    // immediately in wall-clock terms.
    let config = ClickHouseClientConfig {
        connectivity_check_timeout: Duration::from_millis(10),
        client_timeout_epsilon: Duration::from_millis(3),
        ..Default::default()
    };
    let never = std::future::pending::<Result<(), clickhouse::error::Error>>();

    // WHEN: the call is awaited.
    let started = TokioInstant::now();
    let err = timeout_call(ClickHouseOperationKind::ConnectivityCheck, &config, None, never)
        .await
        .unwrap_err();

    // THEN: the configured timeout fires and names the operation.
    assert_eq!(started.elapsed(), Duration::from_millis(13));
    assert_eq!(err.kind(), ErrorKind::DestinationTimeout);
    assert!(
        err.detail().is_some_and(|d| d.contains("connectivity check") && d.contains("timed out")),
        "unexpected detail: {:?}",
        err.detail()
    );
}

/// A missed deadline keeps the caller's context in the error detail.
#[tokio::test(start_paused = true)]
async fn timeout_call_appends_context_to_detail() {
    // GIVEN: a never-resolving future and a context string.
    let config = ClickHouseClientConfig::default();
    let never = std::future::pending::<Result<(), clickhouse::error::Error>>();

    // WHEN: the deadline fires.
    let err = timeout_call(ClickHouseOperationKind::Insert, &config, Some("table: users"), never)
        .await
        .unwrap_err();

    // THEN: the detail contains the context.
    assert!(
        err.detail().is_some_and(|d| d.contains("table: users")),
        "unexpected detail: {:?}",
        err.detail()
    );
}

/// An inner ClickHouse error maps to the operation's failed kind.
#[tokio::test(start_paused = true)]
async fn timeout_call_propagates_inner_error() {
    // GIVEN: a future that fails before the deadline.
    let config = ClickHouseClientConfig::default();
    let fut = async { Err::<(), _>(clickhouse::error::Error::NotEnoughData) };

    // WHEN: the call is awaited without context.
    let err =
        timeout_call(ClickHouseOperationKind::SchemaQuery, &config, None, fut).await.unwrap_err();

    // THEN: the error has the failed kind and names the operation.
    assert_eq!(err.kind(), ErrorKind::DestinationQueryFailed);
    assert!(
        err.detail().is_some_and(|d| d.contains("schema query") && d.contains("failed")),
        "unexpected detail: {:?}",
        err.detail()
    );
}

/// A successful future passes its value through unchanged.
#[tokio::test(start_paused = true)]
async fn timeout_call_passes_through_success() {
    // GIVEN: a future that resolves before the deadline.
    let config = ClickHouseClientConfig::default();
    let fut = async { Ok::<u32, clickhouse::error::Error>(42) };

    // WHEN: the call is awaited.
    let value = timeout_call(ClickHouseOperationKind::Insert, &config, None, fut).await.unwrap();

    // THEN: the inner value is returned.
    assert_eq!(value, 42);
}

/// An inner ClickHouse error keeps the context and its source.
#[tokio::test(start_paused = true)]
async fn timeout_call_inner_error_includes_context() {
    use std::error::Error as _;

    // GIVEN: a failing future and a context string.
    let config = ClickHouseClientConfig::default();
    let fut = async { Err::<(), _>(clickhouse::error::Error::NotEnoughData) };

    // WHEN: the call is awaited.
    let err = timeout_call(ClickHouseOperationKind::Insert, &config, Some("table: users"), fut)
        .await
        .unwrap_err();

    // THEN: the error has the failed kind, the context, and the source.
    assert_eq!(err.kind(), ErrorKind::DestinationQueryFailed);
    assert!(
        err.detail().is_some_and(|d| d.contains("insert failed") && d.contains("table: users")),
        "unexpected detail: {:?}",
        err.detail()
    );
    assert!(err.source().is_some(), "expected inner clickhouse error to be attached");
}

/// Each operation kind reads its own server timeout from the config.
#[test]
fn server_timeout_per_operation_kind() {
    // GIVEN: a default config.
    let config = ClickHouseClientConfig::default();

    // WHEN: each operation kind's server timeout is queried.
    // THEN: it returns the matching config field.
    assert_eq!(
        config.server_timeout_for(ClickHouseOperationKind::ConnectivityCheck),
        config.connectivity_check_timeout
    );
    assert_eq!(
        config.server_timeout_for(ClickHouseOperationKind::SchemaQuery),
        config.schema_query_timeout
    );
    assert_eq!(config.server_timeout_for(ClickHouseOperationKind::Ddl), config.ddl_timeout);
    assert_eq!(config.server_timeout_for(ClickHouseOperationKind::Insert), config.insert_timeout);
}

/// Lost connections and temporary server errors are retryable; rejected
/// statements and local errors are not.
#[test]
fn clickhouse_errors_classify_retryability() {
    use clickhouse::error::Error;

    let bad_response = |message: &str| Error::BadResponse(message.to_owned());

    // GIVEN: lost connections, temporary server errors, and 5xx statuses.
    // THEN: they are retryable.
    for error in [
        Error::Network("connection reset".into()),
        Error::TimedOut,
        bad_response("Code: 159. DB::Exception: Timeout exceeded. (TIMEOUT_EXCEEDED)"),
        bad_response("Code: 210. DB::NetException: Connection refused. (NETWORK_ERROR)"),
        bad_response("Code: 242. DB::Exception: Table is in readonly mode. (TABLE_IS_READ_ONLY)"),
        bad_response("Code: 999"),
        bad_response("503 Service Unavailable"),
        // A proxy's own error body replaces the status line.
        bad_response("Bad Gateway"),
        bad_response("service unavailable"),
        bad_response("<html><head><title>502 Bad Gateway</title></head></html>"),
    ] {
        assert_eq!(error.retryability(), Retryability::Retryable, "{error}");
    }

    // GIVEN: rejected statements, client-side statuses, and local errors.
    // THEN: they are not retryable.
    for error in [
        bad_response("Code: 36. DB::Exception: Bad arguments. (BAD_ARGUMENTS)"),
        bad_response("Code: 43. DB::Exception: Nested type ... (ILLEGAL_TYPE_OF_ARGUMENT)"),
        bad_response("Code: 60. DB::Exception: Unknown table. (UNKNOWN_TABLE)"),
        bad_response("400 Bad Request"),
        bad_response("Forbidden"),
        bad_response("placeholder Bad Gateway"),
        bad_response("5000 rows"),
        bad_response(""),
        Error::NotEnoughData,
        Error::RowNotFound,
    ] {
        assert_eq!(error.retryability(), Retryability::Permanent, "{error}");
    }
}

/// A connect-time public-address rejection is not retryable, however deeply
/// the connector wraps it, while other connection errors still are.
#[test]
fn public_address_rejection_is_not_retryable() {
    use std::io;

    use clickhouse::error::Error;

    /// Stand-in for a connector error that exposes its cause as `source()`.
    #[derive(Debug, thiserror::Error)]
    #[error("dns error")]
    struct ConnectError(#[source] io::Error);

    let denied = || io::Error::new(io::ErrorKind::PermissionDenied, "non-public IP address");

    // GIVEN: the guard's rejection, bare, behind a `source()` link, and
    // wrapped inside another `io::Error`.
    // THEN: none of them is retryable.
    for error in [
        Error::Network(Box::new(denied())),
        Error::Network(Box::new(ConnectError(denied()))),
        Error::Network(Box::new(io::Error::other(denied()))),
    ] {
        assert_eq!(error.retryability(), Retryability::Permanent, "{error:?}");
    }

    // GIVEN: a refused connection behind the same wrapper.
    // THEN: it is still retryable.
    let refused = io::Error::new(io::ErrorKind::ConnectionRefused, "refused");
    assert_eq!(
        Error::Network(Box::new(ConnectError(refused))).retryability(),
        Retryability::Retryable
    );
}

/// A failed call is classified by its error, not by which call failed: a
/// temporary server error is retryable and a rejected statement is
/// permanent, for DDL and inserts alike.
#[tokio::test(start_paused = true)]
async fn timeout_call_classifies_errors_by_error() {
    async fn failure(op: ClickHouseOperationKind, message: &str) -> EtlError {
        let config = ClickHouseClientConfig::default();
        let error = clickhouse::error::Error::BadResponse(message.to_owned());
        let fut = async move { Err::<(), _>(error) };
        timeout_call(op, &config, None, fut).await.unwrap_err()
    }

    for op in [ClickHouseOperationKind::Ddl, ClickHouseOperationKind::Insert] {
        // GIVEN: a server timeout and a rejected statement.
        // WHEN: each passes through `timeout_call`.
        let timeout = failure(op, "Code: 159. DB::Exception: Timeout exceeded.").await;
        let rejected = failure(op, "Code: 43. DB::Exception: Illegal type.").await;

        // THEN: only the timeout is retryable.
        assert_eq!(timeout.retryability(), Retryability::Retryable, "{op}");
        assert_eq!(rejected.retryability(), Retryability::Permanent, "{op}");
    }
}

/// `floor_secs` renders whole seconds with a floor of `"1"`, so zero and
/// sub-second durations do not disable server-side timeouts.
#[test]
fn floor_secs_floors_at_one_second() {
    // GIVEN: whole, zero, sub-second, and fractional durations.
    // WHEN: each is formatted.
    // THEN: whole seconds at or above 1 pass through unchanged.
    assert_eq!(floor_secs(Duration::from_secs(1)), "1");
    assert_eq!(floor_secs(Duration::from_secs(5)), "5");
    assert_eq!(floor_secs(Duration::from_secs(60)), "60");
    // ZERO is floored to 1 to avoid disabling the server-side timeout.
    assert_eq!(floor_secs(Duration::ZERO), "1");
    // Sub-second values are floored to 1 (would otherwise truncate to 0).
    assert_eq!(floor_secs(Duration::from_nanos(1)), "1");
    assert_eq!(floor_secs(Duration::from_millis(500)), "1");
    assert_eq!(floor_secs(Duration::from_millis(999)), "1");
    // Fractional seconds beyond 1s truncate to whole seconds
    // (Duration::as_secs).
    assert_eq!(floor_secs(Duration::from_millis(1500)), "1");
    assert_eq!(floor_secs(Duration::from_millis(2999)), "2");
}

/// Only a column-list or header rejection counts as a stale insert layout.
#[test]
fn insert_layout_rejection_matches_only_layout_errors() {
    // GIVEN: server rejections of the column list and header.
    let rejections = [
        "Code: 117. DB::Exception: Type of 'id' must be Int64, not Int32: (while reading header). \
         (INCORRECT_DATA)",
        "Code: 16. DB::Exception: No such column nn in table default.t. (NO_SUCH_COLUMN_IN_TABLE)",
        // The crate's fallback when the error body cannot be read.
        "Code: 117",
    ];
    // GIVEN: transient server failures.
    let transient = [
        "Code: 159. DB::Exception: Timeout exceeded: elapsed 1.2 seconds. (TIMEOUT_EXCEEDED)",
        "Code: 210. DB::NetException: I/O error: Broken pipe. (NETWORK_ERROR)",
    ];

    // WHEN: each failure is classified.
    // THEN: only the rejections count.
    let bad_response = |message: &str| clickhouse::error::Error::BadResponse(message.into());
    for message in rejections {
        assert!(is_insert_layout_rejection(&bad_response(message)), "{message}");
    }
    for message in transient {
        assert!(!is_insert_layout_rejection(&bad_response(message)), "{message}");
    }

    // GIVEN: a client-side timeout, which carries no server response.
    // THEN: it does not count.
    assert!(!is_insert_layout_rejection(&clickhouse::error::Error::TimedOut));
}

/// Malformed server messages yield no error code instead of panicking.
#[test]
fn clickhouse_error_code_rejects_malformed_messages() {
    // GIVEN: a server body and the crate's bare header fallback.
    // THEN: both codes are parsed.
    assert_eq!(clickhouse_error_code("Code: 117. DB::Exception: x"), Some(117));
    assert_eq!(clickhouse_error_code("Code: 117"), Some(117));

    // GIVEN: empty, truncated, non-numeric, overflowing, trailing-text, and
    // non-ASCII input.
    // THEN: no code is returned.
    for message in [
        "",
        "Code: ",
        "Code: .",
        "Code: 117 x",
        "Code: abc. x",
        "Code: -1. x",
        "Code: 99999999999. x",
        "Code: 1é7. x",
        "DB::Exception: Code: 117. x",
    ] {
        assert_eq!(clickhouse_error_code(message), None, "{message:?}");
    }
}
