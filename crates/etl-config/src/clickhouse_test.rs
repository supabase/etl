use super::*;

/// Asserts that `value` is rejected as `expected` without echoing any part
/// of the placeholder credentials.
fn assert_rejected(value: &str, expected: fn(&ParseClickHouseUrlError) -> bool) {
    let err = value.parse::<ClickHouseUrl>().unwrap_err();
    assert!(expected(&err), "{value}: {err:?}");

    let message = err.to_string();
    assert!(!message.contains("alice"), "{value}");
    assert!(!message.contains("s3cr3t"), "{value}");
}

#[test]
fn accepts_http_and_https_endpoints() {
    for value in
        ["http://localhost:8123", "https://clickhouse.example:8443/proxy", "http://[::1]:8123"]
    {
        assert!(value.parse::<ClickHouseUrl>().is_ok(), "{value}");
    }
}

#[test]
fn rejects_userinfo() {
    for value in [
        "https://alice:s3cr3t@clickhouse.example:8443",
        "https://alice@clickhouse.example:8443",
        "https://:s3cr3t@clickhouse.example:8443",
    ] {
        assert_rejected(value, |err| matches!(err, ParseClickHouseUrlError::EmbeddedCredentials));
    }
}

#[test]
fn rejects_any_query_or_fragment() {
    for value in [
        "https://clickhouse.example:8443/?password=s3cr3t",
        "https://clickhouse.example:8443?user=alice",
        "https://clickhouse.example:8443/?database=analytics",
        "https://clickhouse.example:8443/?",
        "https://clickhouse.example:8443/#s3cr3t",
    ] {
        assert_rejected(value, |err| matches!(err, ParseClickHouseUrlError::QueryOrFragment));
    }
}

#[test]
fn rejects_non_http_schemes_without_echoing_them() {
    // Without `//`, the text before the first `:` parses as the scheme, so
    // a scheme-less value with userinfo must not have its scheme echoed.
    for value in [
        "tcp://clickhouse.example:9000",
        "clickhouse.example:8123",
        "alice:s3cr3t@clickhouse.example:8443",
    ] {
        assert_rejected(value, |err| matches!(err, ParseClickHouseUrlError::UnsupportedScheme));
    }
}

#[test]
fn rejects_malformed_values() {
    for value in ["", "http://", "http://exa mple"] {
        assert_rejected(value, |err| matches!(err, ParseClickHouseUrlError::Parse(_)));
    }
}
