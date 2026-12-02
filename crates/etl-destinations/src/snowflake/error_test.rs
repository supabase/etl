use std::error::Error as _;

use super::*;

/// Unsupported array elements retain their typed cause and stable kind.
#[test]
fn json_array_null_error_is_preserved() {
    let error = Error::NullJsonArrayElement { column_name: "payload".to_owned(), element_index: 2 };
    assert_eq!(error.append_failure_type(), AppendFailureType::Encoding);

    let error = EtlError::from(error);

    assert_eq!(error.kind(), ErrorKind::NullValuesNotSupportedInArrayInDestination);
    assert_eq!(
        error.description(),
        Some("Snowflake cannot preserve SQL NULL elements in JSON arrays")
    );
    assert_eq!(error.retryability(), Retryability::Permanent);
    let source = error.source().unwrap().downcast_ref::<Error>().unwrap();
    assert!(matches!(
        source,
        Error::NullJsonArrayElement { column_name, element_index }
            if column_name == "payload" && *element_index == 2
    ));
}

/// Missing and unexpected columns retain their typed cause and
/// classification.
#[test]
fn table_schema_error_is_preserved() {
    for (source, expected_source) in [
        (
            Error::MissingTableColumn {
                table_name: "events".to_owned(),
                column_name: "id".to_owned(),
            },
            "Snowflake table 'events' is missing column 'id'",
        ),
        (
            Error::UnexpectedTableColumn {
                table_name: "events".to_owned(),
                column_name: "extra".to_owned(),
            },
            "Snowflake table 'events' has unexpected column 'extra'",
        ),
    ] {
        let error = EtlError::from(source);

        assert_eq!(error.kind(), ErrorKind::CorruptedTableSchema);
        assert_eq!(error.description(), Some("Snowflake table schema is incompatible"));
        assert_eq!(error.retryability(), Retryability::Permanent);
        let source = error.source().unwrap().downcast_ref::<Error>().unwrap();
        assert_eq!(source.to_string(), expected_source);
    }
}

#[test]
fn row_too_large_is_an_unsupported_value_with_structural_details() {
    let error = Error::RowTooLarge {
        table_id: etl::schema::TableId::new(42),
        operation: crate::snowflake::CdcOperation::Update,
        column_count: 3,
        serialized_bytes: 13_613_900,
        largest_column: Some(LargestColumn {
            name: "payload".to_owned(),
            serialized_bytes: 13_613_000,
        }),
        compressed_lower_bound: 5_452_596,
        request_limit: 4_194_304,
    };
    assert_eq!(error.append_failure_type(), AppendFailureType::RowTooLarge);
    let source_description = error.to_string();
    assert_eq!(
        source_description,
        "Row for table 42 (update, 3 columns, 13613900 B serialized, largest column payload \
         13613000 B) compresses to at least 5452596 B, over the 4194304 B Snowflake request limit"
    );

    let error = EtlError::from(error);

    assert_eq!(error.kind(), ErrorKind::UnsupportedValueInDestination);
    assert_eq!(error.description(), Some("Snowflake cannot accept a row of this size"));
    assert_eq!(error.retryability(), Retryability::Permanent);
    let source = error.source().unwrap().downcast_ref::<Error>().unwrap();
    assert_eq!(source.to_string(), source_description);
}

#[test]
fn response_errors_are_classified_by_stable_protocol_signals() {
    enum Expected {
        StaleContinuation,
        ChannelHasUncommittedRows,
        ChannelInvalidated,
        ChannelNotFound,
        AuthenticationExpired,
        ApiStatus(u32),
        HttpStatus(StatusCode),
    }

    let cases = [
        (
            "stale channel sequencer",
            StatusCode::BAD_REQUEST,
            r#"{"code":"STALE_CONTINUATION_TOKEN_SEQUENCER","status_code":3}"#,
            Expected::StaleContinuation,
        ),
        (
            "uncommitted rows conflict",
            StatusCode::CONFLICT,
            r#"{"code":"ERR_CHANNEL_HAS_UNCOMMITTED_DATA","status_code":4}"#,
            Expected::ChannelHasUncommittedRows,
        ),
        (
            "other channel conflict",
            StatusCode::CONFLICT,
            r#"{"code":"ERR_CHANNEL_MUST_BE_REOPENED","status_code":3}"#,
            Expected::ChannelInvalidated,
        ),
        (
            "unstructured channel conflict",
            StatusCode::CONFLICT,
            "not JSON",
            Expected::ChannelInvalidated,
        ),
        (
            "missing channel",
            StatusCode::NOT_FOUND,
            r#"{"status_code":3}"#,
            Expected::ChannelNotFound,
        ),
        (
            "expired authentication API status",
            StatusCode::BAD_REQUEST,
            r#"{"status_code":3}"#,
            Expected::AuthenticationExpired,
        ),
        (
            "stale continuation API status",
            StatusCode::BAD_REQUEST,
            r#"{"status_code":4}"#,
            Expected::StaleContinuation,
        ),
        (
            "other API status",
            StatusCode::BAD_REQUEST,
            r#"{"status_code":99}"#,
            Expected::ApiStatus(99),
        ),
        (
            "unstructured HTTP error",
            StatusCode::INTERNAL_SERVER_ERROR,
            "not JSON",
            Expected::HttpStatus(StatusCode::INTERNAL_SERVER_ERROR),
        ),
    ];

    for (case, status, body, expected) in cases {
        let error = SnowpipeError::from_response(status, body.to_owned());
        let matches = match (expected, &error) {
            (Expected::StaleContinuation, SnowpipeError::StaleContinuation)
            | (Expected::ChannelHasUncommittedRows, SnowpipeError::ChannelHasUncommittedRows)
            | (Expected::ChannelInvalidated, SnowpipeError::ChannelInvalidated)
            | (Expected::ChannelNotFound, SnowpipeError::ChannelNotFound)
            | (Expected::AuthenticationExpired, SnowpipeError::AuthenticationExpired) => true,
            (Expected::ApiStatus(expected), SnowpipeError::ApiStatus { status_code, .. }) => {
                expected == *status_code
            }
            (Expected::HttpStatus(expected), SnowpipeError::HttpStatus { status }) => {
                expected == *status
            }
            _ => false,
        };

        assert!(matches, "{case}: {error:?}");
    }
}

/// Transport failures, request timeouts, rate limits, server errors, and
/// transient Snowpipe statuses are retryable. A token that was already
/// refreshed once, a rejected request, and channel errors are not.
#[test]
fn errors_classify_retryability() {
    let http = |status: StatusCode| Error::HttpStatus { status, body: String::new() };
    let api_status = |status_code| {
        Error::Snowpipe(SnowpipeError::ApiStatus { status_code, message: String::new() })
    };

    for error in [
        http(StatusCode::REQUEST_TIMEOUT),
        http(StatusCode::TOO_MANY_REQUESTS),
        http(StatusCode::SERVICE_UNAVAILABLE),
        api_status(1),
        api_status(99),
        Error::Snowpipe(SnowpipeError::HttpStatus { status: StatusCode::BAD_GATEWAY }),
    ] {
        assert_eq!(error.retryability(), Retryability::Retryable, "{error:?}");
    }
    for error in [
        http(StatusCode::UNAUTHORIZED),
        http(StatusCode::BAD_REQUEST),
        api_status(0),
        api_status(2),
        Error::Snowpipe(SnowpipeError::AuthenticationExpired),
        Error::Snowpipe(SnowpipeError::StaleContinuation),
        Error::Auth("expired".to_owned()),
        Error::Sql { statement_handle: None, message: String::new() },
    ] {
        assert_eq!(error.retryability(), Retryability::Permanent, "{error:?}");
    }
}

/// The converted ETL error keeps the Snowflake error as its source and
/// carries its retryability.
#[test]
fn conversion_records_retryability_and_source() {
    let unavailable = EtlError::from(Error::HttpStatus {
        status: StatusCode::SERVICE_UNAVAILABLE,
        body: String::new(),
    });
    let unauthorized =
        EtlError::from(Error::HttpStatus { status: StatusCode::UNAUTHORIZED, body: String::new() });

    assert_eq!(unavailable.kind(), ErrorKind::DestinationError);
    assert_eq!(unavailable.retryability(), Retryability::Retryable);
    assert!(unavailable.source().is_some());
    assert_eq!(unauthorized.retryability(), Retryability::Permanent);

    for (source, kind, description) in [
        (
            Error::UnsupportedIdentity("invalid key".into()),
            ErrorKind::SourceReplicaIdentityError,
            "Snowflake source identity is unsupported",
        ),
        (
            Error::UnsupportedLayout("invalid layout".into()),
            ErrorKind::DestinationLayoutUnsupported,
            "Snowflake CDC layout is unsupported",
        ),
    ] {
        assert_eq!(source.retryability(), Retryability::Permanent);
        let source_description = source.to_string();

        let error = EtlError::from(source);

        assert_eq!(error.kind(), kind);
        assert_eq!(error.description(), Some(description));
        assert_eq!(error.retryability(), Retryability::Permanent);
        let source = error.source().unwrap().downcast_ref::<Error>().unwrap();
        assert_eq!(source.to_string(), source_description);
    }
}

/// Rejected credentials stop for an operator with the destination
/// credentials hint and count as authentication append failures, from
/// both the SQL API and Snowpipe Streaming.
#[test]
fn authentication_failures_convert_to_authentication_errors() {
    for source in [
        Error::Auth("token exchange rejected".to_owned()),
        Error::HttpStatus { status: StatusCode::UNAUTHORIZED, body: String::new() },
        Error::Snowpipe(SnowpipeError::AuthenticationExpired),
        Error::Snowpipe(SnowpipeError::HttpStatus { status: StatusCode::UNAUTHORIZED }),
    ] {
        let description = format!("{source:?}");
        assert_eq!(
            source.append_failure_type(),
            AppendFailureType::Authentication,
            "{description}"
        );
        let error = EtlError::from(source);

        assert_eq!(error.kind(), ErrorKind::DestinationAuthenticationError, "{description}");
        assert_eq!(error.retryability(), Retryability::Permanent, "{description}");
    }

    // Other client errors keep the generic kind and provider label.
    let forbidden = Error::HttpStatus { status: StatusCode::FORBIDDEN, body: String::new() };
    assert_eq!(forbidden.append_failure_type(), AppendFailureType::Provider);
    let forbidden = EtlError::from(forbidden);
    assert_eq!(forbidden.kind(), ErrorKind::DestinationError);
}
