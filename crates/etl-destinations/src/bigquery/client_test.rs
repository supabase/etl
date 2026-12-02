use std::sync::Arc;

use etl::schema::{TableId, TableName, TableSchema};
use gcp_bigquery_client::{
    error::NestedResponseError,
    google::cloud::bigquery::storage::v1::{AppendRowsResponse, append_rows_response},
};

use super::*;

/// A complete credential-shaped fixture containing only placeholders.
const SERVICE_ACCOUNT_DOCUMENT: &str = r#"{
        "type": "service_account",
        "project_id": "placeholder-project",
        "private_key_id": "placeholder-key-id",
        "private_key": "placeholder-private-key\n\"quoted\"",
        "client_email": "service@example.com",
        "client_id": "placeholder-client-id",
        "auth_uri": "https://example.com/auth",
        "token_uri": "https://example.com/token",
        "auth_provider_x509_cert_url": "https://example.com/certs",
        "client_x509_cert_url": "https://example.com/client-certs"
    }"#;

/// Checks every printable error layer without including its text on
/// failure.
fn assert_no_credential_value(error: &(dyn std::error::Error + 'static)) {
    let mut current = Some(error);
    while let Some(error) = current {
        assert!(!error.to_string().contains("placeholder-"));
        assert!(!format!("{error:?}").contains("placeholder-"));
        current = error.source();
    }
}

/// Root strings must not echo a whole double-encoded key or escaped values.
#[test]
fn service_account_parser_hides_rejected_root_strings() {
    for document in [
        serde_json::to_string(SERVICE_ACCOUNT_DOCUMENT).unwrap(),
        r#""placeholder-private-key\n\"quoted\"雪""#.to_owned(),
    ] {
        let error = parse_service_account_key(document.as_bytes()).err().unwrap();
        assert_no_credential_value(&error);
        assert!(error.to_string().contains("invalid type: string"));
        assert!(error.to_string().contains("expected a service-account JSON object"));
        assert!(error.to_string().contains("at line 1 column"));
    }
}

/// Keep actionable parse reasons, position, and the typed JSON error.
#[test]
fn service_account_parser_preserves_json_diagnostics() {
    for (document, reason) in [
        ("", "EOF while parsing a value"),
        ("{}", "missing field `private_key`"),
        (r#"{"private_key":true}"#, "boolean `true`, expected a string"),
        (r#"{"private_key":["placeholder-private-key"]}"#, "sequence, expected a string"),
        (r#"{"private_key":{"value":"placeholder-private-key"}}"#, "map, expected a string"),
        (r#"{"private_key":"placeholder-private-key""#, "EOF while parsing an object"),
        (r#"{"private_key":"placeholder-private-key"#, "EOF while parsing a string"),
        (
            r#"{"private_key":"placeholder-one","private_key":"placeholder-two"}"#,
            "duplicate field `private_key`",
        ),
        (r#"{"private_key":"placeholder-private-key\x"}"#, "invalid escape"),
        (r#"{"private_key":"placeholder-private-key" 雪}"#, "expected `,` or `}`"),
    ] {
        let error = parse_service_account_key(document.as_bytes()).err().unwrap();
        assert_no_credential_value(&error);
        let BQError::InvalidServiceAccountKey(error) = error else { panic!() };
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        let json_error = error.get_ref().unwrap().downcast_ref::<serde_json::Error>().unwrap();
        assert!(json_error.to_string().contains(reason));
        assert!(json_error.line() > 0);
    }
    let invalid_utf8 = b"{\"private_key\":\"placeholder-\xff\"}";
    let error = parse_service_account_key(invalid_utf8).err().unwrap();
    assert_no_credential_value(&error);
    assert!(error.to_string().contains("invalid unicode code point"));
}

/// Non-object documents and trailing input remain recoverable parse errors.
#[test]
fn service_account_parser_rejects_other_document_shapes() {
    for document in
        ["null", "true", "42", "-42", "1.5", "1e400", "[]", "[\"placeholder-private-key\"]"]
    {
        let error = parse_service_account_key(document.as_bytes()).err().unwrap();
        assert_no_credential_value(&error);
        assert!(matches!(error, BQError::InvalidServiceAccountKey(_)));
    }
    let document = format!("{SERVICE_ACCOUNT_DOCUMENT} true");
    let error = parse_service_account_key(document.as_bytes()).err().unwrap();
    assert_no_credential_value(&error);
    assert!(error.to_string().contains("trailing characters"));
}

/// Credential values and ignored extension fields retain SDK semantics.
#[test]
fn service_account_parser_preserves_valid_credentials() {
    let document = SERVICE_ACCOUNT_DOCUMENT.replacen(
        '}',
        &format!(",\"unknown\":{}0{}}}", "[".repeat(150), "]".repeat(150)),
        1,
    );
    let expected = gcp_bigquery_client::yup_oauth2::parse_service_account_key(&document).unwrap();
    let parsed = parse_service_account_key(document.as_bytes()).unwrap();
    assert!(serde_json::to_value(&parsed).unwrap() == serde_json::to_value(expected).unwrap());

    // Reassess this boundary when upgrading the SDK: new field types or
    // Serde attributes could echo rejected credential strings. These typed
    // bindings catch field additions and type changes, not attribute
    // changes.
    let ServiceAccountKey {
        key_type,
        project_id,
        private_key_id,
        private_key,
        client_email,
        client_id,
        auth_uri,
        token_uri,
        auth_provider_x509_cert_url,
        client_x509_cert_url,
    } = parsed;
    let _: Option<String> = key_type;
    let _: Option<String> = project_id;
    let _: Option<String> = private_key_id;
    let _: String = private_key;
    let _: String = client_email;
    let _: Option<String> = client_id;
    let _: Option<String> = auth_uri;
    let _: String = token_uri;
    let _: Option<String> = auth_provider_x509_cert_url;
    let _: Option<String> = client_x509_cert_url;
}

/// Both public constructors reject unsafe documents before authentication.
#[tokio::test]
async fn service_account_constructors_preserve_safe_parse_errors() {
    let document = serde_json::to_string(SERVICE_ACCOUNT_DOCUMENT).unwrap();
    let file = tempfile::NamedTempFile::new().unwrap();
    tokio::fs::write(file.path(), &document).await.unwrap();
    let inline =
        BigQueryClient::new_with_key("placeholder-project".to_owned(), &document, NonZeroU16::MIN)
            .await
            .unwrap_err();
    let from_file = BigQueryClient::new_with_key_path(
        "placeholder-project".to_owned(),
        file.path().to_str().unwrap(),
        NonZeroU16::MIN,
    )
    .await
    .unwrap_err();

    for error in [inline, from_file] {
        assert_no_credential_value(&error);
        assert_eq!(error.kind(), ErrorKind::DestinationAuthenticationError);
        assert_eq!(error.retryability(), Retryability::Permanent);
        assert!(error.to_string().contains("expected a service-account JSON object"));
        assert!(matches!(
            error.source().unwrap().downcast_ref::<BQError>(),
            Some(BQError::InvalidServiceAccountKey(_))
        ));
    }
}

/// The file loader shared by production and test setup preserves
/// credentials.
#[tokio::test]
async fn service_account_file_loader_preserves_valid_credentials() {
    let file = tempfile::NamedTempFile::new().unwrap();
    tokio::fs::write(file.path(), SERVICE_ACCOUNT_DOCUMENT).await.unwrap();
    let key = read_service_account_key(file.path().to_str().unwrap()).await.unwrap();
    assert!(key.private_key == "placeholder-private-key\n\"quoted\"");
}

/// File access failures keep their original typed I/O cause.
#[tokio::test]
async fn service_account_file_constructor_preserves_io_errors() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("missing-key.json");
    let error = BigQueryClient::new_with_key_path(
        "placeholder-project".to_owned(),
        path.to_str().unwrap(),
        NonZeroU16::MIN,
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DestinationAuthenticationError);
    assert_eq!(error.retryability(), Retryability::Permanent);
    let Some(BQError::InvalidServiceAccountKey(source)) =
        error.source().unwrap().downcast_ref::<BQError>()
    else {
        panic!()
    };
    assert_eq!(source.kind(), io::ErrorKind::NotFound);
}

fn replicated_schema_with_identity(table_id: u32, table_name: &str) -> ReplicatedTableSchema {
    ReplicatedTableSchema::all(Arc::new(TableSchema::new(
        TableId::new(table_id),
        TableName::new("public".to_owned(), table_name.to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("tenant_id".to_owned(), Type::TEXT, -1, 2, false),
            ColumnSchema::new("created_at".to_owned(), Type::TIMESTAMPTZ, -1, 3, false),
        ],
    )))
}

fn replicated_schema() -> ReplicatedTableSchema {
    replicated_schema_with_identity(1, "events")
}

fn table_options(
    partition_by: Option<BigQueryPartitionBy>,
    cluster_by: Vec<&str>,
) -> BigQueryTableOptions {
    BigQueryTableOptions {
        table_id: 1,
        partition_by,
        cluster_by: cluster_by.into_iter().map(str::to_owned).collect(),
    }
}

#[test]
fn renders_time_partitioning_and_ordered_clustering() {
    let options = table_options(
        Some(BigQueryPartitionBy::TimeColumn {
            column: "created_at".to_owned(),
            granularity: BigQueryTimePartitionGranularity::Month,
        }),
        vec!["tenant_id", "id"],
    );
    let schema = replicated_schema();

    let sql = create_table_options_sql(Some(&options), &schema).unwrap();

    assert_eq!(
        sql,
        "partition by timestamp_trunc(`created_at`, MONTH) cluster by `tenant_id`, `id`"
    );
}

#[test]
fn table_option_columns_use_destination_mapping() {
    let schema = ReplicatedTableSchema::all(Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "events".to_owned()),
        vec![
            ColumnSchema::new("Record ID".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("Occurred At".to_owned(), Type::TIMESTAMPTZ, -1, 2, false),
            ColumnSchema::new("Tenant Group".to_owned(), Type::TEXT, -1, 3, false),
        ],
    )));
    let options = table_options(
        Some(BigQueryPartitionBy::TimeColumn {
            column: "Occurred At".to_owned(),
            granularity: BigQueryTimePartitionGranularity::Month,
        }),
        vec!["Tenant Group", "Record ID"],
    );

    let sql = create_table_options_sql(Some(&options), &schema).unwrap();

    assert_eq!(
        sql,
        "partition by timestamp_trunc(`occurred at`, MONTH) cluster by `tenant group`, `record id`"
    );
}

#[test]
fn rejects_hour_partitioning_for_date_columns() {
    let schema = ReplicatedTableSchema::all(Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "events".to_owned()),
        vec![ColumnSchema::new("created_on".to_owned(), Type::DATE, -1, 1, false)],
    )));
    let options = table_options(
        Some(BigQueryPartitionBy::TimeColumn {
            column: "created_on".to_owned(),
            granularity: BigQueryTimePartitionGranularity::Hour,
        }),
        vec![],
    );

    let error = create_table_options_sql(Some(&options), &schema).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::ConfigError);
    assert!(error.to_string().contains("does not support hour time partitioning"));
}

#[test]
fn renders_integer_range_and_ingestion_time_partitioning() {
    let range = table_options(
        Some(BigQueryPartitionBy::IntegerRange {
            column: "id".to_owned(),
            start: 0,
            end: 100,
            interval: 10,
        }),
        vec![],
    );
    let schema = replicated_schema();
    assert_eq!(
        create_table_options_sql(Some(&range), &schema).unwrap(),
        "partition by range_bucket(`id`, generate_array(0, 100, 10))"
    );

    let ingestion = table_options(
        Some(BigQueryPartitionBy::IngestionTime {
            granularity: BigQueryTimePartitionGranularity::Hour,
        }),
        vec![],
    );
    assert_eq!(
        create_table_options_sql(Some(&ingestion), &schema).unwrap(),
        "partition by timestamp_trunc(_partitiontime, HOUR)"
    );
}

#[test]
fn renders_partitioning_and_clustering_independently() {
    let schema = replicated_schema();

    let partition_only = table_options(
        Some(BigQueryPartitionBy::IntegerRange {
            column: "id".to_owned(),
            start: 0,
            end: 100,
            interval: 10,
        }),
        vec![],
    );
    assert_eq!(
        create_table_options_sql(Some(&partition_only), &schema).unwrap(),
        "partition by range_bucket(`id`, generate_array(0, 100, 10))"
    );

    let clustering_only = table_options(None, vec!["tenant_id", "id"]);
    assert_eq!(
        create_table_options_sql(Some(&clustering_only), &schema).unwrap(),
        "cluster by `tenant_id`, `id`"
    );

    assert_eq!(create_table_options_sql(None, &schema).unwrap(), "");
}

#[test]
fn table_option_identifiers_cannot_inject_sql() {
    let partition_column = r#"id` ) options(description="injected") --"#;
    let cluster_column = "tenant` cluster by injected --";
    let schema = ReplicatedTableSchema::all(Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "events".to_owned()),
        vec![
            ColumnSchema::new(partition_column.to_owned(), Type::INT8, -1, 1, false)
                .with_primary_key(1),
            ColumnSchema::new(cluster_column.to_owned(), Type::TEXT, -1, 2, false),
        ],
    )));
    let options = table_options(
        Some(BigQueryPartitionBy::IntegerRange {
            column: partition_column.to_owned(),
            start: 0,
            end: 100,
            interval: 10,
        }),
        vec![cluster_column],
    );

    assert_eq!(
        create_table_options_sql(Some(&options), &schema).unwrap(),
        r#"partition by range_bucket(`id\` ) options(description="injected") --`, generate_array(0, 100, 10)) cluster by `tenant\` cluster by injected --`"#
    );
}

#[test]
fn leaves_clustering_column_validation_to_bigquery() {
    let missing_column = table_options(None, vec!["missing"]);
    let schema = replicated_schema();

    assert_eq!(
        create_table_options_sql(Some(&missing_column), &schema).unwrap(),
        "cluster by `missing`"
    );
}

fn successful_append_response() -> AppendRowsResponse {
    AppendRowsResponse {
        updated_schema: None,
        row_errors: Vec::new(),
        write_stream: "projects/test/datasets/test/tables/test/streams/_default".to_owned(),
        response: Some(append_rows_response::Response::AppendResult(
            append_rows_response::AppendResult { offset: None },
        )),
    }
}

#[test]
fn row_error_omits_provider_message() {
    let error = row_error_to_etl_error(RowError {
        index: 7,
        code: RowErrorCode::FieldsError as i32,
        message: "invalid value: customer@example.com".to_owned(),
    });

    assert_eq!(error.description(), Some("BigQuery rejected a row in the append request"));
    assert_eq!(
        error.detail(),
        Some(
            "BigQuery rejected row 7 with code FIELDS_ERROR. The detailed BigQuery message was \
             omitted to avoid exposing source row values."
        )
    );
    assert!(!error.to_string().contains("customer@example.com"));
}

/// Storage Write statuses that BigQuery documents as transient, and schema
/// updates that are still propagating, are retryable; rejected requests,
/// missing permissions, and missing entities are not.
#[test]
fn storage_write_statuses_classify_retryability() {
    for status in [
        tonic::Status::unavailable("Task is overloaded"),
        tonic::Status::deadline_exceeded("Deadline exceeded"),
        tonic::Status::resource_exhausted("Quota exceeded"),
        tonic::Status::invalid_argument("schema_mismatch_extra_fields"),
    ] {
        let message = status.message().to_owned();
        assert_eq!(BQError::from(status).retryability(), Retryability::Retryable, "{message}");
    }
    for status in [
        tonic::Status::invalid_argument("Invalid row"),
        tonic::Status::permission_denied("Permission denied"),
        tonic::Status::not_found("Requested entity was not found"),
    ] {
        let message = status.message().to_owned();
        assert_eq!(BQError::from(status).retryability(), Retryability::Permanent, "{message}");
    }
    assert_eq!(BQError::NoToken.retryability(), Retryability::Permanent);
}

/// The converted ETL error carries the BigQuery error's classification
/// together with its kind.
#[test]
fn bigquery_error_conversion_records_retryability() {
    let unavailable = bq_error_to_etl_error(BQError::from(tonic::Status::unavailable("busy")));
    let rejected = bq_error_to_etl_error(BQError::from(tonic::Status::invalid_argument("bad")));

    assert_eq!(unavailable.kind(), ErrorKind::DestinationError);
    assert_eq!(unavailable.retryability(), Retryability::Retryable);
    assert_eq!(rejected.kind(), ErrorKind::DestinationError);
    assert_eq!(rejected.retryability(), Retryability::Permanent);
}

/// Builds a BigQuery REST error response with one nested `reason`.
fn response_error(code: i64, reason: &str) -> BQError {
    BQError::ResponseError {
        error: ResponseError {
            error: NestedResponseError {
                code,
                errors: vec![[("reason".to_owned(), reason.to_owned())].into_iter().collect()],
                message: "Request failed".to_owned(),
                status: String::new(),
            },
        },
    }
}

/// Rejected credentials and missing IAM grants stop for an operator, each
/// with its own guidance, from both the gRPC and the REST APIs. A 403 for
/// a rate limit or quota is not a missing grant.
#[test]
fn bigquery_access_errors_convert_to_access_kinds() {
    for (error, kind, retryability) in [
        (
            BQError::from(tonic::Status::permission_denied("denied")),
            ErrorKind::PermissionDenied,
            Retryability::Permanent,
        ),
        (
            BQError::from(tonic::Status::unauthenticated("expired")),
            ErrorKind::DestinationAuthenticationError,
            Retryability::Permanent,
        ),
        (response_error(403, "accessDenied"), ErrorKind::PermissionDenied, Retryability::Permanent),
        (
            response_error(401, "authError"),
            ErrorKind::DestinationAuthenticationError,
            Retryability::Permanent,
        ),
        (
            response_error(403, "quotaExceeded"),
            ErrorKind::DestinationQueryFailed,
            Retryability::Permanent,
        ),
        (
            response_error(403, "rateLimitExceeded"),
            ErrorKind::DestinationQueryFailed,
            Retryability::Retryable,
        ),
    ] {
        let description = format!("{error:?}");
        let error = bq_error_to_etl_error(error);

        assert_eq!(error.kind(), kind, "{description}");
        assert_eq!(error.retryability(), retryability, "{description}");
    }
}

#[test]
fn missing_column_default_error_matches_only_absent_default_response() {
    let error = BQError::ResponseError {
        error: ResponseError {
            error: NestedResponseError {
                code: 400,
                errors: vec![
                    [
                        ("reason".to_owned(), "invalid".to_owned()),
                        (
                            "message".to_owned(),
                            "Cannot DROP DEFAULT value from column status which does not have a \
                             DEFAULT value."
                                .to_owned(),
                        ),
                    ]
                    .into_iter()
                    .collect(),
                ],
                message: "Invalid schema change".to_owned(),
                status: "INVALID_ARGUMENT".to_owned(),
            },
        },
    };

    assert!(is_missing_column_default_error(&bq_error_to_etl_error(error)));
    assert!(!is_missing_column_default_error(&bq_error_to_etl_error(BQError::NoDataAvailable)));
}

/// Schema propagation can retry without treating permanent type errors as
/// temporary schema lag.
#[test]
fn schema_update_detail_distinguishes_schema_lag_from_type_errors() {
    for (code, message, retryable) in [
        (Code::InvalidArgument, "schema_mismatch_extra_fields", true),
        (Code::InvalidArgument, "Column is missing in the proto message", true),
        (Code::InvalidArgument, "Incompatible field type: STRING instead of INT64", false),
        (Code::InvalidArgument, "Invalid NUMERIC value", false),
        (Code::InvalidArgument, "Could not deserialize row payload", false),
        (Code::PermissionDenied, "schema_mismatch_extra_fields", false),
    ] {
        let error = BQError::from(tonic::Status::new(code, message));

        assert_eq!(
            retryable_storage_write_schema_update_detail(&error).is_some(),
            retryable,
            "{code}: {message}"
        );
    }
}

/// Structured Storage errors take precedence over message heuristics.
#[test]
fn schema_update_detail_prefers_structured_error_codes() {
    for (code, message, retryable) in [
        (StorageErrorCode::SchemaMismatchExtraFields, "Schema update pending", true),
        (StorageErrorCode::InvalidStreamType, "schema_mismatch_extra_fields", false),
        (StorageErrorCode::KmsPermissionDenied, "extra proto fields", false),
    ] {
        let mut rpc_status = GoogleRpcStatus {
            code: i32::from(Code::InvalidArgument),
            message: message.to_owned(),
            details: vec![Default::default()],
        };
        rpc_status.details[0].type_url =
            format!("type.googleapis.com/{BIGQUERY_STORAGE_ERROR_TYPE_NAME}");
        rpc_status.details[0].value =
            StorageError { code: i32::from(code), ..Default::default() }.encode_to_vec();
        let error = BQError::from(tonic::Status::with_details(
            Code::InvalidArgument,
            message,
            rpc_status.encode_to_vec().into(),
        ));

        assert_eq!(
            retryable_storage_write_schema_update_detail(&error).is_some(),
            retryable,
            "{code:?}"
        );
    }
}

#[test]
fn schema_update_detail_classifies_extra_proto_fields_schema_lag() {
    let error = BQError::from(tonic::Status::invalid_argument(
        "Found incompatible fields: 'id' and/or mismatch fields, extra proto fields: \
         'ddl_col_1_0' extra bq fields: ''",
    ));

    assert!(retryable_storage_write_schema_update_detail(&error).is_some());
}

#[test]
fn process_append_result_reports_schema_propagation_error() {
    let result = process_append_result(AppendResult {
        request_index: 0,
        responses: vec![
            Ok(successful_append_response()),
            Err(tonic::Status::invalid_argument("schema_mismatch_extra_fields")),
        ],
        total_bytes_sent: 128,
        successful_bytes_sent: 0,
    });

    assert!(matches!(result, AppendRequestProcessResult::RequestError { .. }));
}

#[test]
fn process_append_result_reports_success_without_row_errors() {
    let response = successful_append_response();
    let result = process_append_result(AppendResult {
        request_index: 0,
        responses: vec![Ok(response)],
        total_bytes_sent: 128,
        successful_bytes_sent: 64,
    });

    assert!(matches!(result, AppendRequestProcessResult::Success));
}

#[test]
fn storage_write_not_found_includes_table_recreation_message() {
    let error = BQError::from(tonic::Status::not_found(
        "Table 123:dataset.test_users_0 is re-created. Entity: \
         projects/project/datasets/dataset/tables/test_users_0/streams/_default",
    ));

    assert!(is_storage_write_not_found(&error));
    assert!(retryable_storage_write_schema_update_detail(&error).is_none());
}

#[test]
fn generic_not_found_requires_table_exists_probe() {
    let error = BQError::from(tonic::Status::not_found("Requested entity was not found"));

    assert!(is_storage_write_not_found(&error));
    assert!(retryable_storage_write_schema_update_detail(&error).is_none());
}

/// Keeps equal jitter within bounds for zero, fractional, and capped
/// delays.
#[test]
fn retry_jitter_stays_within_delay_bounds() {
    for delay in [
        Duration::ZERO,
        Duration::from_nanos(1),
        Duration::from_nanos(2),
        Duration::from_nanos(3),
        Duration::from_nanos(999_999_999),
        STORAGE_WRITE_RETRY_DELAY,
        Duration::new(1, 1),
        Duration::from_secs(10),
        STORAGE_WRITE_MAX_RETRY_DELAY - Duration::from_nanos(1),
        STORAGE_WRITE_MAX_RETRY_DELAY,
    ] {
        for _ in 0..100 {
            let jittered_delay = retry_delay_with_jitter(delay);

            assert!(jittered_delay >= delay / 2);
            assert!(jittered_delay <= delay);
        }
    }
}

#[test]
fn process_append_result_does_not_retry_generic_not_found() {
    let result = process_append_result(AppendResult {
        request_index: 0,
        responses: vec![Err(tonic::Status::not_found(
            "Table 123:dataset.test_users_0 was not found.",
        ))],
        total_bytes_sent: 128,
        successful_bytes_sent: 0,
    });

    assert!(matches!(result, AppendRequestProcessResult::RequestError { .. }));
}

#[test]
fn storage_write_retry_timeout_error_is_worker_retryable() {
    let error = storage_write_retry_timeout_error("retryable storage write error");

    assert_eq!(error.retryability(), Retryability::Retryable);
    assert_eq!(error.description(), Some("BigQuery storage write retry timed out"));
}
