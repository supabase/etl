use serde_json::json;

use super::*;
use crate::snowflake::test_server::{CountingTokenProvider, serve_responses};

/// Token provider used by hermetic SQL client tests.
struct TestTokenProvider;

impl TokenProvider for TestTokenProvider {
    async fn get_token(&self) -> Result<String> {
        Ok("test-token".to_owned())
    }

    async fn invalidate_token(&self) {}
}

/// Build a SQL client with deterministic, non-secret configuration.
fn test_client() -> SqlClient<TestTokenProvider> {
    let config = Config::new("example-account", "test-user", "test-db", "test-schema")
        .expect("test configuration should be valid");
    SqlClient::new(config, Arc::new(TestTokenProvider), Client::new())
}

/// Build a resolved statement response with named result columns.
fn statement_response(
    column_names: &[&str],
    data: Vec<Vec<serde_json::Value>>,
) -> StatementResponse {
    let row_count = u64::try_from(data.len()).expect("test result row count should fit in u64");
    StatementResponse {
        statement_handle: Some("test-statement".to_owned()),
        data: Some(data),
        result_set_meta_data: Some(ResultSetMetadata {
            num_rows: Some(row_count),
            row_type: column_names
                .iter()
                .map(|name| ResultColumnMetadata { name: (*name).to_owned(), nullable: None })
                .collect(),
        }),
    }
}

/// A token that expires while a statement runs is refreshed once per
/// poll, and a second rejection is reported.
#[tokio::test]
async fn statement_polling_refreshes_rejected_token_once() {
    for (final_status, final_body) in
        [(200, r#"{"statementHandle":"test-statement"}"#), (401, "{}")]
    {
        // GIVEN: the statement is still running, then Snowflake rejects
        // the cached token and answers the resent poll.
        let (url, server) =
            serve_responses(vec![(202, "{}"), (401, "{}"), (final_status, final_body)]).await;
        let auth = Arc::new(CountingTokenProvider::default());
        let config = Config::new("example-account", "test-user", "test-db", "test-schema").unwrap();
        let client = SqlClient::new(
            config,
            Arc::clone(&auth),
            Client::builder().no_proxy().build().unwrap(),
        );

        // WHEN: the statement is polled to completion.
        let polled = client.poll_until_complete(&url, "test-statement").await;

        // THEN: only the rejected poll was resent, with a fresh token.
        match final_status {
            200 => assert_eq!(polled.unwrap().statement_handle.unwrap(), "test-statement"),
            _ => assert!(matches!(
                polled,
                Err(Error::HttpStatus { status: StatusCode::UNAUTHORIZED, .. })
            )),
        }
        assert_eq!(server.await.unwrap(), vec!["token-0", "token-0", "token-1"]);
        assert_eq!(auth.invalidations(), 1);
    }
}

/// SQL failures retain their handle without copying the provider's message.
#[tokio::test]
async fn statement_errors_omit_response_message() {
    let (url, server) = serve_responses(vec![(
        422,
        r#"{"statementHandle":"test-statement","message":"placeholder-response-secret"}"#,
    )])
    .await;
    let config = Config::new("example-account", "test-user", "test-db", "test-schema").unwrap();
    let client = SqlClient::new(
        config,
        Arc::new(CountingTokenProvider::default()),
        Client::builder().no_proxy().build().unwrap(),
    );

    let error = client.poll_until_complete(&url, "test-statement").await.unwrap_err();

    assert!(error.to_string().contains("test-statement"));
    assert!(!error.to_string().contains("placeholder-response-secret"));
    assert!(!format!("{error:?}").contains("placeholder-response-secret"));

    server.await.unwrap();
}

#[test]
fn parses_show_columns_by_result_metadata_name() {
    let response = statement_response(
        &["ignored", "column_name"],
        vec![vec![serde_json::Value::Null, serde_json::Value::String("id".to_owned())]],
    );

    let columns = parse_show_columns(&response).expect("SHOW COLUMNS should parse");

    assert_eq!(columns, vec!["id"]);
}

/// Builds column metadata with deliberately reordered result fields.
fn column_response(columns: &[(&str, &str, serde_json::Value)]) -> StatementResponse {
    statement_response(
        &["default", "data_type", "column_name"],
        columns
            .iter()
            .map(|(name, typ, default)| vec![default.clone(), json!(typ), json!(name)])
            .collect(),
    )
}

/// Only scalar JSON column defaults are migration candidates.
#[test]
fn json_default_migration_selects_exact_columns() {
    let response = column_response(&[
        ("payload", r#"{"type":"VARIANT"}"#, json!("PARSE_JSON('{}')")),
        ("label", r#"{"type":"TEXT"}"#, json!("'text'")),
        ("empty", r#"{"type":"VARIANT"}"#, json!("")),
        ("absent", r#"{"type":"VARIANT"}"#, json!(null)),
    ]);
    let expected = ["payload", "label", "empty", "absent"];
    assert_eq!(
        validate_table_response(&response, "events", &expected, &["payload", "empty", "absent"])
            .unwrap(),
        vec!["payload"]
    );
    assert!(
        validate_table_response(&response, "events", &expected, &["empty", "absent"])
            .unwrap()
            .is_empty()
    );
    assert!(validate_table_response(&response, "events", &expected, &[]).unwrap().is_empty());
}

/// Malformed metadata and incompatible types cannot authorize migration.
#[test]
fn json_default_migration_rejects_invalid_metadata() {
    for typ in [r#"{"type":"TEXT"}"#, r#"{"type":"ARRAY"}"#] {
        let response = column_response(&[("payload", typ, json!("'text'"))]);
        assert!(matches!(
            validate_table_response(&response, "events", &["payload"], &["payload"]),
            Err(Error::Config(_))
        ));
    }
    for typ in ["not-json", "{}", r#"{"type":null}"#, r#"{"type":1}"#] {
        let response = column_response(&[("payload", typ, json!(null))]);
        assert!(
            matches!(validate_table_response(&response, "events", &["payload"], &["payload"]), Err(Error::Sql { statement_handle: Some(handle), .. }) if handle == "test-statement")
        );
    }
    for default in [json!(false), json!({})] {
        let response = column_response(&[("payload", r#"{"type":"VARIANT"}"#, default)]);
        assert!(matches!(
            validate_table_response(&response, "events", &["payload"], &["payload"]),
            Err(Error::Sql { .. })
        ));
    }
    let missing = statement_response(&["column_name"], vec![vec![serde_json::json!("payload")]]);
    assert!(validate_table_response(&missing, "events", &["payload"], &["payload"]).is_err());
}

#[test]
fn parses_show_table_names_by_result_metadata_name() {
    let response = statement_response(
        &["name", "created_on"],
        vec![vec![serde_json::Value::String("EVENTS".to_owned()), serde_json::Value::Null]],
    );

    let table_names = parse_show_table_names(&response).expect("SHOW TERSE TABLES should parse");

    assert_eq!(table_names, vec!["EVENTS"]);
}

#[test]
fn malformed_show_table_metadata_is_a_structural_sql_error() {
    let response = statement_response(&["created_on"], vec![vec![serde_json::Value::Null]]);

    let error = parse_show_table_names(&response).expect_err("name metadata is required");

    assert!(matches!(
        error,
        Error::Sql {
            statement_handle: Some(handle),
            message,
        } if handle == "test-statement"
            && message == "SHOW TERSE TABLES result metadata omitted column 'name'"
    ));
}

#[test]
fn table_column_validation_is_order_independent() {
    let expected = ["id", "_cdc_operation", "_cdc_sequence_number"];
    let actual = ["_cdc_sequence_number", "id", "_cdc_operation"];

    validate_column_names("events", &expected, &actual)
        .expect("physical column order should not affect compatibility");
}

#[test]
fn table_column_validation_rejects_contract_mismatches() {
    let expected = ["id", "_cdc_operation", "_cdc_sequence_number"];

    let missing = ["_cdc_operation", "_cdc_sequence_number"];
    assert!(matches!(
        validate_column_names("events", &expected, &missing),
        Err(Error::MissingTableColumn { table_name, column_name })
            if table_name == "events" && column_name == "id"
    ));

    let unexpected = ["id", "_cdc_operation", "_cdc_sequence_number", "extra"];
    assert!(matches!(
        validate_column_names("events", &expected, &unexpected),
        Err(Error::UnexpectedTableColumn { table_name, column_name })
            if table_name == "events" && column_name == "extra"
    ));

    let differently_cased = ["ID", "_cdc_operation", "_cdc_sequence_number"];
    assert!(matches!(
        validate_column_names("events", &expected, &differently_cased),
        Err(Error::MissingTableColumn { table_name, column_name })
            if table_name == "events" && column_name == "id"
    ));
}

#[test]
fn malformed_show_metadata_is_a_structural_sql_error() {
    let response = statement_response(&["ignored"], vec![vec![serde_json::Value::Null]]);

    let error = validate_table_response(&response, "events", &["id"], &[]).unwrap_err();

    assert!(matches!(
        error,
        Error::Sql {
            statement_handle: Some(handle),
            message,
        } if handle == "test-statement"
            && message == "SHOW COLUMNS result metadata omitted column 'column_name'"
    ));
}

#[test]
fn incomplete_show_result_fails_closed() {
    let mut response = statement_response(
        &["column_name"],
        vec![vec![serde_json::Value::String("id".to_owned())]],
    );
    let metadata =
        response.result_set_meta_data.as_mut().expect("test response should contain metadata");
    metadata.num_rows = Some(2);

    let error = validate_table_response(&response, "events", &["id"], &[]).unwrap_err();

    assert!(matches!(
        error,
        Error::Sql { message, .. }
            if message == "SHOW COLUMNS returned 1 rows, but metadata declared 2 total rows"
    ));
}

/// A missing column is reported even when other type metadata is malformed.
#[test]
fn table_response_checks_names_before_type_metadata() {
    let response = column_response(&[
        ("_cdc_operation", "not-json", json!(null)),
        ("_cdc_sequence_number", "not-json", json!(null)),
    ]);
    let expected = ["_cdc_operation", "_cdc_sequence_number", "_cdc_missing_columns"];

    assert!(matches!(
        validate_table_response(&response, "events", &expected, &[]),
        Err(Error::MissingTableColumn { table_name, column_name })
            if table_name == "events" && column_name == "_cdc_missing_columns"
    ));
}

/// Only CDC columns and selected JSON columns require type or default
/// metadata.
#[test]
fn table_response_interprets_only_selected_column_metadata() {
    let mut response = column_response(&[
        ("payload", r#"{"type":"VARIANT"}"#, json!("PARSE_JSON('{}')")),
        ("unrelated", "not-json", json!(false)),
        ("_cdc_missing_columns", r#"{"type":"ARRAY","nullable":true}"#, json!(null)),
        ("_cdc_sequence_number", r#"{"type":"TEXT","nullable":false}"#, json!(null)),
        ("_cdc_operation", r#"{"type":"TEXT","nullable":false}"#, json!(null)),
    ]);
    for column in &mut response.result_set_meta_data.as_mut().unwrap().row_type {
        column.name.make_ascii_uppercase();
    }
    let expected =
        ["_cdc_operation", "_cdc_sequence_number", "_cdc_missing_columns", "payload", "unrelated"];

    assert!(validate_table_response(&response, "events", &expected, &[]).unwrap().is_empty());
    assert_eq!(
        validate_table_response(&response, "events", &expected, &["payload"]).unwrap(),
        vec!["payload"]
    );
    assert!(
        validate_table_response(&response, "events", &expected, &["Payload"]).unwrap().is_empty()
    );
}

/// Incomplete or mistyped selected fields retain structural SQL errors.
#[test]
fn table_response_rejects_malformed_selected_fields() {
    let response = json!({
        "statementHandle": "test-statement",
        "resultSetMetaData": {
            "numRows": 1,
            "rowType": [
                {"name": "column_name"},
                {"name": "data_type"},
                {"name": "default"}
            ]
        },
        "data": [["payload", r#"{"type":"VARIANT"}"#, null]]
    });
    for (pointer, value, message) in [
        ("/resultSetMetaData", json!(null), "SHOW COLUMNS omitted result metadata"),
        ("/data", json!(null), "SHOW COLUMNS omitted result data"),
        ("/resultSetMetaData/numRows", json!(null), "SHOW COLUMNS result metadata omitted numRows"),
        ("/data/0", json!([]), "SHOW COLUMNS row 0 omitted column_name"),
        ("/data/0", json!(["payload"]), "SHOW COLUMNS row 0 omitted data_type"),
        ("/data/0", json!(["payload", "{}"]), "SHOW COLUMNS row 0 omitted default"),
        ("/data/0/0", json!(false), "SHOW COLUMNS row 0 has no string column_name"),
        ("/data/0/1", json!(false), "SHOW COLUMNS row 0 has no string data_type"),
    ] {
        let mut malformed = response.clone();
        *malformed.pointer_mut(pointer).unwrap() = value;
        let malformed = serde_json::from_value(malformed).unwrap();

        assert!(
            matches!(
                validate_table_response(&malformed, "events", &["payload"], &["payload"]),
                Err(Error::Sql { statement_handle: Some(handle), message: actual })
                    if handle == "test-statement" && actual == message
            ),
            "{pointer}: {message}"
        );
    }
}

/// Request-aware statement URLs carry Snowflake's retry parameters.
#[test]
fn statement_url_with_request_id_includes_retry_parameters() {
    let client = test_client();
    let request_id = Uuid::parse_str("67e55044-10b1-426f-9247-bb680e5fe0c8")
        .expect("request ID should be valid");

    let url = reqwest::Url::parse(&client.statement_url_with_request_id(request_id))
        .expect("statement URL should be valid");
    let query_pairs = url
        .query_pairs()
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();

    assert_eq!(url.path(), "/api/v2/statements");
    assert_eq!(
        query_pairs,
        vec![
            ("requestId".to_owned(), request_id.to_string()),
            ("retry".to_owned(), "true".to_owned()),
        ]
    );
}
#[test]
fn cdc_metadata_is_paired_by_actual_show_row_and_requires_exact_contract() {
    let response = |mask_type: &str, nullable: bool, default: serde_json::Value| {
        statement_response(
            &["default", "data_type", "column_name"],
            vec![
                vec![
                    default,
                    serde_json::json!({"type": mask_type, "nullable": nullable}).to_string().into(),
                    "_cdc_missing_columns".into(),
                ],
                vec![
                    serde_json::Value::Null,
                    serde_json::json!({"type": "TEXT", "nullable": false}).to_string().into(),
                    "_cdc_sequence_number".into(),
                ],
                vec![
                    serde_json::Value::Null,
                    serde_json::json!({"type": "FIXED", "nullable": true}).to_string().into(),
                    "id".into(),
                ],
                vec![
                    "".into(),
                    serde_json::json!({"type": "TEXT", "nullable": false}).to_string().into(),
                    "_cdc_operation".into(),
                ],
            ],
        )
    };
    let expected = ["id", "_cdc_operation", "_cdc_sequence_number", "_cdc_missing_columns"];
    for default in [serde_json::Value::Null, "".into()] {
        let response = response("ARRAY", true, default);
        validate_table_response(&response, "events", &expected, &[]).unwrap();
    }
    for (typ, nullable, default) in
        [("TEXT", true, ""), ("ARRAY", false, ""), ("ARRAY", true, "ARRAY_CONSTRUCT()")]
    {
        let response = response(typ, nullable, default.into());
        assert!(matches!(
            validate_table_response(&response, "events", &expected, &[]),
            Err(Error::UnsupportedLayout(_))
        ));
    }
    let malformed = response("ARRAY", false, "".into());
    let mut malformed = malformed;
    malformed.data.as_mut().unwrap()[0][1] = "{invalid".into();
    assert!(validate_table_response(&malformed, "events", &expected, &[]).is_err());
    let mut response = response("ARRAY", true, "".into());
    response.data.as_mut().unwrap()[1][1] =
        serde_json::json!({"type": "TEXT", "nullable": true}).to_string().into();
    assert!(validate_table_response(&response, "events", &expected, &[]).is_err());
}
