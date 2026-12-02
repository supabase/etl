use super::*;

#[test]
fn redact_credentials_removes_every_password_form() {
    for (message, expected) in [
        (
            r#"IO Error: Unable to connect to Postgres at "host='localhost' port='5432' dbname='lake' user='etl' password='placeholder-secret'": connection refused"#,
            r#"IO Error: Unable to connect to Postgres at "host='localhost' port='5432' dbname='lake' user='etl' password='[redacted]'": connection refused"#,
        ),
        (
            r"host=localhost password=placeholder-secret dbname=lake",
            r"host=localhost password='[redacted]' dbname=lake",
        ),
        (
            r"host='h' password='pla\'ce\\holder' dbname='lake'",
            r"host='h' password='[redacted]' dbname='lake'",
        ),
        (
            r"ATTACH 'ducklake:postgres:host=''h'' password=''placeholder-secret'' dbname=''lake''' AS lake",
            r"ATTACH 'ducklake:postgres:host=''h'' password='[redacted]' dbname=''lake''' AS lake",
        ),
        (
            r"ATTACH E'ducklake:postgres:password=''pla\\''ce\\\\holder'' dbname=''lake'''",
            r"ATTACH E'ducklake:postgres:password='[redacted]' dbname=''lake'''",
        ),
        (
            r"ATTACH E'ducklake:postgres:password=''pla\x\\''unknown escape'' dbname=''lake'''",
            r"ATTACH E'ducklake:postgres:password='[redacted]'",
        ),
        (r"host=h PASSWORD = 'placeholder'", r"host=h password='[redacted]'"),
        (r"password='unterminated secret", r"password='[redacted]'"),
        ("password='pässwörd' dbname=lake", "password='[redacted]' dbname=lake"),
        (
            "failed: postgres://etl:placeholder-secret@localhost:5432/lake",
            "failed: postgres://etl:[redacted]@localhost:5432/lake",
        ),
    ] {
        assert_eq!(redact_credentials(message), expected, "{message}");
    }
}

#[test]
fn redact_credentials_removes_secret_option_values() {
    for (message, expected) in [
        (
            r#"CREATE OR REPLACE SECRET "ducklake_s3" (TYPE S3, KEY_ID 'placeholder-key-id', REGION 'us-east-1', SECRET 'placeholder/secret+key', SCOPE 's3://bucket/')"#,
            r#"CREATE OR REPLACE SECRET "ducklake_s3" (TYPE S3, KEY_ID '[redacted]', REGION 'us-east-1', SECRET '[redacted]', SCOPE 's3://bucket/')"#,
        ),
        (r"SECRET E'pla\\ce''holder', REGION 'r'", r"SECRET '[redacted]', REGION 'r'"),
        (r"SECRET 'pla''ceholder'", r"SECRET '[redacted]'"),
        (r"secret = 'placeholder' and more", r"secret '[redacted]' and more"),
        (r"SESSION_TOKEN 'placeholder-token'", r"SESSION_TOKEN '[redacted]'"),
        (r"CLIENT_SECRET 'placeholder'", r"CLIENT_SECRET '[redacted]'"),
        (
            "LINE 1: ...S3, SECRET 'placeholder-trunc\nnext",
            "LINE 1: ...S3, SECRET '[redacted]'\nnext",
        ),
    ] {
        assert_eq!(redact_credentials(message), expected, "{message}");
    }
}

/// Pins redaction against the bundled DuckDB, which echoes the failing
/// statement in parser errors.
#[test]
fn bundled_duckdb_parser_errors_redact_secret_options() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    let error = conn
        .execute_batch(
            "CREATE OR REPLACE SECRET \"ducklake_s3\" (TYPE S3, KEY_ID 'placeholder-key-id', \
             SECRET 'placeholder-secret-key' trailing garbage);",
        )
        .unwrap_err();
    // Guards the test itself: DuckDB echoed the secret.
    assert!(error.to_string().contains("placeholder-secret-key"));

    let error = RedactedDuckDbError::from(error);

    assert!(!error.to_string().contains("placeholder-secret-key"));
    assert!(!error.to_string().contains("placeholder-key-id"));
    assert!(!format!("{error:?}").contains("placeholder-secret-key"));
}

#[test]
fn redact_credentials_keeps_messages_without_credentials() {
    for message in [
        "",
        "Catalog Error: Table with name t does not exist!",
        "connection to Postgres refused: password authentication failed for user \"etl\"",
        "s3://bucket/path/file.parquet",
        r#"Invalid Input Error: Secret "ducklake_s3" does not exist"#,
    ] {
        assert!(matches!(redact_credentials(message), Cow::Borrowed(_)), "{message}");
    }
}

#[test]
fn redacted_duckdb_error_keeps_type_prefix_without_password() {
    let error = RedactedDuckDbError::from(duckdb::Error::DuckDBFailure(
        duckdb::ffi::Error::new(1),
        Some("IO Error: Unable to connect to Postgres at \"password='placeholder'\"".to_owned()),
    ));

    assert_eq!(
        error.to_string(),
        "IO Error: Unable to connect to Postgres at \"password='[redacted]'\""
    );
}
