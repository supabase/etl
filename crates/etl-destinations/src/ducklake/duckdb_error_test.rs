use super::*;

/// Builds a failed DuckDB call that reported `message`.
fn duckdb_failure(message: &str) -> duckdb::Error {
    duckdb::Error::DuckDBFailure(duckdb::ffi::Error::new(1), Some(message.to_owned()))
}

#[test]
fn parse_reads_the_exception_type_prefix() {
    for (message, expected) in [
        ("Catalog Error: Table with name t does not exist!", DuckDbErrorType::Catalog),
        (
            "TransactionContext Error: Failed to commit: Failed to commit DuckLake transaction: \
             conflict",
            DuckDbErrorType::Transaction,
        ),
        ("IO Error: Unable to connect to Postgres at host", DuckDbErrorType::Io),
        ("INTERRUPT Error: Interrupted!", DuckDbErrorType::Interrupt),
        ("Invalid Input Error: bad value", DuckDbErrorType::InvalidInput),
        ("Invalid Error: std::exception", DuckDbErrorType::Invalid),
        ("Invalid type Error: type", DuckDbErrorType::InvalidType),
        ("Error: Type with name foo does not exist", DuckDbErrorType::UnknownType),
        ("HTTP Error: HTTP GET error", DuckDbErrorType::Http),
    ] {
        assert_eq!(DuckDbErrorType::parse(message), Some(expected), "{message}");
    }
}

#[test]
fn parse_rejects_messages_without_a_known_type() {
    for message in [
        "",
        "connect error",
        "Error",
        " Error: leading separator",
        "Unknown Error: not a DuckDB type name",
        "catalog Error: names are case-sensitive",
        "query failed: Catalog Error: type not at the start",
    ] {
        assert_eq!(DuckDbErrorType::parse(message), None, "{message:?}");
    }
}

#[test]
fn duckdb_failures_follow_their_exception_type() {
    for (message, expected) in [
        ("TransactionContext Error: Failed to commit", Retryability::Retryable),
        ("IO Error: Could not read file", Retryability::Retryable),
        ("HTTP Error: HTTP GET error", Retryability::Retryable),
        ("Connection Error: connection closed", Retryability::Retryable),
        ("INTERRUPT Error: Interrupted!", Retryability::Retryable),
        ("Out of Memory Error: failed to allocate", Retryability::Retryable),
        ("Invalid Error: std::exception", Retryability::Retryable),
        ("Constraint Error: NOT NULL constraint failed", Retryability::Permanent),
        ("Catalog Error: Table with name t does not exist!", Retryability::Permanent),
        ("Parser Error: syntax error at or near", Retryability::Permanent),
        ("Binder Error: Referenced column not found", Retryability::Permanent),
        ("Conversion Error: Could not convert", Retryability::Permanent),
        ("FATAL Error: database has been invalidated", Retryability::Permanent),
        ("INTERNAL Error: assertion failed", Retryability::Permanent),
        ("connect error", Retryability::Permanent),
    ] {
        assert_eq!(duckdb_error_retryability(&duckdb_failure(message)), expected, "{message}");
        assert_eq!(
            RedactedDuckDbError::from(duckdb_failure(message)).retryability(),
            expected,
            "{message}"
        );
    }
}

#[test]
fn errors_raised_by_duckdb_rs_are_permanent() {
    for error in [
        duckdb::Error::DuckDBFailure(duckdb::ffi::Error::new(1), None),
        duckdb::Error::QueryReturnedNoRows,
        duckdb::Error::InvalidColumnIndex(3),
    ] {
        assert_eq!(duckdb_error_retryability(&error), Retryability::Permanent);
        assert_eq!(RedactedDuckDbError::from(error).retryability(), Retryability::Permanent);
    }
}

/// Pins the message format of the bundled DuckDB, which this module
/// parses because duckdb-rs drops the exception type.
#[test]
fn bundled_duckdb_failures_parse_to_their_exception_type() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    conn.execute_batch("create table t (id integer not null);").unwrap();

    for (sql, expected) in [
        ("select * from missing_table", DuckDbErrorType::Catalog),
        ("selec 1", DuckDbErrorType::Parser),
        ("select missing_column from t", DuckDbErrorType::Binder),
        ("insert into t values (null)", DuckDbErrorType::Constraint),
        ("select 'x'::integer", DuckDbErrorType::Conversion),
        ("select * from read_csv('/nonexistent/etl-duckdb-error.csv')", DuckDbErrorType::Io),
        // Leaves the connection inside a transaction, so it runs last.
        ("begin; begin;", DuckDbErrorType::Transaction),
    ] {
        let error = conn.execute_batch(sql).unwrap_err();
        assert_eq!(duckdb_error_type(&error), Some(expected), "{sql}: {error}");
    }
}
