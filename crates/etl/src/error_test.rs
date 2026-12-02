use std::error::Error as _;

use super::*;
use crate::{
    bail, etl_error,
    schema::{SchemaEndpoint, SchemaPlanError},
};

#[test]
fn simple_error_creation() {
    let err = EtlError::from((ErrorKind::SourceConnectionFailed, "Database connection failed"));
    assert_eq!(err.kind(), ErrorKind::SourceConnectionFailed);
    assert_eq!(err.detail(), None);
    assert_eq!(err.kinds(), vec![ErrorKind::SourceConnectionFailed]);
}

#[test]
fn error_with_detail() {
    let err = EtlError::from((
        ErrorKind::SourceQueryFailed,
        "SQL query execution failed",
        "Table 'users' doesn't exist".to_owned(),
    ));
    assert_eq!(err.kind(), ErrorKind::SourceQueryFailed);
    assert_eq!(err.detail(), Some("Table 'users' doesn't exist"));
    assert_eq!(err.kinds(), vec![ErrorKind::SourceQueryFailed]);
}

/// An unclassified error is as retryable as its kind; a classification
/// recorded where the error happened replaces that default.
#[test]
fn retryability_defaults_to_the_kind_until_classified() {
    let lost_connection = EtlError::from((ErrorKind::DestinationConnectionFailed, "Lost"));
    let rejected = EtlError::from((ErrorKind::DestinationQueryFailed, "Rejected"));
    assert_eq!(lost_connection.retryability(), Retryability::Retryable);
    assert_eq!(rejected.retryability(), Retryability::Permanent);

    let blocked = lost_connection.with_retryability(Retryability::Permanent);
    assert_eq!(blocked.retryability(), Retryability::Permanent);
    assert_eq!(blocked.kind(), ErrorKind::DestinationConnectionFailed);
}

/// An aggregate is only as retryable as its least retryable error, and
/// classifying an aggregate classifies every error it contains.
#[test]
fn aggregate_is_only_as_retryable_as_its_least_retryable_error() {
    let timeout = || EtlError::from((ErrorKind::DestinationTimeout, "Timed out"));
    let invalid = || EtlError::from((ErrorKind::InvalidData, "Bad row"));

    assert_eq!(EtlError::from(vec![timeout(), timeout()]).retryability(), Retryability::Retryable);
    assert_eq!(EtlError::from(vec![timeout(), invalid()]).retryability(), Retryability::Permanent);
    assert_eq!(EtlError::from(Vec::<EtlError>::new()).retryability(), Retryability::Permanent);

    let reclassified =
        EtlError::from(vec![timeout(), invalid()]).with_retryability(Retryability::Retryable);
    assert_eq!(reclassified.retryability(), Retryability::Retryable);
    assert!(
        reclassified
            .errors()
            .unwrap()
            .iter()
            .all(|error| error.retryability() == Retryability::Retryable)
    );
}

#[test]
fn destination_column_name_collision_is_a_source_schema_error() {
    let err = EtlError::from(SchemaPlanError::DestinationColumnNameCollision {
        endpoint: SchemaEndpoint::After,
        column_name_mapping: crate::schema::ColumnNameMapping::AsciiLowercase,
        first_column_name: "a".to_owned(),
        second_column_name: "A".to_owned(),
    });

    assert_eq!(err.kind(), ErrorKind::SourceSchemaError);
    assert_eq!(err.description(), Some("Source column names collide in the destination"));
    assert!(err.detail().is_some_and(|detail| detail.contains("'a' and 'A'")));
    assert!(err.source().is_some());
}

#[test]
fn unknown_replicated_columns_error_is_readable() {
    let err = EtlError::from(SchemaError::UnknownReplicatedColumns(vec![
        "extra_id".to_owned(),
        "extra_name".to_owned(),
    ]));

    assert_eq!(err.kind(), ErrorKind::CorruptedTableSchema);
    assert_eq!(
        err.description(),
        Some("Replication stream contains columns missing from the stored table schema")
    );
    assert_eq!(
        err.detail(),
        Some(
            "The replication stream included 2 unknown columns. Unknown columns: extra_id, \
             extra_name. This may indicate the stored schema state is stale or corrupted."
        )
    );
}

#[test]
fn unknown_replicated_columns_error_caps_long_column_lists() {
    let columns = (1..=13).map(|index| format!("column_{index}")).collect();

    let err = EtlError::from(SchemaError::UnknownReplicatedColumns(columns));

    assert_eq!(
        err.detail(),
        Some(
            "The replication stream included 13 unknown columns. Unknown columns: column_1, \
             column_2, column_3, column_4, column_5, column_6, column_7, column_8, column_9, \
             column_10, column_11, column_12, ... (1 more). This may indicate the stored schema \
             state is stale or corrupted."
        )
    );
}

#[test]
fn multiple_errors() {
    let errors = vec![
        EtlError::from((ErrorKind::ValidationError, "Invalid schema")),
        EtlError::from((ErrorKind::ConversionError, "Type mismatch")),
        EtlError::from((ErrorKind::IoError, "Connection timeout")),
    ];
    let multi_err: EtlError = errors.into();

    assert_eq!(multi_err.kind(), ErrorKind::ValidationError);
    assert_eq!(
        multi_err.kinds(),
        vec![ErrorKind::ValidationError, ErrorKind::ConversionError, ErrorKind::IoError]
    );
    assert_eq!(multi_err.detail(), None);
}

#[test]
fn multiple_errors_with_detail() {
    let errors = vec![
        EtlError::from((
            ErrorKind::ValidationError,
            "Invalid schema",
            "Missing required field".to_owned(),
        )),
        EtlError::from((ErrorKind::ConversionError, "Type mismatch")),
    ];
    let multi_err: EtlError = errors.into();

    assert_eq!(multi_err.detail(), Some("Missing required field"));
}

#[test]
fn from_vector() {
    let errors = vec![
        EtlError::from((ErrorKind::ValidationError, "Error 1")),
        EtlError::from((ErrorKind::ConversionError, "Error 2")),
    ];
    let multi_err = EtlError::from(errors);
    assert_eq!(multi_err.kinds().len(), 2);
}

#[test]
fn from_vector_single_error_not_wrapped() {
    let error = EtlError::from((ErrorKind::ValidationError, "Single error"));
    let errors = vec![error];
    let result = EtlError::from(errors);

    // Single error should not be wrapped in Many variant.
    assert_eq!(result.kinds().len(), 1);
    assert_eq!(result.kind(), ErrorKind::ValidationError);
}

#[test]
fn error_equality() {
    let err1 = EtlError::from((ErrorKind::SourceConnectionFailed, "Connection failed"));
    let err2 = EtlError::from((ErrorKind::SourceConnectionFailed, "Connection failed"));
    let err3 = EtlError::from((ErrorKind::SourceQueryFailed, "Query failed"));

    assert_eq!(err1, err2);
    assert_ne!(err1, err3);
}

#[test]
fn error_source_preserved() {
    let io_err = std::io::Error::other("Boom");
    let err = EtlError::from(io_err);
    let source = err.source().unwrap();
    assert_eq!(source.downcast_ref::<std::io::Error>().unwrap().to_string(), "Boom");
}

#[test]
fn source_error_conversions_do_not_duplicate_source_as_detail() {
    let err = EtlError::from(std::io::Error::other("Disk unavailable"));

    assert_eq!(err.detail(), None);
    assert_eq!(
        err.to_string(),
        "[IoError] I/O operation failed\ncaused by:\n  1. Disk unavailable"
    );
}

#[test]
fn display_includes_source_chain() {
    let err = etl_error!(
        ErrorKind::DestinationError,
        "BigQuery invalid argument",
        source: std::io::Error::other(
            "Data decompression failed with decompression status: RESOURCE_EXHAUSTED"
        )
    );

    assert_eq!(
        err.to_string(),
        "[DestinationError] BigQuery invalid argument\ncaused by:\n  1. Data decompression failed \
         with decompression status: RESOURCE_EXHAUSTED"
    );
}

#[test]
fn display_indents_source_chain_for_aggregated_errors() {
    let err = etl_error!(
        ErrorKind::DestinationError,
        "BigQuery invalid argument",
        source: std::io::Error::other("Maximum length exceeded: 10485760")
    );
    let multi_err =
        EtlError::from(vec![err, EtlError::from((ErrorKind::ValidationError, "Invalid schema"))]);

    assert_eq!(
        multi_err.to_string(),
        "2 errors occurred\n├─ [DestinationError] BigQuery invalid argument\n│  caused by:\n│    \
         1. Maximum length exceeded: 10485760\n└─ [ValidationError] Invalid schema"
    );
}

#[test]
fn display_flattens_chained_etl_error_sources_without_embedded_causes() {
    let inner = etl_error!(ErrorKind::DestinationError, "BigQuery invalid argument");
    let middle = etl_error!(
        ErrorKind::DestinationError,
        "BigQuery invalid argument",
        source: inner
    );
    let outer = etl_error!(
        ErrorKind::DestinationError,
        "BigQuery invalid argument",
        source: middle
    );

    assert_eq!(
        outer.to_string(),
        "[DestinationError] BigQuery invalid argument\ncaused by:\n  1. [DestinationError] \
         BigQuery invalid argument\n  2. [DestinationError] BigQuery invalid argument"
    );
}

#[test]
fn many_forwards_source() {
    let inner = EtlError::from(std::io::Error::other("Inner failure"));
    let outer: EtlError = vec![inner.clone(), EtlError::from((ErrorKind::Unknown, "X"))].into();
    let source = outer.source().expect("missing aggregate source");
    assert_eq!(source.to_string(), inner.to_string());
}

#[test]
fn macro_usage() {
    let err = etl_error!(ErrorKind::ValidationError, "Invalid data format");
    assert_eq!(err.kind(), ErrorKind::ValidationError);
    assert_eq!(err.detail(), None);

    let err_with_detail = etl_error!(
        ErrorKind::ConversionError,
        "Type conversion failed",
        "Cannot convert string to integer: 'abc'"
    );
    assert_eq!(err_with_detail.kind(), ErrorKind::ConversionError);
    assert!(err_with_detail.detail().unwrap().contains("Cannot convert"));

    let owned_detail = String::from("Owned detail");
    let err_with_owned = etl_error!(ErrorKind::InvalidData, "Owned detail preserved", owned_detail);
    assert_eq!(err_with_owned.detail(), Some("Owned detail"));
}

#[test]
fn macro_with_source() {
    let err = etl_error!(
        ErrorKind::IoError,
        "I/O failure",
        "Disk unavailable",
        source: std::io::Error::other("Disk unavailable")
    );
    let source = err.source().expect("missing macro source");
    assert_eq!(source.to_string(), "Disk unavailable");
}

#[test]
fn bail_macro() {
    fn test_function() -> EtlResult<i32> {
        bail!(ErrorKind::ValidationError, "Test error");
    }

    fn test_function_with_detail() -> EtlResult<i32> {
        bail!(ErrorKind::ConversionError, "Test error", "Additional detail");
    }

    fn test_function_with_owned_detail() -> EtlResult<i32> {
        let detail = String::from("Owned bail detail");
        bail!(ErrorKind::DestinationError, "Test error with owned detail", detail);
    }

    fn test_function_with_source() -> EtlResult<i32> {
        bail!(
            ErrorKind::IoError,
            "Test error with source",
            source: std::io::Error::other("Socket closed")
        );
    }

    let result = test_function();
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ValidationError);

    let result = test_function_with_detail();
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConversionError);
    assert!(err.detail().unwrap().contains("Additional detail"));

    let result = test_function_with_owned_detail();
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::DestinationError);
    assert_eq!(err.detail(), Some("Owned bail detail"));

    let result = test_function_with_source();
    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::IoError);
    assert_eq!(err.source().expect("missing bail source").to_string(), "Socket closed");
}

#[test]
fn nested_multiple_errors() {
    let inner_errors = vec![
        EtlError::from((ErrorKind::ConversionError, "Inner error 1")),
        EtlError::from((ErrorKind::ValidationError, "Inner error 2")),
    ];
    let inner_multi: EtlError = inner_errors.into();

    let outer_errors = vec![inner_multi, EtlError::from((ErrorKind::IoError, "Outer error"))];
    let outer_multi: EtlError = outer_errors.into();

    let kinds = outer_multi.kinds();
    assert_eq!(kinds.len(), 3);
    assert!(kinds.contains(&ErrorKind::ConversionError));
    assert!(kinds.contains(&ErrorKind::ValidationError));
    assert!(kinds.contains(&ErrorKind::IoError));
}

#[test]
fn json_error_classification() {
    // Test syntax error during deserialization
    let json_err = serde_json::from_str::<serde_json::Value>("invalid json").unwrap_err();
    let etl_err = EtlError::from(json_err);
    assert_eq!(etl_err.kind(), ErrorKind::DeserializationError);
    assert_eq!(etl_err.detail(), None);
    assert!(etl_err.source().unwrap().to_string().contains("expected"));

    // Test data error during deserialization
    let json_err = serde_json::from_str::<bool>("\"not_a_bool\"").unwrap_err();
    let etl_err = EtlError::from(json_err);
    assert_eq!(etl_err.kind(), ErrorKind::DeserializationError);
    assert_eq!(etl_err.detail(), None);
    assert!(etl_err.source().is_some());
}

#[test]
fn hash_stability() {
    use std::{
        collections::hash_map::DefaultHasher,
        hash::{Hash, Hasher},
    };

    // Same error kind and description should produce same hash.
    let err1 = EtlError::from((ErrorKind::SourceConnectionFailed, "Database connection failed"));
    let err2 = EtlError::from((ErrorKind::SourceConnectionFailed, "Database connection failed"));

    let mut hasher1 = DefaultHasher::new();
    err1.hash(&mut hasher1);
    let hash1 = hasher1.finish();

    let mut hasher2 = DefaultHasher::new();
    err2.hash(&mut hasher2);
    let hash2 = hasher2.finish();

    assert_eq!(hash1, hash2);
}

#[test]
fn hash_ignores_detail() {
    use std::{
        collections::hash_map::DefaultHasher,
        hash::{Hash, Hasher},
    };

    // Same kind and description with different details should produce same
    // hash.
    let err1 = EtlError::from((
        ErrorKind::SourceQueryFailed,
        "Query failed",
        "Table 'users' not found".to_owned(),
    ));
    let err2 = EtlError::from((
        ErrorKind::SourceQueryFailed,
        "Query failed",
        "Table 'orders' not found".to_owned(),
    ));

    let mut hasher1 = DefaultHasher::new();
    err1.hash(&mut hasher1);
    let hash1 = hasher1.finish();

    let mut hasher2 = DefaultHasher::new();
    err2.hash(&mut hasher2);
    let hash2 = hasher2.finish();

    assert_eq!(hash1, hash2, "Hash should ignore detail field");
}

#[test]
fn hash_distinguishes_different_errors() {
    use std::{
        collections::hash_map::DefaultHasher,
        hash::{Hash, Hasher},
    };

    // Different error kinds should produce different hashes.
    let err1 = EtlError::from((ErrorKind::SourceConnectionFailed, "Connection failed"));
    let err2 = EtlError::from((ErrorKind::SourceQueryFailed, "Query failed"));

    let mut hasher1 = DefaultHasher::new();
    err1.hash(&mut hasher1);
    let hash1 = hasher1.finish();

    let mut hasher2 = DefaultHasher::new();
    err2.hash(&mut hasher2);
    let hash2 = hasher2.finish();

    assert_ne!(hash1, hash2, "Different error kinds should have different hashes");
}

#[test]
fn hash_aggregated_errors() {
    use std::{
        collections::hash_map::DefaultHasher,
        hash::{Hash, Hasher},
    };

    // Aggregated errors should hash all contained errors.
    let errors1 = vec![
        EtlError::from((ErrorKind::ValidationError, "Invalid schema")),
        EtlError::from((ErrorKind::ConversionError, "Type mismatch")),
    ];
    let multi_err1: EtlError = errors1.into();

    let errors2 = vec![
        EtlError::from((ErrorKind::ValidationError, "Invalid schema")),
        EtlError::from((ErrorKind::ConversionError, "Type mismatch")),
    ];
    let multi_err2: EtlError = errors2.into();

    let mut hasher1 = DefaultHasher::new();
    multi_err1.hash(&mut hasher1);
    let hash1 = hasher1.finish();

    let mut hasher2 = DefaultHasher::new();
    multi_err2.hash(&mut hasher2);
    let hash2 = hasher2.finish();

    assert_eq!(hash1, hash2, "Same aggregated errors should have same hash");

    // Different order or different errors should produce different hash.
    let errors3 = vec![
        EtlError::from((ErrorKind::ConversionError, "Type mismatch")),
        EtlError::from((ErrorKind::ValidationError, "Invalid schema")),
    ];
    let multi_err3: EtlError = errors3.into();

    let mut hasher3 = DefaultHasher::new();
    multi_err3.hash(&mut hasher3);
    let hash3 = hasher3.finish();

    assert_ne!(hash1, hash3, "Different error order should produce different hash");
}
