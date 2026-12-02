use std::{error::Error, io};

use etl::error::{ErrorKind, EtlError, Retryability};

use crate::retry::{ClassifiedError, classified_error, classified_error_with_detail};

/// Returns the ETL error stored as an error's source.
fn etl_source(error: &EtlError) -> &EtlError {
    error.source().unwrap().downcast_ref::<EtlError>().unwrap()
}

/// Source classification overrides the kind's default retry policy.
#[test]
fn constructor_uses_source_classification_over_kind_default() {
    let retryable = classified_error(
        ErrorKind::DestinationQueryFailed,
        "Query failed",
        io::Error::from(io::ErrorKind::ConnectionRefused),
    );
    let permanent = classified_error_with_detail(
        ErrorKind::DestinationConnectionFailed,
        "Connect failed",
        "Operation: connect",
        io::Error::from(io::ErrorKind::PermissionDenied),
    );

    assert_eq!(retryable.retryability(), Retryability::Retryable);
    assert_eq!(permanent.retryability(), Retryability::Permanent);
}

/// Wrapping an aggregate and overriding the wrapper never reclassifies
/// the aggregate's members.
#[test]
fn wrapping_aggregate_preserves_member_classifications() {
    let aggregate = EtlError::from(vec![
        EtlError::from((ErrorKind::DestinationTimeout, "Request timed out")),
        EtlError::from((ErrorKind::InvalidData, "Invalid row")),
    ]);
    let wrapped =
        classified_error(ErrorKind::DestinationConnectionFailed, "Batch failed", aggregate);
    assert_eq!(wrapped.retryability(), Retryability::Permanent);

    let aggregate = etl_source(&wrapped);
    let members = aggregate.errors().unwrap();
    assert_eq!(members[0].retryability(), Retryability::Retryable);
    assert_eq!(members[1].retryability(), Retryability::Permanent);

    let outer = classified_error_with_detail(
        ErrorKind::DestinationTimeout,
        "Write failed",
        "Operation: write",
        wrapped,
    );
    assert_eq!(outer.retryability(), Retryability::Permanent);
    let overridden = outer.with_retryability(Retryability::Retryable);
    assert_eq!(overridden.retryability(), Retryability::Retryable);

    let wrapped = etl_source(&overridden);
    assert_eq!(wrapped.retryability(), Retryability::Permanent);
    let aggregate = etl_source(wrapped);
    let members = aggregate.errors().unwrap();
    assert_eq!(members[0].retryability(), Retryability::Retryable);
    assert_eq!(members[1].retryability(), Retryability::Permanent);
}

/// Lost connections and timeouts are retryable; denied and invalid
/// requests are not.
#[test]
fn io_errors_classify_by_kind() {
    for kind in [io::ErrorKind::ConnectionReset, io::ErrorKind::TimedOut] {
        assert_eq!(io::Error::from(kind).retryability(), Retryability::Retryable, "{kind}");
    }
    for kind in [io::ErrorKind::PermissionDenied, io::ErrorKind::InvalidInput] {
        assert_eq!(io::Error::from(kind).retryability(), Retryability::Permanent, "{kind}");
    }
}
