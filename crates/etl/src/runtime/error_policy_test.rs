use crate::{
    error::{ErrorKind, EtlError, Retryability},
    runtime::error_policy::{RetryDirective, build_error_handling_policy},
};

/// Protocol and internal failures require intervention; connectivity and
/// unavailable feedback use bounded retries.
#[test]
fn replication_feedback_errors_keep_distinct_retry_policies() {
    for (kind, retry) in [
        (ErrorKind::DeserializationError, RetryDirective::Manual),
        (ErrorKind::InvalidState, RetryDirective::Manual),
        (ErrorKind::TaskPanic, RetryDirective::Manual),
        (ErrorKind::TaskCancelled, RetryDirective::Manual),
        (ErrorKind::SourceAuthenticationError, RetryDirective::Manual),
        (ErrorKind::DestinationLayoutUnsupported, RetryDirective::Manual),
        (ErrorKind::SourceConnectionFailed, RetryDirective::Timed),
        (ErrorKind::SourceLockTimeout, RetryDirective::Timed),
        (ErrorKind::SourceTableCopyLockConflict, RetryDirective::Timed),
        (ErrorKind::ReplicationFeedbackUnavailable, RetryDirective::Timed),
        (ErrorKind::ReplicationSlotInUse, RetryDirective::Timed),
        (ErrorKind::ReplicationSlotInvalidated, RetryDirective::Manual),
    ] {
        let error = EtlError::from((kind, "Test replication failure"));
        assert_eq!(build_error_handling_policy(&error).retry_directive(), retry);
    }
}

#[test]
fn source_replica_identity_errors_require_manual_remediation() {
    let error = EtlError::from((ErrorKind::SourceReplicaIdentityError, "Replica identity"));

    let policy = build_error_handling_policy(&error);

    assert_eq!(policy.retry_directive(), RetryDirective::Manual);
    assert!(policy.solution().is_some());
}

/// Missing permissions get their own guidance, distinct from rejected
/// credentials and from the generic fallback.
#[test]
fn permission_denied_has_specific_manual_remediation() {
    let solution = |kind| build_error_handling_policy(&EtlError::from((kind, "Denied"))).solution();

    let denied = solution(ErrorKind::PermissionDenied);

    assert!(denied.is_some());
    assert_ne!(denied, solution(ErrorKind::DestinationAuthenticationError));
    assert_ne!(denied, solution(ErrorKind::Unknown));
}

/// Destination conflicts require manual resolution, including when wrapped
/// with a transient failure.
#[test]
fn destination_table_conflicts_have_specific_manual_remediation() {
    let conflict =
        EtlError::from((ErrorKind::DestinationTableAlreadyExists, "Destination table exists"));
    let connection_error =
        EtlError::from((ErrorKind::DestinationConnectionFailed, "Connection failed"));

    for error in [conflict.clone(), EtlError::from(vec![connection_error, conflict])] {
        let policy = build_error_handling_policy(&error);

        assert_eq!(policy.retry_directive(), RetryDirective::Manual);
        let solution = policy.solution().unwrap();
        assert!(solution.contains("If you previously deleted a pipeline"));
        assert!(solution.contains("Choose an unused destination location"));
        assert!(solution.contains("another pipeline is not using it"));
    }
}

/// A classification made where the error happened decides the directive,
/// even when the kind's default says otherwise.
#[test]
fn retryability_decides_the_directive_over_the_kind() {
    let rejected_timeout = EtlError::from((ErrorKind::DestinationTimeout, "Rejected"))
        .with_retryability(Retryability::Permanent);
    let busy_query = EtlError::from((ErrorKind::DestinationQueryFailed, "Busy"))
        .with_retryability(Retryability::Retryable);

    let rejected_policy = build_error_handling_policy(&rejected_timeout);
    assert_eq!(rejected_policy.retry_directive(), RetryDirective::Manual);
    assert!(rejected_policy.solution().is_some());
    let busy_policy = build_error_handling_policy(&busy_query);
    assert_eq!(busy_policy.retry_directive(), RetryDirective::Timed);
    assert_eq!(busy_policy.solution(), None);
}

/// An aggregate retries only when every error may succeed again, and its
/// guidance comes from the error that makes it permanent.
#[test]
fn aggregate_policy_follows_its_permanent_error() {
    let lost_connection = EtlError::from((ErrorKind::DestinationConnectionFailed, "Lost"));
    let bad_credentials =
        EtlError::from((ErrorKind::DestinationAuthenticationError, "Bad credentials"));
    let aggregate = EtlError::from(vec![lost_connection, bad_credentials.clone()]);

    let policy = build_error_handling_policy(&aggregate);

    assert_eq!(policy.retry_directive(), RetryDirective::Manual);
    assert_eq!(policy.solution(), build_error_handling_policy(&bad_credentials).solution());
}
