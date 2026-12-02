use crate::error::{ErrorKind, EtlError, Retryability};

/// Retry behavior for a classified error.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) enum RetryDirective {
    /// The operation can be retried automatically with worker-defined timing.
    Timed,
    /// The operation should only be retried after manual intervention.
    Manual,
    /// The operation should not be retried.
    #[cfg_attr(not(feature = "failpoints"), expect(dead_code))]
    NoRetry,
}

/// Policy describing how an [`EtlError`] should be handled by workers.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub(crate) struct ErrorHandlingPolicy {
    retry_directive: RetryDirective,
    solution: Option<&'static str>,
}

impl ErrorHandlingPolicy {
    /// Creates a new policy with all directives.
    const fn new(retry_directive: RetryDirective, solution: Option<&'static str>) -> Self {
        Self { retry_directive, solution }
    }

    /// Returns `true` if this policy involves a retry.
    pub(crate) fn should_retry(&self) -> bool {
        self.retry_directive == RetryDirective::Timed
    }

    /// Returns the retry directive for this policy.
    pub(crate) fn retry_directive(&self) -> RetryDirective {
        self.retry_directive
    }

    /// Returns an optional operator-facing solution message.
    pub(crate) fn solution(&self) -> Option<&'static str> {
        self.solution
    }
}

/// Returns the forced policy for a fault-injection error kind.
#[cfg(feature = "failpoints")]
fn failpoint_policy(kind: ErrorKind) -> Option<ErrorHandlingPolicy> {
    match kind {
        ErrorKind::WithNoRetry => Some(ErrorHandlingPolicy::new(
            RetryDirective::NoRetry,
            Some("Cannot retry this error."),
        )),
        ErrorKind::WithManualRetry => Some(ErrorHandlingPolicy::new(
            RetryDirective::Manual,
            Some("Manually trigger retry after resolving the issue."),
        )),
        ErrorKind::WithTimedRetry => Some(ErrorHandlingPolicy::new(
            RetryDirective::Timed,
            Some("Will automatically retry after the configured delay."),
        )),
        _ => None,
    }
}

/// Returns the kind of the error that makes `error` permanent.
///
/// An aggregate is permanent because of its first permanent member, so its
/// operator guidance comes from that member rather than from its first error.
fn permanent_kind(error: &EtlError) -> ErrorKind {
    let permanent_member = error.errors().and_then(|errors| {
        errors.iter().find(|error| error.retryability() == Retryability::Permanent)
    });

    permanent_member.map_or_else(|| error.kind(), permanent_kind)
}

/// Returns operator guidance for a permanent error of `kind`.
fn manual_solution(kind: ErrorKind) -> &'static str {
    match kind {
        ErrorKind::SourceAuthenticationError => {
            "Verify source database credentials and authentication token validity."
        }
        ErrorKind::DestinationAuthenticationError => {
            "Verify destination credentials and authentication token validity."
        }
        ErrorKind::PermissionDenied => {
            "Grant the source database role or destination account the permissions required by the \
             denied operation."
        }
        ErrorKind::SourceSchemaError => {
            "Update the Postgres database schema to resolve compatibility issues."
        }
        ErrorKind::SourceReplicaIdentityError => {
            "Change the affected Postgres table's replica identity as the error describes, then \
             resynchronize the table, because changes already in the replication stream keep the \
             old identity. For partial update rows, run ALTER TABLE ... REPLICA IDENTITY FULL; on \
             a partitioned table, also run it on each partition. Otherwise, use REPLICA IDENTITY \
             DEFAULT with a primary key, or USING INDEX when the destination supports it."
        }
        ErrorKind::NullValuesNotSupportedInArrayInDestination => {
            "Remove NULL values from array columns in the Postgres tables."
        }
        ErrorKind::UnsupportedValueInDestination => {
            "Update the value in the Postgres table to make sure it's compatible."
        }
        ErrorKind::UnsupportedSourceValue => {
            "Update the value in the Postgres table so ETL can decode it. The error detail names \
             the limit the value exceeds."
        }
        ErrorKind::SourceConfigurationLimitExceeded => {
            "Verify the configured limits for Postgres, for example, the maximum number of \
             replication slots."
        }
        ErrorKind::ReplicationSlotNotCreated => {
            "Verify the Postgres database allows creation of new replication slots."
        }
        ErrorKind::SourceSnapshotTooOld => {
            "Check replication slot status and database configuration."
        }
        ErrorKind::DestinationTableAlreadyExists => {
            "A destination table already exists. If you previously deleted a pipeline, its \
             replicated data was preserved. Choose an unused destination location, or remove the \
             conflicting table only after confirming its data is no longer needed and another \
             pipeline is not using it."
        }
        ErrorKind::DestinationLayoutUnsupported => {
            "Use a supported Snowflake source and CDC table layout. Resynchronize after \
             incompatible key, schema, publication, or history changes; restarting alone does not \
             rebuild the destination history."
        }
        ErrorKind::DestinationSchemaRewind => {
            "Resynchronize the affected table. The destination schema is ahead of the replayed \
             replication stream, so the replayed schema snapshot cannot be applied safely."
        }
        ErrorKind::TableSyncWorkerPanic => {
            "Inspect the table sync worker panic logs and manually retry the table."
        }
        ErrorKind::TaskPanic | ErrorKind::TaskCancelled => {
            "Inspect the task failure and resolve its cause before manually retrying."
        }
        _ => {
            "There is no single prescribed solution for this error. The issue may still be \
             recoverable with manual intervention based on the specific context. If it persists \
             after rollback and targeted fixes, please contact support."
        }
    }
}

/// Returns operator guidance for a retryable error of `kind`, if any.
fn retry_solution(kind: ErrorKind) -> Option<&'static str> {
    match kind {
        ErrorKind::SourceTableCopyLockConflict => Some(
            "Allow conflicting source DDL to finish before retrying the entire table copy with a \
             fresh snapshot. Schedule DDL outside initial copy if conflicts persist.",
        ),
        _ => None,
    }
}

/// Builds an [`ErrorHandlingPolicy`] from an [`EtlError`] to determine in a
/// unified way how errors should be handled.
///
/// The retry directive follows [`EtlError::retryability`] alone. Retry
/// attempts are bounded, so persistent failures still require intervention.
/// The [`ErrorKind`] only selects operator guidance.
pub(crate) fn build_error_handling_policy(error: &EtlError) -> ErrorHandlingPolicy {
    // Fault-injection kinds force a directive regardless of classification.
    #[cfg(feature = "failpoints")]
    if let Some(policy) = failpoint_policy(error.kind()) {
        return policy;
    }

    match error.retryability() {
        Retryability::Retryable => {
            ErrorHandlingPolicy::new(RetryDirective::Timed, retry_solution(error.kind()))
        }
        Retryability::Permanent => ErrorHandlingPolicy::new(
            RetryDirective::Manual,
            Some(manual_solution(permanent_kind(error))),
        ),
    }
}

#[cfg(test)]
#[path = "error_policy_test.rs"]
mod tests;
