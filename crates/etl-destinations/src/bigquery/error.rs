//! BigQuery diagnostics and retry classification.
//!
//! Provider messages can contain SQL, credentials, URLs and rejected values.
//! Classify the original error once and retain only safe facts in ETL.

use std::{error::Error, fmt};

use etl::error::{ErrorKind, EtlError, Retryability};
use gcp_bigquery_client::{
    error::{BQError, ResponseError},
    google::cloud::bigquery::storage::v1::storage_error::StorageErrorCode,
    storage::{append_row_errors, storage_error_codes},
};
use tonic::Code;

use crate::retry::{ClassifiedError, classified_error, classified_error_with_detail};

/// A query can retry a request in place or replace a confirmed failed job.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RestRetry {
    SameRequest,
    NewJob,
}

/// Only a documented job failure in the primary reason permits replay with
/// a fresh request ID. A secondary diagnostic cannot confirm job outcome or
/// override cancellation. Preserve request retries for transport failures.
/// See <https://docs.cloud.google.com/bigquery/docs/errors>.
fn rest_retry(error: &ResponseError) -> Option<RestRetry> {
    let code = error.error.code;
    let mut retry = matches!(code, 429 | 500..=599).then_some(RestRetry::SameRequest);

    for (index, entry) in error.error.errors.iter().enumerate() {
        let Some(reason) = entry.get("reason").map(String::as_str) else { continue };
        match (index, code, reason) {
            (0, _, "stopped") | (_, 499, _) => return None,
            (
                0,
                400,
                "jobBackendError"
                | "jobInternalError"
                | "jobRateLimitExceeded"
                | "streamingDataUnavailable"
                | "vortexDataUnavailable",
            ) => return Some(RestRetry::NewJob),
            (_, _, "backendError" | "internalError" | "badGateway" | "rateLimitExceeded")
            | (0, 400, "storageUnusable")
            | (0, 403, "apiLimitExceeded")
            | (0, 409, "abortd") => retry = Some(RestRetry::SameRequest),
            _ => {}
        }
    }

    retry
}

/// Returns whether retrying a query error requires creating a new query job.
pub(super) fn query_retry_requires_new_request_id(error: &BQError) -> bool {
    matches!(error, BQError::ResponseError { error } if rest_retry(error) == Some(RestRetry::NewJob))
}

/// Extracts the gRPC status code as a string from a [`BQError`] for metrics
/// labeling.
pub(super) fn error_code_label(error: &BQError) -> &'static str {
    match error {
        BQError::TonicStatusError(status) => match status.code() {
            Code::Ok => "ok",
            Code::Cancelled => "cancelled",
            Code::Unknown => "unknown",
            Code::InvalidArgument => "invalid_argument",
            Code::DeadlineExceeded => "deadline_exceeded",
            Code::NotFound => "not_found",
            Code::AlreadyExists => "already_exists",
            Code::PermissionDenied => "permission_denied",
            Code::ResourceExhausted => "resource_exhausted",
            Code::FailedPrecondition => "failed_precondition",
            Code::Aborted => "aborted",
            Code::OutOfRange => "out_of_range",
            Code::Unimplemented => "unimplemented",
            Code::Internal => "internal",
            Code::Unavailable => "unavailable",
            Code::DataLoss => "data_loss",
            Code::Unauthenticated => "unauthenticated",
        },
        _ => "other",
    }
}

/// Transport failures, server errors, rate limits, schema updates that are
/// still propagating to Storage Write, and the gRPC codes BigQuery documents as
/// transient may succeed when sent again. Authentication failures, rejected
/// requests, malformed or redirected HTTP requests, and local errors repeat.
impl ClassifiedError for BQError {
    fn retryability(&self) -> Retryability {
        match self {
            BQError::RequestError(error) if !error.is_builder() && !error.is_redirect() => {
                Retryability::Retryable
            }
            // Incomplete HTTP errors previously surfaced as retryable decode failures.
            BQError::TonicTransportError(_) | BQError::InvalidResponse { .. } => {
                Retryability::Retryable
            }
            BQError::ResponseError { error } if rest_retry(error).is_some() => {
                Retryability::Retryable
            }
            BQError::TonicStatusError(status) => match status.code() {
                Code::Unavailable
                | Code::Internal
                | Code::Aborted
                | Code::Cancelled
                | Code::DeadlineExceeded
                | Code::ResourceExhausted
                | Code::Unknown => Retryability::Retryable,
                Code::InvalidArgument if is_retryable_schema_propagation_error(self) => {
                    Retryability::Retryable
                }
                _ => Retryability::Permanent,
            },
            _ => Retryability::Permanent,
        }
    }
}

/// Returns true when the request-level BigQuery error matches the documented
/// Storage Write schema-propagation cases.
///
/// BigQuery documents `StorageErrorCode::SCHEMA_MISMATCH_EXTRA_FIELDS` as the
/// structured signal for schema mismatch during appends. We fall back to the
/// observed schema-mismatch message forms only when BigQuery does not provide a
/// structured storage error code in the gRPC details.
pub(super) fn is_retryable_schema_propagation_error(error: &BQError) -> bool {
    let BQError::TonicStatusError(status) = error else {
        return false;
    };

    // A verified column name may itself match a schema propagation message.
    if status.code() != Code::InvalidArgument || append_row_errors(status).is_some() {
        return false;
    }

    let storage_error_codes = storage_error_codes(status);
    if !storage_error_codes.is_empty() {
        return storage_error_codes.contains(&StorageErrorCode::SchemaMismatchExtraFields);
    }

    let message = status.message().to_ascii_lowercase();
    message.contains("missing in the proto message")
        || message.contains("extra proto fields")
        || message.contains("schema_mismatch_extra_field")
}

/// Returns whether BigQuery rejected `DROP DEFAULT` because no default exists.
fn missing_default(error: &ResponseError) -> bool {
    error.error.code == 400
        && error.error.errors.iter().any(|nested_error| {
            nested_error.get("reason").is_some_and(|reason| reason == "invalid")
                && nested_error.get("message").is_some_and(|message| {
                    message.starts_with("Cannot DROP DEFAULT value from column ")
                        && message.ends_with(" which does not have a DEFAULT value.")
                })
        })
}

/// Returns whether any nested error in a BigQuery REST response has `reason`.
fn has_response_reason(error: &ResponseError, reason: &str) -> bool {
    error.error.errors.iter().any(|nested_error| {
        nested_error.get("reason").is_some_and(|nested_reason| nested_reason == reason)
    })
}

/// A provider failure stripped of source chains, response bodies and metadata.
/// Keep the decisions needed after conversion, even for multi-reason responses.
#[derive(Debug)]
struct BigQueryFailure {
    summary: String,
    retryability: Retryability,
    #[cfg(any(feature = "test-utils", feature = "benchmarking"))]
    http_status: Option<i64>,
    missing_default: bool,
    new_job: bool,
}

impl fmt::Display for BigQueryFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.summary)
    }
}

impl Error for BigQueryFailure {}

impl ClassifiedError for BigQueryFailure {
    fn retryability(&self) -> Retryability {
        self.retryability
    }
}

/// Looks up the sanitized cause used by query and DDL recovery.
fn failure(error: &EtlError) -> Option<&BigQueryFailure> {
    error.source()?.downcast_ref()
}

/// Returns whether a column already had no default.
pub(super) fn is_missing_column_default_error(error: &EtlError) -> bool {
    failure(error).is_some_and(|failure| failure.missing_default)
}

/// Returns whether BigQuery confirmed a failed job that can be replaced.
pub(super) fn requires_new_job(error: &EtlError) -> bool {
    failure(error).is_some_and(|failure| failure.new_job)
}

/// Recognizes a missing resource in verification queries.
#[cfg(any(feature = "test-utils", feature = "benchmarking"))]
pub(super) fn is_not_found(error: &EtlError) -> bool {
    failure(error).is_some_and(|failure| failure.http_status == Some(404))
}

/// Only fixed descriptions leave this boundary. In particular, even a
/// syntactically valid identifier in an arbitrary query can be a literal.
fn invalid_query_hint(message: &str) -> &'static str {
    if message.starts_with("Syntax error:") {
        "Check the generated SQL syntax and identifiers."
    } else if message.starts_with("Column already exists") {
        "The column already exists. Check the destination schema."
    } else if message.starts_with("Unrecognized name:") || message.starts_with("Column not found") {
        "Check that the referenced column exists in the destination schema."
    } else if message.starts_with("ALTER TABLE ALTER COLUMN SET DATA TYPE") {
        "Check whether BigQuery supports this column type change."
    } else if message.starts_with("Required field") {
        "Check required columns for missing or null values."
    } else if message.starts_with("Could not cast") || message.starts_with("Bad ") {
        "Check that values and defaults match the destination column types."
    } else if message.starts_with("division by zero") {
        "The query attempted division by zero."
    } else {
        "Check the query, column types and destination schema."
    }
}

/// Map only documented reasons. A reason, location or message can otherwise
/// contain arbitrary provider text. See <https://cloud.google.com/bigquery/docs/errors>.
fn rest_detail(error: &ResponseError) -> String {
    let code = error.error.code;
    let mut reasons = Vec::new();
    let mut hint = None;
    for entry in &error.error.errors {
        let Some(reason) = entry.get("reason").map(String::as_str) else { continue };
        let advice = match reason {
            "accessDenied" => {
                "Check permissions on the target resource and permission to create query jobs."
            }
            "authError" | "invalidCredentials" | "unauthenticated" => {
                "Verify the service account and its credentials."
            }
            "invalidUser" => "Check the credentials configured for the scheduled query.",
            "policyViolation" => "Check organization policies and service perimeter restrictions.",
            "termsOfServiceNotAccepted" => {
                "Check whether the project has accepted the BigQuery terms of service."
            }
            "notFound" => {
                "Check that the resource exists and its location matches the query location."
            }
            "abortd" => "Check for conflicting operations on the same resource.",
            "resourceInUse" => {
                "Check for active jobs or dependent resources before deleting the resource."
            }
            "preconditionFailed" => "Check the current resource state and request preconditions.",
            "duplicate" => "Check for an existing resource or job with the same identifier.",
            "billingNotEnabled" => "Check billing for the BigQuery project.",
            "billingTierLimitExceeded" => "Reduce query complexity or review the billing tier.",
            "bytesBilledLimitExceeded" => {
                "Compare the estimated bytes processed with the query's maximum bytes billed."
            }
            "apiLimitExceeded" => "Check API request limits and the rate of metadata updates.",
            "quotaExceeded" => "Review BigQuery quota usage and limits before retrying.",
            "rateLimitExceeded" | "jobRateLimitExceeded" => {
                "Reduce request frequency or concurrent jobs."
            }
            "resourcesExceeded" => "Reduce query complexity or resource usage.",
            "responseTooLarge" => "Reduce the query result size.",
            "invalidQuery" => {
                invalid_query_hint(entry.get("message").unwrap_or(&error.error.message))
            }
            "badRequest" => {
                "Check request parameters and whether recently streamed rows can be modified."
            }
            "required" => "Check for missing required request parameters.",
            "invalid" => "Check the request parameters and destination schema.",
            "backendError" | "badGateway" | "internalError" | "jobBackendError"
            | "jobInternalError" => {
                "BigQuery encountered a server error. Check service health if it persists."
            }
            "timeout" => "Check the job outcome and query duration.",
            "stopped" => "The job was stopped. Check its cancellation history.",
            "blocked" => "Check project restrictions with Google Cloud support.",
            "notImplemented" => "Check whether BigQuery supports this operation.",
            "storageUnusable" => "BigQuery could not access table storage. Check service health.",
            "streamingDataUnavailable" | "vortexDataUnavailable" => {
                "Recently streamed data is temporarily unavailable to the query."
            }
            "userOwnedResourceError" => "Check the external resource and its access permissions.",
            "tableUnavailable" => "Check whether the table and its underlying data are accessible.",
            _ => continue,
        };
        hint.get_or_insert(advice);
        if !reasons.contains(&reason) {
            reasons.push(reason);
        }
        if reasons.len() == 3 {
            break;
        }
    }
    let mut detail = format!("http_status={code}");
    if !reasons.is_empty() {
        detail.push_str(&format!(", reason={}", reasons.join(",")));
    }
    let hint = hint.unwrap_or(match code {
        401 => "Verify the service account credentials.",
        403 => "Check resource access, quotas and project restrictions.",
        404 => "Check the resource name and location.",
        413 => "Reduce the request size.",
        429 => "Check request rates and quotas.",
        500..=599 => "Check BigQuery service health if the failure persists.",
        _ => "Check the request and destination configuration.",
    });
    format!("{detail}. {hint}")
}

/// Prefer typed Storage Write details. Fall back to fixed categories for
/// responses without details, never to the message itself.
pub(super) fn storage_detail(error: &BQError) -> String {
    let BQError::TonicStatusError(status) = error else { return String::new() };
    let mut detail = format!("grpc_code={}", error_code_label(error));
    if let Some((summary, _)) = append_row_errors(status) {
        return format!("{detail}, {summary}");
    }
    let codes = storage_error_codes(status);
    if !codes.is_empty() {
        let names = codes.iter().map(StorageErrorCode::as_str_name).collect::<Vec<_>>();
        detail.push_str(&format!(", storage_error_codes={}", names.join(",")));
    }
    let hint = match codes.first() {
        Some(
            StorageErrorCode::CmekNotProvided
            | StorageErrorCode::InvalidCmekProvided
            | StorageErrorCode::CmekEncryptionError,
        ) => "Check the table encryption key and its configuration.",
        Some(StorageErrorCode::KmsPermissionDenied) => {
            "Check the BigQuery service agent's permissions on the encryption key."
        }
        Some(StorageErrorCode::KmsServiceError) => "Check Cloud KMS service health.",
        Some(StorageErrorCode::TableNotFound | StorageErrorCode::StreamNotFound) => {
            "Check whether the target table or stream was deleted or recreated."
        }
        Some(StorageErrorCode::OffsetAlreadyExists | StorageErrorCode::OffsetOutOfRange) => {
            "Check the committed stream offset before replaying writes."
        }
        Some(
            StorageErrorCode::StreamAlreadyCommitted
            | StorageErrorCode::StreamFinalized
            | StorageErrorCode::InvalidStreamState
            | StorageErrorCode::InvalidStreamType,
        ) => "Check the write stream type and state.",
        Some(StorageErrorCode::SchemaMismatchExtraFields) => {
            "The writer schema has extra fields. Check for pending schema changes."
        }
        _ if is_retryable_schema_propagation_error(error) => {
            "The writer and table schemas differ. Check for pending schema changes."
        }
        _ => match status.code() {
            Code::Unauthenticated => "Verify the service account credentials.",
            Code::PermissionDenied => {
                "Verify the destination table exists and the service account can write to it."
            }
            Code::NotFound => {
                "Check whether the destination table or stream was deleted or recreated."
            }
            Code::ResourceExhausted => "Check Storage Write throughput and connection quotas.",
            Code::InvalidArgument
                if status.message().starts_with("The proto field ")
                    && status.message().contains(", the proto field type ") =>
            {
                "The writer field type differs from the BigQuery column type."
            }
            Code::InvalidArgument => "Check the writer schema, field types and request size.",
            Code::FailedPrecondition => "Check the destination table and write stream state.",
            Code::Unavailable
            | Code::Internal
            | Code::Unknown
            | Code::DeadlineExceeded
            | Code::Cancelled
            | Code::Aborted => {
                "The write outcome may be unknown. Check connectivity and BigQuery service health."
            }
            _ => return detail,
        },
    };
    format!("{detail}. {hint}")
}

/// Classify before dropping provider data.
fn classify(err: &BQError) -> (ErrorKind, &'static str) {
    match err {
        BQError::InvalidServiceAccountKey(_) => {
            (ErrorKind::DestinationAuthenticationError, "Invalid BigQuery service account key")
        }
        BQError::InvalidServiceAccountAuthenticator(_) => (
            ErrorKind::DestinationAuthenticationError,
            "Invalid BigQuery service account authenticator",
        ),
        BQError::InvalidInstalledFlowAuthenticator(_) => (
            ErrorKind::DestinationAuthenticationError,
            "Invalid BigQuery installed flow authenticator",
        ),
        BQError::InvalidApplicationDefaultCredentialsAuthenticator(_) => (
            ErrorKind::DestinationAuthenticationError,
            "Invalid BigQuery application default credentials",
        ),
        BQError::InvalidAuthorizedUserAuthenticator(_) => (
            ErrorKind::DestinationAuthenticationError,
            "Invalid BigQuery authorized user authenticator",
        ),
        BQError::AuthError(_) => {
            (ErrorKind::DestinationAuthenticationError, "BigQuery authentication error")
        }
        BQError::YupAuthError(_) => {
            (ErrorKind::DestinationAuthenticationError, "BigQuery OAuth authentication error")
        }
        BQError::NoToken => {
            (ErrorKind::DestinationAuthenticationError, "BigQuery authentication token missing")
        }

        BQError::InvalidResponse { .. } => {
            (ErrorKind::DestinationIoError, "BigQuery returned an incomplete HTTP error response")
        }
        BQError::RequestError(_) => (ErrorKind::DestinationIoError, "BigQuery request failed"),
        BQError::TonicTransportError(_) => {
            (ErrorKind::DestinationIoError, "BigQuery transport error")
        }

        // Access errors. A 403 can also mean a rate limit or quota, so a
        // missing grant is identified by its reason.
        BQError::ResponseError { error } if error.error.code == 401 => {
            (ErrorKind::DestinationAuthenticationError, "BigQuery authentication failed")
        }
        BQError::ResponseError { error } if has_response_reason(error, "accessDenied") => {
            (ErrorKind::PermissionDenied, "BigQuery access denied")
        }

        BQError::ResponseError { error } => {
            let description = match error.error.code {
                _ if has_response_reason(error, "quotaExceeded") => "BigQuery quota exceeded",
                _ if has_response_reason(error, "invalidQuery") => "BigQuery rejected the query",
                _ if has_response_reason(error, "rateLimitExceeded")
                    || has_response_reason(error, "jobRateLimitExceeded") =>
                {
                    "BigQuery rate limit exceeded"
                }
                404 => "BigQuery resource not found",
                409 => "BigQuery resource conflict",
                429 => "BigQuery request throttled",
                500..=599 => "BigQuery service error",
                _ => "BigQuery request rejected",
            };
            (ErrorKind::DestinationQueryFailed, description)
        }
        BQError::NoDataAvailable => {
            (ErrorKind::InvalidState, "BigQuery result set positioning error")
        }
        BQError::InvalidColumnIndex { .. } => {
            (ErrorKind::InvalidData, "BigQuery invalid column index")
        }
        BQError::InvalidColumnName { .. } => {
            (ErrorKind::InvalidData, "BigQuery invalid column name")
        }
        BQError::InvalidColumnType { .. } => {
            (ErrorKind::ConversionError, "BigQuery column type mismatch")
        }

        BQError::SerializationError(_) => {
            (ErrorKind::SerializationError, "BigQuery JSON serialization error")
        }

        BQError::TonicInvalidMetadataValueError(_) => {
            (ErrorKind::InvalidData, "BigQuery invalid metadata value")
        }
        BQError::TonicStatusError(status) if append_row_errors(status).is_some() => {
            (ErrorKind::DestinationError, "BigQuery rejected rows in the append request")
        }
        BQError::TonicStatusError(status) => match status.code() {
            Code::Unavailable => (ErrorKind::DestinationError, "BigQuery unavailable"),

            Code::Internal => (ErrorKind::DestinationError, "BigQuery internal error"),

            Code::Aborted => (ErrorKind::DestinationError, "BigQuery operation aborted"),

            Code::Cancelled => (ErrorKind::DestinationError, "BigQuery operation cancelled"),

            // The append may have completed remotely. The Storage Write client
            // retries the same CDC mutations before surfacing this failure.
            Code::DeadlineExceeded => (ErrorKind::DestinationError, "BigQuery deadline exceeded"),

            Code::ResourceExhausted => (ErrorKind::DestinationError, "BigQuery resource exhausted"),

            // The library has already retried recognized stream-close cases.
            // Remaining precondition failures require operator intervention.
            Code::FailedPrecondition => {
                (ErrorKind::DestinationError, "BigQuery precondition failed")
            }

            // Transport failures can leave the remote outcome unknown. The
            // library handles recognized transient cases before this mapping.
            Code::Unknown => (ErrorKind::DestinationError, "BigQuery unknown error"),

            // The credentials were accepted but lack an IAM grant.
            Code::PermissionDenied => (ErrorKind::PermissionDenied, "BigQuery permission denied"),

            Code::Unauthenticated => {
                (ErrorKind::DestinationAuthenticationError, "BigQuery authentication failed")
            }

            Code::InvalidArgument => (ErrorKind::DestinationError, "BigQuery invalid argument"),

            Code::NotFound => (ErrorKind::DestinationTableMissing, "BigQuery entity not found"),

            Code::AlreadyExists => {
                (ErrorKind::DestinationTableAlreadyExists, "BigQuery entity already exists")
            }

            Code::OutOfRange => (ErrorKind::DestinationError, "BigQuery offset out of range"),

            Code::Unimplemented => {
                (ErrorKind::DestinationError, "BigQuery operation not supported")
            }

            Code::DataLoss => (ErrorKind::DestinationError, "BigQuery data loss"),

            Code::Ok => (ErrorKind::DestinationError, "BigQuery unexpected ok status"),
        },

        BQError::SemaphorePermitError(_) => {
            (ErrorKind::DestinationError, "BigQuery semaphore permit error")
        }
        BQError::TokioTaskError(_) => {
            (ErrorKind::DestinationError, "BigQuery task execution error")
        }
        BQError::ConnectionPoolError(_) => {
            (ErrorKind::DestinationError, "BigQuery connection pool error")
        }
    }
}

/// Converts a client error without retaining its raw source chain.
pub(super) fn provider_error(err: BQError, context: &str) -> EtlError {
    let (kind, description) = classify(&err);

    let rest = match &err {
        BQError::ResponseError { error } => Some(error),
        _ => None,
    };
    let source = BigQueryFailure {
        summary: err.to_string(),
        retryability: err.retryability(),
        #[cfg(any(feature = "test-utils", feature = "benchmarking"))]
        http_status: rest.map(|error| error.error.code),
        missing_default: rest.is_some_and(missing_default),
        new_job: query_retry_requires_new_request_id(&err),
    };
    let detail = match &err {
        BQError::ResponseError { error } => rest_detail(error),
        BQError::InvalidResponse { status } => format!(
            "http_status={}. Check connectivity and intermediary services.",
            status.as_u16()
        ),
        BQError::TonicStatusError(_) => storage_detail(&err),
        BQError::RequestError(error) if error.is_timeout() => {
            "HTTP request timed out. Check connectivity and service health.".into()
        }
        BQError::RequestError(error) if error.is_connect() => {
            "Could not connect to BigQuery. Check DNS, TLS and network access.".into()
        }
        BQError::RequestError(error) if error.is_decode() => {
            "Could not decode the BigQuery response.".into()
        }
        BQError::RequestError(error) if error.is_redirect() => {
            "The HTTP redirect could not be followed.".into()
        }
        BQError::RequestError(error) if error.is_builder() => {
            "Could not construct the BigQuery request.".into()
        }
        BQError::TonicTransportError(_) => {
            "Check network and TLS access to the Storage Write API.".into()
        }
        BQError::InvalidColumnIndex { col_index }
        | BQError::InvalidColumnType { col_index, .. } => format!("column_index={col_index}"),
        BQError::SerializationError(error) => {
            format!("line={}, column={}", error.line(), error.column())
        }
        _ if kind == ErrorKind::DestinationAuthenticationError => {
            "Check the service account key, token endpoint and system clock.".into()
        }
        _ => String::new(),
    };
    let detail = match (context.is_empty(), detail.is_empty()) {
        (true, true) => return classified_error(kind, description, source),
        (true, false) => detail,
        (false, true) => context.to_owned(),
        (false, false) => format!("{context}, {detail}"),
    };
    classified_error_with_detail(kind, description, detail, source)
}

/// The local parser omits rejected values. Only this call path can retain
/// typed credential JSON positions and file I/O causes.
pub(super) fn key_error(error: BQError) -> EtlError {
    classified_error(
        ErrorKind::DestinationAuthenticationError,
        "Invalid BigQuery service account key",
        error,
    )
}

/// Converts a failure without operation-specific context.
pub(super) fn bq_error_to_etl_error(error: BQError) -> EtlError {
    provider_error(error, "")
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use gcp_bigquery_client::{
        error::NestedResponseError,
        google::{cloud::bigquery::storage::v1::StorageError, rpc::Status as GoogleRpcStatus},
    };
    use prost::Message;
    use tonic::Status;

    use super::*;

    /// Checks the exception chain and diagnostic formatting used by Sentry.
    fn assert_redacted(error: &EtlError) {
        let mut current: Option<&(dyn Error + 'static)> = Some(error);
        while let Some(cause) = current {
            assert!(!format!("{cause} {cause:?}").contains("untrusted"));
            current = cause.source();
        }
        assert!(!error.detail().unwrap_or_default().contains("untrusted"));
    }

    /// Builds a response with arbitrary text in every provider-controlled
    /// field.
    fn rest(code: i64, reasons: &[&str], message: &str) -> BQError {
        BQError::ResponseError {
            error: ResponseError {
                error: NestedResponseError {
                    code,
                    errors: reasons
                        .iter()
                        .map(|reason| {
                            [
                                ("reason".into(), (*reason).into()),
                                ("message".into(), message.into()),
                                ("location".into(), "untrusted".into()),
                                ("debugInfo".into(), "untrusted".into()),
                            ]
                            .into_iter()
                            .collect()
                        })
                        .collect(),
                    message: "untrusted".into(),
                    status: "untrusted".into(),
                },
            },
        }
    }

    #[test]
    fn long_reason_lists_are_bounded_and_do_not_authorize_replay() {
        let error = provider_error(
            rest(
                400,
                &["untrusted", "invalid", "invalid", "timeout", "duplicate", "jobInternalError"],
                "untrusted",
            ),
            "operation=query",
        );
        assert_redacted(&error);
        let detail = error.detail().unwrap();
        assert!(detail.contains("http_status=400, reason=invalid,timeout,duplicate."));
        assert!(!detail.contains("jobInternalError"));
        assert!(!requires_new_job(&error));
        assert_eq!(error.retryability(), Retryability::Permanent);
    }

    #[test]
    fn secondary_reasons_cannot_replace_jobs_or_override_cancellation() {
        for (code, reasons, retryability) in [
            (499, ["stopped", "backendError"], Retryability::Permanent),
            (499, ["stopped", "jobInternalError"], Retryability::Permanent),
            (403, ["accessDenied", "jobRateLimitExceeded"], Retryability::Permanent),
            (400, ["invalidQuery", "jobInternalError"], Retryability::Permanent),
            (503, ["backendError", "jobBackendError"], Retryability::Retryable),
            (400, ["invalidQuery", "vortexDataUnavailable"], Retryability::Permanent),
            (403, ["accessDenied", "apiLimitExceeded"], Retryability::Permanent),
            (409, ["duplicate", "abortd"], Retryability::Permanent),
            (400, ["backendError", "streamingDataUnavailable"], Retryability::Retryable),
        ] {
            let error = bq_error_to_etl_error(rest(code, &reasons, "untrusted"));
            assert_eq!(error.retryability(), retryability);
            assert!(!requires_new_job(&error));
            assert_redacted(&error);
        }
    }

    #[test]
    fn query_hints_do_not_copy_sql_literals_or_provider_identifiers() {
        for (prefix, expected) in [
            ("Syntax error:", "syntax"),
            ("Unrecognized name:", "referenced column"),
            ("Column already exists", "already exists"),
            ("ALTER TABLE ALTER COLUMN SET DATA TYPE", "type change"),
            ("Bad int64 value:", "column types"),
            ("Required field", "required columns"),
            ("", "destination schema"),
        ] {
            let error = provider_error(
                rest(400, &["invalidQuery"], &format!("{prefix} untrusted")),
                "operation=set_default, table=events, column=created_at",
            );
            assert_redacted(&error);
            let detail = error.detail().unwrap();
            assert!(detail.contains("table=events, column=created_at"));
            assert!(detail.contains(expected));
        }
    }

    #[test]
    fn rest_guidance_distinguishes_limits_access_and_service_failures() {
        for (code, reason, hint) in [
            (400, "badRequest", "recently streamed"),
            (400, "invalid", "destination schema"),
            (400, "invalidQuery", "destination schema"),
            (400, "jobBackendError", "server error"),
            (400, "jobInternalError", "server error"),
            (400, "jobRateLimitExceeded", "request frequency"),
            (400, "preconditionFailed", "resource state"),
            (400, "resourceInUse", "dependent resources"),
            (400, "resourcesExceeded", "resource usage"),
            (400, "storageUnusable", "table storage"),
            (400, "tableUnavailable", "underlying data"),
            (400, "timeout", "job outcome"),
            (400, "streamingDataUnavailable", "streamed data"),
            (400, "vortexDataUnavailable", "streamed data"),
            (400, "userOwnedResourceError", "external resource"),
            (400, "billingTierLimitExceeded", "billing tier"),
            (400, "bytesBilledLimitExceeded", "maximum bytes billed"),
            (400, "invalidUser", "scheduled query"),
            (400, "required", "required request"),
            (401, "unauthenticated", "credentials"),
            (401, "authError", "credentials"),
            (403, "apiLimitExceeded", "metadata updates"),
            (403, "policyViolation", "organization policies"),
            (403, "termsOfServiceNotAccepted", "terms of service"),
            (403, "blocked", "project restrictions"),
            (403, "responseTooLarge", "result size"),
            (403, "accessDenied", "permissions"),
            (403, "quotaExceeded", "quota usage"),
            (403, "rateLimitExceeded", "request frequency"),
            (403, "billingNotEnabled", "billing"),
            (404, "notFound", "location"),
            (409, "abortd", "conflicting operations"),
            (409, "duplicate", "existing resource"),
            (413, "untrusted", "request size"),
            (429, "untrusted", "request rates"),
            (499, "stopped", "cancellation history"),
            (500, "internalError", "server error"),
            (501, "notImplemented", "supports this operation"),
            (503, "backendError", "service health"),
        ] {
            let error = bq_error_to_etl_error(rest(code, &[reason], "untrusted"));
            assert_redacted(&error);
            assert!(error.detail().unwrap().contains(hint));
        }
    }

    #[test]
    fn grpc_codes_and_storage_details_survive_without_metadata_or_entity_paths() {
        for code in [
            StorageErrorCode::KmsPermissionDenied,
            StorageErrorCode::SchemaMismatchExtraFields,
            StorageErrorCode::OffsetOutOfRange,
            StorageErrorCode::TableNotFound,
        ] {
            let mut rpc = GoogleRpcStatus {
                code: Code::InvalidArgument.into(),
                message: "untrusted".into(),
                details: vec![Default::default()],
            };
            rpc.details[0].type_url =
                "type.googleapis.com/google.cloud.bigquery.storage.v1.StorageError".into();
            rpc.details[0].value = StorageError {
                code: code.into(),
                entity: "untrusted".into(),
                error_message: "untrusted".into(),
            }
            .encode_to_vec();
            let mut status = Status::with_details(
                Code::InvalidArgument,
                "untrusted",
                rpc.encode_to_vec().into(),
            );
            status.metadata_mut().insert("test", "untrusted".parse().unwrap());
            let error = bq_error_to_etl_error(status.into());
            assert_redacted(&error);
            let detail = error.detail().unwrap();
            assert!(detail.contains("grpc_code=invalid_argument"));
            assert!(detail.contains(code.as_str_name()));
        }
    }

    #[test]
    fn provider_sources_are_excluded_even_when_debugging() {
        for error in [
            BQError::from(Status::with_details(Code::Internal, "untrusted", vec![0xff].into())),
            BQError::from(serde_json::from_str::<bool>(r#""untrusted""#).unwrap_err()),
            BQError::ConnectionPoolError("untrusted".into()),
            BQError::InvalidServiceAccountKey(std::io::Error::other("untrusted")),
            BQError::InvalidServiceAccountAuthenticator(std::io::Error::other("untrusted")),
            BQError::InvalidColumnType {
                col_index: 1,
                col_type: "untrusted".into(),
                type_requested: "untrusted".into(),
            },
            BQError::from(
                reqwest::Client::new()
                    .get("https://untrusted.invalid")
                    .header("invalid header", "untrusted")
                    .build()
                    .unwrap_err(),
            ),
        ] {
            assert_redacted(&bq_error_to_etl_error(error));
        }
    }
}
