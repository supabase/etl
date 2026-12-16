use std::{error::Error as _, fmt, io, num::NonZeroU16};

use etl::{
    error::{ErrorKind, EtlError, EtlResult, Retryability},
    etl_error,
    pipeline::PipelineId,
    schema::{ColumnSchema, ReplicatedTableSchema, TableId, TableName, Type, is_array_type},
};
use etl_config::shared::{
    BigQueryPartitionBy, BigQueryTableOptions, BigQueryTimePartitionGranularity,
};
use gcp_bigquery_client::{
    Client,
    client_builder::ClientBuilder,
    error::{BQError, ResponseError},
    google::{
        cloud::bigquery::storage::v1::{
            RowError, StorageError, row_error::RowErrorCode, storage_error::StorageErrorCode,
        },
        rpc::Status as GoogleRpcStatus,
    },
    model::{
        query_parameter::QueryParameter, query_parameter_type::QueryParameterType,
        query_parameter_value::QueryParameterValue, query_request::QueryRequest,
        query_response::ResultSet,
    },
    storage::{
        AppendRequest, AppendResult, StorageApiConfig, StreamName, TableDescriptor,
        append_row_errors,
    },
    yup_oauth2::ServiceAccountKey,
};
use metrics::counter;
use prost::Message;
use rand::{random, random_range};
use reqwest::Client as HttpClient;
use serde::{
    Deserialize, Deserializer,
    de::{self, MapAccess, Visitor},
};
use tokio::time::{Duration, Instant, sleep};
use tonic::Code;
use tracing::{debug, error, info, warn};

use crate::{
    bigquery::{
        BIGQUERY_COLUMN_NAME_MAPPING,
        encoding::BigQueryTableRow,
        metrics::{
            ETL_BQ_APPEND_BATCHES_BATCH_ERRORS_TOTAL, ETL_BQ_APPEND_BATCHES_BATCH_ROW_ERRORS_TOTAL,
        },
        query::execute_query,
        schema::{create_columns_spec, postgres_to_bigquery_type},
        sql::{quote_identifier, quote_information_schema_tables_path, quote_table_path},
    },
    retry::{ClassifiedError, classified_error, classified_error_with_detail},
};

/// Multiplier for calculating max inflight requests from pool size.
///
/// The maximum number of inflight requests is `connection_pool_size *
/// MAX_INFLIGHT_REQUESTS_PER_CONNECTION`.
const MAX_INFLIGHT_REQUESTS_PER_CONNECTION: usize = 100;

/// Maximum safe value for inflight requests to prevent resource exhaustion.
///
/// This upper bound ensures reasonable memory usage and prevents overflow when
/// computing max inflight requests from connection pool size.
const MAX_SAFE_INFLIGHT_REQUESTS: usize = 100_000;

/// Retry window for locally retryable BigQuery Storage Write append errors.
///
/// The current retryable cases are Storage Write schema propagation and
/// `NOT_FOUND` responses when the BigQuery table API confirms that the target
/// table exists. Google documents schema update detection as happening on the
/// order of minutes. This window is checked after completed attempts; it does
/// not cancel in-flight appends or impose a deadline on SDK retries.
const STORAGE_WRITE_RETRY_TIMEOUT: Duration = Duration::from_secs(600);

/// Initial backoff when retrying locally retryable Storage Write errors.
const STORAGE_WRITE_RETRY_DELAY: Duration = Duration::from_secs(1);

/// Maximum backoff when retrying locally retryable Storage Write errors.
const STORAGE_WRITE_MAX_RETRY_DELAY: Duration = Duration::from_secs(30);

/// Bounds TCP and TLS setup for each BigQuery REST connection.
///
/// Fails an unreachable endpoint sooner than [`REST_REQUEST_TIMEOUT`], leaving
/// more of the query deadline for retries.
const REST_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Bounds each BigQuery REST request, from connect until the body is read.
///
/// Must exceed the server-side wait that `jobs.query` and `getQueryResults`
/// request, so a healthy long poll is never cut off. A stalled connection then
/// fails as a retryable request error instead of hanging until the query
/// deadline, or forever for calls without one.
pub(super) const REST_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

/// BigQuery response reasons that are transient even when surfaced with a 4xx
/// status code.
const TRANSIENT_BIGQUERY_RESPONSE_REASONS: &[&str] = &[
    "backendError",
    "internalError",
    "badGateway",
    "jobBackendError",
    "jobInternalError",
    "jobRateLimitExceeded",
    "rateLimitExceeded",
];
/// Protobuf type name for BigQuery storage errors embedded in gRPC status
/// details.
const BIGQUERY_STORAGE_ERROR_TYPE_NAME: &str = "google.cloud.bigquery.storage.v1.StorageError";

/// BigQuery project identifier.
pub type BigQueryProjectId = String;

/// BigQuery dataset identifier.
pub type BigQueryDatasetId = String;

/// BigQuery table identifier.
pub type BigQueryTableId = String;

/// Accepts a credential object without echoing rejected strings or integers.
struct ServiceAccountKeyVisitor;

impl<'de> Visitor<'de> for ServiceAccountKeyVisitor {
    type Value = ServiceAccountKey;

    /// Describes the supported credential document shape.
    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a service-account JSON object")
    }

    /// Preserves the SDK's field parsing and ignored-field behavior.
    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        ServiceAccountKey::deserialize(de::value::MapAccessDeserializer::new(map))
    }

    /// Omits the root string, which may contain a whole encoded key.
    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Err(E::invalid_type(de::Unexpected::Other("string"), &self))
    }

    /// Rejects a signed integer without echoing its value.
    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Err(E::invalid_type(de::Unexpected::Other("integer"), &self))
    }

    /// Rejects an unsigned integer without echoing its value.
    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Err(E::invalid_type(de::Unexpected::Other("integer"), &self))
    }
}

/// Service-account document parsed without echoing a rejected root string.
///
/// A double-encoded JSON document can put the entire private key in Serde's
/// default invalid-type error. Object fields still use the SDK deserializer:
/// all known fields are strings, so their values do not appear in type errors.
struct ServiceAccountKeyDocument(ServiceAccountKey);

impl<'de> Deserialize<'de> for ServiceAccountKeyDocument {
    /// Routes the root through credential-aware type errors.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        deserializer.deserialize_any(ServiceAccountKeyVisitor).map(Self)
    }
}

/// Parses credentials while retaining JSON diagnostics without root values.
fn parse_service_account_key(bytes: &[u8]) -> Result<ServiceAccountKey, BQError> {
    serde_json::from_slice::<ServiceAccountKeyDocument>(bytes).map(|document| document.0).map_err(
        |error| {
            BQError::InvalidServiceAccountKey(io::Error::new(io::ErrorKind::InvalidData, error))
        },
    )
}

/// Reads credentials through the same parser used for inline keys.
pub(super) async fn read_service_account_key(path: &str) -> Result<ServiceAccountKey, BQError> {
    let bytes = tokio::fs::read(path).await?;
    parse_service_account_key(&bytes)
}

/// Renders creation-only partitioning and clustering clauses for a table.
///
/// Configuration-controlled column names must remain quoted through
/// [`quote_identifier`]. All other interpolated values are typed integers or
/// keywords selected from enums in this module.
fn create_table_options_sql(
    options: Option<&BigQueryTableOptions>,
    schema: &ReplicatedTableSchema,
) -> EtlResult<String> {
    let Some(options) = options else {
        return Ok(String::new());
    };

    let mut clauses = Vec::new();

    if let Some(partition_by) = &options.partition_by {
        clauses.push(format!("partition by {}", partition_expression(partition_by, schema)?));
    }

    if !options.cluster_by.is_empty() {
        let cluster_columns = options
            .cluster_by
            .iter()
            .map(|column| BIGQUERY_COLUMN_NAME_MAPPING.map_name(column))
            .map(|column| quote_identifier(&column, "BigQuery clustering column"))
            .collect::<EtlResult<Vec<_>>>()?
            .join(", ");
        clauses.push(format!("cluster by {cluster_columns}"));
    }

    Ok(clauses.join(" "))
}

/// Renders one supported BigQuery partition expression.
fn partition_expression(
    partition_by: &BigQueryPartitionBy,
    schema: &ReplicatedTableSchema,
) -> EtlResult<String> {
    match partition_by {
        BigQueryPartitionBy::TimeColumn { column, granularity } => {
            let typ = require_replicated_column(schema, column)?;
            let destination_column = BIGQUERY_COLUMN_NAME_MAPPING.map_name(column);
            let destination_column =
                quote_identifier(&destination_column, "BigQuery partitioning column")?;
            let granularity_sql = granularity_sql(*granularity);

            match *typ {
                Type::DATE if *granularity == BigQueryTimePartitionGranularity::Day => {
                    Ok(destination_column)
                }
                Type::DATE if *granularity != BigQueryTimePartitionGranularity::Hour => {
                    Ok(format!("date_trunc({destination_column}, {granularity_sql})"))
                }
                Type::TIMESTAMP => {
                    Ok(format!("datetime_trunc({destination_column}, {granularity_sql})"))
                }
                Type::TIMESTAMPTZ => {
                    Ok(format!("timestamp_trunc({destination_column}, {granularity_sql})"))
                }
                _ => Err(etl_error!(
                    ErrorKind::ConfigError,
                    "BigQuery table options configuration is invalid",
                    format!(
                        "Column `{}` on table `{}` does not support {} time partitioning",
                        column,
                        schema.name(),
                        granularity_sql.to_ascii_lowercase()
                    )
                )),
            }
        }
        BigQueryPartitionBy::IntegerRange { column, start, end, interval } => {
            let destination_column = BIGQUERY_COLUMN_NAME_MAPPING.map_name(column);
            let destination_column =
                quote_identifier(&destination_column, "BigQuery partitioning column")?;
            Ok(format!(
                "range_bucket({destination_column}, generate_array({start}, {end}, {interval}))"
            ))
        }
        BigQueryPartitionBy::IngestionTime { granularity } => match granularity {
            BigQueryTimePartitionGranularity::Day => Ok("_partitiondate".to_owned()),
            granularity => {
                Ok(format!("timestamp_trunc(_partitiontime, {})", granularity_sql(*granularity)))
            }
        },
    }
}

/// Returns one replicated source column type or a configuration error.
fn require_replicated_column<'a>(
    schema: &'a ReplicatedTableSchema,
    column: &str,
) -> EtlResult<&'a Type> {
    schema
        .column_schemas()
        .find(|column_schema| column_schema.name == column)
        .map(|column_schema| &column_schema.typ)
        .ok_or_else(|| {
            etl_error!(
                ErrorKind::ConfigError,
                "BigQuery table options configuration is invalid",
                format!(
                    "Table `{}` does not replicate configured column `{column}`",
                    schema.name()
                )
            )
        })
}

/// Returns the GoogleSQL keyword for one partition granularity.
fn granularity_sql(granularity: BigQueryTimePartitionGranularity) -> &'static str {
    match granularity {
        BigQueryTimePartitionGranularity::Hour => "HOUR",
        BigQueryTimePartitionGranularity::Day => "DAY",
        BigQueryTimePartitionGranularity::Month => "MONTH",
        BigQueryTimePartitionGranularity::Year => "YEAR",
    }
}

/// Change Data Capture operation types for BigQuery streaming.
#[derive(Debug)]
pub(super) enum BigQueryOperationType {
    Upsert,
    Delete,
}

impl BigQueryOperationType {
    /// Returns the BigQuery CDC operation string.
    pub(super) fn as_str(&self) -> &'static str {
        match self {
            Self::Upsert => "UPSERT",
            Self::Delete => "DELETE",
        }
    }
}

impl fmt::Display for BigQueryOperationType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

/// Result of processing one append request, used to determine retry strategy.
#[derive(Debug)]
enum AppendRequestProcessResult {
    /// Request succeeded.
    Success,
    /// Request had row-level errors.
    RowErrors { errors: Vec<RowError> },
    /// Request had a request-level error.
    RequestError { error: BQError },
}

/// Aggregated result of processing a set of append requests.
#[derive(Debug)]
enum AppendProcessingResult {
    Success,
    Retry { pending_requests: Vec<RetryableAppendRequest> },
}

/// An append request that should be retried after a local Storage Write delay.
#[derive(Debug)]
struct RetryableAppendRequest {
    request: BigQueryAppendRequest,
    detail: String,
}

/// Source identity for diagnostics, independent of the physical BigQuery table.
#[derive(Debug, Clone)]
struct SourceTable {
    id: TableId,
    name: TableName,
}

impl From<&ReplicatedTableSchema> for SourceTable {
    fn from(schema: &ReplicatedTableSchema) -> Self {
        Self { id: schema.id(), name: schema.name().clone() }
    }
}

impl fmt::Display for SourceTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "source_table={}, source_table_id={}", self.name, self.id)
    }
}

/// A BigQuery append request with local retry context.
///
/// Retries retain the same physical target and encoded rows, including their
/// CDC sequence numbers, even when the SDK splits a request into wire messages.
#[derive(Debug, Clone)]
pub(super) struct BigQueryAppendRequest {
    /// Request sent to the Storage Write API client.
    request: AppendRequest<BigQueryTableRow>,
    /// Source table at the time the rows were encoded.
    source_table: SourceTable,
    /// BigQuery dataset id targeted by the request.
    dataset_id: BigQueryDatasetId,
    /// BigQuery table id targeted by the request.
    table_id: BigQueryTableId,
}

/// Builds a concise description for a set of retryable Storage Write requests.
fn format_retryable_storage_write_requests(requests: &[RetryableAppendRequest]) -> String {
    match requests.split_first() {
        None => "retryable storage write error".to_owned(),
        Some((first, [])) => first.detail.clone(),
        Some((first, rest)) => {
            let distinct_other_details =
                rest.iter().filter(|request| request.detail != first.detail).count();

            if distinct_other_details == 0 {
                format!("{} ({} requests)", first.detail, requests.len())
            } else {
                format!(
                    "{} ({} requests, {} additional retry details)",
                    first.detail,
                    requests.len(),
                    distinct_other_details
                )
            }
        }
    }
}

/// Creates a per-request BigQuery trace identifier for Storage Write requests.
///
/// This is diagnostic context, not an idempotency key. Default-stream retries
/// may append again; primary keys and row sequence numbers govern CDC replay.
fn create_append_trace_id(pipeline_id: PipelineId, table_id: &str, request_index: usize) -> String {
    format!("supabase_etl_{pipeline_id}_{table_id}_{request_index}_{}", random::<u32>())
}

/// Computes the maximum number of inflight requests for the BigQuery Storage
/// Write API.
///
/// Uses saturating arithmetic to multiply the connection pool size by the
/// per-connection limit, clamping the result to [`MAX_SAFE_INFLIGHT_REQUESTS`]
/// to prevent overflow and resource exhaustion.
fn compute_max_inflight_requests(connection_pool_size: NonZeroU16) -> usize {
    usize::from(connection_pool_size.get())
        .saturating_mul(MAX_INFLIGHT_REQUESTS_PER_CONNECTION)
        .min(MAX_SAFE_INFLIGHT_REQUESTS)
}

/// Builds an SDK client builder with bounded REST requests and the Storage
/// Write API configuration for a connection pool size.
///
/// Token fetches use the authenticator's own HTTP client and are not bounded
/// by these timeouts.
fn client_builder(connection_pool_size: NonZeroU16) -> EtlResult<ClientBuilder> {
    let http_client = HttpClient::builder()
        .connect_timeout(REST_CONNECT_TIMEOUT)
        .timeout(REST_REQUEST_TIMEOUT)
        .build()
        .map_err(|error| bq_error_to_etl_error(BQError::RequestError(error)))?;
    let storage_config = StorageApiConfig {
        connection_pool_size: usize::from(connection_pool_size.get()),
        max_inflight_requests: compute_max_inflight_requests(connection_pool_size),
        // Gzip is CPU-bound on every append with no compression-level control,
        // and rows can carry large text/JSON payloads.
        compression: false,
    };

    let mut builder = ClientBuilder::new();
    builder.with_client(http_client).with_storage_config(storage_config);

    Ok(builder)
}

/// Adds equal jitter to a retry delay.
fn retry_delay_with_jitter(delay: Duration) -> Duration {
    random_range((delay / 2)..=delay)
}

/// Processes one append result and determines its success or failure mode.
///
/// Row errors are permanent failures (bad data, schema mismatch) and fail
/// immediately. Request errors are surfaced for retry decision by the caller.
fn process_append_result(append_result: AppendResult) -> AppendRequestProcessResult {
    let mut row_errors = Vec::new();

    for response in append_result.responses {
        match response {
            Ok(response) => {
                // Row-level errors are permanent failures (bad data, schema
                // mismatch, etc).
                if !response.row_errors.is_empty() {
                    row_errors.extend(response.row_errors);
                }
            }
            Err(status) => {
                return AppendRequestProcessResult::RequestError { error: BQError::from(status) };
            }
        }
    }

    if !row_errors.is_empty() {
        AppendRequestProcessResult::RowErrors { errors: row_errors }
    } else {
        AppendRequestProcessResult::Success
    }
}

/// Extracts the gRPC status code as a string from a [`BQError`] for metrics
/// labeling.
fn error_code_label(error: &BQError) -> &'static str {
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
            BQError::TonicTransportError(_) => Retryability::Retryable,
            BQError::ResponseError { error }
                if error.error.code >= 500
                    || error.error.code == 429
                    || error.error.errors.iter().any(|nested_error| {
                        nested_error.get("reason").is_some_and(|reason| {
                            TRANSIENT_BIGQUERY_RESPONSE_REASONS.contains(&reason.as_str())
                        })
                    }) =>
            {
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

/// Builds the error returned when local Storage Write retries are exhausted.
///
/// The destination absorbs common short Storage Write retry windows locally. If
/// BigQuery still has not accepted the append once that bounded window expires,
/// the error is a retryable timeout, so the worker-level timed retry policy
/// takes over.
fn storage_write_retry_timeout_error(detail: &str) -> EtlError {
    etl_error!(
        ErrorKind::DestinationTimeout,
        "BigQuery storage write retry timed out",
        format!(
            "BigQuery did not accept the storage write request within {} seconds after the \
             destination table changed: {}",
            STORAGE_WRITE_RETRY_TIMEOUT.as_secs(),
            detail
        )
    )
}

/// Converts BigQuery row errors to ETL destination errors.
fn row_error_to_etl_error(source_table: &SourceTable, err: RowError) -> EtlError {
    let code = RowErrorCode::try_from(err.code)
        .map_or("UNKNOWN_ROW_ERROR_CODE", |code| code.as_str_name());

    etl_error!(
        ErrorKind::DestinationError,
        "BigQuery rejected a row in the append request",
        format!(
            "BigQuery rejected row {} with code {} ({source_table}). The detailed BigQuery \
             message was omitted to avoid exposing source row values.",
            err.index, code
        )
    )
}

/// Returns whether any nested error in a BigQuery REST response has `reason`.
fn has_response_reason(error: &ResponseError, reason: &str) -> bool {
    error.error.errors.iter().any(|nested_error| {
        nested_error.get("reason").is_some_and(|nested_reason| nested_reason == reason)
    })
}

/// Converts BigQuery errors to ETL errors with appropriate classification.
///
/// Maps BigQuery error types to ETL error kinds for consistent error handling.
pub(super) fn bq_error_to_etl_error(err: BQError) -> EtlError {
    let (kind, description) = match &err {
        // Authentication related errors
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

        // Network and transport errors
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

        // Query and data errors
        BQError::ResponseError { .. } => {
            (ErrorKind::DestinationQueryFailed, "BigQuery response error")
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

        // Serialization errors
        BQError::SerializationError(_) => {
            (ErrorKind::SerializationError, "BigQuery JSON serialization error")
        }

        // gRPC errors
        BQError::TonicInvalidMetadataValueError(_) => {
            (ErrorKind::InvalidData, "BigQuery invalid metadata value")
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

        // Concurrency and task errors
        BQError::SemaphorePermitError(_) => {
            (ErrorKind::DestinationError, "BigQuery semaphore permit error")
        }
        BQError::TokioTaskError(_) => {
            (ErrorKind::DestinationError, "BigQuery task execution error")
        }
        BQError::ConnectionPoolError(_) => {
            (ErrorKind::DestinationError, "BigQuery connection pool error")
        }
    };

    let detail = if let BQError::TonicStatusError(status) = &err {
        let storage_error_codes = decode_storage_error_codes(status);
        (!storage_error_codes.is_empty())
            .then(|| format!("storage_error_codes={}", storage_error_codes.join(",")))
    } else {
        None
    };

    match detail {
        Some(detail) => classified_error_with_detail(kind, description, detail, err),
        None => classified_error(kind, description, err),
    }
}

/// Retains the client's sanitized row summary in the detail because Sentry
/// omits source chains when several append requests fail together.
fn append_error_to_etl_error(source_table: &SourceTable, error: BQError) -> EtlError {
    if let BQError::TonicStatusError(status) = &error
        && let Some((summary, count)) = append_row_errors(status)
    {
        counter!(ETL_BQ_APPEND_BATCHES_BATCH_ROW_ERRORS_TOTAL).increment(count as u64);

        return classified_error_with_detail(
            ErrorKind::DestinationError,
            "BigQuery rejected rows in the append request",
            format!("{source_table}, {summary}"),
            error,
        );
    }

    bq_error_to_etl_error(error)
}

/// Decodes BigQuery Storage error codes from gRPC status details when present.
fn decode_storage_error_codes(status: &tonic::Status) -> Vec<&'static str> {
    let Ok(rpc_status) = GoogleRpcStatus::decode(status.details()) else {
        return Vec::new();
    };

    rpc_status
        .details
        .iter()
        .filter(|detail| {
            detail.type_url.rsplit('/').next() == Some(BIGQUERY_STORAGE_ERROR_TYPE_NAME)
        })
        .filter_map(|detail| StorageError::decode(detail.value.as_slice()).ok())
        .filter_map(|storage_error| StorageErrorCode::try_from(storage_error.code).ok())
        .map(|code| code.as_str_name())
        .collect()
}

/// Returns true when the request-level BigQuery error matches the documented
/// Storage Write schema-propagation cases.
///
/// BigQuery documents `StorageErrorCode::SCHEMA_MISMATCH_EXTRA_FIELDS` as the
/// structured signal for schema mismatch during appends. We fall back to the
/// observed schema-mismatch message forms only when BigQuery does not provide a
/// structured storage error code in the gRPC details.
fn is_retryable_schema_propagation_error(error: &BQError) -> bool {
    let BQError::TonicStatusError(status) = error else {
        return false;
    };

    // A verified column name may itself match a schema propagation message.
    if status.code() != Code::InvalidArgument || append_row_errors(status).is_some() {
        return false;
    }

    let storage_error_codes = decode_storage_error_codes(status);
    if !storage_error_codes.is_empty() {
        return storage_error_codes
            .contains(&StorageErrorCode::SchemaMismatchExtraFields.as_str_name());
    }

    let message = status.message().to_ascii_lowercase();
    message.contains("missing in the proto message")
        || message.contains("extra proto fields")
        || message.contains("schema_mismatch_extra_field")
        || message.contains("schema_mismatch_extra_fields")
}

/// Returns true for Storage Write `NOT_FOUND` responses that need table
/// existence confirmation before retrying.
fn is_storage_write_not_found(error: &BQError) -> bool {
    let BQError::TonicStatusError(status) = error else {
        return false;
    };

    status.code() == Code::NotFound
}

/// Returns retry detail for Storage Write schema update propagation errors.
fn retryable_storage_write_schema_update_detail(error: &BQError) -> Option<String> {
    if is_retryable_schema_propagation_error(error) {
        return Some(error.to_string());
    }

    None
}

/// Returns retry detail for Storage Write `NOT_FOUND` errors when the table
/// exists according to the BigQuery table API.
async fn retryable_storage_write_not_found_detail(
    client: &BigQueryClient,
    request: &BigQueryAppendRequest,
    error: &BQError,
) -> EtlResult<Option<String>> {
    if !is_storage_write_not_found(error) {
        return Ok(None);
    }

    if client.table_exists(&request.dataset_id, &request.table_id).await? {
        return Ok(Some(error.to_string()));
    }

    Ok(None)
}

/// Returns retry detail when a Storage Write append failed with a locally
/// retryable error.
async fn retryable_storage_write_error_detail(
    client: &BigQueryClient,
    request: &BigQueryAppendRequest,
    error: &BQError,
) -> EtlResult<Option<String>> {
    // BigQuery table metadata can reflect a schema update before Storage Write
    // append streams accept rows encoded with that updated schema.
    if let Some(detail) = retryable_storage_write_schema_update_detail(error) {
        return Ok(Some(detail));
    }

    // Storage Write `NOT_FOUND` can be stale default-stream routing when the
    // table still exists after a delete/recreate. This intentionally covers
    // both BigQuery's explicit "is re-created" message and generic "Requested
    // entity was not found" responses.
    if let Some(detail) = retryable_storage_write_not_found_detail(client, request, error).await? {
        return Ok(Some(detail));
    }

    Ok(None)
}

/// Returns whether BigQuery rejected `DROP DEFAULT` because no default exists.
fn is_missing_column_default_error(error: &EtlError) -> bool {
    let Some(BQError::ResponseError { error }) =
        error.source().and_then(|source| source.downcast_ref::<BQError>())
    else {
        return false;
    };

    error.error.code == 400
        && error.error.errors.iter().any(|nested_error| {
            nested_error.get("reason").is_some_and(|reason| reason == "invalid")
                && nested_error.get("message").is_some_and(|message| {
                    message.starts_with("Cannot DROP DEFAULT value from column ")
                        && message.ends_with(" which does not have a DEFAULT value.")
                })
        })
}

/// Client for interacting with Google BigQuery.
///
/// Provides methods for table management, data insertion, and query execution
/// against BigQuery datasets with authentication and error handling.
#[derive(Clone)]
pub struct BigQueryClient {
    project_id: BigQueryProjectId,
    client: Client,
}

impl BigQueryClient {
    /// Wraps an SDK client with controlled authentication for local unit tests.
    #[cfg(test)]
    pub(super) fn from_test_client(client: Client) -> Self {
        Self { project_id: "test-project".to_owned(), client }
    }

    /// Creates a new [`BigQueryClient`] from a service account key file.
    ///
    /// Authenticates with BigQuery using the service account key at the
    /// specified file path. Configures the Storage Write API with the given
    /// pool size.
    pub async fn new_with_key_path(
        project_id: BigQueryProjectId,
        sa_key_file: &str,
        connection_pool_size: NonZeroU16,
    ) -> EtlResult<BigQueryClient> {
        let sa_key = read_service_account_key(sa_key_file).await.map_err(bq_error_to_etl_error)?;
        let client = client_builder(connection_pool_size)?
            .build_from_service_account_key(sa_key, false)
            .await
            .map_err(bq_error_to_etl_error)?;

        Ok(BigQueryClient { project_id, client })
    }

    /// Creates a new [`BigQueryClient`] from a service account key JSON string.
    ///
    /// Parses and uses the provided service account key to authenticate with
    /// BigQuery. Configures the Storage Write API with the given pool size.
    pub async fn new_with_key(
        project_id: BigQueryProjectId,
        sa_key: &str,
        connection_pool_size: NonZeroU16,
    ) -> EtlResult<BigQueryClient> {
        let sa_key = parse_service_account_key(sa_key.as_bytes()).map_err(bq_error_to_etl_error)?;
        let client = client_builder(connection_pool_size)?
            .build_from_service_account_key(sa_key, false)
            .await
            .map_err(bq_error_to_etl_error)?;

        Ok(BigQueryClient { project_id, client })
    }

    /// Creates a new [`BigQueryClient`] using Application Default Credentials.
    ///
    /// Authenticates with BigQuery using the environment's default credentials.
    /// Configures the Storage Write API with the given pool size. Returns an
    /// error if credentials are missing or invalid.
    pub async fn new_with_adc(
        project_id: BigQueryProjectId,
        connection_pool_size: NonZeroU16,
    ) -> EtlResult<BigQueryClient> {
        let client = client_builder(connection_pool_size)?
            .build_from_application_default_credentials()
            .await
            .map_err(bq_error_to_etl_error)?;

        Ok(BigQueryClient { project_id, client })
    }

    /// Creates a new [`BigQueryClient`] using OAuth2 installed flow
    /// authentication.
    ///
    /// Authenticates with BigQuery using the OAuth2 installed flow. Configures
    /// the Storage Write API with the given pool size.
    pub async fn new_with_flow_authenticator<S: AsRef<[u8]>, P: Into<std::path::PathBuf>>(
        project_id: BigQueryProjectId,
        secret: S,
        persistent_file_path: P,
        connection_pool_size: NonZeroU16,
    ) -> EtlResult<BigQueryClient> {
        let client = client_builder(connection_pool_size)?
            .build_from_installed_flow_authenticator(secret, persistent_file_path)
            .await
            .map_err(bq_error_to_etl_error)?;

        Ok(BigQueryClient { project_id, client })
    }

    /// Returns the fully qualified BigQuery table name.
    ///
    /// Formats the table name as `project_id.dataset_id.table_id` with proper
    /// quoting.
    pub fn full_table_name(
        &self,
        dataset_id: &BigQueryDatasetId,
        table_id: &BigQueryTableId,
    ) -> EtlResult<String> {
        quote_table_path(&self.project_id, dataset_id, table_id)
    }

    /// Creates a new table in the BigQuery dataset.
    ///
    /// Builds and executes a CREATE TABLE statement with the provided column
    /// schemas and optional staleness configuration for CDC operations.
    pub(super) async fn create_table(
        &self,
        dataset_id: &BigQueryDatasetId,
        table_id: &BigQueryTableId,
        replicated_table_schema: &ReplicatedTableSchema,
        max_staleness_mins: Option<u16>,
        table_options: Option<&BigQueryTableOptions>,
    ) -> EtlResult<()> {
        let full_table_name = self.full_table_name(dataset_id, table_id)?;

        let columns_spec = create_columns_spec(replicated_table_schema)?;
        let table_options_sql = create_table_options_sql(table_options, replicated_table_schema)?;
        let max_staleness_option =
            max_staleness_mins.map(Self::max_staleness_option).unwrap_or_default();

        info!(%full_table_name, "creating table in bigquery");

        let query = format!(
            "create table {full_table_name} {columns_spec} {table_options_sql} \
             {max_staleness_option}"
        );

        let _ = self.query(QueryRequest::new(query)).await?;

        Ok(())
    }

    /// Truncates all data from a BigQuery table.
    ///
    /// Executes a TRUNCATE TABLE statement to remove all rows while preserving
    /// the table structure.
    pub async fn truncate_table(
        &self,
        dataset_id: &BigQueryDatasetId,
        table_id: &BigQueryTableId,
    ) -> EtlResult<()> {
        let full_table_name = self.full_table_name(dataset_id, table_id)?;

        info!(%full_table_name, "truncating table in bigquery");

        let delete_query = format!("truncate table {full_table_name}",);

        let _ = self.query(QueryRequest::new(delete_query)).await?;

        Ok(())
    }

    /// Creates or replaces a view that points to the specified versioned table.
    ///
    /// This is used during truncation operations to redirect the view to a new
    /// table version.
    pub async fn create_or_replace_view(
        &self,
        dataset_id: &BigQueryDatasetId,
        view_name: &BigQueryTableId,
        target_table_id: &BigQueryTableId,
    ) -> EtlResult<()> {
        let full_view_name = self.full_table_name(dataset_id, view_name)?;
        let full_target_table_name = self.full_table_name(dataset_id, target_table_id)?;

        info!(%full_view_name, %full_target_table_name, "creating or replacing bigquery view");

        let query = format!(
            "create or replace view {full_view_name} as select * from {full_target_table_name}"
        );

        let _ = self.query(QueryRequest::new(query)).await?;

        Ok(())
    }

    /// Drops a view from BigQuery.
    ///
    /// Executes a DROP VIEW statement to remove the logical view if it exists.
    pub async fn drop_view_if_exists(
        &self,
        dataset_id: &BigQueryDatasetId,
        view_name: &BigQueryTableId,
    ) -> EtlResult<()> {
        let full_view_name = self.full_table_name(dataset_id, view_name)?;

        info!(%full_view_name, "dropping view from bigquery");

        let query = format!("drop view if exists {full_view_name}");

        let _ = self.query(QueryRequest::new(query)).await?;

        Ok(())
    }

    /// Drops a table from BigQuery.
    ///
    /// Executes a DROP TABLE statement to remove the table and all its data.
    pub async fn drop_table_if_exists(
        &self,
        dataset_id: &BigQueryDatasetId,
        table_id: &BigQueryTableId,
    ) -> EtlResult<()> {
        let full_table_name = self.full_table_name(dataset_id, table_id)?;

        info!(%full_table_name, "dropping table from bigquery");

        let query = format!("drop table if exists {full_table_name}");

        let _ = self.query(QueryRequest::new(query)).await?;

        Ok(())
    }

    /// Lists physical table ID strings matching a base table prefix.
    ///
    /// Queries `INFORMATION_SCHEMA.TABLES` instead of using the destination's
    /// local cache so reset cleanup can remove versions left behind by earlier
    /// processes.
    pub(super) async fn list_physical_table_ids(
        &self,
        dataset_id: &BigQueryDatasetId,
        base_table_id: &BigQueryTableId,
    ) -> EtlResult<Vec<BigQueryTableId>> {
        info!(%dataset_id, %base_table_id, "listing versioned tables from bigquery");

        let information_schema_tables =
            quote_information_schema_tables_path(&self.project_id, dataset_id)?;
        let query = format!(
            "select table_name from {information_schema_tables} where table_type = 'BASE TABLE' \
             and starts_with(table_name, @table_name_prefix) order by table_name"
        );
        let mut request = QueryRequest::new(query);
        request.parameter_mode = Some("NAMED".to_owned());
        request.query_parameters = Some(vec![QueryParameter {
            name: Some("table_name_prefix".to_owned()),
            parameter_type: Some(QueryParameterType {
                r#type: "STRING".to_owned(),
                ..Default::default()
            }),
            parameter_value: Some(QueryParameterValue {
                value: Some(format!("{base_table_id}_")),
                ..Default::default()
            }),
        }]);

        let mut result_set = self.query(request).await?;
        let mut physical_table_ids = Vec::new();

        while result_set.next_row() {
            if let Some(physical_table_id) =
                result_set.get_string_by_name("table_name").map_err(bq_error_to_etl_error)?
            {
                physical_table_ids.push(physical_table_id);
            }
        }

        Ok(physical_table_ids)
    }

    /// Adds a column to an existing BigQuery table.
    ///
    /// Executes an ALTER TABLE ADD COLUMN statement to add a new column with
    /// the specified schema. New columns must be nullable in BigQuery.
    pub async fn add_column(
        &self,
        dataset_id: &BigQueryDatasetId,
        table_id: &BigQueryTableId,
        column_schema: &ColumnSchema,
    ) -> EtlResult<()> {
        let full_table_name = self.full_table_name(dataset_id, table_id)?;
        let column_name = quote_identifier(&column_schema.name, "BigQuery column name")?;
        let column_type = postgres_to_bigquery_type(&column_schema.typ);

        debug!(
            %dataset_id,
            %table_id,
            column_name = %column_schema.name,
            %column_type,
            "adding bigquery table column"
        );

        if !column_schema.nullable && !is_array_type(&column_schema.typ) {
            warn!(
                dataset_id = %dataset_id,
                table_id = %table_id,
                column_name = %column_schema.name,
                "bigquery does not support adding a top-level not null column; adding it as \
                 nullable"
            );
        }

        // BigQuery cannot add a top-level REQUIRED column or a column with a
        // default to an existing table. Add it as nullable here and apply any
        // supported default through a separate ALTER COLUMN statement.
        let query = format!("alter table {full_table_name} add column {column_name} {column_type}");

        let _ = self.query(QueryRequest::new(query)).await?;

        Ok(())
    }

    /// Drops a column from an existing BigQuery table.
    ///
    /// Executes an ALTER TABLE DROP COLUMN statement to remove the specified
    /// column.
    pub async fn drop_column(
        &self,
        dataset_id: &BigQueryDatasetId,
        table_id: &BigQueryTableId,
        column_name: &str,
    ) -> EtlResult<()> {
        let full_table_name = self.full_table_name(dataset_id, table_id)?;
        let column_name = quote_identifier(column_name, "BigQuery column name")?;

        info!("dropping column {column_name} from table {full_table_name} in bigquery");

        let query = format!("alter table {full_table_name} drop column {column_name}");

        let _ = self.query(QueryRequest::new(query)).await?;

        Ok(())
    }

    /// Renames a column in an existing BigQuery table.
    ///
    /// Executes an ALTER TABLE RENAME COLUMN statement to rename the specified
    /// column.
    pub async fn rename_column(
        &self,
        dataset_id: &BigQueryDatasetId,
        table_id: &BigQueryTableId,
        old_name: &str,
        new_name: &str,
    ) -> EtlResult<()> {
        let full_table_name = self.full_table_name(dataset_id, table_id)?;
        let old_name = quote_identifier(old_name, "BigQuery column name")?;
        let new_name = quote_identifier(new_name, "BigQuery column name")?;

        info!("renaming column {old_name} to {new_name} in table {full_table_name} in bigquery");

        let query = format!("alter table {full_table_name} rename column {old_name} to {new_name}");

        let _ = self.query(QueryRequest::new(query)).await?;

        Ok(())
    }

    /// Sets a rendered default expression on a BigQuery column.
    pub(super) async fn set_column_default(
        &self,
        dataset_id: &BigQueryDatasetId,
        table_id: &BigQueryTableId,
        column_name: &str,
        default_expression: &str,
    ) -> EtlResult<()> {
        let full_table_name = self.full_table_name(dataset_id, table_id)?;
        let column_name = quote_identifier(column_name, "BigQuery column name")?;

        info!("setting default for column {column_name} in table {full_table_name} in bigquery");

        let query = format!(
            "alter table {full_table_name} alter column {column_name} set default \
             {default_expression}"
        );

        let _ = self.query(QueryRequest::new(query)).await?;

        Ok(())
    }

    /// Clears a default expression from a BigQuery column when present.
    pub(super) async fn clear_column_default(
        &self,
        dataset_id: &BigQueryDatasetId,
        table_id: &BigQueryTableId,
        column_name: &str,
    ) -> EtlResult<()> {
        let full_table_name = self.full_table_name(dataset_id, table_id)?;
        let column_name = quote_identifier(column_name, "BigQuery column name")?;

        info!("clearing default for column {column_name} in table {full_table_name} in bigquery");

        let query =
            format!("alter table {full_table_name} alter column {column_name} drop default");

        match self.query(QueryRequest::new(query)).await {
            Ok(_) => {}
            Err(error) if is_missing_column_default_error(&error) => {
                debug!(
                    table_id = %table_id,
                    column_name = %column_name,
                    "column has no default in bigquery; skipping drop default"
                );
            }
            Err(error) => return Err(error),
        }

        Ok(())
    }

    /// Relaxes a BigQuery column from `REQUIRED` to `NULLABLE` when needed.
    pub(super) async fn drop_column_not_null(
        &self,
        dataset_id: &BigQueryDatasetId,
        table_id: &BigQueryTableId,
        column_name: &str,
    ) -> EtlResult<()> {
        let table = self
            .client
            .table()
            .get(&self.project_id, dataset_id, table_id, None)
            .await
            .map_err(bq_error_to_etl_error)?;
        let column_mode = table
            .schema
            .fields
            .unwrap_or_default()
            .into_iter()
            .find(|field| BIGQUERY_COLUMN_NAME_MAPPING.equivalent(&field.name, column_name))
            .ok_or_else(|| {
                etl_error!(
                    ErrorKind::DestinationError,
                    "BigQuery column not found",
                    format!("Column {column_name} was not found in table {table_id}")
                )
            })?
            .mode;

        if column_mode.as_deref() != Some("REQUIRED") {
            debug!(
                table_id = %table_id,
                column_name,
                column_mode = column_mode.as_deref().unwrap_or("NULLABLE"),
                "column is already nullable in bigquery; skipping drop not null"
            );
            return Ok(());
        }

        let full_table_name = self.full_table_name(dataset_id, table_id)?;
        let column_name = quote_identifier(column_name, "BigQuery column name")?;

        info!("dropping not null for column {column_name} in table {full_table_name} in bigquery");

        let query =
            format!("alter table {full_table_name} alter column {column_name} drop not null");

        let _ = self.query(QueryRequest::new(query)).await?;

        Ok(())
    }

    /// Checks whether a table exists in the BigQuery dataset.
    ///
    /// Returns `true` if the table exists, `false` otherwise.
    pub async fn table_exists(
        &self,
        dataset_id: &BigQueryDatasetId,
        table_id: &BigQueryTableId,
    ) -> EtlResult<bool> {
        match self.client.table().get(&self.project_id, dataset_id, table_id, None).await {
            Ok(_) => Ok(true),
            Err(BQError::ResponseError { error }) if error.error.code == 404 => Ok(false),
            Err(error) => Err(bq_error_to_etl_error(error)),
        }
    }

    /// Checks whether a dataset exists and is accessible.
    ///
    /// Returns `true` if the dataset exists and the client has access, `false`
    /// if the dataset does not exist. Returns an error for authentication or
    /// connectivity failures.
    pub async fn dataset_exists(&self, dataset_id: &BigQueryDatasetId) -> EtlResult<bool> {
        let result = self.client.dataset().get(&self.project_id, dataset_id).await;

        match result {
            Ok(_) => Ok(true),
            Err(BQError::ResponseError { error }) if error.error.code == 404 => Ok(false),
            Err(e) => Err(bq_error_to_etl_error(e)),
        }
    }

    /// Appends requests to BigQuery using the concurrent Storage Write API.
    ///
    /// Accepts pre-constructed append requests and processes them concurrently.
    ///
    /// Retries for transient request and transport failures are handled inside
    /// the underlying Storage Write API library. This method also retries
    /// locally retryable Storage Write failures that can happen after BigQuery
    /// table metadata changes, then converts final failures into ETL errors.
    pub(super) async fn append(
        &self,
        append_requests: Vec<BigQueryAppendRequest>,
    ) -> EtlResult<()> {
        if append_requests.is_empty() {
            return Ok(());
        }

        let mut pending_requests = append_requests;

        let started_at = Instant::now();
        let mut attempt = 1;
        let mut retry_delay = STORAGE_WRITE_RETRY_DELAY;

        loop {
            match self.append_once(pending_requests).await? {
                AppendProcessingResult::Success => return Ok(()),
                AppendProcessingResult::Retry { pending_requests: next_pending_requests } => {
                    let retry_summary =
                        format_retryable_storage_write_requests(&next_pending_requests);
                    pending_requests =
                        next_pending_requests.into_iter().map(|request| request.request).collect();

                    let pending_request_count = pending_requests.len();
                    if pending_request_count == 0 {
                        return Ok(());
                    }

                    let elapsed = started_at.elapsed();
                    let remaining_timeout = STORAGE_WRITE_RETRY_TIMEOUT.saturating_sub(elapsed);

                    if remaining_timeout.is_zero() {
                        return Err(storage_write_retry_timeout_error(&retry_summary));
                    }

                    let sleep_delay = retry_delay_with_jitter(retry_delay.min(remaining_timeout));

                    if sleep_delay.is_zero() {
                        return Err(storage_write_retry_timeout_error(&retry_summary));
                    }

                    warn!(
                        attempt,
                        pending_request_count,
                        retry_delay_ms = sleep_delay.as_millis() as u64,
                        error_detail = %retry_summary,
                        "retrying retryable bigquery storage write append error"
                    );

                    sleep(sleep_delay).await;

                    retry_delay = (retry_delay * 2).min(STORAGE_WRITE_MAX_RETRY_DELAY);
                    attempt += 1;
                }
            }
        }
    }

    /// Executes a single append attempt and classifies the result.
    async fn append_once(
        &self,
        append_requests: Vec<BigQueryAppendRequest>,
    ) -> EtlResult<AppendProcessingResult> {
        if append_requests.is_empty() {
            return Ok(AppendProcessingResult::Success);
        }

        debug!(request_count = append_requests.len(), "streaming append requests concurrently");

        let raw_append_requests =
            append_requests.iter().map(|request| request.request.clone()).collect::<Vec<_>>();
        let append_results =
            self.client.storage().append(raw_append_requests).await.inspect_err(|err| {
                let error_code = error_code_label(err);

                counter!(
                    ETL_BQ_APPEND_BATCHES_BATCH_ERRORS_TOTAL,
                    "error_code" => error_code
                )
                .increment(1);
            });

        let append_results = match append_results {
            Ok(results) => results,
            Err(error) => {
                let mut retryable_requests = Vec::new();
                let mut has_non_retryable_request = false;

                // A call-level Storage Write error is not tied to a single
                // request index. Retry only if the error is locally retryable
                // for every request in the call.
                for request in append_requests {
                    if let Some(detail) =
                        retryable_storage_write_error_detail(self, &request, &error).await?
                    {
                        retryable_requests.push(RetryableAppendRequest { request, detail });
                    } else {
                        has_non_retryable_request = true;
                        break;
                    }
                }

                if !has_non_retryable_request && !retryable_requests.is_empty() {
                    return Ok(AppendProcessingResult::Retry {
                        pending_requests: retryable_requests,
                    });
                }

                return Err(bq_error_to_etl_error(error));
            }
        };

        let mut errors = Vec::new();
        let mut retryable_request_details = vec![None; append_requests.len()];

        for append_result in append_results {
            let request_index = append_result.request_index;
            let request = &append_requests[request_index];

            match process_append_result(append_result) {
                AppendRequestProcessResult::Success => {
                    debug!(request_index, "append request processed successfully");
                }
                AppendRequestProcessResult::RowErrors { errors: row_errors } => {
                    let error_count = row_errors.len();
                    if error_count > 0 {
                        error!(
                            request_index,
                            error_count, "append request has row errors, failing append operation"
                        );

                        counter!(ETL_BQ_APPEND_BATCHES_BATCH_ROW_ERRORS_TOTAL)
                            .increment(error_count as u64);
                    }

                    for row_error in row_errors {
                        errors.push(row_error_to_etl_error(&request.source_table, row_error));
                    }
                }
                AppendRequestProcessResult::RequestError { error: request_error } => {
                    // Request-level errors retain their request index, so only
                    // the affected request needs to be classified and retried.
                    if let Some(detail) =
                        retryable_storage_write_error_detail(self, request, &request_error).await?
                    {
                        retryable_request_details[request_index] = Some(detail);
                        continue;
                    }

                    let error_code = error_code_label(&request_error);
                    warn!(
                        request_index,
                        source_table_id = %request.source_table.id,
                        source_table = %request.source_table.name,
                        error = %request_error,
                        "append request failed after library retries"
                    );

                    counter!(
                        ETL_BQ_APPEND_BATCHES_BATCH_ERRORS_TOTAL,
                        "error_code" => error_code
                    )
                    .increment(1);

                    errors.push(append_error_to_etl_error(&request.source_table, request_error));
                }
            }
        }

        if !errors.is_empty() {
            return Err(errors.into());
        }

        if retryable_request_details.iter().any(Option::is_some) {
            let pending_requests = append_requests
                .into_iter()
                .zip(retryable_request_details)
                .filter_map(|(request, detail)| {
                    detail.map(|detail| RetryableAppendRequest { request, detail })
                })
                .collect();

            return Ok(AppendProcessingResult::Retry { pending_requests });
        }

        Ok(AppendProcessingResult::Success)
    }

    /// Invalidates all connections used by the storage write api.
    pub async fn invalidate_all_connections(&self) {
        self.client.storage().invalidate_all_connections().await;
    }

    /// Creates an append request for a specific table from already encoded
    /// rows.
    ///
    /// Configures the stream and trace identifiers in a
    /// [`BigQueryAppendRequest`] for efficient append retries.
    pub(super) fn create_append_request(
        &self,
        pipeline_id: PipelineId,
        request_index: usize,
        dataset_id: &BigQueryDatasetId,
        (schema, table_id): (&ReplicatedTableSchema, &BigQueryTableId),
        table_descriptor: TableDescriptor,
        validated_rows: Vec<BigQueryTableRow>,
    ) -> BigQueryAppendRequest {
        let stream_name =
            StreamName::new_default(self.project_id.clone(), dataset_id.clone(), table_id.clone());

        let trace_id = create_append_trace_id(pipeline_id, stream_name.table(), request_index);

        BigQueryAppendRequest {
            request: AppendRequest::new(stream_name, table_descriptor, validated_rows, trace_id),
            source_table: schema.into(),
            dataset_id: dataset_id.clone(),
            table_id: table_id.clone(),
        }
    }

    /// Executes a query and waits up to ten minutes for all result pages.
    ///
    /// The budget covers submission, retries, and polling. Expiry leaves the
    /// remote outcome unknown and requires manual recovery before replay.
    pub async fn query(&self, request: QueryRequest) -> EtlResult<ResultSet> {
        execute_query(&self.client, &self.project_id, request)
            .await
            .map(ResultSet::new_from_query_response)
    }

    /// Creates max staleness option clause for CDC table creation.
    fn max_staleness_option(max_staleness_mins: u16) -> String {
        format!("options (max_staleness = interval {max_staleness_mins} minute)")
    }
}

impl fmt::Debug for BigQueryClient {
    /// Formats the client for debugging, excluding sensitive client details.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BigQueryClient").field("project_id", &self.project_id).finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use etl::schema::TableSchema;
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
        let expected =
            gcp_bigquery_client::yup_oauth2::parse_service_account_key(&document).unwrap();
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
        let inline = BigQueryClient::new_with_key(
            "placeholder-project".to_owned(),
            &document,
            NonZeroU16::MIN,
        )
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
                ColumnSchema::new("Record ID".to_owned(), Type::INT8, -1, 1, false)
                    .with_primary_key(1),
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
            "partition by timestamp_trunc(`occurred at`, MONTH) cluster by `tenant group`, \
             `record id`"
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
    fn untrusted_status_text_is_not_promoted_to_row_diagnostics() {
        let status = tonic::Status::invalid_argument(
            "BigQuery rejected append [row_index=7, code=FIELDS_ERROR]",
        );
        let error = append_error_to_etl_error(
            &SourceTable::from(&replicated_schema()),
            BQError::from(status),
        );

        assert_eq!(error.kind(), ErrorKind::DestinationError);
        assert_eq!(error.retryability(), Retryability::Permanent);
        assert_eq!(error.detail(), None);
        assert!(error.to_string().contains("row_index=7, code=FIELDS_ERROR"));
    }

    #[test]
    fn row_error_omits_provider_message() {
        let error = row_error_to_etl_error(
            &SourceTable::from(&replicated_schema_with_identity(42, "events")),
            RowError {
                index: 7,
                code: RowErrorCode::FieldsError as i32,
                message: "invalid value: customer@example.com".to_owned(),
            },
        );

        assert_eq!(error.description(), Some("BigQuery rejected a row in the append request"));
        assert_eq!(
            error.detail(),
            Some(
                "BigQuery rejected row 7 with code FIELDS_ERROR (source_table=public.events, \
                 source_table_id=42). The detailed BigQuery message was omitted to avoid exposing \
                 source row values."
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
            (
                response_error(403, "accessDenied"),
                ErrorKind::PermissionDenied,
                Retryability::Permanent,
            ),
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
                                "Cannot DROP DEFAULT value from column status which does not have \
                                 a DEFAULT value."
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
}
