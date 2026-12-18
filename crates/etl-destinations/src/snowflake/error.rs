use etl::{
    error::{ErrorKind, EtlError, Retryability},
    schema::TableId,
};
use reqwest::StatusCode;
use serde::Deserialize;

use crate::{
    retry::{ClassifiedError, classified_error},
    snowflake::encoding::CdcOperation,
};

/// Name and serialized length of the largest column in a rejected row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LargestColumn {
    /// Destination column name.
    pub name: String,
    /// Serialized JSON length of the value, including string quotes.
    pub serialized_bytes: usize,
}

/// Formats the largest-column clause of [`Error::RowTooLarge`].
fn describe_largest_column(largest_column: &Option<LargestColumn>) -> String {
    match largest_column {
        Some(column) => {
            format!(", largest column {} {} B", column.name, column.serialized_bytes)
        }
        None => String::new(),
    }
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("HTTP transport error: {0}")]
    HttpTransport(#[from] reqwest::Error),

    #[error("HTTP status {status}")]
    HttpStatus { status: StatusCode, body: String },

    #[error("Authentication error: {0}")]
    Auth(String),

    #[error("SQL error{}: {message}", statement_handle.as_ref().map(|h| format!(" (handle {h})")).unwrap_or_default())]
    Sql { statement_handle: Option<String>, message: String },

    #[error(transparent)]
    Snowpipe(#[from] SnowpipeError),

    #[error("Channel error: {0}")]
    Channel(String),

    #[error("Encoding error: {0}")]
    Encoding(String),

    /// A PostgreSQL JSON array contains a SQL-null element with no faithful
    /// representation in the Snowpipe JSON request.
    #[error(
        "SQL NULL at index {element_index} in JSON array column '{column_name}' cannot be encoded \
         without becoming JSON null"
    )]
    NullJsonArrayElement {
        /// Source column containing the array.
        column_name: String,
        /// Zero-based position of the first SQL-null element.
        element_index: usize,
    },

    /// A PostgreSQL float value (`NaN`, `Infinity`, or `-Infinity`) cannot be
    /// encoded in the Snowpipe JSON request without changing it.
    #[error(
        "Non-finite float value ({value}) in column '{column_name}' cannot be encoded in \
         Snowflake JSON ingestion"
    )]
    NonFiniteFloat {
        /// Source column containing the non-finite value.
        column_name: String,
        /// Sentinel description (`NaN`, `Infinity`, or `-Infinity`).
        value: &'static str,
    },

    /// The source or physical table cannot satisfy the CDC layout requirements.
    #[error("Snowflake CDC layout is unsupported: {0}")]
    UnsupportedLayout(String),

    /// The source identity cannot support the received partial update or
    /// delete.
    #[error("Snowflake source identity is unsupported: {0}")]
    UnsupportedIdentity(String),

    /// An existing managed view cannot represent the newly applied schema.
    #[error(
        "Snowflake companion view '{name}' is unavailable under '{pending}'; restore a supported \
         primary-key identity and source column names, or deliberately remove both reserved views \
         to continue with raw CDC only"
    )]
    CompanionViewUnsupported {
        /// Public view that is no longer available.
        name: String,
        /// Reserved view retaining ownership and grants.
        pending: String,
        /// Query-generation requirement the new schema violates.
        source: Box<Error>,
    },

    /// Preserves the schema validator's classification and diagnostics for
    /// callers of the public client.
    #[error("{0}")]
    SchemaChange(#[from] EtlError),

    #[error("Configuration error: {0}")]
    Config(String),

    #[error("Snowflake table '{table_name}' is missing column '{column_name}'")]
    MissingTableColumn { table_name: String, column_name: String },

    #[error("Snowflake table '{table_name}' has unexpected column '{column_name}'")]
    UnexpectedTableColumn { table_name: String, column_name: String },

    #[error("database '{0}' not found")]
    DatabaseNotFound(String),

    #[error("schema '{schema}' not found in database '{database}'")]
    SchemaNotFound { database: String, schema: String },

    /// A single row cannot be sent: its complete compressed frame exceeds the
    /// Snowflake request limit at the configured compression level.
    #[error(
        "Row for table {table_id} ({operation}, {column_count} columns, {serialized_bytes} B \
         serialized{}) compresses to at least {compressed_lower_bound} B, over the \
         {request_limit} B Snowflake request limit",
        describe_largest_column(largest_column)
    )]
    RowTooLarge {
        /// Source table whose row was rejected.
        table_id: TableId,
        /// CDC operation the row carried.
        operation: CdcOperation,
        /// Number of destination columns in the row.
        column_count: usize,
        /// Exact NDJSON line length, including the newline.
        serialized_bytes: usize,
        /// Largest column by serialized length, when it could be measured.
        largest_column: Option<LargestColumn>,
        /// Output length at which compression was stopped.
        compressed_lower_bound: usize,
        /// Request limit the frame had to fit.
        request_limit: usize,
    },
}

/// Stable, low-cardinality classification for a failed Snowpipe append.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AppendFailureType {
    /// Authentication or token refresh failed.
    Authentication,
    /// The HTTP request failed before Snowflake returned a response.
    Transport,
    /// Snowflake returned an unsuccessful HTTP or SQL response.
    Provider,
    /// Snowpipe returned a structured API failure.
    SnowpipeApi,
    /// Channel state or lifecycle validation failed.
    Channel,
    /// Request or response encoding failed.
    Encoding,
    /// A single row cannot fit the request limit.
    RowTooLarge,
    /// Destination configuration is invalid or incomplete.
    Configuration,
}

impl AppendFailureType {
    /// Returns the stable metric label value for this failure type.
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Authentication => "authentication",
            Self::Transport => "transport",
            Self::Provider => "provider",
            Self::SnowpipeApi => "snowpipe_api",
            Self::Channel => "channel",
            Self::Encoding => "encoding",
            Self::RowTooLarge => "row_too_large",
            Self::Configuration => "configuration",
        }
    }
}

impl Error {
    /// Classifies this error for append-failure metrics.
    pub(super) const fn append_failure_type(&self) -> AppendFailureType {
        match self {
            Self::HttpTransport(_) => AppendFailureType::Transport,
            // A 401 or an expired-token status means Snowflake rejected the
            // credentials the request carried.
            Self::Auth(_)
            | Self::HttpStatus { status: StatusCode::UNAUTHORIZED, .. }
            | Self::Snowpipe(
                SnowpipeError::AuthenticationExpired
                | SnowpipeError::HttpStatus { status: StatusCode::UNAUTHORIZED },
            ) => AppendFailureType::Authentication,
            Self::HttpStatus { .. } | Self::Sql { .. } => AppendFailureType::Provider,
            Self::Snowpipe(
                SnowpipeError::StaleContinuation
                | SnowpipeError::ChannelInvalidated
                | SnowpipeError::ChannelHasUncommittedRows
                | SnowpipeError::ChannelNotFound,
            )
            | Self::Channel(_) => AppendFailureType::Channel,
            Self::Snowpipe(SnowpipeError::ApiStatus { .. }) => AppendFailureType::SnowpipeApi,
            Self::Snowpipe(SnowpipeError::HttpStatus { .. }) => AppendFailureType::Provider,
            Self::Encoding(_) | Self::NullJsonArrayElement { .. } | Self::NonFiniteFloat { .. } => {
                AppendFailureType::Encoding
            }
            Self::RowTooLarge { .. } => AppendFailureType::RowTooLarge,
            Self::SchemaChange(_)
            | Self::UnsupportedIdentity(_)
            | Self::UnsupportedLayout(_)
            | Self::CompanionViewUnsupported { .. }
            | Self::Config(_)
            | Self::MissingTableColumn { .. }
            | Self::UnexpectedTableColumn { .. }
            | Self::DatabaseNotFound(_)
            | Self::SchemaNotFound { .. } => AppendFailureType::Configuration,
        }
    }
}

/// Request timeouts, rate limits, and server errors may succeed when sent
/// again.
fn http_status_retryability(status: StatusCode) -> Retryability {
    if status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
    {
        Retryability::Retryable
    } else {
        Retryability::Permanent
    }
}

/// Transport failures, retryable HTTP statuses, and retryable Snowpipe
/// responses may succeed when sent again. Authentication, SQL, channel,
/// encoding, configuration, and schema errors repeat until something changes.
impl ClassifiedError for Error {
    fn retryability(&self) -> Retryability {
        match self {
            Self::SchemaChange(source) => source.retryability(),
            Self::HttpTransport(_) => Retryability::Retryable,
            Self::HttpStatus { status, .. } => http_status_retryability(*status),
            Self::Snowpipe(error) => error.retryability(),
            Self::Auth(_)
            | Self::Sql { .. }
            | Self::Channel(_)
            | Self::Encoding(_)
            | Self::NullJsonArrayElement { .. }
            | Self::NonFiniteFloat { .. }
            | Self::UnsupportedIdentity(_)
            | Self::UnsupportedLayout(_)
            | Self::CompanionViewUnsupported { .. }
            | Self::Config(_)
            | Self::MissingTableColumn { .. }
            | Self::UnexpectedTableColumn { .. }
            | Self::DatabaseNotFound(_)
            | Self::SchemaNotFound { .. }
            | Self::RowTooLarge { .. } => Retryability::Permanent,
        }
    }
}

impl From<Error> for EtlError {
    fn from(err: Error) -> Self {
        let (kind, description) = match err {
            Error::SchemaChange(source) => return source,
            Error::HttpTransport(_) => {
                (ErrorKind::DestinationError, "Snowflake HTTP transport error")
            }
            // A 401 or an expired-token status means Snowflake rejected the
            // credentials the request carried.
            Error::HttpStatus { status: StatusCode::UNAUTHORIZED, .. }
            | Error::Snowpipe(
                SnowpipeError::AuthenticationExpired
                | SnowpipeError::HttpStatus { status: StatusCode::UNAUTHORIZED },
            ) => (ErrorKind::DestinationAuthenticationError, "Snowflake rejected the credentials"),
            Error::HttpStatus { status, .. } if status.is_server_error() => {
                (ErrorKind::DestinationError, "Snowflake server error")
            }
            Error::HttpStatus { .. } => (ErrorKind::DestinationError, "Snowflake HTTP error"),
            Error::Auth(_) => {
                (ErrorKind::DestinationAuthenticationError, "Snowflake authentication failed")
            }
            Error::Sql { .. } => (ErrorKind::DestinationError, "Snowflake SQL execution failed"),
            Error::Snowpipe(_) => (ErrorKind::DestinationError, "Snowpipe streaming error"),
            Error::Channel(_) => (ErrorKind::DestinationError, "Snowflake channel error"),
            Error::Encoding(_) => (ErrorKind::InvalidData, "Snowflake encoding error"),
            Error::Config(_) => (ErrorKind::ConfigError, "Snowflake configuration error"),
            Error::CompanionViewUnsupported { .. } => {
                (ErrorKind::ConfigError, "Snowflake companion view no longer supports the schema")
            }
            Error::MissingTableColumn { .. } | Error::UnexpectedTableColumn { .. } => {
                (ErrorKind::CorruptedTableSchema, "Snowflake table schema is incompatible")
            }
            Error::UnsupportedIdentity(_) => {
                (ErrorKind::SourceReplicaIdentityError, "Snowflake source identity is unsupported")
            }
            Error::UnsupportedLayout(_) => {
                (ErrorKind::DestinationLayoutUnsupported, "Snowflake CDC layout is unsupported")
            }
            Error::RowTooLarge { .. } => (
                ErrorKind::UnsupportedValueInDestination,
                "Snowflake cannot accept a row of this size",
            ),
            Error::NullJsonArrayElement { .. } => (
                ErrorKind::NullValuesNotSupportedInArrayInDestination,
                "Snowflake cannot preserve SQL NULL elements in JSON arrays",
            ),
            Error::NonFiniteFloat { .. } => (
                ErrorKind::UnsupportedValueInDestination,
                "Snowflake cannot encode non-finite float values",
            ),
            Error::DatabaseNotFound(_) => (ErrorKind::ConfigError, "Snowflake database not found"),
            Error::SchemaNotFound { .. } => (ErrorKind::ConfigError, "Snowflake schema not found"),
        };

        classified_error(kind, description, err)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

/// Snowpipe Streaming API failure classified for lifecycle and retry handling.
#[derive(Debug, thiserror::Error)]
pub enum SnowpipeError {
    /// The continuation token is older than Snowflake expects for the channel.
    #[error("Snowpipe stale continuation token")]
    StaleContinuation,

    /// Another client superseded or otherwise invalidated this channel.
    #[error("Snowpipe channel invalidated")]
    ChannelInvalidated,

    /// A safe open or drop was refused because the channel has uncommitted
    /// rows.
    #[error("Snowpipe channel has uncommitted rows")]
    ChannelHasUncommittedRows,

    /// The requested streaming channel does not exist.
    #[error("Snowpipe channel not found")]
    ChannelNotFound,

    /// Snowflake reported that authentication expired for the request.
    #[error("Snowpipe authentication expired")]
    AuthenticationExpired,

    /// Snowpipe returned a numeric API status code.
    #[error("Snowpipe API error code {status_code}: {message}")]
    ApiStatus { status_code: u32, message: String },

    /// Snowpipe returned an unsuccessful HTTP status without a known API code.
    #[error("Snowpipe HTTP status {status}")]
    HttpStatus { status: StatusCode },
}

impl SnowpipeError {
    /// Classifies an unsuccessful Snowpipe Streaming HTTP response.
    pub fn from_response(status: StatusCode, body: String) -> Self {
        let response = serde_json::from_str::<SnowpipeErrorResponse>(&body).ok();
        match (status, response.as_ref().and_then(|response| response.code.as_deref())) {
            (StatusCode::BAD_REQUEST, Some("STALE_CONTINUATION_TOKEN_SEQUENCER")) => {
                return Self::StaleContinuation;
            }
            (StatusCode::CONFLICT, Some("ERR_CHANNEL_HAS_UNCOMMITTED_DATA")) => {
                return Self::ChannelHasUncommittedRows;
            }
            (StatusCode::CONFLICT, _) => return Self::ChannelInvalidated,
            (StatusCode::NOT_FOUND, _) => return Self::ChannelNotFound,
            _ => {}
        }

        if let Some(status_code) = response.as_ref().and_then(|response| response.status_code) {
            Self::from_api_status_code(
                status_code,
                "Snowpipe API returned an unsuccessful status.".to_owned(),
            )
        } else {
            Self::HttpStatus { status }
        }
    }

    fn from_api_status_code(status_code: u32, message: String) -> Self {
        match status_code {
            3 => Self::AuthenticationExpired,
            4 => Self::StaleContinuation,
            _ => Self::ApiStatus { status_code, message },
        }
    }

    /// Returns whether the channel can be reopened for this error.
    pub fn is_reopenable_channel_error(&self) -> bool {
        matches!(self, Self::StaleContinuation | Self::ChannelInvalidated | Self::ChannelNotFound)
    }

    /// Returns whether this error is an authentication failure.
    pub fn is_authentication_expired(&self) -> bool {
        matches!(self, Self::AuthenticationExpired)
    }
}

/// Snowpipe API statuses other than 0, 2, and 4 may succeed when sent again.
/// Channel errors need the channel reopened first, and an expired token stays
/// expired after the client refreshes it and resends the request once.
impl ClassifiedError for SnowpipeError {
    fn retryability(&self) -> Retryability {
        match self {
            Self::StaleContinuation
            | Self::ChannelInvalidated
            | Self::ChannelHasUncommittedRows
            | Self::ChannelNotFound
            | Self::AuthenticationExpired
            | Self::ApiStatus { status_code: 0 | 2 | 4, .. } => Retryability::Permanent,
            Self::ApiStatus { .. } => Retryability::Retryable,
            Self::HttpStatus { status } => http_status_retryability(*status),
        }
    }
}

/// Minimal Snowpipe error response envelope used for classification.
#[derive(Deserialize)]
struct SnowpipeErrorResponse {
    /// String error code, when Snowflake returns one.
    #[serde(default)]
    code: Option<String>,
    /// Numeric Snowpipe API status code, when Snowflake returns one.
    #[serde(default)]
    status_code: Option<u32>,
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    /// Unsupported array elements retain their typed cause and stable kind.
    #[test]
    fn json_array_null_error_is_preserved() {
        let error =
            Error::NullJsonArrayElement { column_name: "payload".to_owned(), element_index: 2 };
        assert_eq!(error.append_failure_type(), AppendFailureType::Encoding);

        let error = EtlError::from(error);

        assert_eq!(error.kind(), ErrorKind::NullValuesNotSupportedInArrayInDestination);
        assert_eq!(
            error.description(),
            Some("Snowflake cannot preserve SQL NULL elements in JSON arrays")
        );
        assert_eq!(error.retryability(), Retryability::Permanent);
        let source = error.source().unwrap().downcast_ref::<Error>().unwrap();
        assert!(matches!(
            source,
            Error::NullJsonArrayElement { column_name, element_index }
                if column_name == "payload" && *element_index == 2
        ));
    }

    /// Missing and unexpected columns retain their typed cause and
    /// classification.
    #[test]
    fn table_schema_error_is_preserved() {
        for (source, expected_source) in [
            (
                Error::MissingTableColumn {
                    table_name: "events".to_owned(),
                    column_name: "id".to_owned(),
                },
                "Snowflake table 'events' is missing column 'id'",
            ),
            (
                Error::UnexpectedTableColumn {
                    table_name: "events".to_owned(),
                    column_name: "extra".to_owned(),
                },
                "Snowflake table 'events' has unexpected column 'extra'",
            ),
        ] {
            let error = EtlError::from(source);

            assert_eq!(error.kind(), ErrorKind::CorruptedTableSchema);
            assert_eq!(error.description(), Some("Snowflake table schema is incompatible"));
            assert_eq!(error.retryability(), Retryability::Permanent);
            let source = error.source().unwrap().downcast_ref::<Error>().unwrap();
            assert_eq!(source.to_string(), expected_source);
        }
    }

    #[test]
    fn row_too_large_is_an_unsupported_value_with_structural_details() {
        let error = Error::RowTooLarge {
            table_id: etl::schema::TableId::new(42),
            operation: crate::snowflake::CdcOperation::Update,
            column_count: 3,
            serialized_bytes: 13_613_900,
            largest_column: Some(LargestColumn {
                name: "payload".to_owned(),
                serialized_bytes: 13_613_000,
            }),
            compressed_lower_bound: 5_452_596,
            request_limit: 4_194_304,
        };
        assert_eq!(error.append_failure_type(), AppendFailureType::RowTooLarge);
        let source_description = error.to_string();
        assert_eq!(
            source_description,
            "Row for table 42 (update, 3 columns, 13613900 B serialized, largest column payload \
             13613000 B) compresses to at least 5452596 B, over the 4194304 B Snowflake request \
             limit"
        );

        let error = EtlError::from(error);

        assert_eq!(error.kind(), ErrorKind::UnsupportedValueInDestination);
        assert_eq!(error.description(), Some("Snowflake cannot accept a row of this size"));
        assert_eq!(error.retryability(), Retryability::Permanent);
        let source = error.source().unwrap().downcast_ref::<Error>().unwrap();
        assert_eq!(source.to_string(), source_description);
    }

    #[test]
    fn response_errors_are_classified_by_stable_protocol_signals() {
        enum Expected {
            StaleContinuation,
            ChannelHasUncommittedRows,
            ChannelInvalidated,
            ChannelNotFound,
            AuthenticationExpired,
            ApiStatus(u32),
            HttpStatus(StatusCode),
        }

        let cases = [
            (
                "stale channel sequencer",
                StatusCode::BAD_REQUEST,
                r#"{"code":"STALE_CONTINUATION_TOKEN_SEQUENCER","status_code":3}"#,
                Expected::StaleContinuation,
            ),
            (
                "uncommitted rows conflict",
                StatusCode::CONFLICT,
                r#"{"code":"ERR_CHANNEL_HAS_UNCOMMITTED_DATA","status_code":4}"#,
                Expected::ChannelHasUncommittedRows,
            ),
            (
                "other channel conflict",
                StatusCode::CONFLICT,
                r#"{"code":"ERR_CHANNEL_MUST_BE_REOPENED","status_code":3}"#,
                Expected::ChannelInvalidated,
            ),
            (
                "unstructured channel conflict",
                StatusCode::CONFLICT,
                "not JSON",
                Expected::ChannelInvalidated,
            ),
            (
                "missing channel",
                StatusCode::NOT_FOUND,
                r#"{"status_code":3}"#,
                Expected::ChannelNotFound,
            ),
            (
                "expired authentication API status",
                StatusCode::BAD_REQUEST,
                r#"{"status_code":3}"#,
                Expected::AuthenticationExpired,
            ),
            (
                "stale continuation API status",
                StatusCode::BAD_REQUEST,
                r#"{"status_code":4}"#,
                Expected::StaleContinuation,
            ),
            (
                "other API status",
                StatusCode::BAD_REQUEST,
                r#"{"status_code":99}"#,
                Expected::ApiStatus(99),
            ),
            (
                "unstructured HTTP error",
                StatusCode::INTERNAL_SERVER_ERROR,
                "not JSON",
                Expected::HttpStatus(StatusCode::INTERNAL_SERVER_ERROR),
            ),
        ];

        for (case, status, body, expected) in cases {
            let error = SnowpipeError::from_response(status, body.to_owned());
            let matches = match (expected, &error) {
                (Expected::StaleContinuation, SnowpipeError::StaleContinuation)
                | (Expected::ChannelHasUncommittedRows, SnowpipeError::ChannelHasUncommittedRows)
                | (Expected::ChannelInvalidated, SnowpipeError::ChannelInvalidated)
                | (Expected::ChannelNotFound, SnowpipeError::ChannelNotFound)
                | (Expected::AuthenticationExpired, SnowpipeError::AuthenticationExpired) => true,
                (Expected::ApiStatus(expected), SnowpipeError::ApiStatus { status_code, .. }) => {
                    expected == *status_code
                }
                (Expected::HttpStatus(expected), SnowpipeError::HttpStatus { status }) => {
                    expected == *status
                }
                _ => false,
            };

            assert!(matches, "{case}: {error:?}");
        }
    }

    /// Transport failures, request timeouts, rate limits, server errors, and
    /// transient Snowpipe statuses are retryable. A token that was already
    /// refreshed once, a rejected request, and channel errors are not.
    #[test]
    fn errors_classify_retryability() {
        let http = |status: StatusCode| Error::HttpStatus { status, body: String::new() };
        let api_status = |status_code| {
            Error::Snowpipe(SnowpipeError::ApiStatus { status_code, message: String::new() })
        };

        for error in [
            http(StatusCode::REQUEST_TIMEOUT),
            http(StatusCode::TOO_MANY_REQUESTS),
            http(StatusCode::SERVICE_UNAVAILABLE),
            api_status(1),
            api_status(99),
            Error::Snowpipe(SnowpipeError::HttpStatus { status: StatusCode::BAD_GATEWAY }),
        ] {
            assert_eq!(error.retryability(), Retryability::Retryable, "{error:?}");
        }
        for error in [
            http(StatusCode::UNAUTHORIZED),
            http(StatusCode::BAD_REQUEST),
            api_status(0),
            api_status(2),
            Error::Snowpipe(SnowpipeError::AuthenticationExpired),
            Error::Snowpipe(SnowpipeError::StaleContinuation),
            Error::Auth("expired".to_owned()),
            Error::Sql { statement_handle: None, message: String::new() },
        ] {
            assert_eq!(error.retryability(), Retryability::Permanent, "{error:?}");
        }
    }

    /// The converted ETL error keeps the Snowflake error as its source and
    /// carries its retryability.
    #[test]
    fn conversion_records_retryability_and_source() {
        let unavailable = EtlError::from(Error::HttpStatus {
            status: StatusCode::SERVICE_UNAVAILABLE,
            body: String::new(),
        });
        let unauthorized = EtlError::from(Error::HttpStatus {
            status: StatusCode::UNAUTHORIZED,
            body: String::new(),
        });

        assert_eq!(unavailable.kind(), ErrorKind::DestinationError);
        assert_eq!(unavailable.retryability(), Retryability::Retryable);
        assert!(unavailable.source().is_some());
        assert_eq!(unauthorized.retryability(), Retryability::Permanent);

        for (source, kind, description) in [
            (
                Error::UnsupportedIdentity("invalid key".into()),
                ErrorKind::SourceReplicaIdentityError,
                "Snowflake source identity is unsupported",
            ),
            (
                Error::UnsupportedLayout("invalid layout".into()),
                ErrorKind::DestinationLayoutUnsupported,
                "Snowflake CDC layout is unsupported",
            ),
            (
                Error::NonFiniteFloat { column_name: "ratio".into(), value: "NaN" },
                ErrorKind::UnsupportedValueInDestination,
                "Snowflake cannot encode non-finite float values",
            ),
        ] {
            assert_eq!(source.retryability(), Retryability::Permanent);
            let source_description = source.to_string();

            let error = EtlError::from(source);

            assert_eq!(error.kind(), kind);
            assert_eq!(error.description(), Some(description));
            assert_eq!(error.retryability(), Retryability::Permanent);
            let source = error.source().unwrap().downcast_ref::<Error>().unwrap();
            assert_eq!(source.to_string(), source_description);
        }
    }

    /// Rejected credentials stop for an operator with the destination
    /// credentials hint and count as authentication append failures, from
    /// both the SQL API and Snowpipe Streaming.
    #[test]
    fn authentication_failures_convert_to_authentication_errors() {
        for source in [
            Error::Auth("token exchange rejected".to_owned()),
            Error::HttpStatus { status: StatusCode::UNAUTHORIZED, body: String::new() },
            Error::Snowpipe(SnowpipeError::AuthenticationExpired),
            Error::Snowpipe(SnowpipeError::HttpStatus { status: StatusCode::UNAUTHORIZED }),
        ] {
            let description = format!("{source:?}");
            assert_eq!(
                source.append_failure_type(),
                AppendFailureType::Authentication,
                "{description}"
            );
            let error = EtlError::from(source);

            assert_eq!(error.kind(), ErrorKind::DestinationAuthenticationError, "{description}");
            assert_eq!(error.retryability(), Retryability::Permanent, "{description}");
        }

        // Other client errors keep the generic kind and provider label.
        let forbidden = Error::HttpStatus { status: StatusCode::FORBIDDEN, body: String::new() };
        assert_eq!(forbidden.append_failure_type(), AppendFailureType::Provider);
        let forbidden = EtlError::from(forbidden);
        assert_eq!(forbidden.kind(), ErrorKind::DestinationError);
    }
}
