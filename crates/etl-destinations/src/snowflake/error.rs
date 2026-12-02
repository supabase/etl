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
            Self::Encoding(_) | Self::NullJsonArrayElement { .. } => AppendFailureType::Encoding,
            Self::RowTooLarge { .. } => AppendFailureType::RowTooLarge,
            Self::UnsupportedIdentity(_)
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
            Self::HttpTransport(_) => Retryability::Retryable,
            Self::HttpStatus { status, .. } => http_status_retryability(*status),
            Self::Snowpipe(error) => error.retryability(),
            Self::Auth(_)
            | Self::Sql { .. }
            | Self::Channel(_)
            | Self::Encoding(_)
            | Self::NullJsonArrayElement { .. }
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
        let (kind, description) = match &err {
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
#[path = "error_test.rs"]
mod tests;
