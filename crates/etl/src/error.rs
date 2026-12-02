//! Error types and result definitions for ETL operations.
//!
//! Provides a comprehensive error system with classification, aggregation, and
//! captured diagnostic metadata for ETL pipeline operations. The [`EtlError`]
//! type supports single errors, errors with additional detail, and multiple
//! aggregated errors for complex failure scenarios. Every error records its
//! [`Retryability`], which alone decides whether the pipeline retries it.

use std::{
    backtrace::Backtrace,
    borrow::Cow,
    error, fmt,
    hash::{Hash, Hasher},
    sync::Arc,
};

use etl_postgres::{numeric::ParseNumericError, time::ParseTimeError};

use crate::schema::{SchemaError, SchemaPlanError};

const MAX_SCHEMA_ERROR_COLUMN_NAMES: usize = 12;

/// Convenient result type for ETL operations using [`EtlError`] as the error
/// type.
///
/// This type alias reduces boilerplate when working with fallible ETL
/// operations. Most ETL functions return this type.
pub type EtlResult<T> = Result<T, EtlError>;

/// Detailed payload stored for single [`EtlError`] instances.
#[derive(Debug, Clone)]
struct ErrorPayload {
    kind: ErrorKind,
    /// Recorded only at a PostgreSQL TCP connection boundary.
    postgres_dial_failure: bool,
    /// Whether the failed operation may succeed if it runs again.
    retryability: Retryability,
    description: Cow<'static, str>,
    detail: Option<Cow<'static, str>>,
    source: Option<Arc<dyn error::Error + Send + Sync>>,
    backtrace: Arc<Backtrace>,
}

impl ErrorPayload {
    /// Creates a new payload with optional dynamic detail.
    fn new(
        kind: ErrorKind,
        retryability: Retryability,
        description: Cow<'static, str>,
        detail: Option<Cow<'static, str>>,
        source: Option<Arc<dyn error::Error + Send + Sync>>,
        backtrace: Arc<Backtrace>,
    ) -> Self {
        Self {
            kind,
            postgres_dial_failure: false,
            retryability,
            description,
            detail,
            source,
            backtrace,
        }
    }
}

/// Main error type for ETL operations.
///
/// [`EtlError`] provides a comprehensive error system that can represent single
/// errors, errors with additional detail, or multiple aggregated errors. The
/// design allows for rich error information while maintaining ergonomic usage
/// patterns. Each error records its [`Retryability`], which decides whether
/// the pipeline retries the failed work automatically.
#[derive(Debug, Clone)]
pub struct EtlError {
    repr: ErrorRepr,
}

/// Internal representation of error data.
///
/// This enum supports different error patterns while maintaining a unified
/// interface. Users should not interact with this type directly but use
/// [`EtlError`] methods instead.
#[derive(Debug, Clone)]
enum ErrorRepr {
    /// Single error payload holding rich metadata.
    Single(ErrorPayload),
    /// Multiple aggregated errors.
    ///
    /// This variant is mainly useful to capture multiple workers failures.
    Many { errors: Vec<EtlError> },
}

/// Whether a failed operation may succeed if it runs again without operator
/// action.
///
/// The pipeline retries [`Retryability::Retryable`] errors automatically and
/// stops for an operator on [`Retryability::Permanent`] errors. Variants are
/// ordered from least to most retryable, so a group of errors is only as
/// retryable as its least retryable member.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Retryability {
    /// Running the operation again fails the same way until something changes.
    Permanent,
    /// Running the operation again later may succeed.
    Retryable,
}

/// Specific categories of errors that can occur during ETL operations.
///
/// This enum provides granular error classification to enable appropriate error
/// handling strategies. Error kinds are organized by functional area and
/// failure mode.
#[derive(PartialEq, Eq, Copy, Clone, Debug, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    // Connection Errors
    /// The source database connection could not be established or maintained.
    SourceConnectionFailed,
    /// The destination connection could not be established or maintained.
    DestinationConnectionFailed,

    // Query & Execution Errors
    /// A query against the source database failed.
    SourceQueryFailed,
    /// A query or write against the destination failed.
    DestinationQueryFailed,
    /// A source query failed because a lock could not be acquired in time.
    SourceLockTimeout,
    /// Initial table copy could not establish or retain its required lock
    /// protection. Retrying requires a fresh snapshot and a complete recopy.
    SourceTableCopyLockConflict,
    /// A destination operation exceeded its timeout.
    DestinationTimeout,
    /// A source operation was canceled by Postgres.
    SourceOperationCanceled,

    // Schema Errors
    /// The source schema could not be read or interpreted.
    SourceSchemaError,
    /// A required table schema was missing from state.
    MissingTableSchema,
    /// A stored table schema was invalid or inconsistent.
    CorruptedTableSchema,
    /// A destination table name was invalid.
    DestinationTableNameInvalid,
    /// The destination namespace already exists.
    DestinationNamespaceAlreadyExists,
    /// The destination table already exists.
    DestinationTableAlreadyExists,
    /// The destination namespace does not exist.
    DestinationNamespaceMissing,
    /// The destination table does not exist.
    DestinationTableMissing,
    /// The destination schema is newer than a replayed schema snapshot.
    DestinationSchemaRewind,
    /// A destination row or physical table violates its required layout.
    DestinationLayoutUnsupported,

    // Data & Transformation Errors
    /// A value could not be converted between source and destination formats.
    ConversionError,
    /// Source or destination data was invalid.
    InvalidData,
    /// Configuration or data validation failed.
    ValidationError,
    /// A destination does not support null values inside arrays.
    NullValuesNotSupportedInArrayInDestination,
    /// A destination does not support a source value.
    UnsupportedValueInDestination,
    /// ETL cannot decode a source value that Postgres accepted.
    UnsupportedSourceValue,

    // Configuration & Limit Errors
    /// Pipeline or destination configuration was invalid.
    ConfigError,
    /// The source database exceeded a configured or supported limit.
    SourceConfigurationLimitExceeded,

    // IO & Serialization Errors
    /// A generic I/O operation failed.
    IoError,
    /// A source-side I/O operation failed.
    SourceIoError,
    /// A destination-side I/O operation failed.
    DestinationIoError,
    /// A value could not be serialized.
    SerializationError,
    /// A value could not be deserialized.
    DeserializationError,

    // Security & Authentication Errors
    /// Encryption or decryption failed.
    EncryptionError,
    /// Source authentication failed.
    SourceAuthenticationError,
    /// Destination authentication failed.
    DestinationAuthenticationError,
    /// The caller does not have permission for the requested operation.
    PermissionDenied,

    // State & Workflow Errors
    /// Pipeline state violated an expected invariant.
    InvalidState,
    /// A spawned task panicked.
    TaskPanic,
    /// A spawned task was unexpectedly canceled.
    TaskCancelled,
    /// The apply worker task panicked.
    ApplyWorkerPanic,
    /// The apply worker task was canceled.
    ApplyWorkerCancelled,
    /// A table sync worker task panicked.
    TableSyncWorkerPanic,
    /// A table sync worker task was canceled.
    TableSyncWorkerCancelled,
    /// Table state rollback failed.
    StateRollbackError,

    // Replication Errors
    /// Replication feedback is unavailable because its sender has stopped.
    ReplicationFeedbackUnavailable,
    /// A required replication slot was not found.
    ReplicationSlotNotFound,
    /// A replication slot already exists.
    ReplicationSlotAlreadyExists,
    /// A replication slot belongs to another session and cannot be reused.
    ReplicationSlotInUse,
    /// A replication slot could not be created.
    ReplicationSlotNotCreated,
    /// A replication slot was invalidated by Postgres.
    ReplicationSlotInvalidated,
    /// Replication slot deletion did not complete before timeout.
    ReplicationSlotDeletionTimeout,
    /// A source table replica identity cannot support requested replication.
    SourceReplicaIdentityError,
    /// The requested source snapshot is too old.
    SourceSnapshotTooOld,
    /// The source database is in recovery and cannot serve the operation.
    SourceDatabaseInRecovery,
    /// The source database is shutting down.
    SourceDatabaseShutdown,

    // General Errors
    /// A generic source-side error occurred.
    SourceError,
    /// A generic destination-side error occurred.
    DestinationError,

    // Unknown / Uncategorized
    /// The error could not be classified more specifically.
    Unknown,

    // Special error kinds used for tests that trigger specific retry behaviors via fault
    // injection.
    #[cfg(feature = "failpoints")]
    /// Fault-injection error that should not be retried.
    WithNoRetry,
    #[cfg(feature = "failpoints")]
    /// Fault-injection error that requires manual retry.
    WithManualRetry,
    #[cfg(feature = "failpoints")]
    /// Fault-injection error that should be retried after a delay.
    WithTimedRetry,
}

impl ErrorKind {
    /// Returns the [`Retryability`] of an error of this kind that was not
    /// classified where it happened.
    ///
    /// ETL's own errors rely on this default. The match is exhaustive so that
    /// every new kind makes an explicit retry decision.
    fn default_retryability(self) -> Retryability {
        match self {
            // Keep this list narrow: transient connectivity or capacity failures, source lock
            // contention, and loss of replication feedback. Retry attempts are bounded;
            // persistent failures still require intervention.
            ErrorKind::SourceConnectionFailed
            | ErrorKind::DestinationConnectionFailed
            | ErrorKind::SourceLockTimeout
            | ErrorKind::SourceTableCopyLockConflict
            | ErrorKind::DestinationTimeout
            | ErrorKind::ReplicationSlotInUse
            | ErrorKind::ReplicationFeedbackUnavailable
            | ErrorKind::SourceDatabaseInRecovery
            | ErrorKind::SourceDatabaseShutdown => Retryability::Retryable,
            #[cfg(feature = "failpoints")]
            ErrorKind::WithTimedRetry => Retryability::Retryable,

            ErrorKind::SourceQueryFailed
            | ErrorKind::DestinationQueryFailed
            | ErrorKind::SourceOperationCanceled
            | ErrorKind::SourceSchemaError
            | ErrorKind::MissingTableSchema
            | ErrorKind::CorruptedTableSchema
            | ErrorKind::DestinationTableNameInvalid
            | ErrorKind::DestinationNamespaceAlreadyExists
            | ErrorKind::DestinationTableAlreadyExists
            | ErrorKind::DestinationNamespaceMissing
            | ErrorKind::DestinationTableMissing
            | ErrorKind::DestinationSchemaRewind
            | ErrorKind::DestinationLayoutUnsupported
            | ErrorKind::ConversionError
            | ErrorKind::InvalidData
            | ErrorKind::ValidationError
            | ErrorKind::NullValuesNotSupportedInArrayInDestination
            | ErrorKind::UnsupportedValueInDestination
            | ErrorKind::UnsupportedSourceValue
            | ErrorKind::ConfigError
            | ErrorKind::SourceConfigurationLimitExceeded
            | ErrorKind::IoError
            | ErrorKind::SourceIoError
            | ErrorKind::DestinationIoError
            | ErrorKind::SerializationError
            | ErrorKind::DeserializationError
            | ErrorKind::EncryptionError
            | ErrorKind::SourceAuthenticationError
            | ErrorKind::DestinationAuthenticationError
            | ErrorKind::PermissionDenied
            | ErrorKind::InvalidState
            | ErrorKind::TaskPanic
            | ErrorKind::TaskCancelled
            | ErrorKind::ApplyWorkerPanic
            | ErrorKind::ApplyWorkerCancelled
            | ErrorKind::TableSyncWorkerPanic
            | ErrorKind::TableSyncWorkerCancelled
            | ErrorKind::StateRollbackError
            | ErrorKind::ReplicationSlotNotFound
            | ErrorKind::ReplicationSlotAlreadyExists
            | ErrorKind::ReplicationSlotNotCreated
            | ErrorKind::ReplicationSlotInvalidated
            | ErrorKind::ReplicationSlotDeletionTimeout
            | ErrorKind::SourceReplicaIdentityError
            | ErrorKind::SourceSnapshotTooOld
            | ErrorKind::SourceError
            | ErrorKind::DestinationError
            | ErrorKind::Unknown => Retryability::Permanent,
            #[cfg(feature = "failpoints")]
            ErrorKind::WithNoRetry | ErrorKind::WithManualRetry => Retryability::Permanent,
        }
    }
}

impl EtlError {
    /// Returns whether a PostgreSQL TCP dial failed to resolve or reach its
    /// address. The caller identifies the database (for example, the source
    /// or the store).
    ///
    /// An aggregate reports true if any member observed such a failure.
    pub fn is_postgres_dial_failure(&self) -> bool {
        match &self.repr {
            ErrorRepr::Single(payload) => payload.postgres_dial_failure,
            ErrorRepr::Many { errors } => errors.iter().any(Self::is_postgres_dial_failure),
        }
    }

    /// Records the dial classification independently of its existing error kind
    /// and retry policy.
    pub(crate) fn with_postgres_dial_failure(mut self, failed: bool) -> Self {
        if let ErrorRepr::Single(payload) = &mut self.repr {
            payload.postgres_dial_failure = failed;
        }
        self
    }

    /// Returns the [`ErrorKind`] of this error.
    ///
    /// For multiple errors, returns the kind of the first error or
    /// [`ErrorKind::Unknown`] if the error list is empty.
    pub fn kind(&self) -> ErrorKind {
        match self.repr {
            ErrorRepr::Single(ref payload) => payload.kind,
            ErrorRepr::Many { ref errors, .. } => {
                errors.first().map_or(ErrorKind::Unknown, EtlError::kind)
            }
        }
    }

    /// Returns all [`ErrorKind`]s present in this error.
    ///
    /// For single errors, returns a vector with one element. For multiple
    /// errors, returns a flattened vector of all error kinds.
    pub fn kinds(&self) -> Vec<ErrorKind> {
        match self.repr {
            ErrorRepr::Single(ref payload) => vec![payload.kind],
            ErrorRepr::Many { ref errors, .. } => {
                errors.iter().flat_map(EtlError::kinds).collect::<Vec<_>>()
            }
        }
    }

    /// Returns the top-level human-readable description if this is a single
    /// error.
    ///
    /// Returns [`None`] for aggregated errors.
    pub fn description(&self) -> Option<&str> {
        match self.repr {
            ErrorRepr::Single(ref payload) => Some(payload.description.as_ref()),
            ErrorRepr::Many { .. } => None,
        }
    }

    /// Returns the individual errors contained in this error.
    ///
    /// For single errors, returns [`None`]. For multiple errors, returns a
    /// slice of all contained errors.
    pub fn errors(&self) -> Option<&[EtlError]> {
        match self.repr {
            ErrorRepr::Single(_) => None,
            ErrorRepr::Many { ref errors, .. } => Some(errors),
        }
    }

    /// Returns the detailed error information if available.
    ///
    /// For multiple errors, returns the detail of the first error that has one.
    /// Returns [`None`] if no detailed information is available.
    pub fn detail(&self) -> Option<&str> {
        match self.repr {
            ErrorRepr::Single(ref payload) => payload.detail.as_deref(),
            ErrorRepr::Many { ref errors, .. } => {
                // For multiple errors, return the detail of the first error
                // that has one.
                errors.iter().find_map(|e| e.detail())
            }
        }
    }

    /// Returns the captured backtrace for this error.
    ///
    /// For multiple errors, returns the first backtrace found by recursively
    /// searching contained errors.
    pub fn backtrace(&self) -> Option<&Backtrace> {
        match self.repr {
            ErrorRepr::Single(ref payload) => Some(payload.backtrace.as_ref()),
            ErrorRepr::Many { ref errors, .. } => errors.iter().find_map(|e| e.backtrace()),
        }
    }

    /// Attaches an originating [`error::Error`] to this error and returns the
    /// modified instance.
    ///
    /// The stored source is preserved across clones and exposed via
    /// [`error::Error::source`]. Has no effect when called on aggregated errors
    /// because aggregates forward the first contained error as their source.
    pub fn with_source<E>(mut self, source: E) -> Self
    where
        E: error::Error + Send + Sync + 'static,
    {
        self.set_source(Some(Arc::new(source)));
        self
    }

    /// Returns whether the failed operation may succeed if it runs again.
    ///
    /// Returns the classification recorded where the error happened, or the
    /// default for its [`ErrorKind`]. An aggregate is only as retryable as its
    /// least retryable error; an empty aggregate is permanent.
    pub fn retryability(&self) -> Retryability {
        match &self.repr {
            ErrorRepr::Single(payload) => payload.retryability,
            ErrorRepr::Many { errors } => {
                errors.iter().map(EtlError::retryability).min().unwrap_or(Retryability::Permanent)
            }
        }
    }

    /// Records whether the failed operation may succeed if it runs again, and
    /// returns the modified instance.
    ///
    /// Classify an error where it happens, when the failed call knows more than
    /// the error's [`ErrorKind`]. For aggregated errors, applies to every
    /// contained error.
    pub fn with_retryability(mut self, retryability: Retryability) -> Self {
        self.set_retryability(retryability);
        self
    }

    /// Creates an [`EtlError`] from its components.
    fn from_components(
        kind: ErrorKind,
        description: Cow<'static, str>,
        detail: Option<Cow<'static, str>>,
        source: Option<Arc<dyn error::Error + Send + Sync>>,
    ) -> Self {
        let backtrace = Arc::new(Backtrace::capture());

        EtlError {
            repr: ErrorRepr::Single(ErrorPayload::new(
                kind,
                kind.default_retryability(),
                description,
                detail,
                source,
                backtrace,
            )),
        }
    }

    /// Sets the source for this [`EtlError`].
    fn set_source(&mut self, source: Option<Arc<dyn error::Error + Send + Sync>>) {
        if let ErrorRepr::Single(ref mut payload) = self.repr {
            payload.source = source;
        }
    }

    /// Sets the retryability of this error and of every error it aggregates.
    fn set_retryability(&mut self, retryability: Retryability) {
        match &mut self.repr {
            ErrorRepr::Single(payload) => payload.retryability = retryability,
            ErrorRepr::Many { errors } => {
                for error in errors {
                    error.set_retryability(retryability);
                }
            }
        }
    }
}

impl PartialEq for EtlError {
    fn eq(&self, other: &EtlError) -> bool {
        match (&self.repr, &other.repr) {
            (ErrorRepr::Single(a), ErrorRepr::Single(b)) => a.kind == b.kind,
            (
                ErrorRepr::Many { errors: errors_a, .. },
                ErrorRepr::Many { errors: errors_b, .. },
            ) => {
                errors_a.len() == errors_b.len()
                    && errors_a.iter().zip(errors_b.iter()).all(|(a, b)| a == b)
            }
            _ => false,
        }
    }
}

impl Hash for EtlError {
    /// Hashes the error using only its stable identifying components.
    ///
    /// Only hashes the error kind and static description, intentionally
    /// excluding:
    /// - Location information (file, line, column)
    /// - Detail field (often contains dynamic data like table names, IDs)
    /// - Source errors
    /// - Backtrace
    ///
    /// This ensures that errors of the same category produce the same hash,
    /// enabling stable grouping and deduplication across multiple occurrences.
    fn hash<H: Hasher>(&self, state: &mut H) {
        match &self.repr {
            ErrorRepr::Single(payload) => {
                // Hash the discriminant to distinguish from Many variant.
                std::mem::discriminant(&self.repr).hash(state);
                // Hash only the stable components.
                payload.kind.hash(state);
                payload.description.hash(state);
            }
            ErrorRepr::Many { errors, .. } => {
                // Hash the discriminant to distinguish from Single variant.
                std::mem::discriminant(&self.repr).hash(state);
                // Hash the number of errors for differentiation.
                errors.len().hash(state);
                // Hash all errors in the aggregation.
                for error in errors {
                    error.hash(state);
                }
            }
        }
    }
}

impl fmt::Display for EtlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> Result<(), fmt::Error> {
        write_error_tree(self, f, "", true, true)
    }
}

/// Writes an error and its nested children as a tree.
fn write_error_tree(
    error: &EtlError,
    f: &mut fmt::Formatter<'_>,
    prefix: &str,
    is_last: bool,
    is_root: bool,
) -> fmt::Result {
    if !is_root {
        let branch = if is_last { "└─" } else { "├─" };
        write!(f, "{prefix}{branch} ")?;
    }

    write_etl_error_head(error, f)?;

    match &error.repr {
        ErrorRepr::Single(payload) => {
            if let Some(source) = &payload.source {
                let source_prefix = if is_root {
                    String::new()
                } else {
                    format!("{prefix}{}", if is_last { "   " } else { "│  " })
                };
                write_source_chain(source.as_ref(), f, &source_prefix)?;
            }

            Ok(())
        }
        ErrorRepr::Many { errors, .. } => {
            let child_prefix = if is_root {
                String::new()
            } else {
                format!("{prefix}{}", if is_last { "   " } else { "│  " })
            };
            for (index, child) in errors.iter().enumerate() {
                let child_is_last = index + 1 == errors.len();
                writeln!(f)?;
                write_error_tree(child, f, &child_prefix, child_is_last, false)?;
            }

            Ok(())
        }
    }
}

/// Writes the source chain below an error in a compact, readable form.
fn write_source_chain(
    source: &(dyn error::Error + 'static),
    f: &mut fmt::Formatter<'_>,
    prefix: &str,
) -> fmt::Result {
    writeln!(f)?;
    write!(f, "{prefix}caused by:")?;

    let mut current = Some(source);
    let mut index = 1;

    while let Some(error) = current {
        writeln!(f)?;
        write!(f, "{prefix}  {index}. ")?;
        write_source_error_head(error, f)?;
        current = error.source();
        index += 1;
    }

    Ok(())
}

/// Writes one source entry without recursively rendering its own source chain.
fn write_source_error_head(
    error: &(dyn error::Error + 'static),
    f: &mut fmt::Formatter<'_>,
) -> fmt::Result {
    if let Some(error) = error.downcast_ref::<EtlError>() {
        write_etl_error_head(error, f)
    } else {
        write!(f, "{}", error.to_string().lines().collect::<Vec<_>>().join(" "))
    }
}

/// Writes the headline for an [`EtlError`] without its source chain.
fn write_etl_error_head(error: &EtlError, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match &error.repr {
        ErrorRepr::Single(payload) => {
            write!(f, "[{:?}] {}", payload.kind, payload.description)?;

            if let Some(detail) = &payload.detail
                && !detail.trim().is_empty()
            {
                write!(f, ": {}", detail.lines().collect::<Vec<_>>().join(" "))?;
            }

            Ok(())
        }
        ErrorRepr::Many { errors } => {
            write!(f, "{} error{} occurred", errors.len(), if errors.len() == 1 { "" } else { "s" },)
        }
    }
}

impl error::Error for EtlError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match &self.repr {
            ErrorRepr::Single(payload) => {
                payload.source.as_deref().map(|source| source as &(dyn error::Error + 'static))
            }
            // For aggregated errors, we forward the first contained error as the source.
            ErrorRepr::Many { errors, .. } => {
                errors.first().map(|error| error as &(dyn error::Error + 'static))
            }
        }
    }
}

/// Creates an [`EtlError`] from an error kind and static description.
impl From<(ErrorKind, &'static str)> for EtlError {
    fn from((kind, desc): (ErrorKind, &'static str)) -> EtlError {
        EtlError::from_components(kind, Cow::Borrowed(desc), None, None)
    }
}

/// Creates an [`EtlError`] from an error kind, static description, and dynamic
/// detail.
impl<D> From<(ErrorKind, &'static str, D)> for EtlError
where
    D: Into<Cow<'static, str>>,
{
    fn from((kind, desc, detail): (ErrorKind, &'static str, D)) -> EtlError {
        EtlError::from_components(kind, Cow::Borrowed(desc), Some(detail.into()), None)
    }
}

/// Creates an [`EtlError`] from a vector of errors for aggregation.
///
/// If the vector contains exactly one error, returns that error directly
/// without wrapping it in the `ErrorRepr::Many` variant.
impl<E> From<Vec<E>> for EtlError
where
    E: Into<EtlError>,
{
    fn from(errors: Vec<E>) -> EtlError {
        let mut errors: Vec<EtlError> = errors.into_iter().map(Into::into).collect();

        if errors.len() == 1 {
            return errors.remove(0);
        }

        EtlError { repr: ErrorRepr::Many { errors } }
    }
}

/// Preserves task termination as a source and distinguishes cancellation from
/// panic.
impl From<tokio::task::JoinError> for EtlError {
    fn from(error: tokio::task::JoinError) -> Self {
        let (kind, description) = if error.is_cancelled() {
            (ErrorKind::TaskCancelled, "Task was cancelled")
        } else {
            (ErrorKind::TaskPanic, "Task panicked")
        };

        Self::from((kind, description)).with_source(error)
    }
}

/// Converts [`std::io::Error`] to [`EtlError`] with [`ErrorKind::IoError`].
impl From<std::io::Error> for EtlError {
    fn from(err: std::io::Error) -> EtlError {
        EtlError::from((ErrorKind::IoError, "I/O operation failed")).with_source(err)
    }
}

/// Converts [`serde_json::Error`] to [`EtlError`] with the appropriate error
/// kind.
///
/// Maps to [`ErrorKind::SerializationError`] for serialization failures and
/// [`ErrorKind::DeserializationError`] for deserialization failures based on
/// error classification.
impl From<serde_json::Error> for EtlError {
    fn from(err: serde_json::Error) -> EtlError {
        let (kind, description) = match err.classify() {
            serde_json::error::Category::Io => (ErrorKind::IoError, "JSON I/O operation failed"),
            serde_json::error::Category::Syntax
            | serde_json::error::Category::Data
            | serde_json::error::Category::Eof => {
                (ErrorKind::DeserializationError, "JSON deserialization failed")
            }
        };

        EtlError::from((kind, description)).with_source(err)
    }
}

/// Converts [`std::str::Utf8Error`] to [`EtlError`] with
/// [`ErrorKind::ConversionError`].
impl From<std::str::Utf8Error> for EtlError {
    fn from(err: std::str::Utf8Error) -> EtlError {
        EtlError::from((ErrorKind::ConversionError, "UTF-8 conversion failed")).with_source(err)
    }
}

/// Converts [`simdutf8::basic::Utf8Error`] to [`EtlError`] with
/// [`ErrorKind::ConversionError`].
impl From<simdutf8::basic::Utf8Error> for EtlError {
    fn from(err: simdutf8::basic::Utf8Error) -> EtlError {
        EtlError::from((ErrorKind::ConversionError, "UTF-8 conversion failed")).with_source(err)
    }
}

/// Converts [`std::string::FromUtf8Error`] to [`EtlError`] with
/// [`ErrorKind::ConversionError`].
impl From<std::string::FromUtf8Error> for EtlError {
    fn from(err: std::string::FromUtf8Error) -> EtlError {
        EtlError::from((ErrorKind::ConversionError, "UTF-8 string conversion failed"))
            .with_source(err)
    }
}

/// Converts [`std::num::ParseIntError`] to [`EtlError`] with
/// [`ErrorKind::ConversionError`].
impl From<std::num::ParseIntError> for EtlError {
    fn from(err: std::num::ParseIntError) -> EtlError {
        EtlError::from((ErrorKind::ConversionError, "Integer parsing failed")).with_source(err)
    }
}

/// Converts [`std::num::ParseFloatError`] to [`EtlError`] with
/// [`ErrorKind::ConversionError`].
impl From<std::num::ParseFloatError> for EtlError {
    fn from(err: std::num::ParseFloatError) -> EtlError {
        EtlError::from((ErrorKind::ConversionError, "Float parsing failed")).with_source(err)
    }
}

/// Converts [`tokio_postgres::Error`] to [`EtlError`] with the appropriate
/// error kind.
///
/// Maps errors based on Postgres SQLSTATE codes to provide granular error
/// classification for better error handling in ETL operations.
impl From<tokio_postgres::Error> for EtlError {
    fn from(err: tokio_postgres::Error) -> EtlError {
        let (kind, description) = match err.code() {
            Some(sqlstate) => {
                use tokio_postgres::error::SqlState;

                match *sqlstate {
                    // Connection errors (08xxx)
                    SqlState::CONNECTION_EXCEPTION
                    | SqlState::CONNECTION_DOES_NOT_EXIST
                    | SqlState::CONNECTION_FAILURE
                    | SqlState::SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION
                    | SqlState::SQLSERVER_REJECTED_ESTABLISHMENT_OF_SQLCONNECTION => {
                        (ErrorKind::SourceConnectionFailed, "PostgreSQL connection failed")
                    }

                    // Authentication errors (28xxx)
                    SqlState::INVALID_AUTHORIZATION_SPECIFICATION | SqlState::INVALID_PASSWORD => {
                        (ErrorKind::SourceAuthenticationError, "PostgreSQL authentication failed")
                    }

                    // Data integrity violations (23xxx)
                    SqlState::INTEGRITY_CONSTRAINT_VIOLATION
                    | SqlState::NOT_NULL_VIOLATION
                    | SqlState::FOREIGN_KEY_VIOLATION
                    | SqlState::UNIQUE_VIOLATION
                    | SqlState::CHECK_VIOLATION => {
                        (ErrorKind::ValidationError, "PostgreSQL constraint violation")
                    }

                    // Data conversion errors (22xxx)
                    SqlState::DATA_EXCEPTION
                    | SqlState::INVALID_TEXT_REPRESENTATION
                    | SqlState::INVALID_DATETIME_FORMAT
                    | SqlState::NUMERIC_VALUE_OUT_OF_RANGE
                    | SqlState::DIVISION_BY_ZERO => {
                        (ErrorKind::ConversionError, "PostgreSQL data conversion failed")
                    }

                    // Schema/object not found errors (42xxx)
                    SqlState::UNDEFINED_TABLE
                    | SqlState::UNDEFINED_COLUMN
                    | SqlState::UNDEFINED_FUNCTION
                    | SqlState::UNDEFINED_SCHEMA => {
                        (ErrorKind::SourceSchemaError, "PostgreSQL schema object not found")
                    }

                    // Syntax and access errors (42xxx)
                    SqlState::SYNTAX_ERROR | SqlState::SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION => {
                        (ErrorKind::SourceQueryFailed, "PostgreSQL syntax or access error")
                    }
                    SqlState::INSUFFICIENT_PRIVILEGE => {
                        (ErrorKind::PermissionDenied, "PostgreSQL permission denied")
                    }

                    // Resource errors (53xxx)
                    SqlState::INSUFFICIENT_RESOURCES
                    | SqlState::OUT_OF_MEMORY
                    | SqlState::TOO_MANY_CONNECTIONS => {
                        (ErrorKind::SourceConnectionFailed, "PostgreSQL resource limitation")
                    }

                    // Transaction errors (40xxx, 25xxx)
                    SqlState::TRANSACTION_ROLLBACK
                    | SqlState::T_R_SERIALIZATION_FAILURE
                    | SqlState::T_R_DEADLOCK_DETECTED
                    | SqlState::INVALID_TRANSACTION_STATE => {
                        (ErrorKind::InvalidState, "PostgreSQL transaction failed")
                    }

                    // System errors (58xxx, XX xxx)
                    SqlState::SYSTEM_ERROR | SqlState::INTERNAL_ERROR => {
                        (ErrorKind::SourceQueryFailed, "PostgreSQL system error")
                    }
                    SqlState::IO_ERROR => (ErrorKind::SourceIoError, "PostgreSQL I/O error"),

                    // Operator intervention errors (57xxx)
                    SqlState::OPERATOR_INTERVENTION => {
                        (ErrorKind::SourceOperationCanceled, "PostgreSQL operation canceled")
                    }
                    SqlState::QUERY_CANCELED => {
                        (ErrorKind::SourceOperationCanceled, "PostgreSQL query canceled")
                    }
                    SqlState::ADMIN_SHUTDOWN => {
                        (ErrorKind::SourceDatabaseShutdown, "PostgreSQL administrative shutdown")
                    }
                    SqlState::CRASH_SHUTDOWN => {
                        (ErrorKind::SourceDatabaseShutdown, "PostgreSQL crash shutdown")
                    }
                    SqlState::CANNOT_CONNECT_NOW => {
                        (ErrorKind::SourceDatabaseInRecovery, "PostgreSQL database in recovery")
                    }
                    SqlState::DATABASE_DROPPED => {
                        (ErrorKind::SourceSchemaError, "PostgreSQL database dropped")
                    }
                    SqlState::IDLE_SESSION_TIMEOUT => {
                        (ErrorKind::SourceConnectionFailed, "PostgreSQL idle session timeout")
                    }

                    // Object state errors (55xxx)
                    SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE => {
                        (ErrorKind::InvalidState, "PostgreSQL object not in prerequisite state")
                    }
                    SqlState::OBJECT_IN_USE => {
                        (ErrorKind::InvalidState, "PostgreSQL object in use")
                    }
                    SqlState::LOCK_NOT_AVAILABLE => {
                        (ErrorKind::SourceLockTimeout, "PostgreSQL lock not available")
                    }

                    // Program limit errors (54xxx)
                    SqlState::PROGRAM_LIMIT_EXCEEDED
                    | SqlState::STATEMENT_TOO_COMPLEX
                    | SqlState::TOO_MANY_COLUMNS
                    | SqlState::TOO_MANY_ARGUMENTS => {
                        (ErrorKind::SourceQueryFailed, "PostgreSQL program limit exceeded")
                    }

                    // Configuration errors (53xxx)
                    SqlState::DISK_FULL => (ErrorKind::SourceIoError, "PostgreSQL disk full"),
                    SqlState::CONFIGURATION_LIMIT_EXCEEDED => (
                        ErrorKind::SourceConfigurationLimitExceeded,
                        "PostgreSQL configuration limit exceeded",
                    ),

                    // Transaction state errors (25xxx)
                    SqlState::ACTIVE_SQL_TRANSACTION
                    | SqlState::NO_ACTIVE_SQL_TRANSACTION
                    | SqlState::IN_FAILED_SQL_TRANSACTION
                    | SqlState::IDLE_IN_TRANSACTION_SESSION_TIMEOUT => {
                        (ErrorKind::InvalidState, "PostgreSQL transaction state error")
                    }

                    // Cursor errors (24xxx, 34xxx)
                    SqlState::INVALID_CURSOR_STATE | SqlState::INVALID_CURSOR_NAME => {
                        (ErrorKind::InvalidState, "PostgreSQL cursor error")
                    }

                    // Data corruption errors (XX xxx)
                    SqlState::DATA_CORRUPTED | SqlState::INDEX_CORRUPTED => {
                        (ErrorKind::SourceIoError, "PostgreSQL data corruption")
                    }

                    // Configuration file errors (F0xxx)
                    SqlState::CONFIG_FILE_ERROR | SqlState::LOCK_FILE_EXISTS => {
                        (ErrorKind::ConfigError, "PostgreSQL configuration error")
                    }

                    // Feature not supported (0Axxx)
                    SqlState::FEATURE_NOT_SUPPORTED => {
                        (ErrorKind::SourceSchemaError, "PostgreSQL feature not supported")
                    }

                    // Invalid transaction initiation (0Bxxx)
                    SqlState::INVALID_TRANSACTION_INITIATION => {
                        (ErrorKind::InvalidState, "PostgreSQL invalid transaction initiation")
                    }

                    // Dependent objects errors (2Bxxx)
                    SqlState::DEPENDENT_PRIVILEGE_DESCRIPTORS_STILL_EXIST
                    | SqlState::DEPENDENT_OBJECTS_STILL_EXIST => {
                        (ErrorKind::InvalidState, "PostgreSQL dependent objects exist")
                    }

                    // SQL routine errors (2Fxxx)
                    SqlState::SQL_ROUTINE_EXCEPTION
                    | SqlState::S_R_E_FUNCTION_EXECUTED_NO_RETURN_STATEMENT
                    | SqlState::S_R_E_MODIFYING_SQL_DATA_NOT_PERMITTED
                    | SqlState::S_R_E_PROHIBITED_SQL_STATEMENT_ATTEMPTED
                    | SqlState::S_R_E_READING_SQL_DATA_NOT_PERMITTED => {
                        (ErrorKind::SourceQueryFailed, "PostgreSQL routine exception")
                    }

                    // External routine errors (38xxx, 39xxx)
                    SqlState::EXTERNAL_ROUTINE_EXCEPTION
                    | SqlState::E_R_E_CONTAINING_SQL_NOT_PERMITTED
                    | SqlState::E_R_E_MODIFYING_SQL_DATA_NOT_PERMITTED
                    | SqlState::E_R_E_PROHIBITED_SQL_STATEMENT_ATTEMPTED
                    | SqlState::E_R_E_READING_SQL_DATA_NOT_PERMITTED
                    | SqlState::EXTERNAL_ROUTINE_INVOCATION_EXCEPTION
                    | SqlState::E_R_I_E_INVALID_SQLSTATE_RETURNED
                    | SqlState::E_R_I_E_NULL_VALUE_NOT_ALLOWED
                    | SqlState::E_R_I_E_TRIGGER_PROTOCOL_VIOLATED
                    | SqlState::E_R_I_E_SRF_PROTOCOL_VIOLATED
                    | SqlState::E_R_I_E_EVENT_TRIGGER_PROTOCOL_VIOLATED => {
                        (ErrorKind::SourceQueryFailed, "PostgreSQL external routine error")
                    }

                    // PL/pgSQL errors (P0xxx)
                    SqlState::PLPGSQL_ERROR
                    | SqlState::RAISE_EXCEPTION
                    | SqlState::NO_DATA_FOUND
                    | SqlState::TOO_MANY_ROWS
                    | SqlState::ASSERT_FAILURE => {
                        (ErrorKind::SourceQueryFailed, "PostgreSQL PL/pgSQL error")
                    }

                    // Foreign Data Wrapper errors (HVxxx) - connection/schema related
                    SqlState::FDW_ERROR | SqlState::FDW_UNABLE_TO_ESTABLISH_CONNECTION => {
                        (ErrorKind::SourceConnectionFailed, "PostgreSQL FDW connection failed")
                    }
                    SqlState::FDW_SCHEMA_NOT_FOUND
                    | SqlState::FDW_TABLE_NOT_FOUND
                    | SqlState::FDW_COLUMN_NAME_NOT_FOUND
                    | SqlState::FDW_INVALID_COLUMN_NAME
                    | SqlState::FDW_NO_SCHEMAS => {
                        (ErrorKind::SourceSchemaError, "PostgreSQL FDW schema error")
                    }
                    SqlState::FDW_INVALID_DATA_TYPE
                    | SqlState::FDW_INVALID_DATA_TYPE_DESCRIPTORS
                    | SqlState::FDW_INVALID_STRING_FORMAT => {
                        (ErrorKind::ConversionError, "PostgreSQL FDW data type error")
                    }
                    SqlState::FDW_OUT_OF_MEMORY => {
                        (ErrorKind::SourceConnectionFailed, "PostgreSQL FDW out of memory")
                    }
                    SqlState::FDW_DYNAMIC_PARAMETER_VALUE_NEEDED
                    | SqlState::FDW_FUNCTION_SEQUENCE_ERROR
                    | SqlState::FDW_INCONSISTENT_DESCRIPTOR_INFORMATION
                    | SqlState::FDW_INVALID_ATTRIBUTE_VALUE
                    | SqlState::FDW_INVALID_COLUMN_NUMBER
                    | SqlState::FDW_INVALID_DESCRIPTOR_FIELD_IDENTIFIER
                    | SqlState::FDW_INVALID_HANDLE
                    | SqlState::FDW_INVALID_OPTION_INDEX
                    | SqlState::FDW_INVALID_OPTION_NAME
                    | SqlState::FDW_INVALID_STRING_LENGTH_OR_BUFFER_LENGTH
                    | SqlState::FDW_INVALID_USE_OF_NULL_POINTER
                    | SqlState::FDW_TOO_MANY_HANDLES
                    | SqlState::FDW_OPTION_NAME_NOT_FOUND
                    | SqlState::FDW_REPLY_HANDLE
                    | SqlState::FDW_UNABLE_TO_CREATE_EXECUTION
                    | SqlState::FDW_UNABLE_TO_CREATE_REPLY => {
                        (ErrorKind::SourceQueryFailed, "PostgreSQL FDW operation error")
                    }

                    // Snapshot errors (72xxx) - important for replication consistency
                    SqlState::SNAPSHOT_TOO_OLD => {
                        (ErrorKind::SourceSnapshotTooOld, "PostgreSQL snapshot too old")
                    }

                    // Array errors - relevant for replication data handling
                    SqlState::ARRAY_ELEMENT_ERROR => {
                        (ErrorKind::ConversionError, "PostgreSQL array error")
                    }

                    // XML/JSON errors that could occur during replication
                    SqlState::NOT_AN_XML_DOCUMENT
                    | SqlState::INVALID_XML_DOCUMENT
                    | SqlState::INVALID_XML_CONTENT
                    | SqlState::INVALID_XML_COMMENT
                    | SqlState::INVALID_XML_PROCESSING_INSTRUCTION
                    | SqlState::DUPLICATE_JSON_OBJECT_KEY_VALUE
                    | SqlState::INVALID_ARGUMENT_FOR_SQL_JSON_DATETIME_FUNCTION
                    | SqlState::INVALID_JSON_TEXT
                    | SqlState::INVALID_SQL_JSON_SUBSCRIPT
                    | SqlState::MORE_THAN_ONE_SQL_JSON_ITEM
                    | SqlState::NO_SQL_JSON_ITEM
                    | SqlState::NON_NUMERIC_SQL_JSON_ITEM
                    | SqlState::NON_UNIQUE_KEYS_IN_A_JSON_OBJECT
                    | SqlState::SINGLETON_SQL_JSON_ITEM_REQUIRED
                    | SqlState::SQL_JSON_ARRAY_NOT_FOUND
                    | SqlState::SQL_JSON_MEMBER_NOT_FOUND
                    | SqlState::SQL_JSON_NUMBER_NOT_FOUND
                    | SqlState::SQL_JSON_OBJECT_NOT_FOUND
                    | SqlState::TOO_MANY_JSON_ARRAY_ELEMENTS
                    | SqlState::TOO_MANY_JSON_OBJECT_MEMBERS
                    | SqlState::SQL_JSON_SCALAR_REQUIRED
                    | SqlState::SQL_JSON_ITEM_CANNOT_BE_CAST_TO_TARGET_TYPE => {
                        (ErrorKind::ConversionError, "PostgreSQL XML/JSON error")
                    }

                    // Default for other SQL states
                    _ => (ErrorKind::SourceError, "PostgreSQL error"),
                }
            }
            // No SQL state means connection issue
            None => (ErrorKind::SourceConnectionFailed, "PostgreSQL connection failed"),
        };

        EtlError::from((kind, description)).with_source(err)
    }
}

/// Converts [`rustls::Error`] to [`EtlError`] with
/// [`ErrorKind::EncryptionError`].
impl From<rustls::Error> for EtlError {
    fn from(err: rustls::Error) -> EtlError {
        EtlError::from((ErrorKind::EncryptionError, "TLS configuration failed")).with_source(err)
    }
}

/// Converts `rustls::pki_types::pem::Error` to [`EtlError`] with
/// [`ErrorKind::ConfigError`].
impl From<rustls::pki_types::pem::Error> for EtlError {
    fn from(err: rustls::pki_types::pem::Error) -> EtlError {
        EtlError::from((ErrorKind::ConfigError, "PEM parsing failed")).with_source(err)
    }
}

/// Converts [`uuid::Error`] to [`EtlError`] with [`ErrorKind::InvalidData`].
impl From<uuid::Error> for EtlError {
    fn from(err: uuid::Error) -> EtlError {
        EtlError::from((ErrorKind::InvalidData, "UUID parsing failed")).with_source(err)
    }
}

/// Converts [`chrono::ParseError`] to [`EtlError`] with
/// [`ErrorKind::ConversionError`].
impl From<chrono::ParseError> for EtlError {
    fn from(err: chrono::ParseError) -> EtlError {
        EtlError::from((ErrorKind::ConversionError, "Datetime parsing failed")).with_source(err)
    }
}

/// Converts [`ParseNumericError`] to [`EtlError`] with
/// [`ErrorKind::ConversionError`].
impl From<ParseNumericError> for EtlError {
    fn from(err: ParseNumericError) -> EtlError {
        EtlError::from((ErrorKind::ConversionError, "Numeric parsing failed")).with_source(err)
    }
}

/// Converts [`ParseTimeError`] to [`EtlError`] with
/// [`ErrorKind::ConversionError`].
impl From<ParseTimeError> for EtlError {
    fn from(err: ParseTimeError) -> EtlError {
        EtlError::from((ErrorKind::ConversionError, "Datetime parsing failed")).with_source(err)
    }
}

/// Converts [`sqlx::Error`] to [`EtlError`] with the appropriate error kind.
///
/// Maps missing privileges to [`ErrorKind::PermissionDenied`], other database
/// errors to [`ErrorKind::SourceQueryFailed`], I/O errors to
/// [`ErrorKind::IoError`], and connection pool errors to
/// [`ErrorKind::SourceConnectionFailed`].
impl From<sqlx::Error> for EtlError {
    fn from(err: sqlx::Error) -> EtlError {
        let kind = match &err {
            sqlx::Error::Database(error)
                if error.code().as_deref()
                    == Some(tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE.code()) =>
            {
                ErrorKind::PermissionDenied
            }
            sqlx::Error::Database(_) => ErrorKind::SourceQueryFailed,
            sqlx::Error::Io(_) => ErrorKind::IoError,
            sqlx::Error::PoolClosed | sqlx::Error::PoolTimedOut => {
                ErrorKind::SourceConnectionFailed
            }
            _ => ErrorKind::SourceQueryFailed,
        };

        EtlError::from((kind, "Database operation failed")).with_source(err)
    }
}

/// Converts [`etl_postgres::slots::EtlReplicationSlotError`] to [`EtlError`]
/// with appropriate error kind.
impl From<etl_postgres::slots::EtlReplicationSlotError> for EtlError {
    fn from(err: etl_postgres::slots::EtlReplicationSlotError) -> EtlError {
        match err {
            etl_postgres::slots::EtlReplicationSlotError::InvalidSlotNameLength(slot_name) => {
                EtlError::from_components(
                    ErrorKind::ValidationError,
                    Cow::Borrowed("Replication slot name exceeds maximum length"),
                    Some(Cow::Owned(slot_name)),
                    None,
                )
            }
            etl_postgres::slots::EtlReplicationSlotError::InvalidSlotName(slot_name) => {
                EtlError::from_components(
                    ErrorKind::ValidationError,
                    Cow::Borrowed("Replication slot name is invalid"),
                    Some(Cow::Owned(slot_name)),
                    None,
                )
            }
        }
    }
}

/// Converts [`SchemaError`] to [`EtlError`] with
/// [`ErrorKind::CorruptedTableSchema`].
impl From<SchemaError> for EtlError {
    #[track_caller]
    fn from(err: SchemaError) -> EtlError {
        match err {
            SchemaError::UnknownReplicatedColumns(columns) => EtlError::from_components(
                ErrorKind::CorruptedTableSchema,
                Cow::Borrowed(
                    "Replication stream contains columns missing from the stored table schema",
                ),
                Some(Cow::Owned(unknown_replicated_columns_detail(&columns))),
                None,
            ),
            SchemaError::InvalidSnapshotId(snapshot_id_str) => EtlError::from_components(
                ErrorKind::CorruptedTableSchema,
                Cow::Borrowed("Invalid snapshot id"),
                Some(Cow::Owned(format!("Failed to parse snapshot id '{snapshot_id_str}'."))),
                None,
            ),
        }
    }
}

/// Converts destination schema planning failures to classified ETL errors.
impl From<SchemaPlanError> for EtlError {
    #[track_caller]
    fn from(err: SchemaPlanError) -> EtlError {
        let (kind, description, detail) = match &err {
            SchemaPlanError::DestinationColumnNameCollision {
                endpoint,
                column_name_mapping,
                first_column_name,
                second_column_name,
            } => (
                ErrorKind::SourceSchemaError,
                Cow::Borrowed("Source column names collide in the destination"),
                Cow::Owned(format!(
                    "The {endpoint} source schema contains columns '{first_column_name}' and \
                     '{second_column_name}', which both map to destination column '{}' under the \
                     {column_name_mapping} column-name mapping. Rename or exclude one of these \
                     source columns.",
                    column_name_mapping.map_name(first_column_name)
                )),
            ),
            SchemaPlanError::BlockedRenameAfterName { before_column_name, after_column_name } => (
                ErrorKind::InvalidState,
                Cow::Borrowed("Schema rename plan cannot make progress"),
                Cow::Owned(format!(
                    "The rename from '{before_column_name}' to '{after_column_name}' is blocked \
                     by a column outside the pending rename set."
                )),
            ),
            SchemaPlanError::ReadyRenameNotPending { ordinal_position } => (
                ErrorKind::InvalidState,
                Cow::Borrowed("Schema rename plan has inconsistent state"),
                Cow::Owned(format!(
                    "The ready rename at PostgreSQL ordinal {ordinal_position} is absent from the \
                     pending rename set."
                )),
            ),
        };

        EtlError::from_components(kind, description, Some(detail), Some(Arc::new(err)))
    }
}

/// Builds a readable detail for unknown replicated columns.
fn unknown_replicated_columns_detail(columns: &[String]) -> String {
    if columns.is_empty() {
        return "The replication stream included columns that are not present in the stored \
                schema snapshot. This may indicate the stored schema state is stale or corrupted."
            .to_owned();
    }

    format!(
        "The replication stream included {} unknown column{}. Unknown columns: {}. This may \
         indicate the stored schema state is stale or corrupted.",
        columns.len(),
        if columns.len() == 1 { "" } else { "s" },
        summarize_schema_error_columns(columns)
    )
}

/// Formats column names for schema error details without overwhelming wide
/// tables.
fn summarize_schema_error_columns(columns: &[String]) -> String {
    let mut summary = columns
        .iter()
        .take(MAX_SCHEMA_ERROR_COLUMN_NAMES)
        .map(String::as_str)
        .collect::<Vec<_>>()
        .join(", ");

    if columns.len() > MAX_SCHEMA_ERROR_COLUMN_NAMES {
        summary
            .push_str(&format!(", ... ({} more)", columns.len() - MAX_SCHEMA_ERROR_COLUMN_NAMES));
    }

    summary
}

#[cfg(test)]
#[path = "error_test.rs"]
mod tests;
