//! Retry classification of DuckDB errors.
//!
//! duckdb-rs reports every failed DuckDB call as
//! [`duckdb::Error::DuckDBFailure`] with an unknown error code: it never reads
//! the exception type DuckDB records for the failure. DuckDB writes that type
//! at the start of every error message, as `"<type> Error: <message>"`, so
//! DuckLake recovers it from there.
//!
//! Only [`RedactedDuckDbError`] is classified, so a raw [`duckdb::Error`],
//! whose message can carry the catalog password, cannot become an error
//! source.

use etl::error::Retryability;
use etl_maintenance::ducklake::RedactedDuckDbError;

use crate::retry::ClassifiedError;

/// Separator DuckDB writes between the exception type and the message.
const TYPE_SEPARATOR: &str = " Error: ";
/// Prefix DuckDB writes for [`DuckDbErrorType::UnknownType`], which has no
/// type name.
const UNNAMED_TYPE_PREFIX: &str = "Error: ";

/// The DuckDB exception type that caused an error.
///
/// Mirrors DuckDB's `ExceptionType`. Each variant parses from the name in
/// DuckDB's `EXCEPTION_MAP` (`src/common/exception.cpp`), so keep both in step
/// when upgrading DuckDB.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum DuckDbErrorType {
    /// Messages starting with `Invalid Error:`.
    Invalid,
    /// Messages starting with `Out of Range Error:`.
    OutOfRange,
    /// Messages starting with `Conversion Error:`.
    Conversion,
    /// Messages starting with `Error:`. DuckDB omits the type name for this
    /// type.
    UnknownType,
    /// Messages starting with `Decimal Error:`.
    Decimal,
    /// Messages starting with `Mismatch Type Error:`.
    MismatchType,
    /// Messages starting with `Divide by Zero Error:`.
    DivideByZero,
    /// Messages starting with `Object Size Error:`.
    ObjectSize,
    /// Messages starting with `Invalid type Error:`.
    InvalidType,
    /// Messages starting with `Serialization Error:`.
    Serialization,
    /// Messages starting with `TransactionContext Error:`.
    Transaction,
    /// Messages starting with `Not implemented Error:`.
    NotImplemented,
    /// Messages starting with `Expression Error:`.
    Expression,
    /// Messages starting with `Catalog Error:`.
    Catalog,
    /// Messages starting with `Parser Error:`.
    Parser,
    /// Messages starting with `Binder Error:`.
    Binder,
    /// Messages starting with `Planner Error:`.
    Planner,
    /// Messages starting with `Scheduler Error:`.
    Scheduler,
    /// Messages starting with `Executor Error:`.
    Executor,
    /// Messages starting with `Constraint Error:`.
    Constraint,
    /// Messages starting with `Index Error:`.
    Index,
    /// Messages starting with `Stat Error:`.
    Stat,
    /// Messages starting with `Connection Error:`.
    Connection,
    /// Messages starting with `Syntax Error:`.
    Syntax,
    /// Messages starting with `Settings Error:`.
    Settings,
    /// Messages starting with `Optimizer Error:`.
    Optimizer,
    /// Messages starting with `NullPointer Error:`.
    NullPointer,
    /// Messages starting with `IO Error:`.
    Io,
    /// Messages starting with `INTERRUPT Error:`.
    Interrupt,
    /// Messages starting with `FATAL Error:`.
    Fatal,
    /// Messages starting with `INTERNAL Error:`.
    Internal,
    /// Messages starting with `Invalid Input Error:`.
    InvalidInput,
    /// Messages starting with `Out of Memory Error:`.
    OutOfMemory,
    /// Messages starting with `Permission Error:`.
    Permission,
    /// Messages starting with `Parameter Not Resolved Error:`.
    ParameterNotResolved,
    /// Messages starting with `Parameter Not Allowed Error:`.
    ParameterNotAllowed,
    /// Messages starting with `Dependency Error:`.
    Dependency,
    /// Messages starting with `Missing Extension Error:`.
    MissingExtension,
    /// Messages starting with `HTTP Error:`.
    Http,
    /// Messages starting with `Extension Autoloading Error:`.
    Autoload,
    /// Messages starting with `Sequence Error:`.
    Sequence,
    /// Messages starting with `Invalid Configuration Error:`.
    InvalidConfiguration,
}

impl DuckDbErrorType {
    /// Parses the exception type from a DuckDB error message.
    ///
    /// Returns [`None`] when the message does not start with a known DuckDB
    /// exception type, such as messages duckdb-rs writes itself.
    pub(super) fn parse(message: &str) -> Option<Self> {
        if message.starts_with(UNNAMED_TYPE_PREFIX) {
            return Some(Self::UnknownType);
        }

        let (name, _) = message.split_once(TYPE_SEPARATOR)?;
        let error_type = match name {
            "Invalid" => Self::Invalid,
            "Out of Range" => Self::OutOfRange,
            "Conversion" => Self::Conversion,
            "Unknown Type" => Self::UnknownType,
            "Decimal" => Self::Decimal,
            "Mismatch Type" => Self::MismatchType,
            "Divide by Zero" => Self::DivideByZero,
            "Object Size" => Self::ObjectSize,
            "Invalid type" => Self::InvalidType,
            "Serialization" => Self::Serialization,
            "TransactionContext" => Self::Transaction,
            "Not implemented" => Self::NotImplemented,
            "Expression" => Self::Expression,
            "Catalog" => Self::Catalog,
            "Parser" => Self::Parser,
            "Binder" => Self::Binder,
            "Planner" => Self::Planner,
            "Scheduler" => Self::Scheduler,
            "Executor" => Self::Executor,
            "Constraint" => Self::Constraint,
            "Index" => Self::Index,
            "Stat" => Self::Stat,
            "Connection" => Self::Connection,
            "Syntax" => Self::Syntax,
            "Settings" => Self::Settings,
            "Optimizer" => Self::Optimizer,
            "NullPointer" => Self::NullPointer,
            "IO" => Self::Io,
            "INTERRUPT" => Self::Interrupt,
            "FATAL" => Self::Fatal,
            "INTERNAL" => Self::Internal,
            "Invalid Input" => Self::InvalidInput,
            "Out of Memory" => Self::OutOfMemory,
            "Permission" => Self::Permission,
            "Parameter Not Resolved" => Self::ParameterNotResolved,
            "Parameter Not Allowed" => Self::ParameterNotAllowed,
            "Dependency" => Self::Dependency,
            "Missing Extension" => Self::MissingExtension,
            "HTTP" => Self::Http,
            "Extension Autoloading" => Self::Autoload,
            "Sequence" => Self::Sequence,
            "Invalid Configuration" => Self::InvalidConfiguration,
            _ => return None,
        };

        Some(error_type)
    }

    /// Returns whether a statement that failed with this type may succeed when
    /// run again.
    pub(super) fn retryability(self) -> Retryability {
        match self {
            // A concurrent writer won a DuckLake catalog commit, or the catalog,
            // object storage, or network failed. DuckDB's Postgres extension
            // reports lost catalog connections and failed catalog queries as
            // I/O errors. An interrupt comes from DuckLake's own query deadline
            // or shutdown, not from the statement. Memory pressure from
            // concurrent work may ease. `Invalid` wraps an exception that is
            // not DuckDB's, such as one an extension throws, so its type says
            // nothing about the cause; retries are capped either way.
            Self::Transaction
            | Self::Io
            | Self::Http
            | Self::Connection
            | Self::Interrupt
            | Self::OutOfMemory
            | Self::Invalid => Retryability::Retryable,

            // The statement, its data, or the lake's state is rejected the
            // same way until something changes. `Fatal` is an invalidated
            // database and `Internal` a failed DuckDB assertion.
            Self::OutOfRange
            | Self::Conversion
            | Self::UnknownType
            | Self::Decimal
            | Self::MismatchType
            | Self::DivideByZero
            | Self::ObjectSize
            | Self::InvalidType
            | Self::Serialization
            | Self::NotImplemented
            | Self::Expression
            | Self::Catalog
            | Self::Parser
            | Self::Binder
            | Self::Planner
            | Self::Scheduler
            | Self::Executor
            | Self::Constraint
            | Self::Index
            | Self::Stat
            | Self::Syntax
            | Self::Settings
            | Self::Optimizer
            | Self::NullPointer
            | Self::Fatal
            | Self::Internal
            | Self::InvalidInput
            | Self::Permission
            | Self::ParameterNotResolved
            | Self::ParameterNotAllowed
            | Self::Dependency
            | Self::MissingExtension
            | Self::Autoload
            | Self::Sequence
            | Self::InvalidConfiguration => Retryability::Permanent,
        }
    }
}

/// Returns the exception type of a failed DuckDB call, when DuckDB reported
/// one.
pub(super) fn duckdb_error_type(error: &duckdb::Error) -> Option<DuckDbErrorType> {
    match error {
        duckdb::Error::DuckDBFailure(_, Some(message)) => DuckDbErrorType::parse(message),
        _ => None,
    }
}

/// Returns whether a failed DuckDB call may succeed when run again.
///
/// A failure follows its exception type. A failure without a known type, and
/// every error duckdb-rs raises itself, such as a column conversion or a
/// misused statement, fails the same way when run again.
pub(super) fn duckdb_error_retryability(error: &duckdb::Error) -> Retryability {
    duckdb_error_type(error).map_or(Retryability::Permanent, DuckDbErrorType::retryability)
}

/// Classified like the DuckDB failure it replaces. Redaction leaves the
/// exception type at the start of the message.
impl ClassifiedError for RedactedDuckDbError {
    fn retryability(&self) -> Retryability {
        DuckDbErrorType::parse(self.message())
            .map_or(Retryability::Permanent, DuckDbErrorType::retryability)
    }
}

#[cfg(test)]
#[path = "duckdb_error_test.rs"]
mod tests;
