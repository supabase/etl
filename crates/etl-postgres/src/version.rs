//! PostgreSQL version constants and utilities.
//!
//! This module provides version constants for supported PostgreSQL versions and
//! macros for ergonomic version comparison. Version numbers follow PostgreSQL's
//! internal format: `MAJOR * 10000 + MINOR` for PostgreSQL 10 and later, and
//! `MAJOR * 10000 + MINOR * 100 + PATCH` for earlier releases. For example,
//! PostgreSQL 15.5 is `150005`, while PostgreSQL 9.6.3 is `90603`.
//!
//! # Supported Versions
//!
//! ETL supports PostgreSQL 14 through 19.

use std::num::NonZeroI32;

/// Postgres 14 server version number.
pub const POSTGRES_14: i32 = 140000;
/// Postgres 15 server version number.
pub const POSTGRES_15: i32 = 150000;
/// Postgres 16 server version number.
pub const POSTGRES_16: i32 = 160000;
/// Postgres 17 server version number.
pub const POSTGRES_17: i32 = 170000;
/// Postgres 18 server version number.
pub const POSTGRES_18: i32 = 180000;
/// Postgres 19 server version number.
pub const POSTGRES_19: i32 = 190000;

/// Returns [`true`] if the server version meets or exceeds the required
/// version.
///
/// This function handles [`None`] server versions by returning [`false`],
/// making it safe to use in contexts where version information might not be
/// available.
pub fn meets_version(server_version: Option<NonZeroI32>, required_version: i32) -> bool {
    server_version.is_some_and(|v| v.get() >= required_version)
}

/// Checks if the server version meets or exceeds the required version.
///
/// This macro provides ergonomic version checking by accepting various input
/// types for the server version (`Option<NonZeroI32>`, `NonZeroI32`, `i32`) and
/// comparing against version constants.
#[macro_export]
macro_rules! requires_version {
    ($server_version:expr, $required:expr) => {
        $crate::version::meets_version($server_version, $required)
    };
}

/// Checks if the server version is below the specified version.
///
/// This macro is useful for conditional logic when features are not available
/// in older PostgreSQL versions. An unavailable server version is not
/// considered below the required version, so this macro returns [`false`] for
/// [`None`].
#[macro_export]
macro_rules! below_version {
    ($server_version:expr, $required:expr) => {
        ($server_version).is_some_and(|version| version.get() < ($required))
    };
}

#[cfg(test)]
#[path = "version_test.rs"]
mod tests;
