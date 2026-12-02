//! Compatibility checks shared by DuckLake writers and maintenance.

use pg_escape::quote_literal;

/// Builds a setup check that rejects an engine incompatible with its signed
/// extensions before any extension is installed or loaded.
pub fn duckdb_version_check_sql(extension_version: &str) -> String {
    let expected = format!("v{extension_version}");
    let message = format!("DuckDB version mismatch: expected {expected}, got ");
    format!(
        "select case when library_version = {} then true else error({} || library_version || '. \
         Rebuild against the DuckDB release that matches the extensions; check for CXXFLAGS \
         version overrides. See DEVELOPMENT.md.') end from pragma_version();",
        quote_literal(&expected),
        quote_literal(&message),
    )
}

#[cfg(test)]
#[path = "compatibility_test.rs"]
mod tests;
