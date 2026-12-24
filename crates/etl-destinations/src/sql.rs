//! Shared SQL helpers for destination implementations.

#[cfg(any(feature = "bigquery", feature = "clickhouse", feature = "snowflake"))]
use etl::schema::DefaultExpression;

/// Quotes an ANSI-style double-quoted SQL identifier.
///
/// This helper is shared only by destinations whose quoted identifiers escape
/// embedded double quotes by doubling them.
#[cfg(any(feature = "ducklake", feature = "snowflake"))]
pub(crate) fn quote_double_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

/// Returns whether a default holds no infinite or BC date or timestamp.
///
/// Destinations whose date and timestamp literals cannot express these values
/// reject DDL that contains such a default, so they must omit it.
#[cfg(any(feature = "bigquery", feature = "clickhouse", feature = "snowflake"))]
pub(crate) fn is_finite_common_era_default(expression: &DefaultExpression) -> bool {
    match expression {
        DefaultExpression::DateLiteral(literal)
        | DefaultExpression::TimestampLiteral(literal)
        | DefaultExpression::TimestampTzLiteral(literal) => {
            !matches!(literal.as_str(), "'infinity'" | "'-infinity'") && !literal.ends_with(" BC'")
        }
        _ => true,
    }
}
