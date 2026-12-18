use crate::{
    ducklake::{DuckLakeTableName, LAKE_CATALOG},
    sql::quote_double_identifier,
};

/// Wraps comma-separated, already escaped SQL literals in a single allocation.
pub(super) fn format_literals(prefix: &str, literals: &[String], suffix: &str) -> String {
    let literal_bytes = literals.iter().map(String::len).sum::<usize>();
    let separator_bytes = literals.len().saturating_sub(1) * ", ".len();
    let mut sql =
        String::with_capacity(prefix.len() + literal_bytes + separator_bytes + suffix.len());
    sql.push_str(prefix);
    for (index, literal) in literals.iter().enumerate() {
        if index != 0 {
            sql.push_str(", ");
        }
        sql.push_str(literal);
    }
    sql.push_str(suffix);
    sql
}

/// Quotes a DuckDB SQL identifier for DuckLake SQL.
///
/// DuckDB quoted identifiers are enclosed in double quotes, and embedded double
/// quotes are escaped by repeating the quote character.
pub(super) fn quote_identifier(identifier: &str) -> String {
    quote_double_identifier(identifier)
}

/// Quotes a DuckLake schema reference and qualifies it with the DuckLake
/// catalog.
///
/// Each identifier part is quoted separately so names containing dots remain
/// one identifier, not extra path components.
pub(super) fn qualified_lake_schema_name(schema_name: &str) -> String {
    format!("{}.{}", quote_identifier(LAKE_CATALOG), quote_identifier(schema_name))
}

/// Qualifies each component of the destination schema path independently.
pub(super) fn qualified_lake_schema_path(table: &DuckLakeTableName) -> String {
    match table.namespace() {
        None => qualified_lake_schema_name(table.schema()),
        Some(namespace) => format!(
            "{}.{}",
            qualified_lake_schema_name(namespace),
            quote_identifier(table.schema())
        ),
    }
}

/// Quotes a DuckLake table reference and qualifies it with the DuckLake
/// catalog.
///
/// Each identifier part is quoted separately so names containing dots are
/// treated as one identifier, not as extra path components.
pub(super) fn qualified_lake_table_name(table_name: &DuckLakeTableName) -> String {
    format!("{}.{}", qualified_lake_schema_path(table_name), quote_identifier(table_name.table()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quote_identifier_escapes_duckdb_identifiers() {
        assert_eq!(quote_identifier("plain"), r#""plain""#);
        assert_eq!(
            quote_identifier(r#"users"; DROP TABLE other; --"#),
            r#""users""; DROP TABLE other; --""#
        );
    }

    #[test]
    fn qualified_lake_table_name_quotes_each_identifier_part() {
        let table_name = DuckLakeTableName::new("schema.name", r#"users"; DROP TABLE other; --"#);
        assert_eq!(
            qualified_lake_table_name(&table_name),
            r#""lake"."schema.name"."users""; DROP TABLE other; --""#
        );
    }
}
