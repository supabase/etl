//! Column fixtures for pipeline copy and PostgreSQL catalog tests.

use etl::schema::ColumnSchema;
use tokio_postgres::types::Type;

/// Builds a column without a type modifier, optionally first in the primary
/// key.
pub(crate) fn test_column(
    name: &str,
    typ: Type,
    ordinal_position: i32,
    nullable: bool,
    primary_key: bool,
) -> ColumnSchema {
    ColumnSchema::new(name.to_owned(), typ, -1, ordinal_position, nullable)
        .with_primary_key_ordinal_position(if primary_key { Some(1) } else { None })
}
