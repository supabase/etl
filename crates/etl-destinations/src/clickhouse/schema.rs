use etl::{
    error::{ErrorKind, EtlResult},
    etl_error,
    schema::{
        ColumnSchema, DefaultExpression, Type, is_array_type, parse_default_expression,
        unquote_postgres_string_literal,
    },
};
use etl_config::shared::ClickHouseEngine;
use tracing::warn;

use crate::clickhouse::sql::{quote_identifier, quote_string_literal};

/// (For MergeTree engine) CDC operation column.
pub(crate) const CDC_OPERATION_COLUMN_NAME: &str = "cdc_operation";
/// (For MergeTree engine) CDC LSN column (commit_lsn).
pub(crate) const CDC_LSN_COLUMN_NAME: &str = "cdc_lsn";
/// (For MergeTree engine) zero-based source event ordinal within its
/// transaction.
pub(crate) const CDC_TX_ORDINAL_COLUMN_NAME: &str = "cdc_tx_ordinal";
/// (For ReplacingMergeTree engine) version column. Holds the packed
/// `EventPosition` (commit_lsn in the high 64 bits, tx_ordinal in the low 64
/// bits) as a UInt128, giving ReplacingMergeTree a total order across all
/// events for tie-breaking under `FINAL`.
pub(crate) const ETL_VERSION_COLUMN_NAME: &str = "_etl_version";
/// (For ReplacingMergeTree engine) tombstone column.
pub(crate) const ETL_DELETED_COLUMN_NAME: &str = "_etl_deleted";
/// Suffix for the auto-generated current-state view over ReplacingMergeTree
/// tables.
pub(crate) const CURRENT_VIEW_SUFFIX: &str = "__current";

/// Returns the base ClickHouse type string for a Postgres scalar type.
///
/// The returned string does not include `Nullable(...)` wrapping — callers are
/// responsible for applying that when the column is nullable. Arrays always use
/// `Array(Nullable(T))` since Postgres array elements are nullable.
///
/// Names are ClickHouse's canonical spellings (`Bool`, not the `Boolean`
/// alias), because `system.columns` reports them and the
/// `RowBinaryWithNamesAndTypes` header check compares them literally.
///
/// `timestamp` and `timestamptz` both map to `DateTime64(6, 'UTC')`. ETL
/// encodes a `timestamp` wall-clock value as if it were UTC, and a column
/// without a timezone would render it in the reader's server or session
/// timezone instead.
fn postgres_column_type_to_clickhouse_sql(typ: &Type) -> &'static str {
    match *typ {
        Type::BOOL => "Bool",
        Type::INT2 => "Int16",
        Type::INT4 => "Int32",
        Type::INT8 => "Int64",
        Type::FLOAT4 => "Float32",
        Type::FLOAT8 => "Float64",
        Type::DATE => "Date32",
        Type::TIMESTAMP => "DateTime64(6, 'UTC')",
        Type::TIMESTAMPTZ => "DateTime64(6, 'UTC')",
        Type::UUID => "UUID",
        Type::OID => "UInt32",
        _ => "String",
    }
}

/// Returns the ClickHouse array element type for a Postgres array type.
fn postgres_array_element_clickhouse_sql(typ: &Type) -> &'static str {
    match *typ {
        Type::BOOL_ARRAY => "Bool",
        Type::INT2_ARRAY => "Int16",
        Type::INT4_ARRAY => "Int32",
        Type::INT8_ARRAY => "Int64",
        Type::FLOAT4_ARRAY => "Float32",
        Type::FLOAT8_ARRAY => "Float64",
        Type::DATE_ARRAY => "Date32",
        Type::TIMESTAMP_ARRAY => "DateTime64(6, 'UTC')",
        Type::TIMESTAMPTZ_ARRAY => "DateTime64(6, 'UTC')",
        Type::UUID_ARRAY => "UUID",
        Type::OID_ARRAY => "UInt32",
        _ => "String",
    }
}

/// Returns the full ClickHouse type string for a column, with Nullable
/// wrapping.
///
/// When `force_nullable` is true, added scalar columns use the destination's
/// permissive historical-row fallback instead of preserving source `NOT NULL`.
pub(super) fn clickhouse_column_type(col: &ColumnSchema, force_nullable: bool) -> String {
    clickhouse_type(&col.typ, col.nullable, force_nullable)
}

/// Returns the full ClickHouse type string for a Postgres type.
pub(super) fn clickhouse_type(typ: &Type, nullable: bool, force_nullable: bool) -> String {
    if is_array_type(typ) {
        let elem = postgres_array_element_clickhouse_sql(typ);
        format!("Array(Nullable({elem}))")
    } else {
        let base = postgres_column_type_to_clickhouse_sql(typ);
        if nullable || force_nullable { format!("Nullable({base})") } else { base.to_owned() }
    }
}

/// Returns the ClickHouse default clause for a column, if supported.
pub(super) fn clickhouse_default_clause(col: &ColumnSchema) -> Option<String> {
    let default_clause = col
        .default_expression
        .as_deref()
        .and_then(|default_expression| {
            clickhouse_default_expression(default_expression, &col.typ, col.modifier)
        })
        .map(|rendered_default_expression| format!(" DEFAULT {rendered_default_expression}"));
    if default_clause.is_none() && col.default_expression.is_some() {
        warn!(
            column_name = %col.name,
            "skipping unsupported source column default for ClickHouse"
        );
    }

    default_clause
}

/// Returns whether a column default can be represented in ClickHouse SQL.
pub(super) fn supports_column_default(default_expression: &str, typ: &Type, modifier: i32) -> bool {
    clickhouse_default_expression(default_expression, typ, modifier).is_some()
}

/// Returns a rendered ClickHouse default expression for a column, if supported.
pub(super) fn clickhouse_default_expression(
    default_expression: &str,
    typ: &Type,
    modifier: i32,
) -> Option<String> {
    parse_default_expression(default_expression, typ, modifier)
        .and_then(|expression| render_clickhouse_default_expression(&expression, typ))
}

/// Renders a parsed default expression as ClickHouse SQL.
///
/// Re-quotes PostgreSQL string literals to preserve backslashes in ClickHouse.
fn render_clickhouse_default_expression(
    expression: &DefaultExpression,
    typ: &Type,
) -> Option<String> {
    match expression {
        DefaultExpression::StringLiteral(expression) if is_clickhouse_string_default_type(typ) => {
            clickhouse_string_literal(expression)
        }
        DefaultExpression::NumericLiteral(expression) => {
            if is_clickhouse_numeric_default_type(typ) {
                Some(expression.clone())
            } else if is_clickhouse_numeric_string_default_type(typ) {
                Some(quote_string_literal(expression))
            } else {
                None
            }
        }
        DefaultExpression::BooleanLiteral(expression) if matches!(typ, &Type::BOOL) => {
            Some(expression.clone())
        }
        DefaultExpression::TimeLiteral(expression) if matches!(typ, &Type::TIME) => {
            clickhouse_string_literal(expression)
        }
        DefaultExpression::TimeTzLiteral(expression) if matches!(typ, &Type::TIMETZ) => {
            clickhouse_string_literal(expression)
        }
        DefaultExpression::IntervalLiteral(expression) if matches!(typ, &Type::INTERVAL) => {
            clickhouse_string_literal(expression)
        }
        DefaultExpression::JsonLiteral(expression) if is_json_type(typ) => {
            clickhouse_string_literal(expression)
        }
        DefaultExpression::DateLiteral(expression) if matches!(typ, &Type::DATE) => {
            clickhouse_string_literal(expression).map(|literal| format!("toDate32({literal})"))
        }
        DefaultExpression::TimestampLiteral(expression) if matches!(typ, &Type::TIMESTAMP) => {
            clickhouse_string_literal(expression)
                .map(|literal| format!("toDateTime64({literal}, 6, 'UTC')"))
        }
        // `parseDateTime64BestEffort` (not `toDateTime64`) because Postgres renders `timestamptz`
        // defaults with a UTC offset (for example `'2026-01-01 12:30:00+00'`), which `toDateTime64`
        // string parsing rejects. The best-effort parser accepts the offset and normalizes to the
        // timezone.
        DefaultExpression::TimestampTzLiteral(expression) if matches!(typ, &Type::TIMESTAMPTZ) => {
            clickhouse_string_literal(expression)
                .map(|literal| format!("parseDateTime64BestEffort({literal}, 6, 'UTC')"))
        }
        _ => None,
    }
}

/// Re-quotes one parser-validated PostgreSQL string literal with ClickHouse
/// escapes.
fn clickhouse_string_literal(expression: &str) -> Option<String> {
    unquote_postgres_string_literal(expression).map(|value| quote_string_literal(&value))
}

/// Returns whether a Postgres type is a ClickHouse numeric column.
fn is_clickhouse_numeric_default_type(typ: &Type) -> bool {
    matches!(
        typ,
        &Type::INT2 | &Type::INT4 | &Type::INT8 | &Type::FLOAT4 | &Type::FLOAT8 | &Type::OID
    )
}

/// Returns whether a Postgres numeric-like type is stored as ClickHouse String.
fn is_clickhouse_numeric_string_default_type(typ: &Type) -> bool {
    matches!(typ, &Type::NUMERIC | &Type::MONEY)
}

/// Returns whether a Postgres type is stored as ClickHouse String and can
/// safely receive source string literals.
fn is_clickhouse_string_default_type(typ: &Type) -> bool {
    is_clickhouse_text_default_type(typ)
        || matches!(
            typ,
            &Type::NUMERIC
                | &Type::MONEY
                | &Type::TIME
                | &Type::TIMETZ
                | &Type::INTERVAL
                | &Type::UUID
                | &Type::JSON
                | &Type::JSONB
        )
}

/// Returns whether a Postgres type is a text-like ClickHouse String column.
fn is_clickhouse_text_default_type(typ: &Type) -> bool {
    matches!(typ, &Type::CHAR | &Type::BPCHAR | &Type::VARCHAR | &Type::NAME | &Type::TEXT)
}

/// Returns whether a Postgres JSON type is stored as ClickHouse String.
fn is_json_type(typ: &Type) -> bool {
    matches!(typ, &Type::JSON | &Type::JSONB)
}

/// Trailing CDC columns appended to each replicated row, by engine, as
/// `(name, ClickHouse type)` pairs.
pub(super) fn trailing_cdc_columns(
    engine: ClickHouseEngine,
) -> &'static [(&'static str, &'static str)] {
    match engine {
        ClickHouseEngine::MergeTree => &[
            (CDC_OPERATION_COLUMN_NAME, "String"),
            (CDC_LSN_COLUMN_NAME, "UInt64"),
            (CDC_TX_ORDINAL_COLUMN_NAME, "UInt64"),
        ],
        ClickHouseEngine::ReplacingMergeTree => {
            &[(ETL_VERSION_COLUMN_NAME, "UInt128"), (ETL_DELETED_COLUMN_NAME, "UInt8")]
        }
    }
}

/// Dispatches `CREATE TABLE IF NOT EXISTS` DDL by engine.
pub(super) fn create_table_sql<'a, I>(
    engine: ClickHouseEngine,
    table_name: &str,
    column_schemas: I,
) -> EtlResult<String>
where
    I: IntoIterator<Item = &'a ColumnSchema>,
    I::IntoIter: ExactSizeIterator,
{
    match engine {
        ClickHouseEngine::MergeTree => Ok(create_merge_tree_sql(table_name, column_schemas)),
        ClickHouseEngine::ReplacingMergeTree => {
            create_replacing_merge_tree_sql(table_name, column_schemas)
        }
    }
}

/// `MergeTree` DDL: appends `cdc_operation String`, `cdc_lsn UInt64`, and
/// `cdc_tx_ordinal UInt64`, then uses `ORDER BY tuple()`.
pub(super) fn create_merge_tree_sql<'a, I>(table_name: &str, column_schemas: I) -> String
where
    I: IntoIterator<Item = &'a ColumnSchema>,
    I::IntoIter: ExactSizeIterator,
{
    let iter = column_schemas.into_iter();
    let mut cols = Vec::with_capacity(iter.len() + 3);

    for col in iter {
        let col_type = clickhouse_column_type(col, false);
        let default_clause = clickhouse_default_clause(col).unwrap_or_default();
        cols.push(format!("  {} {}{}", quote_identifier(&col.name), col_type, default_clause));
    }

    for (name, type_name) in trailing_cdc_columns(ClickHouseEngine::MergeTree) {
        cols.push(format!("  {} {type_name}", quote_identifier(name)));
    }

    let col_defs = cols.join(",\n");
    let quoted_table_name = quote_identifier(table_name);
    format!(
        "CREATE TABLE IF NOT EXISTS {quoted_table_name} (\n{col_defs}\n) ENGINE = \
         MergeTree()\nORDER BY tuple()"
    )
}

/// Emits `CREATE TABLE ... ENGINE = ReplacingMergeTree(_etl_version,
/// _etl_deleted) ORDER BY (<pk cols>)`, with `<pk cols>` taken from the source
/// primary key in `primary_key_ordinal_position` order. ClickHouse uses that
/// `ORDER BY` as the sort + dedup key, so it must match the source PK exactly.
/// Two trailing columns are appended after the user columns: `_etl_version
/// UInt128` (packed `EventPosition`) and `_etl_deleted UInt8` (tombstone).
///
/// Errors when the source schema has no PK columns.
pub(super) fn create_replacing_merge_tree_sql<'a, I>(
    table_name: &str,
    column_schemas: I,
) -> EtlResult<String>
where
    I: IntoIterator<Item = &'a ColumnSchema>,
    I::IntoIter: ExactSizeIterator,
{
    let columns: Vec<&ColumnSchema> = column_schemas.into_iter().collect();
    let pk_columns = primary_key_columns_sorted(table_name, &columns)?;

    let mut col_defs: Vec<String> = columns
        .iter()
        .map(|col| {
            let default_clause = clickhouse_default_clause(col).unwrap_or_default();
            format!(
                "  {} {}{}",
                quote_identifier(&col.name),
                clickhouse_column_type(col, false),
                default_clause
            )
        })
        .collect();
    for (name, type_name) in trailing_cdc_columns(ClickHouseEngine::ReplacingMergeTree) {
        col_defs.push(format!("  {} {type_name}", quote_identifier(name)));
    }

    let order_by =
        pk_columns.iter().map(|c| quote_identifier(&c.name)).collect::<Vec<_>>().join(", ");

    Ok(format!(
        "CREATE TABLE IF NOT EXISTS {quoted_table_name} (\n{col_defs}\n) ENGINE = \
         ReplacingMergeTree({lsn}, {del})\nORDER BY ({order_by})",
        quoted_table_name = quote_identifier(table_name),
        col_defs = col_defs.join(",\n"),
        lsn = quote_identifier(ETL_VERSION_COLUMN_NAME),
        del = quote_identifier(ETL_DELETED_COLUMN_NAME),
    ))
}

/// Returns the source primary-key columns sorted by
/// `primary_key_ordinal_position`. Errors with `SourceSchemaError` when the
/// schema has no PK columns (ReplacingMergeTree cannot be created without an
/// `ORDER BY`).
fn primary_key_columns_sorted<'a>(
    table_name: &str,
    columns: &[&'a ColumnSchema],
) -> EtlResult<Vec<&'a ColumnSchema>> {
    let mut pk_columns: Vec<&ColumnSchema> =
        columns.iter().copied().filter(|c| c.primary_key_ordinal_position.is_some()).collect();

    if pk_columns.is_empty() {
        return Err(etl_error!(
            ErrorKind::SourceSchemaError,
            "ClickHouse ReplacingMergeTree requires a primary key",
            format!(
                "Table '{table_name}' has no primary-key columns; set `engine: merge_tree` or \
                 define a PK on the source table."
            )
        ));
    }

    pk_columns.sort_by_key(|c| c.primary_key_ordinal_position);
    Ok(pk_columns)
}

/// `CREATE VIEW IF NOT EXISTS "<table>__current"` for an ReplacingMergeTree
/// table.
///
/// Selects only user columns (drops `_etl_version` and `_etl_deleted`), reads
/// via `FINAL`, and filters tombstones.
pub(super) fn create_current_view_sql<'a, I>(table_name: &str, column_schemas: I) -> String
where
    I: IntoIterator<Item = &'a ColumnSchema>,
{
    let select_cols = column_schemas
        .into_iter()
        .map(|c| quote_identifier(&c.name))
        .collect::<Vec<_>>()
        .join(", ");
    let view_name = format!("{table_name}{CURRENT_VIEW_SUFFIX}");
    format!(
        "CREATE VIEW IF NOT EXISTS {view} AS\nSELECT {select_cols}\nFROM {table} FINAL\nWHERE \
         {deleted} = 0",
        view = quote_identifier(&view_name),
        table = quote_identifier(table_name),
        deleted = quote_identifier(ETL_DELETED_COLUMN_NAME),
    )
}

/// `DROP VIEW IF EXISTS "<table>__current"` for an ReplacingMergeTree table.
pub(super) fn drop_current_view_sql(table_name: &str) -> String {
    let view_name = format!("{table_name}{CURRENT_VIEW_SUFFIX}");
    format!("DROP VIEW IF EXISTS {}", quote_identifier(&view_name))
}

#[cfg(test)]
#[path = "schema_test.rs"]
mod tests;
