use etl::{
    error::{ErrorKind, EtlResult},
    etl_error,
    schema::{
        ColumnSchema, DefaultExpression, SchemaPlan, Type, is_array_type, parse_default_expression,
        unquote_postgres_string_literal,
    },
};
use etl_config::shared::ClickHouseEngine;
use tracing::warn;

use crate::{
    clickhouse::sql::{quote_identifier, quote_string_literal},
    sql::is_finite_common_era_default,
    type_change::{ensure_supported_type_changes, is_compatible_source_type_change},
};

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
/// ClickHouse MODIFY COLUMN can rewrite parts, and RowBinary requires the
/// exact physical type. Even equal types can differ in meaning, as with
/// wall-clock timestamps and instants stored as DateTime64 in UTC.
fn supports_type_change(before: &ColumnSchema, after: &ColumnSchema) -> bool {
    // Nullability is a separate alteration.
    is_compatible_source_type_change(before, after)
        && clickhouse_type(&before.typ, false, false) == clickhouse_type(&after.typ, false, false)
}

/// Rejects unsupported changes before either metadata or DDL can advance.
pub(super) fn validate_type_changes(table_name: &str, plan: &SchemaPlan) -> EtlResult<()> {
    ensure_supported_type_changes(
        table_name,
        plan,
        "ClickHouse cannot apply a source column type change",
        supports_type_change,
    )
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
        .filter(is_finite_common_era_default)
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
mod tests {
    use super::*;

    #[test]
    fn create_merge_tree_sql_quotes_identifiers() {
        let schemas = vec![ColumnSchema {
            missing_value_expression: None,
            name: "id\"value".to_owned(),
            typ: Type::INT4,
            modifier: -1,
            ordinal_position: 1,
            primary_key_ordinal_position: Some(1),
            nullable: false,
            default_expression: None,
        }];
        // Pre-encoded table name with embedded quotes to verify the SQL builder
        // quotes/escapes the identifier itself.
        let sql = create_merge_tree_sql("sche\"ma_ta\"ble", &schemas);

        assert!(
            sql.contains("CREATE TABLE IF NOT EXISTS \"sche\\\"ma_ta\\\"ble\""),
            "schema-derived table name should be quoted and escaped: {sql}"
        );
        assert!(
            sql.contains("\"id\\\"value\" Int32"),
            "column name should be quoted and escaped: {sql}"
        );
    }

    #[test]
    fn scalar_type_mapping() {
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::BOOL), "Bool");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::CHAR), "String");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::BPCHAR), "String");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::VARCHAR), "String");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::NAME), "String");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::TEXT), "String");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::INT2), "Int16");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::INT4), "Int32");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::INT8), "Int64");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::FLOAT4), "Float32");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::FLOAT8), "Float64");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::NUMERIC), "String");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::MONEY), "String");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::DATE), "Date32");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::TIME), "String");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::TIMETZ), "String");
        assert_eq!(
            postgres_column_type_to_clickhouse_sql(&Type::TIMESTAMP),
            "DateTime64(6, 'UTC')"
        );
        assert_eq!(
            postgres_column_type_to_clickhouse_sql(&Type::TIMESTAMPTZ),
            "DateTime64(6, 'UTC')"
        );
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::INTERVAL), "String");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::UUID), "UUID");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::JSON), "String");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::JSONB), "String");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::BYTEA), "String");
        assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::OID), "UInt32");
    }

    #[test]
    fn array_type_mapping() {
        assert_eq!(postgres_array_element_clickhouse_sql(&Type::BOOL_ARRAY), "Bool");
        assert_eq!(postgres_array_element_clickhouse_sql(&Type::TEXT_ARRAY), "String");
        assert_eq!(postgres_array_element_clickhouse_sql(&Type::MONEY_ARRAY), "String");
        assert_eq!(postgres_array_element_clickhouse_sql(&Type::TIMETZ_ARRAY), "String");
        assert_eq!(postgres_array_element_clickhouse_sql(&Type::INTERVAL_ARRAY), "String");
        assert_eq!(postgres_array_element_clickhouse_sql(&Type::INT4_ARRAY), "Int32");
        assert_eq!(postgres_array_element_clickhouse_sql(&Type::INT8_ARRAY), "Int64");
        assert_eq!(postgres_array_element_clickhouse_sql(&Type::FLOAT8_ARRAY), "Float64");
        assert_eq!(postgres_array_element_clickhouse_sql(&Type::UUID_ARRAY), "UUID");
        assert_eq!(postgres_array_element_clickhouse_sql(&Type::JSONB_ARRAY), "String");
    }

    #[test]
    fn create_merge_tree_sql_nullable() {
        let schemas = vec![
            ColumnSchema {
                missing_value_expression: None,
                name: "id".to_owned(),
                typ: Type::INT4,
                modifier: -1,
                ordinal_position: 1,
                primary_key_ordinal_position: Some(1),
                nullable: false,
                default_expression: None,
            },
            ColumnSchema {
                missing_value_expression: None,
                name: "name".to_owned(),
                typ: Type::TEXT,
                modifier: -1,
                ordinal_position: 2,
                primary_key_ordinal_position: None,
                nullable: true,
                default_expression: None,
            },
        ];
        let sql = create_merge_tree_sql("public_users", &schemas);
        assert!(sql.contains("\"id\" Int32"), "id should be non-nullable Int32");
        assert!(sql.contains("\"name\" Nullable(String)"), "name should be Nullable(String)");
    }

    #[test]
    fn create_merge_tree_sql_includes_supported_defaults() {
        let schemas = vec![
            ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 1, true)
                .with_default_expression("'pending'::text".to_owned()),
        ];

        let sql = create_merge_tree_sql("public_t", &schemas);

        assert!(
            sql.contains("\"status\" Nullable(String) DEFAULT 'pending'"),
            "default expression should be rendered in column definition: {sql}"
        );
    }

    #[test]
    fn clickhouse_default_clause_renders_portable_expressions() {
        let cases = [
            (Type::TEXT, "true", " DEFAULT 'true'"),
            (Type::BOOL, "'true'::text", " DEFAULT true"),
            (Type::DATE, "'2026-01-01'::date", " DEFAULT toDate32('2026-01-01')"),
            (Type::TIME, "'12:30:00'::time", " DEFAULT '12:30:00'"),
            (Type::TIMETZ, "'12:30:00+02'::timetz", " DEFAULT '12:30:00+02'"),
            (Type::INTERVAL, "'30 days'::interval", " DEFAULT '30 days'"),
            (
                Type::TIMESTAMPTZ,
                "'2026-01-01 12:30:00'::timestamptz",
                " DEFAULT parseDateTime64BestEffort('2026-01-01 12:30:00', 6, 'UTC')",
            ),
            (
                Type::TIMESTAMPTZ,
                "'2026-01-01 12:30:00+00'::timestamptz",
                " DEFAULT parseDateTime64BestEffort('2026-01-01 12:30:00+00', 6, 'UTC')",
            ),
            (Type::NUMERIC, "42", " DEFAULT '42'"),
            (
                Type::UUID,
                "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid",
                " DEFAULT 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
            ),
        ];

        for (typ, expression, expected) in cases {
            let column = ColumnSchema::new("value".to_owned(), typ, -1, 1, true)
                .with_default_expression(expression.to_owned());

            assert_eq!(clickhouse_default_clause(&column).as_deref(), Some(expected));
        }

        let unsupported = ColumnSchema::new("value".to_owned(), Type::TIME, -1, 1, true)
            .with_default_expression("current_time".to_owned());
        assert_eq!(clickhouse_default_clause(&unsupported), None);

        let unsupported_cases = [
            (Type::INT4, "'abc'::text"),
            (Type::NUMERIC, "10 + 5"),
            (Type::UUID, "gen_random_uuid()"),
            (Type::DATE, "now()"),
            (Type::TIMESTAMPTZ, "now() + interval '30 days'"),
            (Type::TEXT, "upper('user'::text)"),
            (Type::TEXT, "current_date"),
            (Type::DATE, "current_time"),
            (Type::DATE, "'infinity'::date"),
            (Type::TIMESTAMP, "'-infinity'::timestamp without time zone"),
            (Type::TIMESTAMPTZ, "'infinity'::timestamp with time zone"),
            (Type::DATE, "'0044-03-15 BC'::date"),
            (Type::TIMESTAMPTZ, "'0044-03-15 00:00:00+00 BC'::timestamp with time zone"),
        ];
        for (typ, expression) in unsupported_cases {
            let column = ColumnSchema::new("value".to_owned(), typ, -1, 1, true)
                .with_default_expression(expression.to_owned());

            assert_eq!(clickhouse_default_clause(&column), None);
        }
    }

    /// Defaults preserve literal backslashes and quotes in ClickHouse.
    #[test]
    fn clickhouse_default_clause_escapes_backslashes_for_clickhouse() {
        let cases = [
            (Type::TEXT, r"'C:\temp'::text", r" DEFAULT 'C:\\temp'"),
            (Type::TEXT, r"'abc\'::text", r" DEFAULT 'abc\\'"),
            (Type::TEXT, "'it''s'::text", r" DEFAULT 'it\'s'"),
            (Type::VARCHAR, r"'\'", r" DEFAULT '\\'"),
            (Type::JSONB, r#"'{"p":"C:\\dir"}'::jsonb"#, r#" DEFAULT '{"p":"C:\\\\dir"}'"#),
            (Type::INTERVAL, r"'1 day\'::interval", r" DEFAULT '1 day\\'"),
            (Type::DATE, r"'2026-01-01\'::date", r" DEFAULT toDate32('2026-01-01\\')"),
            (
                Type::TIMESTAMP,
                r"'2026-01-01 00:00:00\'::timestamp",
                r" DEFAULT toDateTime64('2026-01-01 00:00:00\\', 6, 'UTC')",
            ),
        ];

        for (typ, expression, expected) in cases {
            let column = ColumnSchema::new("value".to_owned(), typ, -1, 1, true)
                .with_default_expression(expression.to_owned());

            let clause = clickhouse_default_clause(&column);

            assert_eq!(clause.as_deref(), Some(expected));
        }
    }

    #[test]
    fn create_merge_tree_sql_cdc_columns() {
        let schemas = vec![ColumnSchema {
            missing_value_expression: None,
            name: "id".to_owned(),
            typ: Type::INT4,
            modifier: -1,
            ordinal_position: 1,
            primary_key_ordinal_position: Some(1),
            nullable: false,
            default_expression: None,
        }];
        let sql = create_merge_tree_sql("public_t", &schemas);
        assert!(sql.contains("\"cdc_operation\" String"), "cdc_operation should be non-nullable");
        assert!(sql.contains("\"cdc_lsn\" UInt64"), "cdc_lsn should be non-nullable UInt64");
        assert!(sql.contains("\"cdc_tx_ordinal\" UInt64"));
        assert!(sql.contains("ENGINE = MergeTree()"));
        assert!(sql.contains("ORDER BY tuple()"));
    }

    #[test]
    fn create_merge_tree_sql_array_columns() {
        let schemas = vec![ColumnSchema {
            missing_value_expression: None,
            name: "tags".to_owned(),
            typ: Type::TEXT_ARRAY,
            modifier: -1,
            ordinal_position: 1,
            primary_key_ordinal_position: None,
            nullable: false,
            default_expression: None,
        }];
        let sql = create_merge_tree_sql("public_t", &schemas);
        assert!(
            sql.contains("\"tags\" Array(Nullable(String))"),
            "array columns should always be Array(Nullable(T))"
        );
    }

    #[test]
    fn create_replacing_merge_tree_sql_single_pk() {
        let schemas = vec![
            ColumnSchema {
                missing_value_expression: None,
                name: "id".to_owned(),
                typ: Type::INT4,
                modifier: -1,
                ordinal_position: 1,
                primary_key_ordinal_position: Some(1),
                nullable: false,
                default_expression: None,
            },
            ColumnSchema {
                missing_value_expression: None,
                name: "name".to_owned(),
                typ: Type::TEXT,
                modifier: -1,
                ordinal_position: 2,
                primary_key_ordinal_position: None,
                nullable: true,
                default_expression: None,
            },
        ];

        let sql = create_replacing_merge_tree_sql("public_users", &schemas).unwrap();

        assert!(sql.contains("\"id\" Int32"));
        assert!(sql.contains("\"name\" Nullable(String)"));
        assert!(sql.contains("\"_etl_version\" UInt128"));
        assert!(sql.contains("\"_etl_deleted\" UInt8"));
        assert!(sql.contains("ENGINE = ReplacingMergeTree(\"_etl_version\", \"_etl_deleted\")"));
        assert!(sql.contains("ORDER BY (\"id\")"));
    }

    #[test]
    fn create_replacing_merge_tree_sql_composite_pk_orders_by_ordinal() {
        let schemas = vec![
            ColumnSchema {
                missing_value_expression: None,
                name: "id".to_owned(),
                typ: Type::INT4,
                modifier: -1,
                ordinal_position: 1,
                primary_key_ordinal_position: Some(2),
                nullable: false,
                default_expression: None,
            },
            ColumnSchema {
                missing_value_expression: None,
                name: "name".to_owned(),
                typ: Type::TEXT,
                modifier: -1,
                ordinal_position: 2,
                primary_key_ordinal_position: None,
                nullable: true,
                default_expression: None,
            },
            ColumnSchema {
                missing_value_expression: None,
                name: "tenant_id".to_owned(),
                typ: Type::INT4,
                modifier: -1,
                ordinal_position: 3,
                primary_key_ordinal_position: Some(1),
                nullable: false,
                default_expression: None,
            },
        ];

        let sql = create_replacing_merge_tree_sql("public_users", &schemas).unwrap();

        assert!(
            sql.contains("ORDER BY (\"tenant_id\", \"id\")"),
            "ORDER BY must follow PK ordinal: {sql}"
        );
    }

    #[test]
    fn create_replacing_merge_tree_sql_rejects_pkless_schema() {
        let schemas = vec![ColumnSchema {
            missing_value_expression: None,
            name: "value".to_owned(),
            typ: Type::TEXT,
            modifier: -1,
            ordinal_position: 1,
            primary_key_ordinal_position: None,
            nullable: true,
            default_expression: None,
        }];

        let err = create_replacing_merge_tree_sql("public_events", &schemas).unwrap_err();

        assert_eq!(err.kind(), ErrorKind::SourceSchemaError);
    }

    #[test]
    fn create_table_sql_dispatches_on_engine() {
        let schemas = vec![ColumnSchema {
            missing_value_expression: None,
            name: "id".to_owned(),
            typ: Type::INT4,
            modifier: -1,
            ordinal_position: 1,
            primary_key_ordinal_position: Some(1),
            nullable: false,
            default_expression: None,
        }];

        let merge_tree =
            create_table_sql(ClickHouseEngine::MergeTree, "public_t", &schemas).unwrap();
        assert!(merge_tree.contains("ENGINE = MergeTree()"));
        let replacing_merge_tree =
            create_table_sql(ClickHouseEngine::ReplacingMergeTree, "public_t", &schemas).unwrap();
        assert!(replacing_merge_tree.contains("ENGINE = ReplacingMergeTree"));
    }

    #[test]
    fn create_current_view_sql_selects_user_columns_only() {
        let schemas = vec![
            ColumnSchema {
                missing_value_expression: None,
                name: "id".to_owned(),
                typ: Type::INT4,
                modifier: -1,
                ordinal_position: 1,
                primary_key_ordinal_position: Some(1),
                nullable: false,
                default_expression: None,
            },
            ColumnSchema {
                missing_value_expression: None,
                name: "name".to_owned(),
                typ: Type::TEXT,
                modifier: -1,
                ordinal_position: 2,
                primary_key_ordinal_position: None,
                nullable: true,
                default_expression: None,
            },
        ];

        let sql = create_current_view_sql("public_users", &schemas);

        assert!(sql.contains("CREATE VIEW IF NOT EXISTS \"public_users__current\""));
        assert!(sql.contains("SELECT \"id\", \"name\""));
        assert!(sql.contains("FROM \"public_users\" FINAL"));
        assert!(sql.contains("WHERE \"_etl_deleted\" = 0"));
        assert!(!sql.contains("_etl_version"), "view must not expose _etl_version: {sql}");
    }

    #[test]
    fn drop_current_view_sql_quotes_view_name() {
        let sql = drop_current_view_sql("public_us\"ers");

        assert_eq!(sql, "DROP VIEW IF EXISTS \"public_us\\\"ers__current\"");
    }
}
