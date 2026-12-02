use std::borrow::Cow;

use etl::schema::{
    ColumnSchema, DefaultExpression, NumericModifiers, Type, is_array_type, numeric_modifiers,
    parse_default_expression,
};
use etl_config::shared::{
    DuckLakePartitionColumn, DuckLakePartitionTransform, DuckLakeSortColumn, DuckLakeSortDirection,
    DuckLakeSortNulls,
};
use pg_escape::quote_literal;
use tracing::warn;

use crate::ducklake::{
    DuckLakeTableName, LAKE_CATALOG,
    sql::{
        qualified_lake_schema_name, qualified_lake_schema_path, qualified_lake_table_name,
        quote_identifier,
    },
};

/// Returns the DuckLake SQL type string for a given Postgres scalar type.
fn postgres_scalar_type_to_ducklake_sql(typ: &Type, modifier: i32) -> Cow<'static, str> {
    const FALLBACK_TYPE: &str = "varchar";

    match typ {
        &Type::BOOL => "boolean".into(),
        &Type::INT2 => "smallint".into(),
        &Type::INT4 => "integer".into(),
        &Type::INT8 => "bigint".into(),
        &Type::FLOAT4 => "float".into(),
        &Type::FLOAT8 => "double".into(),
        &Type::NUMERIC => match numeric_modifiers(modifier).filter(is_ducklake_compatible) {
            Some(NumericModifiers { p, s }) => format!("decimal({p}, {s})").into(),
            _ => FALLBACK_TYPE.into(),
        },
        &Type::DATE => "date".into(),
        &Type::TIME => "time".into(),
        &Type::TIMESTAMP => "timestamp".into(),
        &Type::TIMESTAMPTZ => "timestamptz".into(),
        &Type::UUID => "uuid".into(),
        &Type::JSON | &Type::JSONB => "json".into(),
        &Type::OID => "ubigint".into(),
        &Type::BYTEA => "blob".into(),
        _ => FALLBACK_TYPE.into(),
    }
}

/// Returns the DuckDB SQL type string for a given Postgres array type.
fn postgres_array_type_to_ducklake_sql(typ: &Type, _modifier: i32) -> &'static str {
    match typ {
        &Type::BOOL_ARRAY => "boolean[]",
        &Type::INT2_ARRAY => "smallint[]",
        &Type::INT4_ARRAY => "integer[]",
        &Type::INT8_ARRAY => "bigint[]",
        &Type::FLOAT4_ARRAY => "float[]",
        &Type::FLOAT8_ARRAY => "double[]",
        &Type::DATE_ARRAY => "date[]",
        &Type::TIME_ARRAY => "time[]",
        &Type::TIMESTAMP_ARRAY => "timestamp[]",
        &Type::TIMESTAMPTZ_ARRAY => "timestamptz[]",
        &Type::UUID_ARRAY => "uuid[]",
        &Type::JSON_ARRAY | &Type::JSONB_ARRAY => "json[]",
        &Type::OID_ARRAY => "ubigint[]",
        &Type::BYTEA_ARRAY => "blob[]",
        _ => "varchar[]",
    }
}

/// Returns the DuckLake SQL type string for a Postgres column type.
fn postgres_column_type_to_ducklake_sql(typ: &Type, modifier: i32) -> Cow<'static, str> {
    if is_array_type(typ) {
        postgres_array_type_to_ducklake_sql(typ, modifier).into()
    } else {
        postgres_scalar_type_to_ducklake_sql(typ, modifier)
    }
}

/// Maximum precision (width) supported by DuckDB `DECIMAL(p, s)`.
const DUCKDB_MAX_DECIMAL_PRECISION: i16 = 38;

/// Returns whether Postgres [`NumericModifiers`] are within the range supported
/// by DuckDB `DECIMAL(p, s)`.
///
/// DuckDB requires `1 <= p <= 38` and `0 <= s <= p`. Postgres allows a wider
/// range (p up to 1000, negative scale, scale exceeding precision), so
/// constrained `NUMERIC(p, s)` columns outside the DuckDB range must fall back
/// to `varchar`.
fn is_ducklake_compatible(nm: &NumericModifiers) -> bool {
    nm.p >= 1 && nm.p <= DUCKDB_MAX_DECIMAL_PRECISION && nm.s >= 0 && nm.s <= nm.p
}

/// Builds one DuckLake column definition.
///
/// For example, a non-null source `name text` column becomes `"name" varchar
/// not null`.
fn ducklake_column_definition(
    column_schema: &ColumnSchema,
    include_default: bool,
    include_not_null: bool,
) -> String {
    let column_name = quote_identifier(&column_schema.name);
    let duckdb_type =
        postgres_column_type_to_ducklake_sql(&column_schema.typ, column_schema.modifier);
    let default_clause = if include_default {
        ducklake_default_clause(column_schema).unwrap_or_default()
    } else {
        String::new()
    };
    let nullability = if include_not_null && !column_schema.nullable { " not null" } else { "" };
    format!("{column_name} {duckdb_type}{default_clause}{nullability}")
}

/// Returns the DuckLake default clause for a column, if supported.
fn ducklake_default_clause(column_schema: &ColumnSchema) -> Option<String> {
    let default_clause = column_schema
        .default_expression
        .as_deref()
        .and_then(|default_expression| {
            ducklake_default_expression(
                default_expression,
                &column_schema.typ,
                column_schema.modifier,
            )
        })
        .map(|rendered_default_expression| format!(" default {rendered_default_expression}"));
    if default_clause.is_none() && column_schema.default_expression.is_some() {
        warn!(
            column_name = %column_schema.name,
            "skipping unsupported source column default for ducklake"
        );
    }

    default_clause
}

/// Renders a parsed default expression as DuckLake SQL.
fn render_ducklake_default_expression(
    expression: &DefaultExpression,
    typ: &Type,
) -> Option<String> {
    match expression {
        DefaultExpression::StringLiteral(expression) => {
            is_ducklake_string_default_type(typ).then(|| expression.clone())
        }
        DefaultExpression::NumericLiteral(expression) => {
            if is_ducklake_numeric_default_type(typ) {
                Some(expression.clone())
            } else if is_ducklake_numeric_string_default_type(typ) {
                Some(quote_numeric_literal_as_string(expression))
            } else {
                None
            }
        }
        DefaultExpression::DateLiteral(expression) => {
            matches!(typ, &Type::DATE).then(|| expression.clone())
        }
        DefaultExpression::TimeLiteral(expression) => {
            matches!(typ, &Type::TIME).then(|| expression.clone())
        }
        DefaultExpression::TimeTzLiteral(expression) => {
            matches!(typ, &Type::TIMETZ).then(|| expression.clone())
        }
        DefaultExpression::TimestampLiteral(expression) => {
            matches!(typ, &Type::TIMESTAMP).then(|| expression.clone())
        }
        DefaultExpression::TimestampTzLiteral(expression) => {
            matches!(typ, &Type::TIMESTAMPTZ).then(|| expression.clone())
        }
        DefaultExpression::IntervalLiteral(expression) => {
            matches!(typ, &Type::INTERVAL).then(|| expression.clone())
        }
        DefaultExpression::JsonLiteral(expression) => is_json_type(typ).then(|| expression.clone()),
        DefaultExpression::BooleanLiteral(expression) => {
            // DuckLake accepts only literal add-time defaults. DuckDB parses
            // bare boolean keywords as expressions for this validation, while a
            // quoted boolean remains a literal and is coerced to BOOLEAN.
            matches!(typ, &Type::BOOL).then(|| quote_literal(expression))
        }
    }
}

/// Returns whether a Postgres type is a DuckLake numeric column.
fn is_ducklake_numeric_default_type(typ: &Type) -> bool {
    matches!(
        typ,
        &Type::INT2 | &Type::INT4 | &Type::INT8 | &Type::FLOAT4 | &Type::FLOAT8 | &Type::OID
    )
}

/// Returns whether a Postgres numeric-like type is stored as DuckLake varchar.
fn is_ducklake_numeric_string_default_type(typ: &Type) -> bool {
    matches!(typ, &Type::NUMERIC)
}

/// Returns whether a Postgres type can safely receive source string literals.
fn is_ducklake_string_default_type(typ: &Type) -> bool {
    is_ducklake_text_default_type(typ)
        || matches!(typ, &Type::NUMERIC | &Type::TIMETZ | &Type::INTERVAL | &Type::UUID)
}

/// Returns whether a Postgres type is a text-like DuckLake varchar column.
fn is_ducklake_text_default_type(typ: &Type) -> bool {
    matches!(typ, &Type::CHAR | &Type::BPCHAR | &Type::VARCHAR | &Type::NAME | &Type::TEXT)
}

/// Returns whether a Postgres type is a DuckLake JSON column.
fn is_json_type(typ: &Type) -> bool {
    matches!(typ, &Type::JSON | &Type::JSONB)
}

/// Quotes a parser-validated numeric literal as a SQL string literal.
fn quote_numeric_literal_as_string(expression: &str) -> String {
    format!("'{expression}'")
}

/// Returns a rendered DuckLake default expression for a column, if supported.
pub(super) fn ducklake_default_expression(
    default_expression: &str,
    typ: &Type,
    modifier: i32,
) -> Option<String> {
    parse_default_expression(default_expression, typ, modifier)
        .and_then(|expression| render_ducklake_default_expression(&expression, typ))
}

/// Builds a `create table if not exists` DDL statement for the given table name
/// and schema.
///
/// The supplied columns are the destination-visible replicated columns in write
/// order.
pub(super) fn build_create_table_sql_ducklake(
    table_name: &DuckLakeTableName,
    column_schemas: &[ColumnSchema],
) -> String {
    let schema_name = qualified_lake_schema_path(table_name);
    let parent = table_name
        .namespace()
        .map(|namespace| {
            format!("create schema if not exists {};\n", qualified_lake_schema_name(namespace))
        })
        .unwrap_or_default();
    let table_name = qualified_lake_table_name(table_name);
    let col_defs: Vec<String> = column_schemas
        .iter()
        .map(|col| format!("  {}", ducklake_column_definition(col, true, true)))
        .collect();

    format!(
        "{parent}create schema if not exists {schema_name};\ncreate table if not exists \
         {table_name} ({})",
        col_defs.join(",\n")
    )
}

/// Builds a partition specification from quoted identifiers and typed
/// transforms.
pub(super) fn build_partition_by_sql_ducklake(
    table_name: &DuckLakeTableName,
    columns: &[DuckLakePartitionColumn],
) -> String {
    let table_name = qualified_lake_table_name(table_name);
    if columns.is_empty() {
        return format!("alter table {table_name} reset partitioned by");
    }
    let keys = columns
        .iter()
        .map(|key| {
            let column = quote_identifier(key.column());
            match key.transform() {
                DuckLakePartitionTransform::Identity {} => column,
                DuckLakePartitionTransform::Bucket { count } => {
                    format!("bucket({count}, {column})")
                }
                transform => format!("{}({column})", transform.catalog_name()),
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("alter table {table_name} set partitioned by ({keys})")
}

/// Builds a DuckLake `alter table set sorted by` statement.
pub(super) fn build_set_sorted_by_sql_ducklake(
    table_name: &DuckLakeTableName,
    columns: &[DuckLakeSortColumn],
) -> String {
    let table_name = qualified_lake_table_name(table_name);
    let columns = columns
        .iter()
        .map(|column| {
            let direction = match column.direction {
                DuckLakeSortDirection::Asc => "asc",
                DuckLakeSortDirection::Desc => "desc",
            };
            let nulls = match column.nulls {
                Some(DuckLakeSortNulls::First) => " nulls first",
                Some(DuckLakeSortNulls::Last) => " nulls last",
                None => "",
            };
            format!("{} {direction}{nulls}", quote_identifier(&column.name))
        })
        .collect::<Vec<_>>()
        .join(", ");

    format!("alter table {table_name} set sorted by ({columns})")
}

/// Builds a DuckLake `alter table reset sorted by` statement.
pub(super) fn build_reset_sorted_by_sql_ducklake(table_name: &DuckLakeTableName) -> String {
    format!("alter table {} reset sorted by", qualified_lake_table_name(table_name))
}

/// Builds the table-scoped option that keeps foreground inserts unsorted.
pub(super) fn build_disable_sort_on_insert_sql_ducklake(table_name: &DuckLakeTableName) -> String {
    format!(
        "call {}.set_option('sort_on_insert', false, schema => {}, table_name => {})",
        quote_identifier(LAKE_CATALOG),
        quote_literal(&table_name.schema_path()),
        quote_literal(table_name.table())
    )
}

/// Builds a DuckLake `alter table add column` statement.
///
/// DuckLake stores add-time defaults as metadata and does not rewrite data
/// files during schema evolution.
pub(super) fn build_add_column_sql_ducklake(
    table_name: &DuckLakeTableName,
    column_schema: &ColumnSchema,
) -> String {
    let table_name = qualified_lake_table_name(table_name);
    let column_definition = ducklake_column_definition(column_schema, true, false);

    format!("alter table {table_name} add column {column_definition}")
}

/// Builds a DuckLake `alter table drop column` statement.
pub(super) fn build_drop_column_sql_ducklake(
    table_name: &DuckLakeTableName,
    column_name: &str,
) -> String {
    let table_name = qualified_lake_table_name(table_name);
    let column_name = quote_identifier(column_name);

    format!("alter table {table_name} drop column {column_name}")
}

/// Builds a DuckLake `alter table rename column` statement.
pub(super) fn build_rename_column_sql_ducklake(
    table_name: &DuckLakeTableName,
    old_name: &str,
    new_name: &str,
) -> String {
    let table_name = qualified_lake_table_name(table_name);
    let old_name = quote_identifier(old_name);
    let new_name = quote_identifier(new_name);

    format!("alter table {table_name} rename column {old_name} to {new_name}")
}

/// Builds a DuckLake `alter table alter column set default` statement.
pub(super) fn build_set_default_sql_ducklake(
    table_name: &DuckLakeTableName,
    column_name: &str,
    typ: &Type,
    modifier: i32,
    default_expression: &str,
) -> Option<String> {
    let rendered_default_expression =
        ducklake_default_expression(default_expression, typ, modifier)?;
    let table_name = qualified_lake_table_name(table_name);
    let column_name = quote_identifier(column_name);

    Some(format!(
        "alter table {table_name} alter column {column_name} set default \
         {rendered_default_expression}"
    ))
}

/// Builds a DuckLake `alter table alter column drop default` statement.
pub(super) fn build_drop_default_sql_ducklake(
    table_name: &DuckLakeTableName,
    column_name: &str,
) -> String {
    let table_name = qualified_lake_table_name(table_name);
    let column_name = quote_identifier(column_name);

    format!("alter table {table_name} alter column {column_name} drop default")
}

/// Builds a DuckLake `alter table alter column drop not null` statement.
pub(super) fn build_drop_not_null_sql_ducklake(
    table_name: &DuckLakeTableName,
    column_name: &str,
) -> String {
    let table_name = qualified_lake_table_name(table_name);
    let column_name = quote_identifier(column_name);

    format!("alter table {table_name} alter column {column_name} drop not null")
}

#[cfg(test)]
#[path = "schema_test.rs"]
mod tests;
