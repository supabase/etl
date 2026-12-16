use std::borrow::Cow;

use etl::{
    error::{ErrorKind, EtlResult},
    etl_error,
    schema::{
        ColumnSchema, DefaultExpression, NumericModifiers, Type, is_array_type, numeric_modifiers,
        parse_default_expression,
    },
};
use etl_config::shared::{
    DuckLakePartitionColumn, DuckLakePartitionTransform, DuckLakeSortColumn, DuckLakeSortDirection,
    DuckLakeSortNulls,
};
use pg_escape::quote_literal;
use tracing::warn;

use crate::{
    ducklake::{
        DuckLakeTableName, LAKE_CATALOG,
        sql::{
            qualified_lake_schema_name, qualified_lake_schema_path, qualified_lake_table_name,
            quote_identifier,
        },
    },
    recovery::{is_compatible_type_change, widens_decimal},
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
pub(super) fn postgres_column_type_to_ducklake_sql(typ: &Type, modifier: i32) -> Cow<'static, str> {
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

/// DuckLake reads old files through the new type. Only allow promotions
/// that preserve every source value, including every element of a list.
/// DuckLake also accepts lossy integer-to-float casts and session-dependent
/// timestamp conversions, which cannot safely reproduce a Postgres rewrite.
fn is_exact_promotion(before: &ColumnSchema, after: &ColumnSchema) -> bool {
    match (&before.typ, &after.typ) {
        (&Type::INT2, &Type::INT4 | &Type::INT8 | &Type::FLOAT4 | &Type::FLOAT8)
        | (&Type::INT4, &Type::INT8 | &Type::FLOAT8)
        | (
            &Type::INT2_ARRAY,
            &Type::INT4_ARRAY | &Type::INT8_ARRAY | &Type::FLOAT4_ARRAY | &Type::FLOAT8_ARRAY,
        )
        | (&Type::INT4_ARRAY, &Type::INT8_ARRAY | &Type::FLOAT8_ARRAY)
        // A scalar FLOAT initial default such as 0.1 is reparsed as DOUBLE
        // for older files, unlike the widened binary value in newer files.
        // Dropping the current default does not remove that historical
        // default. ETL never sets LIST defaults.
        | (&Type::FLOAT4_ARRAY, &Type::FLOAT8_ARRAY) => true,
        (_, &Type::NUMERIC) => {
            let Some(target) = numeric_modifiers(after.modifier).filter(is_ducklake_compatible) else {
                return false;
            };

            // Every possible signed source value must fit, including MIN.
            let integral = target.p - target.s;
            match before.typ {
                Type::INT2 => integral >= 5,
                Type::INT4 => integral >= 10,
                Type::INT8 => integral >= 19,
                Type::NUMERIC => numeric_modifiers(before.modifier).is_some_and(|old| {
                    is_ducklake_compatible(&old) && widens_decimal(before.modifier, after.modifier)
                }),
                _ => false,
            }
        }
        _ => false,
    }
}

/// A compatible source change can reuse the existing column only if its
/// storage type also stays the same, e.g. `varchar` becoming `text`.
pub(super) fn supports_ducklake_type_change(before: &ColumnSchema, after: &ColumnSchema) -> bool {
    let old = postgres_column_type_to_ducklake_sql(&before.typ, before.modifier);
    let new = postgres_column_type_to_ducklake_sql(&after.typ, after.modifier);
    if old == new {
        is_compatible_type_change(before, after)
    } else {
        is_exact_promotion(before, after)
    }
}

/// Compares DuckDB's catalog spelling with the SQL type used for table
/// creation.
fn matches_ducklake_type(physical: &str, column: &ColumnSchema) -> bool {
    let sql = postgres_column_type_to_ducklake_sql(&column.typ, column.modifier);
    match sql.as_ref() {
        "timestamptz" => physical.eq_ignore_ascii_case("timestamp with time zone"),
        "timestamptz[]" => physical.eq_ignore_ascii_case("timestamp with time zone[]"),
        _ => physical.eq_ignore_ascii_case(&sql.replace(", ", ",")),
    }
}

/// Skips a committed promotion on replay. Even a redundant `SET TYPE` creates
/// another DuckLake schema version. An unrelated physical type could indicate
/// a change skipped by an older replicator and must not be silently cast.
pub(super) fn build_set_type_sql_ducklake(
    table_name: &DuckLakeTableName,
    before: &ColumnSchema,
    after: &ColumnSchema,
    physical: &str,
) -> EtlResult<Option<String>> {
    if matches_ducklake_type(physical, after) {
        return Ok(None);
    }

    if !matches_ducklake_type(physical, before) {
        return Err(etl_error!(
            ErrorKind::CorruptedTableSchema,
            "DuckLake column type does not match either schema snapshot",
            format!("Table '{table_name}', column '{}'. Resynchronize the table.", after.name)
        ));
    }

    let table = qualified_lake_table_name(table_name);
    let column = quote_identifier(&after.name);
    let typ = postgres_column_type_to_ducklake_sql(&after.typ, after.modifier);
    Ok(Some(format!("alter table {table} alter column {column} set type {typ}")))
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
mod tests {
    use etl::test_utils::property::run_property;
    use proptest::prop_assert_eq;

    use super::*;
    use crate::default_literals::{default_string_value, postgres_text_default};

    fn table_name(table: &str) -> DuckLakeTableName {
        DuckLakeTableName::new("public", table)
    }

    #[test]
    fn type_changes_require_an_exact_promotion_or_compatible_storage() {
        let column = |typ, modifier| ColumnSchema::new("value".to_owned(), typ, modifier, 1, true);
        let decimal = |precision, scale| column(Type::NUMERIC, ((precision << 16) | scale) + 4);

        for (old, new) in [
            (column(Type::INT2, -1), column(Type::FLOAT4, -1)),
            (column(Type::INT4_ARRAY, -1), column(Type::FLOAT8_ARRAY, -1)),
            (column(Type::VARCHAR, 24), column(Type::TEXT, -1)),
            (decimal(8, 2), decimal(38, 2)),
        ] {
            assert!(supports_ducklake_type_change(&old, &new));
            assert!(!supports_ducklake_type_change(&new, &old));
        }

        for (old, new) in [
            (column(Type::INT4, -1), column(Type::FLOAT4, -1)),
            (column(Type::INT8_ARRAY, -1), column(Type::FLOAT8_ARRAY, -1)),
            (column(Type::INT4, -1), column(Type::INT8_ARRAY, -1)),
            (column(Type::TIMESTAMP, -1), column(Type::TIMESTAMPTZ, -1)),
            (column(Type::UUID, -1), column(Type::TEXT, -1)),
            (column(Type::JSON, -1), column(Type::JSONB, -1)),
            (column(Type::JSON_ARRAY, -1), column(Type::JSONB_ARRAY, -1)),
            (decimal(8, 2), decimal(10, 1)),
            (decimal(8, 2), decimal(39, 2)),
            (decimal(8, 2), column(Type::NUMERIC, -1)),
        ] {
            assert!(!supports_ducklake_type_change(&old, &new));
        }
    }

    #[test]
    fn compatible_type_changes_need_no_ddl() {
        for (typ, old, new, physical) in [
            (Type::VARCHAR, 24, 104, "VARCHAR"),
            (Type::TIMESTAMPTZ_ARRAY, 3, 6, "TIMESTAMP WITH TIME ZONE[]"),
        ] {
            let before = ColumnSchema::new("value".to_owned(), typ.clone(), old, 1, true);
            let after = ColumnSchema::new("value".to_owned(), typ, new, 1, true);

            assert!(supports_ducklake_type_change(&before, &after));
            assert_eq!(
                build_set_type_sql_ducklake(&table_name("users"), &before, &after, physical)
                    .unwrap(),
                None
            );
        }
    }

    #[test]
    fn scalar_type_mapping() {
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::BOOL, -1), "boolean");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::TEXT, -1), "varchar");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::INT2, -1), "smallint");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::INT4, -1), "integer");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::INT8, -1), "bigint");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::FLOAT4, -1), "float");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::FLOAT8, -1), "double");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::NUMERIC, -1), "varchar");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::DATE, -1), "date");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::TIME, -1), "time");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::TIMETZ, -1), "varchar");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::TIMESTAMP, -1), "timestamp");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::TIMESTAMPTZ, -1), "timestamptz");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::INTERVAL, -1), "varchar");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::UUID, -1), "uuid");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::JSON, -1), "json");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::JSONB, -1), "json");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::OID, -1), "ubigint");
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::BYTEA, -1), "blob");
    }

    #[test]
    fn builds_sorted_table_statements() {
        let table_name = table_name(r#"events"2026"#);
        let columns = vec![
            DuckLakeSortColumn {
                name: "tenant_id".to_owned(),
                direction: DuckLakeSortDirection::Asc,
                nulls: None,
            },
            DuckLakeSortColumn {
                name: r#"created"at"#.to_owned(),
                direction: DuckLakeSortDirection::Desc,
                nulls: Some(DuckLakeSortNulls::First),
            },
        ];

        assert_eq!(
            build_set_sorted_by_sql_ducklake(&table_name, &columns),
            r#"alter table "lake"."public"."events""2026" set sorted by ("tenant_id" asc, "created""at" desc nulls first)"#
        );
        assert_eq!(
            build_reset_sorted_by_sql_ducklake(&table_name),
            r#"alter table "lake"."public"."events""2026" reset sorted by"#
        );
        assert_eq!(
            build_disable_sort_on_insert_sql_ducklake(&table_name),
            r#"call "lake".set_option('sort_on_insert', false, schema => 'public', table_name => 'events"2026')"#
        );
    }

    #[test]
    fn scalar_type_mapping_numeric_compatible() {
        // NUMERIC(10, 2): typmod = ((10 << 16) | 2) + 4
        let typmod = ((10i32 << 16) | 2) + 4;
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::NUMERIC, typmod), "decimal(10, 2)");

        // NUMERIC(38, 0): max DuckDB precision, zero scale.
        #[expect(clippy::identity_op)]
        let typmod = ((38i32 << 16) | 0) + 4;
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::NUMERIC, typmod), "decimal(38, 0)");

        // NUMERIC(38, 38): max DuckDB precision and scale.
        let typmod = ((38i32 << 16) | 38) + 4;
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::NUMERIC, typmod), "decimal(38, 38)");

        // NUMERIC(1, 0): minimal.
        #[expect(clippy::identity_op)]
        let typmod = ((1i32 << 16) | 0) + 4;
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::NUMERIC, typmod), "decimal(1, 0)");
    }

    #[test]
    fn scalar_type_mapping_numeric_incompatible_falls_back_to_varchar() {
        // NUMERIC(39, 0): precision exceeds DuckDB max.
        #[expect(clippy::identity_op)]
        let typmod = ((39i32 << 16) | 0) + 4;
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::NUMERIC, typmod), "varchar");

        // NUMERIC(10, -3): negative scale.
        let typmod = ((10i32 << 16) | i32::from(-3i16 as u16)) + 4;
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::NUMERIC, typmod), "varchar");

        // NUMERIC(3, 5): scale exceeds precision.
        let typmod = ((3i32 << 16) | 5) + 4;
        assert_eq!(postgres_scalar_type_to_ducklake_sql(&Type::NUMERIC, typmod), "varchar");
    }

    #[test]
    fn array_type_mapping() {
        assert_eq!(postgres_array_type_to_ducklake_sql(&Type::BOOL_ARRAY, -1), "boolean[]");
        assert_eq!(postgres_array_type_to_ducklake_sql(&Type::TEXT_ARRAY, -1), "varchar[]");
        assert_eq!(postgres_array_type_to_ducklake_sql(&Type::INT4_ARRAY, -1), "integer[]");
        assert_eq!(postgres_array_type_to_ducklake_sql(&Type::FLOAT8_ARRAY, -1), "double[]");
        assert_eq!(postgres_array_type_to_ducklake_sql(&Type::TIMETZ_ARRAY, -1), "varchar[]");
        assert_eq!(postgres_array_type_to_ducklake_sql(&Type::INTERVAL_ARRAY, -1), "varchar[]");
        assert_eq!(postgres_array_type_to_ducklake_sql(&Type::UUID_ARRAY, -1), "uuid[]");
    }

    #[test]
    fn build_create_table_sql_qualifies_names_and_omits_absent_defaults() {
        let sql = build_create_table_sql_ducklake(
            &table_name("odd\"table"),
            &[ColumnSchema::new("select".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1)],
        );

        assert_eq!(
            sql,
            "create schema if not exists \"lake\".\"public\";\ncreate table if not exists \
             \"lake\".\"public\".\"odd\"\"table\" (  \"select\" integer not null)"
        );
    }

    #[test]
    fn build_add_column_sql_keeps_added_columns_nullable() {
        let sql = build_add_column_sql_ducklake(
            &table_name("test_table"),
            &ColumnSchema::new("score".to_owned(), Type::INT4, -1, 4, false),
        );

        assert_eq!(sql, r#"alter table "lake"."public"."test_table" add column "score" integer"#);
    }

    #[test]
    fn build_add_column_sql_keeps_not_null_column_nullable_with_supported_default() {
        let column = ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 4, false)
            .with_default_expression("'pending'::text".to_owned());
        let sql = build_add_column_sql_ducklake(&table_name("test_table"), &column);

        assert_eq!(
            sql,
            r#"alter table "lake"."public"."test_table" add column "status" varchar default 'pending'"#
        );
    }

    #[test]
    fn ducklake_default_clause_renders_portable_expressions() {
        let cases = [
            (Type::BOOL, "true", " default 'true'"),
            (Type::TEXT, "true", " default 'true'"),
            (Type::JSONB, "'{}'::jsonb", " default '{}'"),
            (Type::NUMERIC, "42", " default '42'"),
            (Type::TIME, "'12:30:00'::time", " default '12:30:00'"),
            (Type::TIMETZ, "'12:30:00+02'::timetz", " default '12:30:00+02'"),
            (Type::INTERVAL, "'30 days'::interval", " default '30 days'"),
            (
                Type::TIMESTAMPTZ,
                "'2026-01-01 12:30:00'::timestamptz",
                " default '2026-01-01 12:30:00'",
            ),
            (
                Type::UUID,
                "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid",
                " default 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
            ),
        ];

        for (typ, expression, expected) in cases {
            let column = ColumnSchema::new("value".to_owned(), typ, -1, 1, true)
                .with_default_expression(expression.to_owned());

            assert_eq!(ducklake_default_clause(&column).as_deref(), Some(expected));
        }

        let unsupported_cases = [
            (Type::INT4, "'abc'::text"),
            (Type::NUMERIC, "10 + 5"),
            (Type::UUID, "gen_random_uuid()"),
            (Type::DATE, "now()"),
            (Type::TIME, "now()"),
            (Type::TIMESTAMPTZ, "now() + interval '30 days'"),
            (Type::TEXT, "lower('USER'::text)"),
            (Type::TEXT, "current_date"),
            (Type::DATE, "current_time"),
        ];
        for (typ, expression) in unsupported_cases {
            let column = ColumnSchema::new("value".to_owned(), typ, -1, 1, true)
                .with_default_expression(expression.to_owned());

            assert_eq!(ducklake_default_clause(&column), None);
        }
    }

    #[test]
    fn build_drop_column_sql_quotes_identifiers() {
        let sql = build_drop_column_sql_ducklake(&table_name("table\"name"), "old\"column");

        assert_eq!(sql, r#"alter table "lake"."public"."table""name" drop column "old""column""#);
    }

    #[test]
    fn build_rename_column_sql_quotes_identifiers() {
        let sql = build_rename_column_sql_ducklake(
            &table_name("table\"name"),
            "old\"column",
            "new\"column",
        );

        assert_eq!(
            sql,
            r#"alter table "lake"."public"."table""name" rename column "old""column" to "new""column""#
        );
    }

    #[test]
    fn is_ducklake_compatible_within_duckdb_range() {
        assert!(is_ducklake_compatible(&NumericModifiers { p: 1, s: 0 }));
        assert!(is_ducklake_compatible(&NumericModifiers { p: 10, s: 2 }));
        assert!(is_ducklake_compatible(&NumericModifiers { p: 38, s: 0 }));
        assert!(is_ducklake_compatible(&NumericModifiers { p: 38, s: 38 }));
        assert!(is_ducklake_compatible(&NumericModifiers { p: 18, s: 3 }));
    }

    #[test]
    fn is_ducklake_compatible_precision_too_large() {
        assert!(!is_ducklake_compatible(&NumericModifiers { p: 39, s: 0 }));
        assert!(!is_ducklake_compatible(&NumericModifiers { p: 1000, s: 0 }));
    }

    #[test]
    fn is_ducklake_compatible_negative_scale() {
        assert!(!is_ducklake_compatible(&NumericModifiers { p: 10, s: -3 }));
        assert!(!is_ducklake_compatible(&NumericModifiers { p: 2, s: -1000 }));
    }

    #[test]
    fn is_ducklake_compatible_scale_exceeds_precision() {
        assert!(!is_ducklake_compatible(&NumericModifiers { p: 3, s: 5 }));
        assert!(!is_ducklake_compatible(&NumericModifiers { p: 38, s: 39 }));
    }

    #[test]
    fn build_column_update_sql_quotes_identifiers() {
        let column = ColumnSchema::new("status\"value".to_owned(), Type::TEXT, -1, 4, true)
            .with_default_expression("'pending'::text".to_owned());

        assert_eq!(
            build_set_default_sql_ducklake(
                &table_name("table\"name"),
                &column.name,
                &column.typ,
                column.modifier,
                column.default_expression.as_deref().expect("test default")
            ),
            Some(
                r#"alter table "lake"."public"."table""name" alter column "status""value" set default 'pending'"#
                    .to_owned()
            )
        );
        assert_eq!(
            build_drop_default_sql_ducklake(&table_name("table\"name"), "status\"value"),
            r#"alter table "lake"."public"."table""name" alter column "status""value" drop default"#
        );
    }

    /// Decodes a DuckDB single-quoted string literal, or returns `None` when
    /// DuckDB would reject it. Quotes are doubled; a backslash is an ordinary
    /// character.
    fn decode_duckdb_string(literal: &str) -> Option<String> {
        let mut chars = literal.strip_prefix('\'')?.strip_suffix('\'')?.chars().peekable();
        let mut value = String::new();
        while let Some(ch) = chars.next() {
            if ch == '\'' {
                chars.next_if_eq(&'\'')?;
            }
            value.push(ch);
        }
        Some(value)
    }

    /// Any text default, as Postgres stores it, renders as a DuckDB literal
    /// that decodes back to the same text.
    #[test]
    fn string_defaults_roundtrip_through_duckdb_sql() {
        run_property("ducklake string defaults roundtrip", &default_string_value(), |value| {
            let rendered =
                ducklake_default_expression(&postgres_text_default(value), &Type::TEXT, -1);
            prop_assert_eq!(
                rendered.as_deref().and_then(decode_duckdb_string),
                Some(value.clone())
            );
            Ok(())
        });
    }
}
