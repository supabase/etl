use etl::{
    error::EtlResult,
    schema::{
        ColumnSchema, DefaultExpression, ReplicatedTableSchema, Type, is_array_type,
        parse_default_expression, unquote_postgres_string_literal,
    },
};
use gcp_bigquery_client::storage::{ColumnMode, ColumnType, FieldDescriptor, TableDescriptor};
use tracing::warn;

use crate::bigquery::{
    BIGQUERY_COLUMN_NAME_MAPPING,
    sql::{quote_identifier, quote_string_literal},
};

/// Special column name for Change Data Capture operations in BigQuery.
const BIGQUERY_CDC_SPECIAL_COLUMN: &str = "_CHANGE_TYPE";

/// Special column name for Change Data Capture sequence ordering in BigQuery.
const BIGQUERY_CDC_SEQUENCE_COLUMN: &str = "_CHANGE_SEQUENCE_NUMBER";

/// Returns the BigQuery default for a complete source column, if supported.
///
/// This applies both expression-and-type compatibility and column-level
/// restrictions, including BigQuery's prohibition on primary-key defaults.
pub(super) fn column_default_sql(column_schema: &ColumnSchema) -> Option<String> {
    if column_schema.primary_key() {
        return None;
    }

    column_schema.default_expression.as_deref().and_then(|default_expression| {
        default_expression_sql(default_expression, &column_schema.typ, column_schema.modifier)
    })
}

/// Generates SQL column specification for CREATE TABLE statements.
pub(super) fn column_spec(column_schema: &ColumnSchema) -> EtlResult<String> {
    let column_name = quote_identifier(&column_schema.name, "BigQuery column name")?;

    let mut column_spec =
        format!("{} {}", column_name, postgres_to_bigquery_type(&column_schema.typ));

    if let Some(default_expression) = column_default_sql(column_schema) {
        column_spec.push_str(&format!(" default {default_expression}"));
    } else if column_schema.default_expression.is_some() {
        warn!(
            column_name = %column_schema.name,
            "skipping unsupported source column default for bigquery table creation"
        );
    }

    if !column_schema.nullable && !is_array_type(&column_schema.typ) {
        column_spec.push_str(" not null");
    };

    Ok(column_spec)
}

/// Returns a rendered default expression for BigQuery, if supported.
fn default_expression_sql(default_expression: &str, typ: &Type, modifier: i32) -> Option<String> {
    parse_default_expression(default_expression, typ, modifier)
        .and_then(|expression| render_default_expression(&expression, typ))
}

/// Renders a parsed default expression as BigQuery SQL.
///
/// Literal variants carry the PostgreSQL SQL literal. They are decoded and
/// re-quoted with GoogleSQL escapes because the dialects disagree on quotes and
/// backslashes: PostgreSQL doubles quotes and stores backslashes, GoogleSQL
/// rejects doubled quotes and interprets backslashes.
fn render_default_expression(expression: &DefaultExpression, typ: &Type) -> Option<String> {
    match expression {
        DefaultExpression::StringLiteral(expression) if is_bigquery_string_default_type(typ) => {
            bigquery_string_literal(expression)
        }
        DefaultExpression::NumericLiteral(expression) if matches!(typ, &Type::FLOAT4) => {
            // The wire format widens the source's single-precision value to
            // FLOAT64. Defaults must apply the same source-side rounding.
            expression
                .parse::<f32>()
                .ok()
                .filter(|value| value.is_finite())
                .map(|value| format!("{:e}", f64::from(value)))
        }
        DefaultExpression::NumericLiteral(expression) if matches!(typ, &Type::NUMERIC) => {
            // Bare integer literals are parsed as INT64 even for BIGNUMERIC
            // columns. Cast decimal text to preserve precision and let BigQuery
            // round excess fractional digits instead of rejecting a literal.
            Some(format!("cast({} as bignumeric)", quote_string_literal(expression)))
        }
        DefaultExpression::NumericLiteral(expression) => {
            if is_bigquery_numeric_default_type(typ) {
                Some(expression.clone())
            } else if is_bigquery_numeric_string_default_type(typ) {
                Some(quote_numeric_literal_as_string(expression))
            } else {
                None
            }
        }
        DefaultExpression::BooleanLiteral(expression) => {
            matches!(typ, &Type::BOOL).then(|| expression.clone())
        }
        DefaultExpression::DateLiteral(expression) if matches!(typ, &Type::DATE) => {
            bigquery_string_literal(expression).map(|literal| format!("DATE {literal}"))
        }
        DefaultExpression::TimeLiteral(expression) if matches!(typ, &Type::TIME) => {
            bigquery_string_literal(expression).map(|literal| format!("TIME {literal}"))
        }
        DefaultExpression::TimeTzLiteral(expression) if matches!(typ, &Type::TIMETZ) => {
            bigquery_string_literal(expression)
        }
        DefaultExpression::TimestampLiteral(expression) if matches!(typ, &Type::TIMESTAMP) => {
            bigquery_string_literal(expression).map(|literal| format!("DATETIME {literal}"))
        }
        DefaultExpression::TimestampTzLiteral(expression) if matches!(typ, &Type::TIMESTAMPTZ) => {
            bigquery_string_literal(expression).map(|literal| format!("TIMESTAMP {literal}"))
        }
        DefaultExpression::IntervalLiteral(expression) if matches!(typ, &Type::INTERVAL) => {
            bigquery_string_literal(expression)
        }
        DefaultExpression::JsonLiteral(expression) if is_json_type(typ) => {
            bigquery_string_literal(expression).map(|literal| format!("JSON {literal}"))
        }
        _ => None,
    }
}

/// Re-quotes one parser-validated PostgreSQL string literal with GoogleSQL
/// escapes.
fn bigquery_string_literal(expression: &str) -> Option<String> {
    unquote_postgres_string_literal(expression).map(|value| quote_string_literal(&value))
}

/// Returns whether this Postgres type is created as a BigQuery string column
/// and can safely receive string-producing defaults.
fn is_bigquery_string_default_type(typ: &Type) -> bool {
    matches!(
        typ,
        &Type::CHAR
            | &Type::BPCHAR
            | &Type::VARCHAR
            | &Type::NAME
            | &Type::TEXT
            | &Type::MONEY
            | &Type::TIMETZ
            | &Type::INTERVAL
            | &Type::UUID
    )
}

/// Returns whether this Postgres type is created as a BigQuery numeric column
/// and can safely receive numeric defaults.
fn is_bigquery_numeric_default_type(typ: &Type) -> bool {
    matches!(
        typ,
        &Type::INT2
            | &Type::INT4
            | &Type::INT8
            | &Type::FLOAT4
            | &Type::FLOAT8
            | &Type::NUMERIC
            | &Type::OID
    )
}

/// Returns whether this Postgres numeric-like type is created as a BigQuery
/// string column.
fn is_bigquery_numeric_string_default_type(typ: &Type) -> bool {
    matches!(typ, &Type::MONEY)
}

/// Returns whether this Postgres type is created as a BigQuery JSON column and
/// can safely receive JSON defaults.
fn is_json_type(typ: &Type) -> bool {
    matches!(typ, &Type::JSON | &Type::JSONB)
}

/// Quotes a parser-validated numeric literal as a SQL string literal.
fn quote_numeric_literal_as_string(expression: &str) -> String {
    format!("'{expression}'")
}

/// Creates a primary key clause for table creation.
///
/// BigQuery tables are keyed by the source primary key, which is distinct from
/// PostgreSQL replica-identity metadata when `REPLICA IDENTITY FULL` is in use.
pub(super) fn add_primary_key_clause(
    replicated_table_schema: &ReplicatedTableSchema,
) -> EtlResult<Option<String>> {
    let mut primary_key_columns: Vec<_> = replicated_table_schema
        .primary_key_column_schemas()
        .map(|column| BIGQUERY_COLUMN_NAME_MAPPING.map_column_schema(column))
        .collect();

    if primary_key_columns.is_empty() {
        return Ok(None);
    }

    // Sort by primary_key_ordinal_position to ensure correct composite key
    // ordering. This is needed since the order of column schema returned above
    // is ordered by columns ordering, not primary key ordering.
    primary_key_columns.sort_by_key(|column| column.primary_key_ordinal_position);

    let primary_key_columns: Vec<String> = primary_key_columns
        .into_iter()
        .map(|column| quote_identifier(&column.name, "BigQuery primary key column"))
        .collect::<EtlResult<Vec<_>>>()?;

    let primary_key_clause =
        format!(", primary key ({}) not enforced", primary_key_columns.join(","));

    Ok(Some(primary_key_clause))
}

/// Builds complete column specifications for CREATE TABLE statements.
pub(super) fn create_columns_spec(
    replicated_table_schema: &ReplicatedTableSchema,
) -> EtlResult<String> {
    let mut column_spec = replicated_table_schema
        .destination_column_schemas(BIGQUERY_COLUMN_NAME_MAPPING)
        .map(|column| column_spec(&column))
        .collect::<EtlResult<Vec<_>>>()?
        .join(",");

    if let Some(primary_key_clause) = add_primary_key_clause(replicated_table_schema)? {
        column_spec.push_str(&primary_key_clause);
    }

    Ok(format!("({column_spec})"))
}

/// Converts Postgres data types to BigQuery equivalent types.
pub(super) fn postgres_to_bigquery_type(typ: &Type) -> String {
    if is_array_type(typ) {
        let element_type = match typ {
            &Type::BOOL_ARRAY => "bool",
            &Type::INT2_ARRAY | &Type::INT4_ARRAY | &Type::INT8_ARRAY => "int64",
            &Type::FLOAT4_ARRAY | &Type::FLOAT8_ARRAY => "float64",
            &Type::NUMERIC_ARRAY => "bignumeric",
            &Type::DATE_ARRAY => "date",
            &Type::TIME_ARRAY => "time",
            &Type::TIMESTAMP_ARRAY => "datetime",
            &Type::TIMESTAMPTZ_ARRAY => "timestamp",
            &Type::JSON_ARRAY | &Type::JSONB_ARRAY => "json",
            &Type::OID_ARRAY => "int64",
            &Type::BYTEA_ARRAY => "bytes",
            _ => "string",
        };

        return format!("array<{element_type}>");
    }

    match typ {
        &Type::BOOL => "bool",
        &Type::INT2 | &Type::INT4 | &Type::INT8 => "int64",
        &Type::FLOAT4 | &Type::FLOAT8 => "float64",
        &Type::NUMERIC => "bignumeric",
        &Type::DATE => "date",
        &Type::TIME => "time",
        &Type::TIMESTAMP => "datetime",
        &Type::TIMESTAMPTZ => "timestamp",
        &Type::JSON | &Type::JSONB => "json",
        &Type::OID => "int64",
        &Type::BYTEA => "bytes",
        _ => "string",
    }
    .to_owned()
}

/// Converts Postgres column schemas to a BigQuery [`TableDescriptor`].
///
/// Maps data types and nullability to BigQuery column specifications, setting
/// appropriate column modes and always adding CDC operation and sequence
/// columns. Streaming rows allow missing scalar columns for sparse mutations;
/// copy rows preserve the source nullability.
pub(crate) fn column_schemas_to_table_descriptor(
    replicated_table_schema: &ReplicatedTableSchema,
    allow_missing_columns: bool,
) -> TableDescriptor {
    let field_count = replicated_table_schema.column_schemas().len() + 2;
    let mut field_descriptors = Vec::with_capacity(field_count);
    let mut number = 1;

    for column_schema in replicated_table_schema.column_schemas() {
        let typ = match column_schema.typ {
            Type::BOOL => ColumnType::Bool,
            Type::INT2 => ColumnType::Int32,
            Type::INT4 => ColumnType::Int32,
            Type::INT8 => ColumnType::Int64,
            Type::FLOAT4 => ColumnType::Float,
            Type::FLOAT8 => ColumnType::Double,
            Type::TIMESTAMPTZ => ColumnType::Int64,
            // OIDs are unsigned 32-bit values, so values above `i32::MAX` need a
            // 64-bit field to keep their sign.
            Type::OID => ColumnType::Int64,
            Type::BYTEA => ColumnType::Bytes,
            Type::BOOL_ARRAY => ColumnType::Bool,
            Type::INT2_ARRAY => ColumnType::Int32,
            Type::INT4_ARRAY => ColumnType::Int32,
            Type::INT8_ARRAY => ColumnType::Int64,
            Type::FLOAT4_ARRAY => ColumnType::Float,
            Type::FLOAT8_ARRAY => ColumnType::Double,
            Type::TIMESTAMPTZ_ARRAY => ColumnType::Int64,
            Type::OID_ARRAY => ColumnType::Int64,
            Type::BYTEA_ARRAY => ColumnType::Bytes,
            _ => ColumnType::String,
        };

        let mode = if is_array_type(&column_schema.typ) {
            ColumnMode::Repeated
        } else if allow_missing_columns {
            // CDC delete rows can omit non-key columns, so the writer schema
            // must accept missing scalar fields even when the destination table
            // column is defined as NOT NULL.
            ColumnMode::Nullable
        } else if column_schema.nullable {
            ColumnMode::Nullable
        } else {
            ColumnMode::Required
        };

        field_descriptors.push(FieldDescriptor {
            number,
            name: BIGQUERY_COLUMN_NAME_MAPPING.map_name(&column_schema.name),
            typ,
            mode,
        });
        number += 1;
    }

    field_descriptors.push(FieldDescriptor {
        number,
        name: BIGQUERY_CDC_SPECIAL_COLUMN.to_owned(),
        typ: ColumnType::String,
        mode: ColumnMode::Required,
    });
    number += 1;

    field_descriptors.push(FieldDescriptor {
        number,
        name: BIGQUERY_CDC_SEQUENCE_COLUMN.to_owned(),
        typ: ColumnType::String,
        mode: ColumnMode::Required,
    });

    TableDescriptor { field_descriptors }
}

#[cfg(test)]
#[path = "schema_test.rs"]
mod tests;
