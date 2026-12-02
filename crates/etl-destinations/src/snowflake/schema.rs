use etl::schema::{
    ColumnSchema, DefaultExpression, IdentityType, ReplicatedTableSchema, Type, is_array_type,
    parse_default_expression, unquote_postgres_string_literal,
};
use tracing::warn;

use crate::snowflake::{
    Error, Result,
    sql::{quote_identifier, quote_string_literal},
};

/// Name of the column storing the CDC operation.
pub(crate) const CDC_OPERATION_COLUMN: &str = "_cdc_operation";
/// Name of the column storing the CDC sequence number.
pub(crate) const CDC_SEQUENCE_COLUMN: &str = "_cdc_sequence_number";
/// Name of the column listing PostgreSQL attribute numbers omitted from the CDC
/// event.
pub(super) const CDC_MISSING_COLUMNS_COLUMN: &str = "_cdc_missing_columns";

/// Returns the Snowflake DDL type string for a given Postgres type.
///
/// Array types map to ARRAY (Snowflake's native array type, a subtype of
/// VARIANT). Scalar types follow the closest Snowflake equivalent.
pub(crate) fn type_name(typ: &Type) -> &'static str {
    if is_array_type(typ) {
        return "ARRAY";
    }

    match typ {
        &Type::BOOL => "BOOLEAN",
        &Type::INT2 => "SMALLINT",
        &Type::INT4 => "INTEGER",
        &Type::INT8 => "BIGINT",
        &Type::FLOAT4 => "FLOAT",
        &Type::FLOAT8 => "DOUBLE",
        &Type::DATE => "DATE",
        &Type::TIME => "TIME",
        &Type::TIMESTAMP => "TIMESTAMP_NTZ",
        &Type::TIMESTAMPTZ => "TIMESTAMP_TZ",
        &Type::JSON | &Type::JSONB => "VARIANT",
        &Type::OID => "BIGINT",
        _ => "VARCHAR",
    }
}

/// Checks that no source column collides with the reserved CDC column names.
pub(crate) fn validate_no_cdc_collisions(columns: &[ColumnSchema]) -> Result<()> {
    for col in columns {
        if col.name == CDC_OPERATION_COLUMN
            || col.name == CDC_SEQUENCE_COLUMN
            || col.name == CDC_MISSING_COLUMNS_COLUMN
        {
            return Err(Error::Config(format!(
                "Source column '{}' collides with reserved CDC column name",
                col.name,
            )));
        }
    }
    Ok(())
}

/// Checks replica identity and primary-key requirements shared by
/// partial-update writes and materialization queries.
pub(super) fn validate_primary_key_identity(schema: &ReplicatedTableSchema) -> Result<()> {
    if !matches!(schema.identity_type(), IdentityType::PrimaryKey | IdentityType::Full)
        || !schema.column_schemas().any(ColumnSchema::primary_key)
        || !schema.all_primary_key_columns_replicated()
        || schema.inner().primary_key_deferrable
    {
        return Err(Error::UnsupportedIdentity(
            "A complete nondeferrable primary-key identity is required".to_owned(),
        ));
    }
    for column in schema.column_schemas() {
        if column.primary_key()
            && !matches!(
                &column.typ,
                &Type::INT2
                    | &Type::INT4
                    | &Type::INT8
                    | &Type::OID
                    | &Type::BOOL
                    | &Type::TEXT
                    | &Type::VARCHAR
                    | &Type::CHAR
                    | &Type::BPCHAR
                    | &Type::NAME
                    | &Type::UUID
                    | &Type::BYTEA
                    | &Type::NUMERIC
                    | &Type::DATE
                    | &Type::TIMESTAMP
                    | &Type::TIMESTAMPTZ
            )
        {
            return Err(Error::UnsupportedIdentity(format!(
                "Primary-key column '{}' has an unsupported type",
                column.name
            )));
        }
    }
    Ok(())
}

/// Builds the column definitions string.
///
/// Source columns are followed by the CDC operation, sequence number, and
/// nullable missing-column mask.
pub(crate) fn build_column_defs(columns: &[ColumnSchema]) -> String {
    let mut parts: Vec<String> = columns
        .iter()
        .map(|col| {
            if !col.nullable {
                warn!(
                    column_name = %col.name,
                    "creating a source not null column as nullable in snowflake so key-only delete \
                     records remain writable; the destination schema will be more permissive"
                );
            }
            let default_clause = default_clause(col).unwrap_or_default();
            format!("{} {}{}", quote_identifier(&col.name), type_name(&col.typ), default_clause)
        })
        .collect();

    parts.push(format!("{} VARCHAR NOT NULL", quote_identifier(CDC_OPERATION_COLUMN)));
    parts.push(format!("{} VARCHAR NOT NULL", quote_identifier(CDC_SEQUENCE_COLUMN)));

    parts.push(format!("{} ARRAY", quote_identifier(CDC_MISSING_COLUMNS_COLUMN)));
    parts.join(", ")
}

/// Returns the Snowflake default clause for a column, if supported.
pub(crate) fn default_clause(column_schema: &ColumnSchema) -> Option<String> {
    // PostgreSQL already applies source defaults before replication. VARIANT
    // defaults would replace the omitted fields used to represent SQL NULL.
    if is_json_type(&column_schema.typ) {
        if column_schema.default_expression.is_some() {
            warn!(
                column_name = %column_schema.name,
                "omitting snowflake json column default to preserve sql null; postgres applies the source default before replication"
            );
        }
        return None;
    }

    let default_clause = column_schema
        .default_expression
        .as_deref()
        .and_then(|default_expression| {
            snowflake_default_expression(
                default_expression,
                &column_schema.typ,
                column_schema.modifier,
            )
        })
        .map(|rendered_default_expression| format!(" DEFAULT {rendered_default_expression}"));
    if default_clause.is_none() && column_schema.default_expression.is_some() {
        warn!(
            column_name = %column_schema.name,
            "skipping unsupported source column default for snowflake"
        );
    }

    default_clause
}

/// Returns the supported add-time default for a physical column addition.
///
/// Snowflake populates historical rows when adding a column with a default.
/// Publication-only additions skip this helper and do not backfill rows.
pub(crate) fn add_column_default_clause(column_schema: &ColumnSchema) -> Option<String> {
    let default_clause = column_schema
        .initial_default_expression()
        .and_then(|default_expression| {
            snowflake_add_column_default_expression(
                default_expression,
                &column_schema.typ,
                column_schema.modifier,
            )
        })
        .map(|rendered_default_expression| format!(" DEFAULT {rendered_default_expression}"));
    if default_clause.is_none() && column_schema.initial_default_expression().is_some() {
        warn!(
            column_name = %column_schema.name,
            "skipping source column default for snowflake add column because snowflake only \
             supports literal add-column defaults"
        );
    }

    default_clause
}

/// Returns a rendered Snowflake default expression for a column, if supported.
fn snowflake_default_expression(
    default_expression: &str,
    typ: &Type,
    modifier: i32,
) -> Option<String> {
    parse_default_expression(default_expression, typ, modifier)
        .and_then(|expression| render_snowflake_default_expression(&expression, typ))
}

/// Returns a Snowflake `ADD COLUMN` default expression, if supported.
fn snowflake_add_column_default_expression(
    default_expression: &str,
    typ: &Type,
    modifier: i32,
) -> Option<String> {
    parse_default_expression(default_expression, typ, modifier)
        .filter(|expression| {
            matches!(
                expression,
                DefaultExpression::StringLiteral(_)
                    | DefaultExpression::NumericLiteral(_)
                    | DefaultExpression::BooleanLiteral(_)
            )
        })
        .and_then(|expression| render_snowflake_default_expression(&expression, typ))
}

/// Renders a parsed default expression as Snowflake SQL.
fn render_snowflake_default_expression(
    expression: &DefaultExpression,
    typ: &Type,
) -> Option<String> {
    match expression {
        DefaultExpression::StringLiteral(expression) if is_snowflake_string_default_type(typ) => {
            snowflake_string_literal(expression)
        }
        DefaultExpression::NumericLiteral(expression) => {
            if is_snowflake_numeric_default_type(typ) {
                Some(expression.clone())
            } else if is_snowflake_numeric_string_default_type(typ) {
                Some(quote_numeric_literal_as_string(expression))
            } else {
                None
            }
        }
        DefaultExpression::BooleanLiteral(expression) => {
            matches!(typ, &Type::BOOL).then(|| expression.clone())
        }
        DefaultExpression::DateLiteral(expression) if matches!(typ, &Type::DATE) => {
            snowflake_string_literal(expression).map(|literal| format!("DATE {literal}"))
        }
        DefaultExpression::TimeLiteral(expression) if matches!(typ, &Type::TIME) => {
            snowflake_string_literal(expression).map(|literal| format!("TIME {literal}"))
        }
        DefaultExpression::TimeTzLiteral(expression) if matches!(typ, &Type::TIMETZ) => {
            snowflake_string_literal(expression)
        }
        DefaultExpression::TimestampLiteral(expression) if matches!(typ, &Type::TIMESTAMP) => {
            snowflake_string_literal(expression)
                .map(|literal| format!("TO_TIMESTAMP_NTZ({literal})"))
        }
        DefaultExpression::TimestampTzLiteral(expression) if matches!(typ, &Type::TIMESTAMPTZ) => {
            snowflake_string_literal(expression)
                .map(|literal| format!("TO_TIMESTAMP_TZ({literal})"))
        }
        DefaultExpression::IntervalLiteral(expression) if matches!(typ, &Type::INTERVAL) => {
            snowflake_string_literal(expression)
        }
        _ => None,
    }
}

/// Re-quotes one parser-validated PostgreSQL literal using Snowflake escapes.
fn snowflake_string_literal(expression: &str) -> Option<String> {
    unquote_postgres_string_literal(expression).map(|value| quote_string_literal(&value))
}

/// Returns whether a Postgres type is a Snowflake numeric column.
fn is_snowflake_numeric_default_type(typ: &Type) -> bool {
    matches!(
        typ,
        &Type::INT2 | &Type::INT4 | &Type::INT8 | &Type::FLOAT4 | &Type::FLOAT8 | &Type::OID
    )
}

/// Returns whether a Postgres numeric-like type is stored as Snowflake VARCHAR.
fn is_snowflake_numeric_string_default_type(typ: &Type) -> bool {
    matches!(typ, &Type::NUMERIC | &Type::MONEY)
}

/// Returns whether a Postgres type can safely receive source string literals.
fn is_snowflake_string_default_type(typ: &Type) -> bool {
    is_snowflake_text_default_type(typ)
        || matches!(
            typ,
            &Type::NUMERIC | &Type::MONEY | &Type::TIMETZ | &Type::INTERVAL | &Type::UUID
        )
}

/// Returns whether a Postgres type is a text-like Snowflake VARCHAR column.
fn is_snowflake_text_default_type(typ: &Type) -> bool {
    matches!(typ, &Type::CHAR | &Type::BPCHAR | &Type::VARCHAR | &Type::NAME | &Type::TEXT)
}

/// Returns whether a Postgres type is a Snowflake VARIANT JSON column.
pub(super) fn is_json_type(typ: &Type) -> bool {
    matches!(typ, &Type::JSON | &Type::JSONB)
}

/// Quotes a parser-validated numeric literal as a SQL string literal.
fn quote_numeric_literal_as_string(expression: &str) -> String {
    format!("'{expression}'")
}

#[cfg(test)]
#[path = "schema_test.rs"]
mod tests;
