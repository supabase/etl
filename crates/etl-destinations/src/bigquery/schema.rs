use etl::{
    error::EtlResult,
    schema::{
        ColumnSchema, DefaultExpression, ReplicatedTableSchema, SchemaPlan, TableName, Type,
        is_array_type, numeric_modifiers, parse_default_expression,
        unquote_postgres_string_literal,
    },
};
use gcp_bigquery_client::{
    model::{field_type::FieldType, table_field_schema::TableFieldSchema},
    storage::{ColumnMode, ColumnType, FieldDescriptor, TableDescriptor},
};
use tracing::warn;

use crate::{
    bigquery::{
        BIGQUERY_COLUMN_NAME_MAPPING,
        sql::{quote_identifier, quote_string_literal},
    },
    type_change::{
        ensure_supported_type_changes, is_compatible_source_type_change, widens_decimal,
    },
};

/// Special column name for Change Data Capture operations in BigQuery.
const BIGQUERY_CDC_SPECIAL_COLUMN: &str = "_CHANGE_TYPE";

/// Special column name for Change Data Capture sequence ordering in BigQuery.
const BIGQUERY_CDC_SEQUENCE_COLUMN: &str = "_CHANGE_SEQUENCE_NUMBER";

/// BigQuery keeps the existing column and must accept the new wire values.
fn supports_type_change(before: &ColumnSchema, after: &ColumnSchema) -> bool {
    // BIGNUMERIC stores a number even when the writer sends text.
    if before.typ == after.typ && matches!(before.typ, Type::NUMERIC | Type::NUMERIC_ARRAY) {
        return after.modifier == -1
            || matches!(
                (numeric_modifiers(before.modifier), numeric_modifiers(after.modifier)),
                (Some(old), Some(new)) if widens_decimal(old, new)
            );
    }

    is_compatible_source_type_change(before, after)
        && postgres_to_bigquery_type(&before.typ) == postgres_to_bigquery_type(&after.typ)
}

/// Rejects unsupported changes before either metadata or DDL can advance.
pub(super) fn validate_type_changes(table_name: &TableName, plan: &SchemaPlan) -> EtlResult<()> {
    ensure_supported_type_changes(
        table_name,
        plan,
        "BigQuery cannot apply a source column type change",
        supports_type_change,
    )
}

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
    let element = bigquery_field_type(typ);
    if is_array_type(typ) { format!("array<{element}>") } else { element.to_owned() }
}

/// BigQuery stores array shape in the field mode, separately from its type.
fn bigquery_field_type(typ: &Type) -> &'static str {
    match typ {
        &Type::BOOL | &Type::BOOL_ARRAY => "bool",
        &Type::INT2
        | &Type::INT4
        | &Type::INT8
        | &Type::OID
        | &Type::INT2_ARRAY
        | &Type::INT4_ARRAY
        | &Type::INT8_ARRAY
        | &Type::OID_ARRAY => "int64",
        &Type::FLOAT4 | &Type::FLOAT8 | &Type::FLOAT4_ARRAY | &Type::FLOAT8_ARRAY => "float64",
        &Type::NUMERIC | &Type::NUMERIC_ARRAY => "bignumeric",
        &Type::DATE | &Type::DATE_ARRAY => "date",
        &Type::TIME | &Type::TIME_ARRAY => "time",
        &Type::TIMESTAMP | &Type::TIMESTAMP_ARRAY => "datetime",
        &Type::TIMESTAMPTZ | &Type::TIMESTAMPTZ_ARRAY => "timestamp",
        &Type::JSON | &Type::JSONB | &Type::JSON_ARRAY | &Type::JSONB_ARRAY => "json",
        &Type::BYTEA | &Type::BYTEA_ARRAY => "bytes",
        _ => "string",
    }
}

/// Compares the REST schema with the type used for table creation. The API
/// can return either spelling of the integer, floating-point and boolean types.
pub(super) fn matches_physical_type(field: &TableFieldSchema, typ: &Type) -> bool {
    let physical = match field.r#type {
        FieldType::Integer | FieldType::Int64 => "int64",
        FieldType::Float | FieldType::Float64 => "float64",
        FieldType::Boolean | FieldType::Bool => "bool",
        FieldType::String => "string",
        FieldType::Bytes => "bytes",
        FieldType::Bignumeric => "bignumeric",
        FieldType::Date => "date",
        FieldType::Time => "time",
        FieldType::Datetime => "datetime",
        FieldType::Timestamp => "timestamp",
        FieldType::Json => "json",
        _ => return false,
    };
    let repeated = match field.mode.as_deref() {
        Some("REPEATED") => true,
        None | Some("NULLABLE" | "REQUIRED") => false,
        _ => return false,
    };

    repeated == is_array_type(typ) && physical == bigquery_field_type(typ)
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
mod tests {
    use std::{collections::HashSet, sync::Arc};

    use etl::{
        data::{ArrayCell, Cell, TableRow},
        schema::{
            ColumnSchema, IdentityMask, ReplicatedTableSchema, ReplicationMask, TableId, TableName,
            TableSchema, Type,
        },
        test_utils::property::run_property,
    };
    use gcp_bigquery_client::storage::{ColumnMode, ColumnType};
    use proptest::prop_assert_eq;
    use prost::Message;

    use super::*;
    use crate::{
        bigquery::encoding::BigQueryTableRow,
        default_literals::{default_string_value, postgres_text_default},
    };

    /// Creates a test column schema with common defaults.
    fn test_column(
        name: &str,
        typ: Type,
        ordinal_position: i32,
        nullable: bool,
        primary_key_ordinal: Option<i32>,
    ) -> ColumnSchema {
        ColumnSchema::new(name.to_owned(), typ, -1, ordinal_position, nullable)
            .with_primary_key_ordinal_position(primary_key_ordinal)
    }

    /// Creates a [`ReplicatedTableSchema`] from test columns with all columns
    /// replicated.
    fn test_replicated_schema(columns: Vec<ColumnSchema>) -> ReplicatedTableSchema {
        let column_names: HashSet<String> = columns.iter().map(|c| c.name.clone()).collect();
        let table_schema = Arc::new(TableSchema::new(
            TableId(1),
            TableName::new("public".to_owned(), "test_table".to_owned()),
            columns,
        ));
        let replication_mask = ReplicationMask::build_or_all(&table_schema, &column_names);

        ReplicatedTableSchema::from_mask(table_schema, replication_mask)
    }

    /// Creates a [`ReplicatedTableSchema`] from test columns with all columns
    /// replicated and an explicit runtime identity.
    fn test_replicated_schema_with_identity(
        columns: Vec<ColumnSchema>,
        identity_mask: IdentityMask,
    ) -> ReplicatedTableSchema {
        let column_names: HashSet<String> = columns.iter().map(|c| c.name.clone()).collect();
        let table_schema = Arc::new(TableSchema::new(
            TableId(1),
            TableName::new("public".to_owned(), "test_table".to_owned()),
            columns,
        ));
        let replication_mask = ReplicationMask::build_or_all(&table_schema, &column_names);

        ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask)
    }

    /// Creation SQL and live REST metadata must agree for scalars, arrays,
    /// alternate REST spellings and fallback string storage.
    #[test]
    fn physical_types_match_creation_sql_and_field_mode() {
        for (scalar, array, sql, physical) in [
            (Type::BOOL, Type::BOOL_ARRAY, "bool", FieldType::Boolean),
            (Type::BOOL, Type::BOOL_ARRAY, "bool", FieldType::Bool),
            (Type::TEXT, Type::TEXT_ARRAY, "string", FieldType::String),
            (Type::INT2, Type::INT2_ARRAY, "int64", FieldType::Integer),
            (Type::INT4, Type::INT4_ARRAY, "int64", FieldType::Int64),
            (Type::INT8, Type::INT8_ARRAY, "int64", FieldType::Integer),
            (Type::FLOAT4, Type::FLOAT4_ARRAY, "float64", FieldType::Float),
            (Type::FLOAT8, Type::FLOAT8_ARRAY, "float64", FieldType::Float64),
            (Type::NUMERIC, Type::NUMERIC_ARRAY, "bignumeric", FieldType::Bignumeric),
            (Type::MONEY, Type::MONEY_ARRAY, "string", FieldType::String),
            (Type::OID, Type::OID_ARRAY, "int64", FieldType::Integer),
            (Type::DATE, Type::DATE_ARRAY, "date", FieldType::Date),
            (Type::TIME, Type::TIME_ARRAY, "time", FieldType::Time),
            (Type::TIMETZ, Type::TIMETZ_ARRAY, "string", FieldType::String),
            (Type::TIMESTAMP, Type::TIMESTAMP_ARRAY, "datetime", FieldType::Datetime),
            (Type::TIMESTAMPTZ, Type::TIMESTAMPTZ_ARRAY, "timestamp", FieldType::Timestamp),
            (Type::INTERVAL, Type::INTERVAL_ARRAY, "string", FieldType::String),
            (Type::JSON, Type::JSON_ARRAY, "json", FieldType::Json),
            (Type::JSONB, Type::JSONB_ARRAY, "json", FieldType::Json),
            (Type::BYTEA, Type::BYTEA_ARRAY, "bytes", FieldType::Bytes),
            (Type::INET, Type::INET_ARRAY, "string", FieldType::String),
            (Type::INT4_RANGE, Type::INT4_RANGE_ARRAY, "string", FieldType::String),
        ] {
            assert_eq!(postgres_to_bigquery_type(&scalar), sql);
            assert_eq!(postgres_to_bigquery_type(&array), format!("array<{sql}>"));

            let mut field = TableFieldSchema::new("value", physical);
            assert!(matches_physical_type(&field, &scalar));
            assert!(!matches_physical_type(&field, &array));

            field.mode = Some("REPEATED".into());
            assert!(matches_physical_type(&field, &array));
            assert!(!matches_physical_type(&field, &scalar));
        }

        let field = TableFieldSchema::integer("value");
        assert!(!matches_physical_type(&field, &Type::TEXT));
    }

    #[test]
    fn column_spec_generates_sql_column_definition() {
        let column_schema = test_column("test_col", Type::TEXT, 1, true, None);
        let spec = column_spec(&column_schema).unwrap();
        assert_eq!(spec, "`test_col` string");

        let not_null_column = test_column("id", Type::INT4, 1, false, Some(1));
        let not_null_spec = column_spec(&not_null_column).expect("not null column spec");
        assert_eq!(not_null_spec, "`id` int64 not null");

        let array_column = test_column("tags", Type::TEXT_ARRAY, 1, false, None);
        let array_spec = column_spec(&array_column).expect("array column spec");
        assert_eq!(array_spec, "`tags` array<string>");
    }

    #[test]
    fn column_spec_includes_supported_default() {
        let column_schema = ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 1, true)
            .with_default_expression("'pending'::text".to_owned());

        let spec = column_spec(&column_schema).unwrap();

        assert_eq!(spec, "`status` string default 'pending'");
    }

    #[test]
    fn column_spec_skips_primary_key_default() {
        let column_schema = ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false)
            .with_primary_key(1)
            .with_default_expression("1".to_owned());

        let spec = column_spec(&column_schema).unwrap();

        assert_eq!(spec, "`id` int64 not null");
    }

    #[test]
    fn column_default_sql_uses_complete_column_schema() {
        let without_default = ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 1, true);
        let supported_default = without_default
            .clone()
            .with_default_expression("'pending'::text".to_owned())
            .with_missing_value_expression(Some("'old'".to_owned()));
        let unsupported_default =
            without_default.clone().with_default_expression("lower('PENDING')".to_owned());
        let primary_key_default = ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false)
            .with_primary_key(1)
            .with_default_expression("1".to_owned());

        assert_eq!(column_default_sql(&without_default), None);
        assert_eq!(column_default_sql(&supported_default).as_deref(), Some("'pending'"));
        assert_eq!(column_default_sql(&unsupported_default), None);
        assert_eq!(column_default_sql(&primary_key_default), None);
    }

    #[test]
    fn default_expression_renders_portable_expressions() {
        let cases = [
            (Type::TEXT, "true", "'true'"),
            (Type::BOOL, "'true'::text", "true"),
            (Type::MONEY, "42", "'42'"),
            (Type::DATE, "'2026-01-01'::date", "DATE '2026-01-01'"),
            (Type::TIME, "'12:30:00'::time", "TIME '12:30:00'"),
            (Type::TIMETZ, "'12:30:00+02'::timetz", "'12:30:00+02'"),
            (Type::INTERVAL, "'30 days'::interval", "'30 days'"),
            (Type::TIMESTAMP, "'2026-01-01 12:30:00'::timestamp", "DATETIME '2026-01-01 12:30:00'"),
            (Type::JSONB, "'{}'::jsonb", "JSON '{}'"),
            (
                Type::UUID,
                "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid",
                "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
            ),
        ];

        for (typ, expression, expected) in cases {
            assert_eq!(default_expression_sql(expression, &typ, -1).as_deref(), Some(expected));
        }
    }

    #[test]
    fn default_expression_requotes_postgres_string_literals_for_bigquery() {
        // PostgreSQL literals double single quotes and keep backslashes as
        // ordinary characters. GoogleSQL literals use backslash escapes, reject
        // doubled quotes, and cannot contain a raw newline.
        let cases = [
            (Type::TEXT, "'don''t'::text", r"'don\'t'"),
            (Type::TEXT, r"'C:\temp\new'::text", r"'C:\\temp\\new'"),
            (Type::TEXT, "'line\nnext'::text", r"'line\nnext'"),
            (Type::TEXT, "'Hello 👋 😀'::text", r"'Hello \U0001f44b \U0001f600'"),
            (Type::TEXT, r"'\ud83d\ude00'::text", r"'\\ud83d\\ude00'"),
            (Type::JSONB, r#"'{"message": "😀"}'::jsonb"#, r#"JSON '{"message": "\U0001f600"}'"#),
            (
                Type::JSONB,
                r#"'{"path": "C:\\temp", "note": "it''s"}'::jsonb"#,
                r#"JSON '{"path": "C:\\\\temp", "note": "it\'s"}'"#,
            ),
            (Type::DATE, "'2026-01-01'::date", "DATE '2026-01-01'"),
        ];

        for (typ, expression, expected) in cases {
            assert_eq!(
                default_expression_sql(expression, &typ, -1).as_deref(),
                Some(expected),
                "expression: {expression}"
            );
        }
    }

    #[test]
    fn default_expression_casts_numeric_text_to_bignumeric() {
        for expression in [
            "42",
            "9223372036854775808",
            "-9223372036854775809",
            "12345678901234567890123456789012345678",
            "0.12345678901234567890123456789012345678",
            "0.00000000000000000000000000000000000001",
            "0.123456789012345678901234567890123456789",
            "-0.123456789012345678901234567890123456789",
            "0.000000000000000000000000000000000000001",
        ] {
            assert_eq!(
                default_expression_sql(expression, &Type::NUMERIC, -1),
                Some(format!("cast('{expression}' as bignumeric)"))
            );
            assert_eq!(
                default_expression_sql(&format!("'{expression}'::numeric"), &Type::NUMERIC, -1),
                Some(format!("cast('{expression}' as bignumeric)"))
            );
        }
    }

    #[test]
    fn default_expression_preserves_real_rounding_in_float64_columns() {
        for (expression, expected) in
            [("0.1", "1.0000000149011612e-1"), ("16777217", "1.6777216e7"), ("-0.0", "-0e0")]
        {
            assert_eq!(
                default_expression_sql(expression, &Type::FLOAT4, -1).as_deref(),
                Some(expected)
            );
        }

        assert_eq!(default_expression_sql("0.1", &Type::FLOAT8, -1).as_deref(), Some("0.1"));
    }

    #[test]
    fn default_expression_rejects_bigquery_unsupported_expressions() {
        let cases = [
            (Type::INT4, "10 + 5"),
            (Type::INT4, "'abc'::text"),
            (Type::TIMESTAMPTZ, "now() + interval '30 days'"),
            (Type::UUID, "gen_random_uuid()"),
            (Type::TIMESTAMPTZ, "now()"),
            (Type::TIMESTAMP, "localtimestamp"),
            (Type::TEXT, "current_date"),
            (Type::DATE, "current_time"),
            (Type::TEXT, "lower('USER'::text)"),
        ];

        for (typ, expression) in cases {
            assert_eq!(default_expression_sql(expression, &typ, -1), None);
        }
    }

    #[test]
    fn column_spec_escapes_backticks() {
        let column_schema = test_column("pwn`name", Type::TEXT, 1, true, None);

        let spec = column_spec(&column_schema).expect("escaped column spec");

        assert_eq!(spec, "`pwn\\`name` string");
    }

    #[test]
    fn add_primary_key_clause_generates_bigquery_constraint() {
        let columns_with_pk = vec![
            test_column("id", Type::INT4, 1, false, Some(1)),
            test_column("name", Type::TEXT, 2, true, None),
        ];
        let schema_with_pk = test_replicated_schema(columns_with_pk);
        let pk_clause = add_primary_key_clause(&schema_with_pk).expect("pk clause").unwrap();
        assert_eq!(pk_clause, ", primary key (`id`) not enforced");

        // Composite primary key with correct ordinal positions.
        let columns_with_composite_pk = vec![
            test_column("tenant_id", Type::INT4, 1, false, Some(1)),
            test_column("id", Type::INT4, 2, false, Some(2)),
            test_column("name", Type::TEXT, 3, true, None),
        ];
        let schema_with_composite_pk = test_replicated_schema(columns_with_composite_pk);
        let composite_pk_clause = add_primary_key_clause(&schema_with_composite_pk)
            .unwrap()
            .expect("composite pk clause");
        assert_eq!(composite_pk_clause, ", primary key (`tenant_id`,`id`) not enforced");

        // BigQuery declares composite primary keys in primary-key ordinal
        // order, even when the table's physical column order differs.
        let columns_with_reversed_pk = vec![
            test_column("id", Type::INT4, 1, false, Some(2)),
            test_column("tenant_id", Type::INT4, 2, false, Some(1)),
            test_column("name", Type::TEXT, 3, true, None),
        ];
        let schema_with_reversed_pk = test_replicated_schema(columns_with_reversed_pk);
        let reversed_pk_clause =
            add_primary_key_clause(&schema_with_reversed_pk).unwrap().expect("reversed pk clause");
        assert_eq!(reversed_pk_clause, ", primary key (`tenant_id`,`id`) not enforced");

        let columns_with_full_identity = vec![
            test_column("id", Type::INT4, 1, false, Some(1)),
            test_column("name", Type::TEXT, 2, true, None),
        ];
        let schema_with_full_identity = test_replicated_schema_with_identity(
            columns_with_full_identity,
            IdentityMask::from_bytes(vec![1, 1]),
        );
        let full_identity_pk_clause = add_primary_key_clause(&schema_with_full_identity)
            .unwrap()
            .expect("full identity pk clause");
        assert_eq!(full_identity_pk_clause, ", primary key (`id`) not enforced");

        let columns_no_pk = vec![
            test_column("name", Type::TEXT, 1, true, None),
            test_column("age", Type::INT4, 2, true, None),
        ];
        let schema_no_pk = test_replicated_schema(columns_no_pk);
        let no_pk_clause = add_primary_key_clause(&schema_no_pk).expect("no pk clause");
        assert!(no_pk_clause.is_none());
    }

    #[test]
    fn column_schemas_to_table_descriptor_generates_storage_schema() {
        let columns = vec![
            test_column("id", Type::INT4, 1, false, Some(1)),
            test_column("name", Type::TEXT, 2, true, None),
            test_column("active", Type::BOOL, 3, false, None),
            test_column("tags", Type::TEXT_ARRAY, 4, false, None),
        ];
        let schema = test_replicated_schema(columns);

        let descriptor = column_schemas_to_table_descriptor(&schema, true);

        assert_eq!(descriptor.field_descriptors.len(), 6);

        assert_eq!(descriptor.field_descriptors[0].name, "id");
        assert!(matches!(descriptor.field_descriptors[0].typ, ColumnType::Int32));
        assert!(matches!(descriptor.field_descriptors[0].mode, ColumnMode::Nullable));

        assert_eq!(descriptor.field_descriptors[1].name, "name");
        assert!(matches!(descriptor.field_descriptors[1].typ, ColumnType::String));
        assert!(matches!(descriptor.field_descriptors[1].mode, ColumnMode::Nullable));

        assert_eq!(descriptor.field_descriptors[2].name, "active");
        assert!(matches!(descriptor.field_descriptors[2].typ, ColumnType::Bool));
        assert!(matches!(descriptor.field_descriptors[2].mode, ColumnMode::Nullable));

        assert_eq!(descriptor.field_descriptors[3].name, "tags");
        assert!(matches!(descriptor.field_descriptors[3].typ, ColumnType::String));
        assert!(matches!(descriptor.field_descriptors[3].mode, ColumnMode::Repeated));

        assert_eq!(descriptor.field_descriptors[4].name, BIGQUERY_CDC_SPECIAL_COLUMN);
        assert!(matches!(descriptor.field_descriptors[4].typ, ColumnType::String));
        assert!(matches!(descriptor.field_descriptors[4].mode, ColumnMode::Required));

        assert_eq!(descriptor.field_descriptors[5].name, BIGQUERY_CDC_SEQUENCE_COLUMN);
        assert!(matches!(descriptor.field_descriptors[5].typ, ColumnType::String));
        assert!(matches!(descriptor.field_descriptors[5].mode, ColumnMode::Required));

        let field_numbers: Vec<u32> =
            descriptor.field_descriptors.iter().map(|field| field.number).collect();
        assert_eq!(field_numbers, vec![1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn bigquery_schema_boundaries_use_canonical_column_names() {
        let schema = test_replicated_schema(vec![
            test_column("ID", Type::INT4, 1, false, Some(1)),
            test_column("Display_Name", Type::TEXT, 2, true, None),
        ]);

        let columns = create_columns_spec(&schema).unwrap();
        let primary_key = add_primary_key_clause(&schema).unwrap();
        let descriptor = column_schemas_to_table_descriptor(&schema, false);

        assert_eq!(
            columns,
            "(`id` int64 not null,`display_name` string, primary key (`id`) not enforced)"
        );
        assert_eq!(primary_key.as_deref(), Some(", primary key (`id`) not enforced"));
        assert_eq!(
            descriptor
                .field_descriptors
                .iter()
                .take(2)
                .map(|field| field.name.as_str())
                .collect::<Vec<_>>(),
            ["id", "display_name"]
        );
    }

    #[test]
    fn column_schemas_to_table_descriptor_preserves_required_mode_for_table_copy() {
        let columns = vec![
            test_column("id", Type::INT4, 1, false, Some(1)),
            test_column("name", Type::TEXT, 2, true, None),
        ];
        let schema = test_replicated_schema(columns);

        let descriptor = column_schemas_to_table_descriptor(&schema, false);

        assert!(matches!(descriptor.field_descriptors[0].mode, ColumnMode::Required));
        assert!(matches!(descriptor.field_descriptors[1].mode, ColumnMode::Nullable));
        assert_eq!(descriptor.field_descriptors.len(), 4);
        assert_eq!(descriptor.field_descriptors[3].name, BIGQUERY_CDC_SEQUENCE_COLUMN);
        assert!(matches!(descriptor.field_descriptors[3].mode, ColumnMode::Required));
    }

    #[test]
    fn column_schemas_to_table_descriptor_maps_complex_types() {
        let columns = vec![
            test_column("uuid_col", Type::UUID, 1, true, None),
            test_column("json_col", Type::JSON, 2, true, None),
            test_column("bytea_col", Type::BYTEA, 3, true, None),
            test_column("numeric_col", Type::NUMERIC, 4, true, None),
            test_column("date_col", Type::DATE, 5, true, None),
            test_column("time_col", Type::TIME, 6, true, None),
            test_column("timestamp_col", Type::TIMESTAMP, 7, true, None),
            test_column("timestamptz_col", Type::TIMESTAMPTZ, 8, true, None),
            test_column("timestamp_array_col", Type::TIMESTAMP_ARRAY, 9, true, None),
            test_column("timestamptz_array_col", Type::TIMESTAMPTZ_ARRAY, 10, true, None),
        ];
        let schema = test_replicated_schema(columns);

        let descriptor = column_schemas_to_table_descriptor(&schema, true);

        assert_eq!(descriptor.field_descriptors.len(), 12);

        assert!(matches!(descriptor.field_descriptors[0].typ, ColumnType::String));
        assert!(matches!(descriptor.field_descriptors[1].typ, ColumnType::String));
        assert!(matches!(descriptor.field_descriptors[2].typ, ColumnType::Bytes));
        assert!(matches!(descriptor.field_descriptors[3].typ, ColumnType::String));
        assert!(matches!(descriptor.field_descriptors[4].typ, ColumnType::String));
        assert!(matches!(descriptor.field_descriptors[5].typ, ColumnType::String));
        assert!(matches!(descriptor.field_descriptors[6].typ, ColumnType::String));
        assert!(matches!(descriptor.field_descriptors[7].typ, ColumnType::Int64));
        assert!(matches!(descriptor.field_descriptors[8].typ, ColumnType::String));
        assert!(matches!(descriptor.field_descriptors[8].mode, ColumnMode::Repeated));
        assert!(matches!(descriptor.field_descriptors[9].typ, ColumnType::Int64));
        assert!(matches!(descriptor.field_descriptors[9].mode, ColumnMode::Repeated));
    }

    /// Decodes integer fields the way BigQuery reads them: with the proto type
    /// declared in the writer descriptor, not the type used to encode them.
    fn decode_integers_as(typ: &ColumnType, mut buf: &[u8]) -> Vec<i64> {
        let mut values = Vec::new();
        while !buf.is_empty() {
            let (_, wire_type) = prost::encoding::decode_key(&mut buf).unwrap();
            let ctx = prost::encoding::DecodeContext::default();
            match typ {
                ColumnType::Int32 => {
                    let mut decoded: Vec<i32> = Vec::new();
                    prost::encoding::int32::merge_repeated(wire_type, &mut decoded, &mut buf, ctx)
                        .unwrap();
                    values.extend(decoded.into_iter().map(i64::from));
                }
                ColumnType::Int64 => {
                    prost::encoding::int64::merge_repeated(wire_type, &mut values, &mut buf, ctx)
                        .unwrap();
                }
                _ => panic!("unexpected integer column type"),
            }
        }
        values
    }

    #[test]
    fn column_schemas_to_table_descriptor_keeps_oid_values_above_i32_max() {
        let schema = test_replicated_schema(vec![
            test_column("oid_col", Type::OID, 1, true, None),
            test_column("oid_array_col", Type::OID_ARRAY, 2, true, None),
        ]);
        let descriptor = column_schemas_to_table_descriptor(&schema, false);

        // OIDs are unsigned 32-bit values, so a large cluster hands out values
        // above `i32::MAX`.
        let oid = u32::MAX;
        let oid_array = vec![Some(3_000_000_000), Some(7)];

        let scalar_row = BigQueryTableRow::try_from(TableRow::new(vec![Cell::U32(oid)])).unwrap();
        assert_eq!(
            decode_integers_as(&descriptor.field_descriptors[0].typ, &scalar_row.encode_to_vec()),
            vec![i64::from(oid)]
        );

        let array_row =
            BigQueryTableRow::try_from(TableRow::new(vec![Cell::Array(ArrayCell::U32(oid_array))]))
                .unwrap();
        assert_eq!(
            decode_integers_as(&descriptor.field_descriptors[1].typ, &array_row.encode_to_vec()),
            vec![3_000_000_000, 7]
        );
    }

    /// Decodes the GoogleSQL single-quoted literals emitted by the default
    /// renderer, rejecting malformed quoting, unknown escapes, and invalid
    /// Unicode scalars.
    fn decode_googlesql_string(literal: &str) -> Option<String> {
        let mut chars = literal.strip_prefix('\'')?.strip_suffix('\'')?.chars();
        let mut value = String::new();
        while let Some(ch) = chars.next() {
            match ch {
                '\'' | '\n' | '\r' => return None,
                '\\' => value.push(match chars.next()? {
                    'a' => '\u{7}',
                    'b' => '\u{8}',
                    'f' => '\u{c}',
                    'n' => '\n',
                    'r' => '\r',
                    't' => '\t',
                    'v' => '\u{b}',
                    escaped @ ('\\' | '?' | '"' | '\'' | '`') => escaped,
                    // GoogleSQL accepts `\uXXXX` and `\UXXXXXXXX`; production
                    // writes the 8-digit form outside the Basic Multilingual
                    // Plane.
                    marker @ ('u' | 'U') => {
                        let digits = if marker == 'u' { 4 } else { 8 };
                        let hex: String = chars.by_ref().take(digits).collect();
                        if hex.len() != digits || !hex.bytes().all(|byte| byte.is_ascii_hexdigit())
                        {
                            return None;
                        }
                        char::from_u32(u32::from_str_radix(&hex, 16).ok()?)?
                    }
                    _ => return None,
                }),
                ch => value.push(ch),
            }
        }
        Some(value)
    }

    /// Unicode escapes preserve scalar values and reject malformed sequences.
    #[test]
    fn googlesql_string_decoder_validates_unicode_escapes() {
        for (literal, expected) in [
            (r"'\u0041'", Some("A")),
            (r"'\U00010000'", Some("\u{10000}")),
            (r"'\U0001f600'", Some("😀")),
            (r"'\U0010FFFF'", Some("\u{10ffff}")),
            (r"'\\U0001f600'", Some(r"\U0001f600")),
            (r"'\uD800'", None),
            (r"'\U0000dfff'", None),
            (r"'\U00110000'", None),
            (r"'\u041'", None),
            (r"'\U0001000'", None),
            (r"'\u004g'", None),
            (r"'\U0001000g'", None),
            (r"'\U0001000é'", None),
        ] {
            assert_eq!(decode_googlesql_string(literal).as_deref(), expected);
        }
    }

    /// Any text default, as Postgres stores it, renders as a GoogleSQL literal
    /// that decodes back to the same text.
    #[test]
    fn string_defaults_roundtrip_through_googlesql() {
        run_property("bigquery string defaults roundtrip", &default_string_value(), |value| {
            let rendered = default_expression_sql(&postgres_text_default(value), &Type::TEXT, -1);
            prop_assert_eq!(
                rendered.as_deref().and_then(decode_googlesql_string),
                Some(value.clone())
            );
            Ok(())
        });
    }
}
