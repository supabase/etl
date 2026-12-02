use etl::test_utils::property::run_property;
use proptest::prop_assert_eq;

use super::*;
use crate::default_literals::{default_string_value, postgres_text_default};

fn table_name(table: &str) -> DuckLakeTableName {
    DuckLakeTableName::new("public", table)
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
        (Type::TIMESTAMPTZ, "'2026-01-01 12:30:00'::timestamptz", " default '2026-01-01 12:30:00'"),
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
    let sql =
        build_rename_column_sql_ducklake(&table_name("table\"name"), "old\"column", "new\"column");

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
        let rendered = ducklake_default_expression(&postgres_text_default(value), &Type::TEXT, -1);
        prop_assert_eq!(rendered.as_deref().and_then(decode_duckdb_string), Some(value.clone()));
        Ok(())
    });
}
