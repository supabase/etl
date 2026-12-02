use std::sync::Arc;

use etl::{
    schema::{IdentityMask, ReplicationMask, TableId, TableName, TableSchema},
    test_utils::property::run_property,
};
use proptest::prop_assert_eq;

use super::*;
use crate::default_literals::{default_string_value, postgres_text_default};

fn col(name: &str) -> ColumnSchema {
    ColumnSchema::new(name.to_owned(), Type::INT4, -1, 1, true)
}

#[test]
fn type_mapping() {
    let cases: &[(&Type, &str)] = &[
        // Scalars
        (&Type::BOOL, "BOOLEAN"),
        (&Type::CHAR, "VARCHAR"),
        (&Type::BPCHAR, "VARCHAR"),
        (&Type::VARCHAR, "VARCHAR"),
        (&Type::NAME, "VARCHAR"),
        (&Type::TEXT, "VARCHAR"),
        (&Type::INT2, "SMALLINT"),
        (&Type::INT4, "INTEGER"),
        (&Type::INT8, "BIGINT"),
        (&Type::FLOAT4, "FLOAT"),
        (&Type::FLOAT8, "DOUBLE"),
        (&Type::NUMERIC, "VARCHAR"),
        (&Type::DATE, "DATE"),
        (&Type::TIME, "TIME"),
        (&Type::TIMETZ, "VARCHAR"),
        (&Type::TIMESTAMP, "TIMESTAMP_NTZ"),
        (&Type::TIMESTAMPTZ, "TIMESTAMP_TZ"),
        (&Type::INTERVAL, "VARCHAR"),
        (&Type::UUID, "VARCHAR"),
        (&Type::JSON, "VARIANT"),
        (&Type::JSONB, "VARIANT"),
        (&Type::OID, "BIGINT"),
        (&Type::BYTEA, "VARCHAR"),
        // Arrays all map to ARRAY.
        (&Type::BOOL_ARRAY, "ARRAY"),
        (&Type::INT4_ARRAY, "ARRAY"),
        (&Type::TEXT_ARRAY, "ARRAY"),
        (&Type::JSONB_ARRAY, "ARRAY"),
        (&Type::BYTEA_ARRAY, "ARRAY"),
        // Unknown falls back to VARCHAR
        (&Type::BIT, "VARCHAR"),
    ];
    for (typ, expected) in cases {
        assert_eq!(type_name(typ), *expected, "type: {typ:?}");
    }
}

#[test]
fn cdc_collision_validation() {
    let cases: &[(&[&str], bool)] = &[
        (&["id", "_cdc_operation"], true),
        (&["id", "_cdc_sequence_number"], true),
        (&["_cdc_operation", "_cdc_sequence_number"], true),
        (&["id", "name", "_custom_cdc"], false),
    ];
    for (col_names, should_err) in cases {
        let columns: Vec<_> = col_names.iter().map(|n| col(n)).collect();
        assert_eq!(
            validate_no_cdc_collisions(&columns).is_err(),
            *should_err,
            "columns: {col_names:?}"
        );
    }
}

#[test]
fn build_column_defs_keeps_source_columns_nullable() {
    let cases = vec![
        (ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false), r#""id" INTEGER"#),
        (
            ColumnSchema::new("created_at".to_owned(), Type::TIMESTAMPTZ, -1, 2, true),
            r#""created_at" TIMESTAMP_TZ"#,
        ),
        (
            ColumnSchema::new("text_col".to_owned(), Type::TEXT, -1, 3, true)
                .with_default_expression("'base_text_literal'::text".to_owned()),
            r#""text_col" VARCHAR DEFAULT 'base_text_literal'"#,
        ),
        (
            ColumnSchema::new("varchar_col".to_owned(), Type::VARCHAR, 255, 4, true)
                .with_default_expression("'base_varchar_literal'::character varying".to_owned()),
            r#""varchar_col" VARCHAR DEFAULT 'base_varchar_literal'"#,
        ),
        (
            ColumnSchema::new("smallint_col".to_owned(), Type::INT2, -1, 5, true)
                .with_default_expression("7".to_owned()),
            r#""smallint_col" SMALLINT DEFAULT 7"#,
        ),
        (
            ColumnSchema::new("integer_col".to_owned(), Type::INT4, -1, 6, true)
                .with_default_expression("42".to_owned()),
            r#""integer_col" INTEGER DEFAULT 42"#,
        ),
        (
            ColumnSchema::new("numeric_col".to_owned(), Type::NUMERIC, -1, 7, true)
                .with_default_expression("(10 + 5)".to_owned()),
            r#""numeric_col" VARCHAR"#,
        ),
        (
            ColumnSchema::new("boolean_col".to_owned(), Type::BOOL, -1, 8, true)
                .with_default_expression("false".to_owned()),
            r#""boolean_col" BOOLEAN DEFAULT false"#,
        ),
        (
            ColumnSchema::new("date_col".to_owned(), Type::DATE, -1, 9, true)
                .with_default_expression("'2026-01-01'::date".to_owned()),
            r#""date_col" DATE DEFAULT DATE '2026-01-01'"#,
        ),
        (
            ColumnSchema::new("timestamp_col".to_owned(), Type::TIMESTAMP, -1, 10, true)
                .with_default_expression("'2026-01-01 12:30:00'::timestamp".to_owned()),
            r#""timestamp_col" TIMESTAMP_NTZ DEFAULT TO_TIMESTAMP_NTZ('2026-01-01 12:30:00')"#,
        ),
        (
            ColumnSchema::new("timestamptz_col".to_owned(), Type::TIMESTAMPTZ, -1, 11, true)
                .with_default_expression("now()".to_owned()),
            r#""timestamptz_col" TIMESTAMP_TZ"#,
        ),
        (
            ColumnSchema::new("time_col".to_owned(), Type::TIME, -1, 12, true)
                .with_default_expression("'12:30:00'::time".to_owned()),
            r#""time_col" TIME DEFAULT TIME '12:30:00'"#,
        ),
        (
            ColumnSchema::new("jsonb_col".to_owned(), Type::JSONB, -1, 13, true)
                .with_default_expression(r#"'{"source": "base"}'::jsonb"#.to_owned()),
            r#""jsonb_col" VARIANT"#,
        ),
        (
            ColumnSchema::new("json_col".to_owned(), Type::JSON, -1, 14, true)
                .with_default_expression(r#"'{"source": "base"}'::json"#.to_owned()),
            r#""json_col" VARIANT"#,
        ),
    ];
    let (columns, mut expected): (Vec<_>, Vec<_>) = cases.into_iter().unzip();
    expected.extend([
        r#""_cdc_operation" VARCHAR NOT NULL"#,
        r#""_cdc_sequence_number" VARCHAR NOT NULL"#,
        r#""_cdc_missing_columns" ARRAY"#,
    ]);

    let defs = build_column_defs(&columns);

    assert_eq!(defs, expected.join(", "));
}

#[test]
fn default_clause_renders_portable_expressions() {
    let cases = [
        (Type::TEXT, "true", " DEFAULT 'true'"),
        (Type::BOOL, "'true'::text", " DEFAULT true"),
        (Type::NUMERIC, "42", " DEFAULT '42'"),
        (Type::DATE, "'2026-01-01'::date", " DEFAULT DATE '2026-01-01'"),
        (Type::TIME, "'12:30:00'::time", " DEFAULT TIME '12:30:00'"),
        (Type::TIMETZ, "'12:30:00+02'::timetz", " DEFAULT '12:30:00+02'"),
        (Type::INTERVAL, "'30 days'::interval", " DEFAULT '30 days'"),
        (
            Type::TIMESTAMP,
            "'2026-01-01 12:30:00'::timestamp",
            " DEFAULT TO_TIMESTAMP_NTZ('2026-01-01 12:30:00')",
        ),
        (
            Type::TIMESTAMPTZ,
            "'2026-01-01 12:30:00'::timestamptz",
            " DEFAULT TO_TIMESTAMP_TZ('2026-01-01 12:30:00')",
        ),
        (
            Type::UUID,
            "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid",
            " DEFAULT 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'",
        ),
    ];

    for (typ, expression, expected) in cases {
        let column = ColumnSchema::new("value".to_owned(), typ, -1, 1, true)
            .with_default_expression(expression.to_owned());

        assert_eq!(default_clause(&column).as_deref(), Some(expected));
    }

    let unsupported_cases = [
        (Type::INT4, "'abc'::text"),
        (Type::NUMERIC, "10 + 5"),
        (Type::UUID, "gen_random_uuid()"),
        (Type::TEXT, "CURRENT_USER"),
        (Type::DATE, "now()"),
        (Type::TIME, "now()"),
        (Type::TIMESTAMPTZ, "now() + interval '30 days'"),
        (Type::TEXT, "upper('user'::text)"),
        (Type::TEXT, "current_date"),
        (Type::DATE, "current_time"),
    ];
    for (typ, expression) in unsupported_cases {
        let column = ColumnSchema::new("value".to_owned(), typ, -1, 1, true)
            .with_default_expression(expression.to_owned());

        assert_eq!(default_clause(&column), None);
    }
}

#[test]
fn default_clause_requotes_postgres_backslashes_for_snowflake() {
    let text_column = ColumnSchema::new("value".to_owned(), Type::TEXT, -1, 1, true)
        .with_default_expression(r#"'path\d'::text"#.to_owned());
    let json_column = ColumnSchema::new("payload".to_owned(), Type::JSONB, -1, 2, true)
        .with_default_expression(r#"'{"pattern":"\d"}'::jsonb"#.to_owned());

    assert_eq!(default_clause(&text_column).as_deref(), Some(r#" DEFAULT 'path\\d'"#));
    assert_eq!(default_clause(&json_column), None);
}

/// Only the captured add-time value, or the current default without one,
/// may populate historical Snowflake rows.
#[test]
fn add_column_default_clause_uses_missing_value_hint() {
    for (missing, expected) in [(Some("1"), Some(" DEFAULT 1")), (None, Some(" DEFAULT 2"))] {
        // GIVEN: a column with a future default and an optional captured
        // add-time value.
        let column = ColumnSchema::new("score".to_owned(), Type::INT4, -1, 1, true)
            .with_default_expression("2".to_owned())
            .with_missing_value_expression(missing.map(ToOwned::to_owned));

        // WHEN: Snowflake renders the ADD COLUMN default clause.
        let clause = add_column_default_clause(&column);

        // THEN: it uses the add-time value when present and falls back to
        // the current default.
        assert_eq!(clause.as_deref(), expected);
    }
}

#[test]
fn add_column_default_clause_renders_supported_expressions() {
    let cases = [
        (Type::TEXT, "'pending'::text", Some(" DEFAULT 'pending'")),
        (Type::INT4, "15", Some(" DEFAULT 15")),
        (Type::BOOL, "true", Some(" DEFAULT true")),
        (Type::NUMERIC, "42", Some(" DEFAULT '42'")),
        (
            Type::UUID,
            "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid",
            Some(" DEFAULT 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'"),
        ),
        (Type::DATE, "'2026-01-01'::date", None),
        (Type::TIME, "'12:30:00'::time", None),
        (Type::TIMETZ, "'12:30:00+02'::timetz", None),
        (Type::TIMESTAMP, "'2026-01-01 12:30:00'::timestamp", None),
        (Type::TIMESTAMPTZ, "'2026-01-01 12:30:00+02'::timestamptz", None),
        (Type::INTERVAL, "'30 days'::interval", None),
        (Type::JSONB, "'{}'::jsonb", None),
        (Type::UUID, "gen_random_uuid()", None),
        (Type::INT4, "10 + 5", None),
    ];

    for (typ, expression, expected) in cases {
        let column = ColumnSchema::new("value".to_owned(), typ, -1, 1, true)
            .with_default_expression(expression.to_owned());
        let add_clause = add_column_default_clause(&column);

        assert_eq!(add_clause.as_deref(), expected, "add-column default for {expression}");
        if add_clause.is_some() {
            assert_eq!(add_clause, default_clause(&column));
        }
    }
}

/// Requires complete nondeferrable keys with supported types for partial
/// updates.
#[test]
fn supported_primary_key_identities() {
    let schema = ReplicatedTableSchema::all(Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".into(), "events".into()),
        vec![
            ColumnSchema::new("id".into(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("payload".into(), Type::TEXT, -1, 2, true),
        ],
    )));
    validate_primary_key_identity(&schema).unwrap();
    let mut table = schema.inner().clone();
    table.primary_key_deferrable = true;
    assert!(validate_primary_key_identity(&ReplicatedTableSchema::all(Arc::new(table))).is_err());
    let full = ReplicatedTableSchema::from_masks(
        Arc::new(schema.inner().clone()),
        schema.replication_mask().clone(),
        IdentityMask::from_bytes(vec![1, 1]),
    );
    validate_primary_key_identity(&full).unwrap();
    let omitted_key = ReplicatedTableSchema::from_mask(
        Arc::new(schema.inner().clone()),
        ReplicationMask::from_bytes(vec![0, 1]),
    );
    assert!(validate_primary_key_identity(&omitted_key).is_err());
    for typ in [Type::INT4_ARRAY, Type::JSONB, Type::FLOAT8, Type::TIME, Type::INTERVAL] {
        let mut table = schema.inner().clone();
        table.column_schemas[0].typ = typ;
        assert!(
            validate_primary_key_identity(&ReplicatedTableSchema::all(Arc::new(table))).is_err()
        );
    }
}

/// Decodes a Snowflake single-quoted string constant, or returns `None`
/// when Snowflake would reject it: an unpaired quote or a trailing
/// backslash. A backslash before any other character yields that
/// character.
fn decode_snowflake_string(literal: &str) -> Option<String> {
    let mut chars = literal.strip_prefix('\'')?.strip_suffix('\'')?.chars().peekable();
    let mut value = String::new();
    while let Some(ch) = chars.next() {
        match ch {
            '\'' if chars.next_if_eq(&'\'').is_some() => value.push('\''),
            '\'' => return None,
            '\\' => value.push(match chars.next()? {
                'b' => '\u{8}',
                'f' => '\u{c}',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                '0' => '\0',
                escaped => escaped,
            }),
            ch => value.push(ch),
        }
    }
    Some(value)
}

/// Any text default, as Postgres stores it, renders as a Snowflake literal
/// that decodes back to the same text, both in `CREATE TABLE` and in
/// `ADD COLUMN`.
#[test]
fn string_defaults_roundtrip_through_snowflake_sql() {
    run_property("snowflake string defaults roundtrip", &default_string_value(), |value| {
        let default = postgres_text_default(value);
        for rendered in [
            snowflake_default_expression(&default, &Type::TEXT, -1),
            snowflake_add_column_default_expression(&default, &Type::TEXT, -1),
        ] {
            prop_assert_eq!(
                rendered.as_deref().and_then(decode_snowflake_string),
                Some(value.clone())
            );
        }
        Ok(())
    });
}
