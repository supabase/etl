use super::*;

#[test]
fn parses_simple_literals() {
    assert_eq!(
        parse_default_expression("'pending'::text", &Type::TEXT, -1),
        Some(DefaultExpression::StringLiteral("'pending'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("('don''t'::text)", &Type::TEXT, -1),
        Some(DefaultExpression::StringLiteral("'don''t'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("42", &Type::INT4, -1),
        Some(DefaultExpression::NumericLiteral("42".to_owned()))
    );
    assert_eq!(
        parse_default_expression("false", &Type::BOOL, -1),
        Some(DefaultExpression::BooleanLiteral("false".to_owned()))
    );
    assert_eq!(
        parse_default_expression("true::text", &Type::TEXT, -1),
        Some(DefaultExpression::StringLiteral("'true'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("42::text", &Type::TEXT, -1),
        Some(DefaultExpression::StringLiteral("'42'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'true'::boolean", &Type::BOOL, -1),
        Some(DefaultExpression::BooleanLiteral("true".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'42'::integer", &Type::INT4, -1),
        Some(DefaultExpression::NumericLiteral("42".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'1'::integer", &Type::INT4, -1),
        Some(DefaultExpression::NumericLiteral("1".to_owned()))
    );
    assert_eq!(parse_default_expression("'abc'::text", &Type::INT4, -1), None);
}

#[test]
fn unquotes_postgres_string_literal_without_interpreting_backslashes() {
    assert_eq!(
        unquote_postgres_string_literal(r#"'path\d''value'"#).as_deref(),
        Some(r#"path\d'value"#)
    );
    assert_eq!(unquote_postgres_string_literal("not-a-literal"), None);
}

#[test]
fn normalizes_nested_postgres_wrappers() {
    assert_eq!(normalize_postgres_expression("((('pending'::text)))", &Type::TEXT), "'pending'");
}

#[test]
fn parses_typed_literals() {
    assert_eq!(
        parse_default_expression("'2026-01-01'::date", &Type::DATE, -1),
        Some(DefaultExpression::DateLiteral("'2026-01-01'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'12:30:00'::time without time zone", &Type::TIME, -1),
        Some(DefaultExpression::TimeLiteral("'12:30:00'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'12:30:00+02'::time with time zone", &Type::TIMETZ, -1),
        Some(DefaultExpression::TimeTzLiteral("'12:30:00+02'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'2026-01-01 12:30:00'::timestamp", &Type::TIMESTAMP, -1),
        Some(DefaultExpression::TimestampLiteral("'2026-01-01 12:30:00'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'2026-01-01 12:30:00+02'::timestamptz", &Type::TIMESTAMPTZ, -1),
        Some(DefaultExpression::TimestampTzLiteral("'2026-01-01 12:30:00+02'".to_owned(),))
    );
    assert_eq!(
        parse_default_expression("'30 days'::interval", &Type::INTERVAL, -1),
        Some(DefaultExpression::IntervalLiteral("'30 days'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'{}'::jsonb", &Type::JSONB, -1),
        Some(DefaultExpression::JsonLiteral("'{}'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::uuid", &Type::UUID, -1),
        Some(
            DefaultExpression::StringLiteral("'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'".to_owned(),)
        )
    );
}

#[test]
fn skips_non_literal_expressions() {
    assert_eq!(parse_default_expression("now()", &Type::TIMESTAMPTZ, -1), None);
    assert_eq!(parse_default_expression("current_timestamp", &Type::TIMESTAMPTZ, -1), None);
    assert_eq!(parse_default_expression("current_date", &Type::DATE, -1), None);
    assert_eq!(parse_default_expression("current_time", &Type::TIMETZ, -1), None);
    assert_eq!(parse_default_expression("localtime", &Type::TIME, -1), None);
    assert_eq!(parse_default_expression("localtimestamp", &Type::TIMESTAMP, -1), None);
    assert_eq!(parse_default_expression("timezone('UTC', now())", &Type::TIMESTAMP, -1), None);
    assert_eq!(parse_default_expression("gen_random_uuid()", &Type::UUID, -1), None);
    assert_eq!(parse_default_expression("uuid_generate_v4()", &Type::UUID, -1), None);
    assert_eq!(parse_default_expression("current_user", &Type::TEXT, -1), None);
    assert_eq!(parse_default_expression("session_user", &Type::TEXT, -1), None);
    assert_eq!(parse_default_expression("lower('USER'::text)", &Type::TEXT, -1), None);
    assert_eq!(parse_default_expression("upper('user')", &Type::TEXT, -1), None);
    assert_eq!(parse_default_expression("'a' || 'b'", &Type::TEXT, -1), None);
    assert_eq!(
        parse_default_expression("(('user'::text || '_'::text) || 'id'::text)", &Type::TEXT, -1),
        None
    );
    assert_eq!(parse_default_expression("lower('a' || 'b')", &Type::TEXT, -1), None);
    assert_eq!(parse_default_expression("(10 + 5) * 2", &Type::INT4, -1), None);
    assert_eq!(parse_default_expression("1 +", &Type::INT4, -1), None);
    assert_eq!(parse_default_expression("1..2", &Type::INT4, -1), None);
    assert_eq!(parse_default_expression("(1 + 2", &Type::INT4, -1), None);
    assert_eq!(parse_default_expression("--1", &Type::INT4, -1), None);
    assert_eq!(parse_default_expression("nextval('users_id_seq')", &Type::INT8, -1), None);
    assert_eq!(
        parse_default_expression("now() + '30 days'::interval", &Type::TIMESTAMPTZ, -1),
        None
    );
    assert_eq!(
        parse_default_expression("nextval('users_id_seq'::regclass)", &Type::INT8, -1),
        None
    );
    assert_eq!(parse_default_expression("array['a', 'b']::text[]", &Type::TEXT_ARRAY, -1), None);
    assert_eq!(parse_default_expression("1e6", &Type::INT8, -1), None);

    for expression in ["'", "('", "(('a'", "'a", "'a'::", "((1 + 2"] {
        assert_eq!(parse_default_expression(expression, &Type::TEXT, -1), None);
    }
}

#[test]
fn string_literals_may_contain_expression_keywords() {
    for value in ["::", "a::b", "select 1", "nextval(x)", "array[1]", "array x"] {
        let default = format!("'{value}'::text");
        assert_eq!(
            parse_default_expression(&default, &Type::TEXT, -1),
            Some(DefaultExpression::StringLiteral(format!("'{value}'"))),
            "{default}"
        );
    }
}

#[test]
fn skips_value_changing_casts() {
    assert_eq!(parse_default_expression("'abcdef'::character varying(3)", &Type::TEXT, -1), None);
    assert_eq!(parse_default_expression("'42.10'::numeric(10,2)", &Type::NUMERIC, -1), None);
    assert_eq!(parse_default_expression("'ab  '::bpchar", &Type::TEXT, -1), None);
    assert_eq!(parse_default_expression("'0.1'::real", &Type::FLOAT8, -1), None);
    assert_eq!(
        parse_default_expression("'0.1'::real", &Type::FLOAT4, -1),
        Some(DefaultExpression::NumericLiteral("0.1".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'ab'::character varying", &Type::TEXT, -1),
        Some(DefaultExpression::StringLiteral("'ab'".to_owned()))
    );
    // Postgres rounds `1.5` to `2` for an integer cast or column.
    assert_eq!(parse_default_expression("(1.5)::integer", &Type::NUMERIC, -1), None);
    assert_eq!(parse_default_expression("1.5", &Type::INT4, -1), None);
    assert_eq!(parse_default_expression("'1.5'::numeric", &Type::INT8, -1), None);
    // `int4("char")` stores the byte code, 53 for `'5'`.
    assert_eq!(parse_default_expression("('5'::\"char\")::integer", &Type::INT4, -1), None);
    assert_eq!(parse_default_expression("('5'::bpchar)::integer", &Type::INT4, -1), None);
    // `name` keeps 63 bytes.
    let long_name = format!("(('{}'::text)::name)::text", "a".repeat(70));
    assert_eq!(parse_default_expression(&long_name, &Type::TEXT, -1), None);
    assert_eq!(
        parse_default_expression("'42'::integer", &Type::INT8, -1),
        Some(DefaultExpression::NumericLiteral("42".to_owned()))
    );
}

#[test]
fn skips_casts_that_read_session_settings() {
    for (expression, typ) in [
        ("'2026-01-02 03:04:05+00'::timestamp with time zone", Type::TIMESTAMP),
        ("'2026-01-02'::date", Type::TIMESTAMPTZ),
        ("'2026-01-02 03:04:05'::timestamp without time zone", Type::TIMESTAMPTZ),
        ("'12:00:00'::time without time zone", Type::TIMETZ),
        // A text column stores the output of the cast type.
        ("'2026-01-02'::date", Type::TEXT),
        ("'{2026-01-02}'::date[]", Type::TEXT),
        ("'-1 days -02:00:00'::interval", Type::VARCHAR),
        ("'0.30000000000000004'::double precision", Type::TEXT),
        ("'\\x00ff'::bytea", Type::TEXT),
        ("'2026-01-02 03:04:05+00'::timestamp with time zone", Type::TEXT),
        ("'abc'::text", Type::CHAR),
        // A temporal or interval column parses text with session settings.
        ("('01/02/2026'::text)::date", Type::DATE),
        ("('2026-01-02 03:04:05'::text)::timestamp with time zone", Type::TIMESTAMPTZ),
        ("('-1 2:00:00'::character varying)::interval", Type::INTERVAL),
    ] {
        assert_eq!(parse_default_expression(expression, &typ, -1), None, "{expression} {typ}");
    }

    assert_eq!(
        parse_default_expression("'2026-01-02'::date", &Type::TIMESTAMP, -1),
        Some(DefaultExpression::TimestampLiteral("'2026-01-02'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'12:00:00+02'::time with time zone", &Type::TIMETZ, -1),
        Some(DefaultExpression::TimeTzLiteral("'12:00:00+02'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'ab'::character varying", &Type::TEXT, -1),
        Some(DefaultExpression::StringLiteral("'ab'".to_owned()))
    );
    // ETL replicates enums as text, and their output is fixed.
    assert_eq!(
        parse_default_expression("'pending'::public.status", &Type::TEXT, -1),
        Some(DefaultExpression::StringLiteral("'pending'".to_owned()))
    );
}

#[test]
fn replicates_unknown_type_defaults_as_their_stored_text() {
    // Any OID that is not a built-in type, such as a domain or an enum.
    let unknown_oid = 16_385;
    let base = |typ: Type, modifier: i32, formatted_type: &'static str| {
        Some(DomainBaseType { oid: typ.oid(), modifier, formatted_type })
    };
    let replicated = |formatted_type: &str, base_type, expression: &str| {
        replicated_column_default(unknown_oid, formatted_type, base_type, expression.to_owned())
    };

    assert_eq!(
        replicated_column_default(Type::NUMERIC.oid(), "numeric(10,2)", None, "9.999".into())
            .as_deref(),
        Some("9.999")
    );
    // Enum literals render cast to their own type.
    assert_eq!(
        replicated("public.status", None, "'pending'::public.status").as_deref(),
        Some("'pending'::public.status")
    );
    assert_eq!(
        replicated("public.price[]", None, "'{10.00}'::public.price[]").as_deref(),
        Some("'{10.00}'::public.price[]")
    );
    // Constants of an unmodified built-in base type become their text.
    for (base_type, expression, text) in [
        (base(Type::TEXT, -1, "text"), "'it''s'::text", "'it''s'"),
        (base(Type::INT4, -1, "integer"), "5", "'5'"),
        (base(Type::INT4, -1, "integer"), "'-5'::integer", "'-5'"),
        (base(Type::NUMERIC, -1, "numeric"), "1.50", "'1.50'"),
        (base(Type::BOOL, -1, "boolean"), "true", "'t'"),
        (base(Type::DATE, -1, "date"), "'2026-01-02'::date", "'2026-01-02'"),
        (base(Type::INT4_ARRAY, -1, "integer[]"), "'{1,2}'::integer[]", "'{1,2}'"),
    ] {
        assert_eq!(
            replicated("public.d", base_type, expression).as_deref(),
            Some(text),
            "{expression}"
        );
    }

    for (base_type, expression) in [
        // Without the base type, a domain default cannot be checked.
        (None, "'x'::text"),
        // The domain's type modifier pads or rounds the stored value.
        (base(Type::NUMERIC, 655_366, "numeric(10,2)"), "1.2"),
        (base(Type::BPCHAR, 9, "character(5)"), "'ab'::bpchar"),
        // Integer domains round fractions.
        (base(Type::INT4, -1, "integer"), "1.5"),
        // Conversions are not constants of the base type.
        (base(Type::DATE, -1, "date"), "('01/02/2026'::text)::date"),
        (base(Type::FLOAT8, -1, "double precision"), "1.0"),
        (base(Type::NUMERIC, -1, "numeric"), "(9.999)::public.d"),
        // Output that follows unpinned settings: `search_path` and
        // `lc_monetary`.
        (base(Type::REGCLASS, -1, "regclass"), "'public.t'::regclass"),
        (base(Type::REGCLASS_ARRAY, -1, "regclass[]"), "'{public.t}'::regclass[]"),
        (base(Type::MONEY, -1, "money"), "'$1.00'::money"),
        // Unknown base types, such as an enum under a domain.
        (
            Some(DomainBaseType { oid: unknown_oid + 1, modifier: -1, formatted_type: "e" }),
            "'a'::e",
        ),
    ] {
        assert_eq!(replicated("public.d", base_type, expression), None, "{expression}");
    }
    // A type modifier on an unknown type can hide a length coercion.
    assert_eq!(replicated("public.vec(3)", None, "'[1,2]'::public.vec(3)"), None);
}

#[test]
fn skips_defaults_changed_by_column_type_modifier() {
    // `varchar(3)`, `character(5)`, and `numeric(10,2)` encoded as
    // `atttypmod`.
    let varchar_3 = 7;
    let char_5 = 9;
    let numeric_10_2 = (10 << 16 | 2) + 4;

    assert_eq!(
        parse_default_expression("'abc'::character varying", &Type::VARCHAR, varchar_3),
        Some(DefaultExpression::StringLiteral("'abc'".to_owned()))
    );
    assert_eq!(
        parse_default_expression("'abcd   '::character varying", &Type::VARCHAR, varchar_3),
        None
    );
    assert_eq!(
        parse_default_expression("'abcde'::bpchar", &Type::BPCHAR, char_5),
        Some(DefaultExpression::StringLiteral("'abcde'".to_owned()))
    );
    assert_eq!(parse_default_expression("'ab'::bpchar", &Type::BPCHAR, char_5), None);
    assert_eq!(
        parse_default_expression("1.23", &Type::NUMERIC, numeric_10_2),
        Some(DefaultExpression::NumericLiteral("1.23".to_owned()))
    );
    assert_eq!(parse_default_expression("1.239", &Type::NUMERIC, numeric_10_2), None);
    assert_eq!(
        parse_default_expression("'12:00:00.7'::time without time zone", &Type::TIME, 0),
        None
    );
}

#[test]
fn keeps_temporal_defaults_within_column_precision() {
    assert_eq!(
        parse_default_expression(
            "'2099-01-01 00:00:00'::timestamp without time zone",
            &Type::TIMESTAMP,
            6
        ),
        Some(DefaultExpression::TimestampLiteral("'2099-01-01 00:00:00'".to_owned()))
    );
    assert_eq!(
        parse_default_expression(
            "'2098-12-31 22:00:00.12+00'::timestamp with time zone",
            &Type::TIMESTAMPTZ,
            3
        ),
        Some(DefaultExpression::TimestampTzLiteral("'2098-12-31 22:00:00.12+00'".to_owned()))
    );
    assert_eq!(
        parse_default_expression(
            "'2098-12-31 22:00:00.1234+00'::timestamp with time zone",
            &Type::TIMESTAMPTZ,
            3
        ),
        None
    );
    assert_eq!(
        parse_default_expression("'12:00:00'::time without time zone", &Type::TIME, 0),
        Some(DefaultExpression::TimeLiteral("'12:00:00'".to_owned()))
    );
}
