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
    assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::TIMESTAMP), "DateTime64(6, 'UTC')");
    assert_eq!(postgres_column_type_to_clickhouse_sql(&Type::TIMESTAMPTZ), "DateTime64(6, 'UTC')");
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
    // GIVEN: a single-column PK with a nullable non-PK column.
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

    // WHEN: the ReplacingMergeTree DDL is built.
    let sql = create_replacing_merge_tree_sql("public_users", &schemas).unwrap();

    // THEN: the trailing ETL columns, engine, and ORDER BY are correct.
    assert!(sql.contains("\"id\" Int32"));
    assert!(sql.contains("\"name\" Nullable(String)"));
    assert!(sql.contains("\"_etl_version\" UInt128"));
    assert!(sql.contains("\"_etl_deleted\" UInt8"));
    assert!(sql.contains("ENGINE = ReplacingMergeTree(\"_etl_version\", \"_etl_deleted\")"));
    assert!(sql.contains("ORDER BY (\"id\")"));
}

#[test]
fn create_replacing_merge_tree_sql_composite_pk_orders_by_ordinal() {
    // GIVEN: a composite PK whose ordinal order differs from table order.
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

    // WHEN: the ReplacingMergeTree DDL is built.
    let sql = create_replacing_merge_tree_sql("public_users", &schemas).unwrap();

    // THEN: ORDER BY follows the PK ordinal, not the table ordinal.
    assert!(
        sql.contains("ORDER BY (\"tenant_id\", \"id\")"),
        "ORDER BY must follow PK ordinal: {sql}"
    );
}

#[test]
fn create_replacing_merge_tree_sql_rejects_pkless_schema() {
    // GIVEN: a schema with no PK columns.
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

    // WHEN: the ReplacingMergeTree DDL is built.
    let err = create_replacing_merge_tree_sql("public_events", &schemas).unwrap_err();

    // THEN: the builder rejects it with SourceSchemaError.
    assert_eq!(err.kind(), ErrorKind::SourceSchemaError);
}

#[test]
fn create_table_sql_dispatches_on_engine() {
    // GIVEN: a schema with a single PK column.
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

    // WHEN: the DDL is built for each engine.
    // THEN: the dispatcher selects the matching engine branch.
    let merge_tree = create_table_sql(ClickHouseEngine::MergeTree, "public_t", &schemas).unwrap();
    assert!(merge_tree.contains("ENGINE = MergeTree()"));
    let replacing_merge_tree =
        create_table_sql(ClickHouseEngine::ReplacingMergeTree, "public_t", &schemas).unwrap();
    assert!(replacing_merge_tree.contains("ENGINE = ReplacingMergeTree"));
}

#[test]
fn create_current_view_sql_selects_user_columns_only() {
    // GIVEN: a two-column schema.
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

    // WHEN: the current-state view DDL is built.
    let sql = create_current_view_sql("public_users", &schemas);

    // THEN: the view uses the __current suffix, reads FINAL, filters
    // tombstones, and omits ETL columns.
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
