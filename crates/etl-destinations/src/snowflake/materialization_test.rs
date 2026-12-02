use std::sync::Arc;

use etl::schema::{ColumnSchema, ReplicatedTableSchema, TableId, TableName, TableSchema, Type};

use crate::snowflake::{
    AuthManager, Config, SqlClient,
    materialization::{query, view_query},
};

/// Builds a schema for generated-query regression tests.
fn schema(columns: Vec<ColumnSchema>) -> ReplicatedTableSchema {
    ReplicatedTableSchema::all(Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".into(), "test".into()),
        columns,
    )))
}

/// Wide schemas must not reintroduce per-column window planning costs.
#[test]
fn window_count_does_not_grow_with_column_count() {
    let counts = [0, 1, 128].map(|width| {
        let mut columns =
            vec![ColumnSchema::new("id".into(), Type::INT4, -1, 1, false).with_primary_key(1)];
        columns.extend(
            (0..width).map(|i| ColumnSchema::new(format!("value{i}"), Type::TEXT, -1, i + 2, true)),
        );
        let query = view_query("test", &schema(columns)).unwrap();

        query.matches("over (").count()
    });

    assert_eq!(counts, [counts[0]; 3]);
}

/// Aggregation must preserve source collations and non-null sequence
/// metadata.
#[tokio::test]
#[ignore = "requires Snowflake test credentials"]
async fn materialization_preserves_result_metadata() {
    let auth = Arc::new(AuthManager::new(Config::require_tests_env().unwrap()).unwrap());
    let sql =
        SqlClient::new(auth.config().clone_without_credentials(), auth, reqwest::Client::new());
    let schema = schema(vec![
        ColumnSchema::new("id".into(), Type::TEXT, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("payload".into(), Type::TEXT, -1, 2, true),
    ]);
    let input = "(select 'A'::varchar collate 'en-ci' as \"id\", null::varchar collate 'en-ci' as \
                 \"payload\", 'insert' as \"_cdc_operation\", '01'::varchar as \
                 \"_cdc_sequence_number\", array_construct() as \"_cdc_missing_columns\")";
    let reference = format!(
        "select \"id\", \"payload\", collate(\"_cdc_sequence_number\", 'utf8') as \
         \"_cdc_last_sequence\" from {input}"
    );
    let mut metadata = Vec::new();
    for statement in [reference, query(input, &schema).unwrap()] {
        let response = sql.execute_statement(&statement).await.unwrap();
        assert_eq!(
            response
                .column_nullability()
                .into_iter()
                .filter(|(name, _)| matches!(*name, "id" | "payload" | "_cdc_last_sequence"))
                .collect::<Vec<_>>(),
            [("id", Some(false)), ("payload", Some(true)), ("_cdc_last_sequence", Some(false))]
        );
        let handle = response.statement_handle.unwrap();
        let response = sql.execute_statement(&format!("describe result '{handle}'")).await.unwrap();
        let columns = response
            .data
            .unwrap()
            .into_iter()
            .filter(|row| matches!(row[0].as_str(), Some("id" | "payload" | "_cdc_last_sequence")))
            .collect::<Vec<_>>();
        assert_eq!(columns.len(), 3);
        metadata.push(columns);
    }

    assert_eq!(metadata[0], metadata[1]);
}
