use super::*;

#[test]
fn quote_identifier_escapes_duckdb_identifiers() {
    assert_eq!(quote_identifier("plain"), r#""plain""#);
    assert_eq!(
        quote_identifier(r#"users"; DROP TABLE other; --"#),
        r#""users""; DROP TABLE other; --""#
    );
}

#[test]
fn qualified_lake_table_name_quotes_each_identifier_part() {
    let table_name = DuckLakeTableName::new("schema.name", r#"users"; DROP TABLE other; --"#);
    assert_eq!(
        qualified_lake_table_name(&table_name),
        r#""lake"."schema.name"."users""; DROP TABLE other; --""#
    );
}
