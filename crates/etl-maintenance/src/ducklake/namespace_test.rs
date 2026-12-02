use pg_escape::quote_identifier;

use crate::ducklake::namespace::{namespaced_tables_query, table_namespace_filter};

/// Discovery preserves parameter-like text in every metadata schema
/// reference.
#[test]
fn namespaced_tables_query_preserves_metadata_schema_identifiers() {
    for metadata_schema in ["catalog$3", "catalog$30", "catalog\"$3"] {
        let quoted_schema = quote_identifier(metadata_schema);
        let query = namespaced_tables_query(metadata_schema);

        assert!(query.contains(&format!("from {quoted_schema}.ducklake_table t")));
        assert!(query.contains(&format!("from {quoted_schema}.ducklake_schema as parent")));
        assert!(query.contains("$1::text is null"));
        assert!(query.contains("parent.schema_name = $1"));
    }
}

/// Table lookups retain their third bind parameter and literal schema name.
#[test]
fn table_namespace_filter_preserves_metadata_schema_identifiers() {
    let filter = table_namespace_filter("catalog$3");

    assert!(filter.contains("from \"catalog$3\".ducklake_schema as parent"));
    assert!(filter.contains("$3::text is null"));
    assert!(filter.contains("parent.schema_name = $3"));
}
