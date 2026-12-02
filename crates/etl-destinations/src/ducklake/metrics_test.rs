use super::*;

#[test]
fn table_storage_metrics_query_qualifies_metadata_tables() {
    let sql = table_storage_metrics_query("duck'lake");

    assert!(sql.contains("ducklake_table"));
    assert!(sql.contains("ducklake_data_file"));
    assert!(sql.contains("ducklake_delete_file"));
    assert!(sql.contains(r#""duck'lake""#));
    assert!(sql.contains("s.schema_name = $1"));
    assert!(sql.contains("t.table_name = $2"));
}

#[test]
fn catalog_maintenance_metrics_query_qualifies_metadata_tables() {
    let sql = catalog_maintenance_metrics_query("duck'lake");

    assert!(sql.contains("ducklake_data_file"));
    assert!(sql.contains("ducklake_snapshot"));
    assert!(sql.contains("ducklake_files_scheduled_for_deletion"));
    assert!(sql.contains(r#""duck'lake""#));
}
