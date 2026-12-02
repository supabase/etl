use crate::ducklake::compatibility::duckdb_version_check_sql;

/// The release build passes without loading any extensions.
#[test]
fn version_check_accepts_linked_release() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    conn.execute_batch(&duckdb_version_check_sql("2.0.1")).unwrap();
}

/// Signed extension compatibility requires the exact release label.
#[test]
fn version_check_rejects_other_releases_and_development_labels() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    for version in ["1.5.6", "2.0.0", "2.1.0", "2.0.1-dev"] {
        let error = conn.execute_batch(&duckdb_version_check_sql(version)).unwrap_err();
        let message = error.to_string();
        assert!(message.contains(&format!("expected v{version}, got v2.0.1")));
        assert!(message.contains("Rebuild against the DuckDB release"));
        assert!(message.contains("CXXFLAGS"));
    }
}
