use etl_config::shared::DuckLakeWriterConfig;

use crate::ducklake::writer_options::configure_parquet_settings_sql;

#[test]
fn writer_options_use_recommended_defaults() {
    let sql = configure_parquet_settings_sql("lake", &DuckLakeWriterConfig::default());

    assert!(sql.contains("lake.set_option('parquet_compression', 'zstd')"));
    assert!(sql.contains("'parquet_row_group_size_bytes', '128MiB'"));
    assert!(sql.contains("'parquet_row_group_size', '2500000'"));
    assert!(sql.contains("'parquet_version', 2"));
}

#[test]
fn writer_options_use_configured_overrides() {
    let writer_config = DuckLakeWriterConfig::new(
        Some("64MB".to_owned()),
        Some("32MB".to_owned()),
        Some("500000".to_owned()),
    );

    let sql = configure_parquet_settings_sql("lake", &writer_config);

    assert!(sql.contains("'parquet_row_group_size_bytes', '32MB'"));
    assert!(sql.contains("'parquet_row_group_size', '500000'"));
}
