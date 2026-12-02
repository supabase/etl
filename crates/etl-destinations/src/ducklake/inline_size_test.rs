use etl_telemetry::metrics::init_metrics_handle;

use super::*;
use crate::ducklake::metrics::register_metrics;

fn active_inlined_data_bytes_gauge_value(rendered: &str) -> f64 {
    rendered
        .lines()
        .find_map(|line| {
            if line.starts_with(ETL_DUCKLAKE_TABLE_ACTIVE_INLINED_DATA_BYTES) {
                line.split_whitespace().last()?.parse::<f64>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0.0)
}

#[test]
fn pending_inline_data_bytes_query_qualifies_metadata_tables() {
    let sql = pending_inline_data_bytes_query("duck'lake");

    assert!(sql.contains("ducklake_table"));
    assert!(sql.contains("ducklake_inlined_data_tables"));
    assert!(sql.contains("ducklake_inlined_delete_%s"));
    assert!(sql.contains("duck'lake"));
    assert!(sql.contains(r#"format('%I.%I', 'duck''lake'"#));
    assert!(sql.contains("SUM("));
    assert!(sql.contains(")::BIGINT AS total_bytes"));
}

#[tokio::test]
async fn recording_pending_inline_data_sizes_exports_gauge_value() {
    let handle = init_metrics_handle().expect("failed to initialize prometheus handle");
    register_metrics();

    let rendered_before = handle.render();
    let value_before = active_inlined_data_bytes_gauge_value(&rendered_before);

    let sizes = record_pending_inline_data_sizes(1_024, "test");

    let rendered_after = handle.render();
    let value_after = active_inlined_data_bytes_gauge_value(&rendered_after);

    assert_eq!(sizes, DuckLakePendingInlineDataSizes { inlined_bytes: 1_024 });
    assert!(
        value_after >= value_before.max(1_024.0),
        "active inlined data gauge did not reflect the recorded sample"
    );
    assert_eq!(value_after, 1_024.0);
}
