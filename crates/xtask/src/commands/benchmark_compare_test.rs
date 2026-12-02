use serde_json::json;

use crate::commands::benchmark_compare::{
    CodeCompare, Reports, WorkflowRun, compare_reports, config_changes, regression_failures,
};

/// Checks directory usability and Unix owner-only permissions.
#[test]
fn previous_reports_dir_is_usable() {
    use std::fs;

    use crate::commands::benchmark_compare::create_previous_reports_dir;

    let temp_dir = create_previous_reports_dir().unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        let permissions = temp_dir.path().metadata().unwrap().permissions();
        assert_eq!(permissions.mode() & 0o077, 0);
    }

    let report_path = temp_dir.path().join("report.json");
    let report_contents = br#"{"benchmark":"test"}"#;

    fs::write(&report_path, report_contents).unwrap();

    assert_eq!(fs::read(&report_path).unwrap(), report_contents);
}

/// The run manifest is not loaded as a benchmark report.
#[test]
fn load_reports_ignores_run_manifest() {
    use std::fs;

    use crate::commands::benchmark_compare::{create_previous_reports_dir, load_reports};

    let temp_dir = create_previous_reports_dir().unwrap();
    fs::write(temp_dir.path().join("table_copy.json"), br#"{"benchmark":"table_copy"}"#).unwrap();
    fs::write(
        temp_dir.path().join("manifest.json"),
        br#"{"schema_version":1,"destination":"null"}"#,
    )
    .unwrap();

    let reports = load_reports(temp_dir.path()).unwrap();

    assert_eq!(reports.keys().collect::<Vec<_>>(), ["table_copy"]);
}

#[test]
fn config_changes_detects_changed_and_missing_fields() {
    let previous = json!({
        "destination": "null",
        "memory_budget_ratio": 0.2
    });
    let current = json!({
        "destination": "null",
        "memory_budget_ratio": 0.3,
        "memory_backpressure_enabled": false
    });

    let changes = config_changes(&previous, &current);

    assert_eq!(
        changes,
        vec![
            "`memory_budget_ratio` 0.2000 -> 0.3000",
            "`memory_backpressure_enabled` <missing> -> false"
        ]
    );
}

#[test]
fn table_copy_regression_gate_flags_threshold_failures() {
    let previous = json!({
        "copied_rows": 1_000,
        "rows_per_second": 1_000.0,
        "estimated_mib_per_second": 100.0,
        "copy_wait_ms": 1_000.0,
        "total_ms": 1_000.0
    });
    let current = json!({
        "copied_rows": 900,
        "rows_per_second": 800.0,
        "estimated_mib_per_second": 90.0,
        "copy_wait_ms": 1_250.0,
        "total_ms": 1_100.0
    });

    let failures = regression_failures("table_copy", &previous, &current);

    assert_eq!(failures.len(), 2);
    assert!(failures[0].contains("Rows/s dropped by 20.00%"));
    assert!(failures[1].contains("Copy wait ms increased by 25.00%"));
}

#[test]
fn table_streaming_regression_gate_allows_improvements() {
    let previous = json!({
        "produced_events": 1_000,
        "observed_cdc_events": 1_000,
        "end_to_end_with_shutdown_events_per_second": 1_000.0,
        "end_to_end_with_shutdown_estimated_mib_per_second": 100.0,
        "total_ms": 1_000.0
    });
    let current = json!({
        "produced_events": 2_000,
        "observed_cdc_events": 2_000,
        "end_to_end_with_shutdown_events_per_second": 1_200.0,
        "end_to_end_with_shutdown_estimated_mib_per_second": 120.0,
        "total_ms": 900.0
    });

    let failures = regression_failures("table_streaming", &previous, &current);

    assert!(failures.is_empty());
}

#[test]
fn compare_reports_labels_changes_by_metric_direction() {
    let mut previous = Reports::new();
    previous.insert(
        "table_copy".to_owned(),
        json!({
            "benchmark": "table_copy",
            "destination": "null",
            "table_count": 8,
            "rows_per_second": 1_000.0,
            "estimated_mib_per_second": 100.0,
            "copy_wait_ms": 1_000.0,
            "total_ms": 1_000.0
        }),
    );

    let mut current = Reports::new();
    current.insert(
        "table_copy".to_owned(),
        json!({
            "benchmark": "table_copy",
            "destination": "null",
            "table_count": 8,
            "rows_per_second": 1_100.0,
            "estimated_mib_per_second": 90.0,
            "copy_wait_ms": 900.0,
            "total_ms": 1_100.0
        }),
    );

    let comparison = compare_reports(&previous, &current, None, None);

    assert!(comparison.markdown.contains("| Rows/s | 1000 | 1100 | +100 (+10.00%) | ✅ better |"));
    assert!(
        comparison
            .markdown
            .contains("| Est. decoded MiB/s | 100 | 90 | -10 (-10.00%) | ⚠️ within threshold |")
    );
    assert!(
        comparison.markdown.contains("| Copy wait ms | 1000 | 900 | -100 (-10.00%) | ✅ better |")
    );
    assert!(
        comparison
            .markdown
            .contains("| Total ms | 1000 | 1100 | +100 (+10.00%) | ⚠️ within threshold |")
    );
}

#[test]
fn compare_reports_labels_threshold_breaking_changes_as_regressions() {
    let mut previous = Reports::new();
    previous.insert(
        "table_streaming".to_owned(),
        json!({
            "benchmark": "table_streaming",
            "destination": "null",
            "table_count": 8,
            "duration_seconds": 60,
            "end_to_end_with_shutdown_events_per_second": 1_000.0,
            "end_to_end_with_shutdown_estimated_mib_per_second": 100.0,
            "total_ms": 1_000.0
        }),
    );

    let mut current = Reports::new();
    current.insert(
        "table_streaming".to_owned(),
        json!({
            "benchmark": "table_streaming",
            "destination": "null",
            "table_count": 8,
            "duration_seconds": 60,
            "end_to_end_with_shutdown_events_per_second": 800.0,
            "end_to_end_with_shutdown_estimated_mib_per_second": 80.0,
            "total_ms": 1_250.0
        }),
    );

    let comparison = compare_reports(&previous, &current, None, None);

    assert!(
        comparison.markdown.contains("| Events/s | 1000 | 800 | -200 (-20.00%) | 🚨 regression |")
    );
    assert!(
        comparison.markdown.contains("| Total ms | 1000 | 1250 | +250 (+25.00%) | 🚨 regression |")
    );
}

#[test]
fn compare_reports_skips_regression_check_when_config_differs() {
    let mut previous = Reports::new();
    previous.insert(
        "table_streaming".to_owned(),
        json!({
            "benchmark": "table_streaming",
            "destination": "null",
            "memory_budget_ratio": 0.2,
            "end_to_end_with_shutdown_events_per_second": 1_000.0,
            "end_to_end_with_shutdown_estimated_mib_per_second": 100.0,
            "total_ms": 1_000.0
        }),
    );

    let mut current = Reports::new();
    current.insert(
        "table_streaming".to_owned(),
        json!({
            "benchmark": "table_streaming",
            "destination": "null",
            "memory_budget_ratio": 0.3,
            "end_to_end_with_shutdown_events_per_second": 100.0,
            "end_to_end_with_shutdown_estimated_mib_per_second": 10.0,
            "total_ms": 10_000.0
        }),
    );

    let comparison = compare_reports(&previous, &current, None, None);

    assert!(comparison.regressions.is_empty());
    assert!(
        comparison
            .markdown
            .contains("Regression check skipped because benchmark configuration differs.")
    );
}

#[test]
fn compare_reports_links_previous_run_and_commit_diff() {
    let mut previous = Reports::new();
    previous.insert(
        "table_copy".to_owned(),
        json!({
            "benchmark": "table_copy",
            "destination": "null",
            "table_count": 8,
            "rows_per_second": 1_000.0
        }),
    );

    let mut current = Reports::new();
    current.insert(
        "table_copy".to_owned(),
        json!({
            "benchmark": "table_copy",
            "destination": "null",
            "table_count": 8,
            "rows_per_second": 1_100.0
        }),
    );

    let previous_run = WorkflowRun {
        id: 1,
        run_number: 42,
        html_url: "https://github.com/supabase/etl/actions/runs/42".to_owned(),
        head_sha: Some("abc123456789".to_owned()),
    };
    let code_compare = CodeCompare {
        previous_sha: "abc123456789".to_owned(),
        current_sha: "def567890123".to_owned(),
        url: "https://github.com/supabase/etl/compare/abc123456789...def567890123".to_owned(),
    };

    let comparison = compare_reports(&previous, &current, Some(&previous_run), Some(&code_compare));

    assert!(
        comparison.markdown.contains(
            "Compared with previous successful run [#42](https://github.com/supabase/etl/actions/runs/42) at `abc1234`."
        )
    );
    assert!(comparison.markdown.contains(
        "Code diff: [`abc1234...def5678`](https://github.com/supabase/etl/compare/abc123456789...def567890123)."
    ));
}
