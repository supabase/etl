use super::*;

fn report() -> MaintenanceRunnerReport {
    MaintenanceRunnerReport {
        version: 1,
        run_id: "run-1".to_owned(),
        project_ref: "synthetic-project".to_owned(),
        pipeline_id: "7".to_owned(),
        inline_flush: InlineFlushSummaries::default(),
        results: MaintenanceResults { cleaned_up_files: 7, ..Default::default() },
    }
}

#[tokio::test]
async fn report_file_contains_the_bounded_versioned_contract() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("termination-message");

    report().write_termination_message(&path).await;

    let bytes = tokio::fs::read(&path).await.unwrap();
    assert!(bytes.len() <= MAX_REPORT_BYTES);
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(value["version"], 1);
    assert_eq!(value["projectRef"], "synthetic-project");
    assert_eq!(value["pipelineId"], "7");
    assert_eq!(value["runId"], "run-1");
    assert_eq!(value["results"]["cleanedUpFiles"], 7);
    assert_eq!(value["inlineFlush"]["flushed"]["durationSeconds"], 0.0);
}

#[tokio::test]
async fn invalid_or_oversized_reports_do_not_write_partial_results() {
    for case in ["run", "project", "pipeline", "duration", "nan", "version", "oversized"] {
        let mut report = report();
        match case {
            "run" => report.run_id.clear(),
            "project" => report.project_ref.clear(),
            "pipeline" => report.pipeline_id.clear(),
            "duration" => report.inline_flush.flushed.duration_seconds = -1.0,
            "nan" => report.inline_flush.flushed.duration_seconds = f64::NAN,
            "version" => report.version = 2,
            "oversized" => report.run_id = "r".repeat(MAX_REPORT_BYTES),
            _ => unreachable!(),
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("termination-message");

        report.write_termination_message(&path).await;

        assert!(!path.exists(), "{case}");
    }
}

#[tokio::test]
async fn delivery_failure_does_not_fail_successful_maintenance() {
    let dir = tempfile::tempdir().unwrap();

    // Writing to a directory fails deterministically, without real
    // credentials.
    report().write_termination_message(dir.path()).await;
}
