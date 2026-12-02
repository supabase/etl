use super::*;
use crate::commands::ci_metrics::model::Repository;

fn job(id: i64, run_attempt: i32, name: &str) -> Job {
    Job {
        id,
        run_id: 1,
        run_attempt,
        name: name.to_owned(),
        status: "completed".to_owned(),
        conclusion: Some("success".to_owned()),
        created_at: Utc::now(),
        started_at: None,
        completed_at: None,
        labels: Vec::new(),
        steps: Vec::new(),
    }
}

fn run(path: &str, event: &str, branch: &str, head_repo: Option<&str>) -> Run {
    let repository = |name: &str| Repository { full_name: name.to_owned() };
    Run {
        id: 1,
        run_attempt: 1,
        workflow_id: 1,
        display_title: "title".to_owned(),
        event: event.to_owned(),
        head_branch: Some(branch.to_owned()),
        head_sha: "ec5e169ae80ccd664826b298791de64a88e9aa61".to_owned(),
        path: path.to_owned(),
        status: "completed".to_owned(),
        conclusion: Some("success".to_owned()),
        created_at: Utc::now(),
        updated_at: Utc::now(),
        run_started_at: None,
        repository: repository("supabase/etl"),
        head_repository: head_repo.map(repository),
    }
}

#[test]
fn job_resolution_prefers_ids_and_requires_unique_names() {
    let jobs = [
        job(10, 1, "Benchmark (snowflake)"),
        job(20, 2, "Benchmark (snowflake)"),
        job(21, 2, "Benchmark (null)"),
        job(30, 3, "Benchmark (snowflake)"),
        job(31, 3, "Benchmark (snowflake)"),
    ];

    assert_eq!(resolve_job(&jobs, 2, Some(20), "ignored"), Some(20));
    // An id from another attempt never matches.
    assert_eq!(resolve_job(&jobs, 2, Some(10), "Benchmark (snowflake)"), None);
    assert_eq!(resolve_job(&jobs, 2, None, "Benchmark (snowflake)"), Some(20));
    assert_eq!(resolve_job(&jobs, 3, None, "Benchmark (snowflake)"), None);
    assert_eq!(resolve_job(&jobs, 2, None, "Benchmark (bigquery)"), None);
}

/// Benchmarks and audits are trusted only from `main`; test failures also
/// from same-repository pull requests; nothing from forks or unfinished
/// runs.
#[test]
fn manifest_trust_depends_on_kind() {
    let same = Some("supabase/etl");
    let trust = |run: &Run| {
        let trust = ManifestTrust::for_run(run);
        (trust.benchmarks, trust.tests, trust.audits)
    };
    let ci = TEST_WORKFLOW;
    let bench = BENCHMARK_WORKFLOW;
    let audit = AUDIT_WORKFLOW;
    let property = PROPERTY_TEST_WORKFLOW;

    assert_eq!(trust(&run(ci, "push", "main", same)), (false, Some(TestScope::All), false));
    assert_eq!(
        trust(&run(ci, "workflow_dispatch", "main", same)),
        (false, Some(TestScope::All), false)
    );
    assert_eq!(
        trust(&run(ci, "pull_request", "feature", same)),
        (false, Some(TestScope::Failures), false)
    );
    assert_eq!(
        trust(&run(ci, "merge_group", "gh-readonly-queue/main/pr-1", same)),
        (false, Some(TestScope::Failures), false)
    );
    assert_eq!(trust(&run(ci, "workflow_dispatch", "feature", same)), (false, None, false));
    assert_eq!(
        trust(&run(ci, "pull_request", "feature", Some("someone/etl"))),
        (false, None, false)
    );
    assert_eq!(trust(&run(ci, "pull_request", "feature", None)), (false, None, false));
    assert_eq!(
        trust(&run(&format!("{ci}@refs/heads/main"), "push", "main", same)).1,
        Some(TestScope::All)
    );

    assert_eq!(trust(&run(bench, "schedule", "main", same)), (true, None, false));
    assert_eq!(trust(&run(bench, "push", "main", same)), (true, None, false));
    assert_eq!(trust(&run(bench, "pull_request", "feature", same)), (false, None, false));
    assert_eq!(trust(&run(bench, "workflow_dispatch", "feature", same)), (false, None, false));

    assert_eq!(trust(&run(audit, "schedule", "main", same)), (false, None, true));
    assert_eq!(trust(&run(audit, "push", "main", same)), (false, None, true));
    assert_eq!(trust(&run(audit, "workflow_dispatch", "main", same)), (false, None, true));
    assert_eq!(trust(&run(audit, "pull_request", "feature", same)), (false, None, false));
    assert_eq!(trust(&run(audit, "workflow_dispatch", "feature", same)), (false, None, false));

    assert_eq!(
        trust(&run(property, "schedule", "main", same)),
        (false, Some(TestScope::All), false)
    );
    assert_eq!(
        trust(&run(property, "workflow_dispatch", "main", same)),
        (false, Some(TestScope::All), false)
    );
    assert_eq!(trust(&run(property, "workflow_dispatch", "feature", same)), (false, None, false));
    assert_eq!(trust(&run(property, "pull_request", "feature", same)), (false, None, false));

    let mut running = run(ci, "push", "main", same);
    running.status = "in_progress".to_owned();
    assert!(!ManifestTrust::for_run(&running).any());
}

/// Failures-only runs skip the artifacts of passing jobs; other kinds
/// follow their own trust.
#[test]
fn ingest_skips_passing_jobs_when_storing_failures() {
    let mut failed = job(2, 1, "Run tests");
    failed.conclusion = Some("failure".to_owned());
    let jobs = [job(1, 1, "Run tests"), failed];
    let test = |job_id| Some(ArtifactKind::Test { job_id });
    let pr = ManifestTrust { benchmarks: false, tests: Some(TestScope::Failures), audits: false };
    let main = ManifestTrust { benchmarks: false, tests: Some(TestScope::All), audits: false };

    assert_eq!(pr.ingest(test(1), &jobs), None);
    assert_eq!(
        pr.ingest(test(2), &jobs),
        Some(Ingest::Test { job_id: 2, scope: TestScope::Failures })
    );
    // An unknown job is read, then rejected as unmatched and retried.
    assert_eq!(
        pr.ingest(test(3), &jobs),
        Some(Ingest::Test { job_id: 3, scope: TestScope::Failures })
    );
    assert_eq!(
        main.ingest(test(1), &jobs),
        Some(Ingest::Test { job_id: 1, scope: TestScope::All })
    );
    assert_eq!(main.ingest(Some(ArtifactKind::Benchmark), &jobs), None);
    assert_eq!(main.ingest(Some(ArtifactKind::Audit { job_id: 1 }), &jobs), None);
    let audit = ManifestTrust { benchmarks: false, tests: None, audits: true };
    assert_eq!(
        audit.ingest(Some(ArtifactKind::Audit { job_id: 1 }), &jobs),
        Some(Ingest::Audit { job_id: 1 })
    );
    assert_eq!(audit.ingest(test(1), &jobs), None);
    assert_eq!(main.ingest(None, &jobs), None);
}

#[test]
fn next_cursor_reads_the_after_parameter() {
    assert_eq!(
        next_cursor(
            "https://api.github.com/repositories/1/dependabot/alerts?per_page=100&after=Y3Vy%3D"
        ),
        Some("Y3Vy=".to_owned())
    );
    for url in [
        "https://api.github.com/repositories/1/dependabot/alerts?per_page=100",
        "https://api.github.com/repositories/1/dependabot/alerts?after=",
        "not a url",
    ] {
        assert_eq!(next_cursor(url), None, "{url}");
    }
}
