use super::*;

const REPO: &str = "supabase/etl";
const RUN_ID: i64 = 40_430_353_543;
const JOB_ID: i64 = 56_250_883_441;

fn manifest_json(job_id: Value) -> Value {
    json!({
        "schema_version": 1,
        "kind": "benchmark",
        "trigger": "nightly",
        "destination": "snowflake",
        "commit": { "sha": "ec5e169ae80ccd664826b298791de64a88e9aa61", "committed_at": "2026-10-27T10:04:12+09:00" },
        "workflow_sha": "ec5e169ae80ccd664826b298791de64a88e9aa61",
        "github": {
            "repository": REPO,
            "workflow": "Benchmark",
            "event_name": "schedule",
            "ref": "refs/heads/main",
            "run_id": RUN_ID,
            "run_attempt": 2,
            "run_number": 16,
            "job": "benchmark",
            "job_id": job_id,
        },
        "runner": { "label": "blacksmith-16vcpu-ubuntu-2404", "name": "runner-xyz", "cpus": 16, "memory_bytes": 1 },
        "reports": ["table_copy.json"],
        "created_at": "2026-10-27T05:38:25+00:00",
    })
}

fn parse(value: &Value) -> Result<BenchmarkManifest, Rejection> {
    parse_benchmark_manifest(&serde_json::to_vec(value).unwrap(), REPO, RUN_ID)
}

#[test]
fn listing_accepts_flat_json_entries() {
    let listing = "Archive:  a.zip\n  Length      Date    Time    Name\n---------  ---------- \
                   -----   ----\n     3823  10-27-2026 05:32   table_copy.json\n      914  \
                   10-27-2026 05:38   manifest.json\n---------                     -------\n     \
                   4737                     2 files\n";
    let entries = parse_archive_listing(listing).unwrap();
    assert_eq!(
        entries,
        vec![
            ArchiveEntry { name: "table_copy.json".to_owned(), declared_size: 3823 },
            ArchiveEntry { name: "manifest.json".to_owned(), declared_size: 914 },
        ]
    );
}

#[test]
fn listing_rejects_unsafe_or_oversized_entries() {
    let entry = |line: &str| {
        format!(
            "  Length      Date    Time    Name\n---------  ---------- -----   ----\n      914  \
             10-27-2026 05:38   manifest.json\n{line}\n---------                     -------\n"
        )
    };
    for (line, expected) in [
        ("       10  10-27-2026 05:38   ../evil.json", Rejection::InvalidArchive),
        ("       10  10-27-2026 05:38   dir/report.json", Rejection::InvalidArchive),
        ("       10  10-27-2026 05:38   report.bin", Rejection::InvalidArchive),
        ("       10  10-27-2026 05:38   rep*rt.json", Rejection::InvalidArchive),
        ("       10  10-27-2026 05:38   two words.json", Rejection::InvalidArchive),
        ("       10  10-27-2026 05:38   rapport_é.json", Rejection::InvalidArchive),
        ("  5000000  10-27-2026 05:38   big.json", Rejection::TooLarge),
        ("notanumber  10-27-2026 05:38   report.json", Rejection::InvalidArchive),
        ("      914  10-27-2026 05:38   manifest.json", Rejection::InvalidArchive),
    ] {
        assert_eq!(parse_archive_listing(&entry(line)), Err(expected), "{line}");
    }
}

#[test]
fn listing_requires_manifest_and_structure() {
    assert_eq!(parse_archive_listing(""), Err(Rejection::InvalidArchive));
    assert_eq!(parse_archive_listing("garbage"), Err(Rejection::InvalidArchive));
    let without_manifest =
        "  Length      Date    Time    Name\n---------  ---------- -----   ----\n       10  \
         10-27-2026 05:38   table_copy.json\n---------                     -------\n";
    assert_eq!(parse_archive_listing(without_manifest), Err(Rejection::InvalidArchive));
}

#[test]
fn artifact_kind_follows_name() {
    assert_eq!(artifact_kind("benchmark-results-snowflake"), Some(ArtifactKind::Benchmark));
    assert_eq!(artifact_kind("benchmark-backfill-null"), Some(ArtifactKind::Benchmark));
    assert_eq!(
        artifact_kind("test-results-56250883441"),
        Some(ArtifactKind::Test { job_id: 56_250_883_441 })
    );
    assert_eq!(
        artifact_kind("audit-results-56250883441"),
        Some(ArtifactKind::Audit { job_id: 56_250_883_441 })
    );
    for name in [
        "benchmark-failed-snowflake",
        "fuzz-artifacts-parse_text_cell",
        "test-results-",
        "test-results-0",
        "test-results-+5",
        "test-results-12x",
        "test-results-99999999999999999999",
        "audit-results-",
        "audit-results-0",
        "audit-results-7a",
        "coverage",
    ] {
        assert_eq!(artifact_kind(name), None, "{name}");
    }
}

/// A test manifest as `cargo x nextest --test-manifest` writes it.
fn test_manifest_json() -> Value {
    json!({
        "schema_version": 1,
        "kind": "test",
        "coverage": false,
        "property_budget_secs": 300,
        "github": { "repository": REPO, "run_id": RUN_ID, "run_attempt": 1, "job_id": JOB_ID },
        "tests": [
            { "binary": "etl::main", "name": "replication::copy", "status": "passed", "duration_ms": 1200 },
            { "binary": "xtask::bin/xtask", "name": "tests::plan", "status": "failed", "duration_ms": 3 },
        ],
    })
}

fn parse_tests(value: &Value) -> Result<TestManifest, Rejection> {
    parse_test_manifest(&serde_json::to_vec(value).unwrap(), REPO, RUN_ID, JOB_ID)
}

#[test]
fn parses_producer_test_manifest() {
    let manifest = parse_tests(&test_manifest_json()).unwrap();
    assert!(!manifest.coverage());
    assert_eq!(manifest.property_budget_secs(), Some(300));
    assert_eq!(manifest.github().run_attempt(), 1);
    let tests: Vec<_> = manifest
        .tests()
        .iter()
        .map(|test| (test.binary(), test.name(), test.status().as_str(), test.duration_ms()))
        .collect();
    assert_eq!(
        tests,
        [
            ("etl::main", "replication::copy", "passed", 1200),
            ("xtask::bin/xtask", "tests::plan", "failed", 3),
        ]
    );
}

/// Manifests uploaded before the budget field existed still parse.
#[test]
fn parses_test_manifest_without_property_budget() {
    let mut manifest = test_manifest_json();
    manifest.as_object_mut().unwrap().remove("property_budget_secs");
    assert_eq!(parse_tests(&manifest).unwrap().property_budget_secs(), None);
}

#[test]
fn rejects_test_manifest_from_other_job_or_version() {
    for (pointer, value) in [
        ("/github/job_id", json!(1)),
        ("/github/run_id", json!(1)),
        ("/github/repository", json!("someone/fork")),
    ] {
        let mut manifest = test_manifest_json();
        *manifest.pointer_mut(pointer).unwrap() = value;
        assert_eq!(parse_tests(&manifest).unwrap_err(), Rejection::WrongRun, "{pointer}");
    }
    for (pointer, value) in [("/schema_version", json!(2)), ("/kind", json!("benchmark"))] {
        let mut manifest = test_manifest_json();
        *manifest.pointer_mut(pointer).unwrap() = value;
        assert_eq!(parse_tests(&manifest).unwrap_err(), Rejection::Unsupported, "{pointer}");
    }
}

#[test]
fn rejects_malformed_test_manifest() {
    for (pointer, value) in [
        ("/github/run_attempt", json!(0)),
        ("/property_budget_secs", json!(-1)),
        ("/property_budget_secs", json!(5_000_000_000_u64)),
        ("/tests/0/status", json!("skipped")),
        ("/tests/0/duration_ms", json!(-1)),
        ("/tests/0/duration_ms", json!(1.5)),
        ("/tests/0/duration_ms", json!(3_000_000_000_u64)),
        ("/tests/0/name", json!("")),
        ("/tests/0/name", json!("drop table; --")),
        ("/tests/0/name", json!("x".repeat(257))),
        ("/tests/0/binary", json!("etl main")),
        (
            "/tests/1",
            json!({ "binary": "etl::main", "name": "replication::copy", "status": "failed", "duration_ms": 1 }),
        ),
    ] {
        let mut manifest = test_manifest_json();
        *manifest.pointer_mut(pointer).unwrap() = value;
        assert_eq!(parse_tests(&manifest).unwrap_err(), Rejection::Invalid, "{pointer}");
    }
    assert_eq!(
        parse_test_manifest(b"{\"kind\": \"te", REPO, RUN_ID, JOB_ID).unwrap_err(),
        Rejection::Invalid
    );
}

/// An audit manifest as `.github/ci-metrics/audit-manifest.jq` writes it.
fn audit_manifest_json() -> Value {
    json!({
        "schema_version": 1,
        "kind": "audit",
        "github": { "repository": REPO, "run_id": RUN_ID, "run_attempt": 1, "job_id": JOB_ID },
        "tool": { "name": "cargo-deny", "version": "0.19.0" },
        "summary": { "errors": 2, "warnings": 0, "notes": 3, "helps": 0 },
        "findings": [
            {
                "advisory_id": "RUSTSEC-2026-0435",
                "kind": "vulnerability",
                "severity": "error",
                "package": "thrift",
                "version": "0.17.0",
                "title": "Unbounded memory allocation in `thrift` binary protocol `read_bytes`",
            },
            {
                "advisory_id": "RUSTSEC-2026-0403",
                "kind": "vulnerability",
                "severity": "error",
                "package": "zstd-safe",
                "version": "7.2.4+zstd.1.5.7",
                "title": "Uninitialized memory exposed when streaming decompression",
            },
        ],
    })
}

fn parse_audit(value: &Value) -> Result<AuditManifest, Rejection> {
    parse_audit_manifest(&serde_json::to_vec(value).unwrap(), REPO, RUN_ID, JOB_ID)
}

#[test]
fn parses_producer_audit_manifest() {
    let manifest = parse_audit(&audit_manifest_json()).unwrap();
    assert_eq!(manifest.run_attempt(), 1);
    assert_eq!(
        manifest.payload(),
        json!({
            "tool": "cargo-deny",
            "tool_version": "0.19.0",
            "errors": 2,
            "warnings": 0,
            "notes": 3,
            "helps": 0,
            "findings": 2,
        })
    );
    let findings: Vec<_> = manifest
        .into_findings()
        .into_iter()
        .map(|finding| (finding.advisory_id, finding.package, finding.version))
        .collect();
    assert_eq!(
        findings,
        [
            ("RUSTSEC-2026-0435".to_owned(), "thrift".to_owned(), "0.17.0".to_owned()),
            ("RUSTSEC-2026-0403".to_owned(), "zstd-safe".to_owned(), "7.2.4+zstd.1.5.7".to_owned()),
        ]
    );
}

#[test]
fn audit_manifest_without_findings_is_valid() {
    let mut manifest = audit_manifest_json();
    manifest["findings"] = json!([]);
    assert_eq!(parse_audit(&manifest).unwrap().into_findings(), []);
}

#[test]
fn rejects_audit_manifest_from_other_job_or_version() {
    for (pointer, value) in [
        ("/github/job_id", json!(1)),
        ("/github/run_id", json!(1)),
        ("/github/repository", json!("someone/fork")),
    ] {
        let mut manifest = audit_manifest_json();
        *manifest.pointer_mut(pointer).unwrap() = value;
        assert_eq!(parse_audit(&manifest).unwrap_err(), Rejection::WrongRun, "{pointer}");
    }
    for (pointer, value) in [("/schema_version", json!(2)), ("/kind", json!("test"))] {
        let mut manifest = audit_manifest_json();
        *manifest.pointer_mut(pointer).unwrap() = value;
        assert_eq!(parse_audit(&manifest).unwrap_err(), Rejection::Unsupported, "{pointer}");
    }
}

#[test]
fn rejects_malformed_audit_manifest() {
    let long_title = "x".repeat(MAX_STRING_LEN + 1);
    for (pointer, value) in [
        ("/github/run_attempt", json!(0)),
        ("/tool/name", json!("cargo-audit")),
        ("/tool/version", json!("")),
        ("/summary/errors", json!(-1)),
        ("/findings/0/advisory_id", json!("RUSTSEC 2026")),
        ("/findings/0/advisory_id", json!("")),
        ("/findings/0/kind", json!("Vulnerability")),
        ("/findings/0/severity", json!("critical")),
        ("/findings/0/package", json!("../thrift")),
        ("/findings/0/version", json!("0.17.0; drop")),
        ("/findings/0/title", json!("")),
        ("/findings/0/title", json!(long_title)),
        ("/findings/0/title", json!("first line\nsecond line")),
        ("/findings/1/advisory_id", json!("RUSTSEC-2026-0435")),
    ] {
        let mut manifest = audit_manifest_json();
        *manifest.pointer_mut(pointer).unwrap() = value.clone();
        // A duplicate needs the same crate as well as the same advisory.
        if pointer == "/findings/1/advisory_id" {
            manifest["findings"][1]["package"] = json!("thrift");
            manifest["findings"][1]["version"] = json!("0.17.0");
        }
        assert_eq!(parse_audit(&manifest).unwrap_err(), Rejection::Invalid, "{pointer} {value}");
    }
    for bytes in [&b""[..], b"[]", b"{\"kind\":\"audit\"}"] {
        assert_eq!(
            parse_audit_manifest(bytes, REPO, RUN_ID, JOB_ID).unwrap_err(),
            Rejection::Invalid
        );
    }
}

/// Titles count characters, not bytes, matching the producer's cut.
#[test]
fn audit_title_limit_counts_characters() {
    let mut manifest = audit_manifest_json();
    manifest["findings"][0]["title"] = json!("é".repeat(MAX_STRING_LEN));
    assert!(parse_audit(&manifest).is_ok());
}

#[test]
fn commit_time_is_normalized_to_utc_or_rejected() {
    let manifest = parse(&manifest_json(Value::Null)).unwrap();
    let reports = BTreeMap::from([("table_copy.json".to_owned(), b"{}".to_vec())]);
    let payload = benchmark_payload(&manifest, &reports).unwrap();
    assert_eq!(payload["commit"]["committed_at"], json!("2026-10-27T01:04:12Z"));

    let mut missing = manifest_json(Value::Null);
    missing["commit"]["committed_at"] = Value::Null;
    let payload = benchmark_payload(&parse(&missing).unwrap(), &reports).unwrap();
    assert_eq!(payload["commit"]["committed_at"], Value::Null);

    for value in ["yesterday", "2026-10-27", "2026-13-01T00:00:00Z", ""] {
        let mut invalid = manifest_json(Value::Null);
        invalid["commit"]["committed_at"] = json!(value);
        assert_eq!(parse(&invalid).unwrap_err(), Rejection::Invalid, "{value}");
    }
}

#[test]
fn manifest_parses_with_and_without_job_id() {
    let with_id = parse(&manifest_json(json!(122_027_243_622_i64))).unwrap();
    assert_eq!(with_id.job_id(), Some(122_027_243_622));
    assert_eq!(with_id.run_attempt(), 2);

    let without_id = parse(&manifest_json(Value::Null)).unwrap();
    assert_eq!(without_id.job_id(), None);
    assert_eq!(without_id.job_name(), "Benchmark (snowflake)");
}

#[test]
fn manifest_rejects_other_runs_and_versions() {
    let mut other_run = manifest_json(Value::Null);
    other_run["github"]["run_id"] = json!(1);
    assert_eq!(parse(&other_run).unwrap_err(), Rejection::WrongRun);

    let mut other_repo = manifest_json(Value::Null);
    other_repo["github"]["repository"] = json!("someone/fork");
    assert_eq!(parse(&other_repo).unwrap_err(), Rejection::WrongRun);

    let mut newer = manifest_json(Value::Null);
    newer["schema_version"] = json!(2);
    assert_eq!(parse(&newer).unwrap_err(), Rejection::Unsupported);
}

#[test]
fn manifest_rejects_malformed_fields() {
    assert_eq!(parse_benchmark_manifest(b"", REPO, RUN_ID).unwrap_err(), Rejection::Invalid);
    assert_eq!(
        parse_benchmark_manifest(b"{\"kind\": \"bench", REPO, RUN_ID).unwrap_err(),
        Rejection::Invalid
    );
    assert_eq!(
        parse_benchmark_manifest(&[0xff, 0xfe], REPO, RUN_ID).unwrap_err(),
        Rejection::Invalid
    );

    for (pointer, value) in [
        ("/destination", json!("db.example.com:5432")),
        ("/destination", json!("Snowflake")),
        ("/commit/sha", json!("not-a-sha")),
        ("/github/run_attempt", json!(0)),
        ("/github/job_id", json!(-1)),
        ("/reports", json!([])),
        ("/reports", json!(["../x.json"])),
        ("/reports", json!(["manifest.json"])),
    ] {
        let mut manifest = manifest_json(Value::Null);
        *manifest.pointer_mut(pointer).unwrap() = value;
        assert_eq!(parse(&manifest).unwrap_err(), Rejection::Invalid, "{pointer}");
    }

    let mut overflow = manifest_json(Value::Null);
    overflow["github"]["run_attempt"] = json!(u64::MAX);
    assert_eq!(parse(&overflow).unwrap_err(), Rejection::Invalid);
}

#[test]
fn payload_keeps_allowlisted_config_and_numeric_metrics() {
    let manifest = parse(&manifest_json(Value::Null)).unwrap();
    let report = json!({
        "benchmark": "table_copy",
        "destination": "snowflake",
        "table_count": 9,
        "memory_backpressure_enabled": false,
        "rows_per_second": 139_652.5,
        "total_ms": 35_000,
        "pipeline_id": 1_793_078,
        "publication_name": "bench_pub",
        "table_ids": [1, 2],
        "destination_stats": { "account": "placeholder" },
    });
    let reports =
        BTreeMap::from([("table_copy.json".to_owned(), serde_json::to_vec(&report).unwrap())]);

    let payload = benchmark_payload(&manifest, &reports).unwrap();

    assert_eq!(
        payload["reports"]["table_copy"],
        json!({
            "config": { "destination": "snowflake", "table_count": 9, "memory_backpressure_enabled": false },
            "metrics": { "rows_per_second": 139_652.5, "total_ms": 35_000 },
        })
    );
    assert_eq!(
        payload["runner"],
        json!({ "label": "blacksmith-16vcpu-ubuntu-2404", "cpus": 16, "memory_bytes": 1 })
    );
}

#[test]
fn payload_rejects_missing_or_malformed_reports() {
    let manifest = parse(&manifest_json(Value::Null)).unwrap();
    assert_eq!(benchmark_payload(&manifest, &BTreeMap::new()).unwrap_err(), Rejection::Invalid);

    for body in [&b"[]"[..], b"{", b"", &[0xff]] {
        let reports = BTreeMap::from([("table_copy.json".to_owned(), body.to_vec())]);
        assert_eq!(benchmark_payload(&manifest, &reports).unwrap_err(), Rejection::Invalid);
    }
}
