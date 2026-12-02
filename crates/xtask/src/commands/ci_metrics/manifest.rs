//! Validation of manifest artifacts uploaded by CI jobs.
//!
//! Artifacts are untrusted input: same-repo pull requests control their
//! contents. Parsing never panics, keeps only allowlisted fields, and reports
//! every failure as a [`Rejection`] that the caller records instead of
//! failing the sync.

use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime, FixedOffset, SecondsFormat, Utc};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use crate::{
    commands::benchmark_compare::CONFIG_KEYS,
    test_manifest::{self, TestManifest},
};

/// Artifact name prefixes of benchmark result uploads: nightly and manual
/// runs, and backfills of older commits. Backfills are never comparison
/// baselines, but they are benchmark history; the manifest `trigger` tells
/// them apart.
const BENCHMARK_ARTIFACT_PREFIXES: &[&str] = &["benchmark-results-", "benchmark-backfill-"];
/// Artifact name prefix of dependency audit uploads. The suffix is the
/// producing job's id.
const AUDIT_ARTIFACT_PREFIX: &str = "audit-results-";
/// Kind of the audit manifest that `.github/ci-metrics/audit-manifest.jq`
/// writes.
pub(super) const AUDIT_KIND: &str = "audit";
/// Supported audit manifest schema version.
pub(super) const AUDIT_SCHEMA_VERSION: i32 = 1;
/// Tool whose findings an audit manifest carries.
const AUDIT_TOOL: &str = "cargo-deny";
/// Most findings accepted in one audit manifest.
const MAX_FINDINGS: usize = 1_000;
/// Longest advisory id, crate name or crate version accepted.
const MAX_AUDIT_FIELD_LEN: usize = 64;
/// Diagnostic severities `cargo deny` reports.
const AUDIT_SEVERITIES: &[&str] = &["error", "warning", "note", "help"];
/// Largest artifact archive downloaded.
pub(super) const MAX_ARCHIVE_BYTES: u64 = 4 * 1024 * 1024;
/// Largest single file read from an archive. A test manifest of about 1,900
/// tests is about 300 KiB.
pub(super) const MAX_ENTRY_BYTES: u64 = 4 * 1024 * 1024;
/// Most tests accepted in one test manifest.
const MAX_TESTS: usize = 20_000;
/// Longest test binary id or test name accepted.
const MAX_TEST_NAME_LEN: usize = 256;
/// Most files accepted in one archive.
const MAX_ENTRIES: usize = 16;
/// Manifest file name inside a results archive.
pub(super) const MANIFEST_FILE_NAME: &str = "manifest.json";
/// Longest free-form string kept from a manifest or report.
const MAX_STRING_LEN: usize = 128;
/// Report fields dropped even though they are numeric.
const DROPPED_METRICS: &[&str] = &["pipeline_id"];

/// Why an artifact was not ingested.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Rejection {
    /// The archive or one of its files exceeds a size limit.
    TooLarge,
    /// The archive listing is malformed or contains unexpected files.
    InvalidArchive,
    /// The manifest or a report is not valid for its schema.
    Invalid,
    /// The manifest names a different repository or run.
    WrongRun,
    /// The manifest's job could not be resolved to exactly one job.
    UnmatchedJob,
    /// The manifest kind or schema version is not supported.
    Unsupported,
}

impl Rejection {
    /// Returns the stored reason code.
    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::TooLarge => "too_large",
            Self::InvalidArchive => "invalid_archive",
            Self::Invalid => "invalid",
            Self::WrongRun => "wrong_run",
            Self::UnmatchedJob => "unmatched_job",
            Self::Unsupported => "unsupported",
        }
    }
}

/// Kind of manifest an artifact carries, from its name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ArtifactKind {
    /// Benchmark reports.
    Benchmark,
    /// Per-test results of the job with this id.
    Test { job_id: i64 },
    /// Dependency audit findings of the job with this id.
    Audit { job_id: i64 },
}

/// Returns the kind of manifest an artifact carries, or `None` for other
/// artifacts.
pub(super) fn artifact_kind(name: &str) -> Option<ArtifactKind> {
    if BENCHMARK_ARTIFACT_PREFIXES.iter().any(|prefix| name.starts_with(prefix)) {
        return Some(ArtifactKind::Benchmark);
    }
    if let Some(job_id) = name.strip_prefix(test_manifest::ARTIFACT_PREFIX) {
        return parse_job_id(job_id).map(|job_id| ArtifactKind::Test { job_id });
    }
    let job_id = name.strip_prefix(AUDIT_ARTIFACT_PREFIX)?;
    parse_job_id(job_id).map(|job_id| ArtifactKind::Audit { job_id })
}

/// Parses the job id suffix of an artifact name: plain decimal digits of a
/// positive id.
fn parse_job_id(suffix: &str) -> Option<i64> {
    if !suffix.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    suffix.parse().ok().filter(|id| *id > 0)
}

/// One file named in an archive listing.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct ArchiveEntry {
    pub(super) name: String,
    pub(super) declared_size: u64,
}

/// Returns whether `name` is a flat `*.json` file name of safe characters.
fn is_safe_json_name(name: &str) -> bool {
    name.len() <= 64
        && name.ends_with(".json")
        && name.len() > ".json".len()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.'))
        && !name.starts_with('.')
        && !name.contains("..")
}

/// Parses `unzip -l` output into entries and checks them against the limits.
///
/// Declared sizes come from the archive header and can lie; callers must also
/// bound each read. Only flat `*.json` names made of safe characters are
/// accepted, which also keeps them free of `unzip` wildcard characters.
pub(super) fn parse_archive_listing(listing: &str) -> Result<Vec<ArchiveEntry>, Rejection> {
    let mut sections = listing.split("\n---------");
    // Header, entries, then totals.
    let entries_section = sections.nth(1).ok_or(Rejection::InvalidArchive)?;
    let mut entries = Vec::new();
    // The first line is the remainder of the separator row.
    for line in entries_section.lines().skip(1) {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let mut fields = line.split_whitespace();
        let size =
            fields.next().and_then(|size| size.parse().ok()).ok_or(Rejection::InvalidArchive)?;
        // Date and time.
        fields.next().ok_or(Rejection::InvalidArchive)?;
        fields.next().ok_or(Rejection::InvalidArchive)?;
        let name = fields.next().ok_or(Rejection::InvalidArchive)?;
        if fields.next().is_some() || !is_safe_json_name(name) {
            return Err(Rejection::InvalidArchive);
        }
        // A repeated name would make `unzip -p` concatenate several files.
        if entries.iter().any(|entry: &ArchiveEntry| entry.name == name) {
            return Err(Rejection::InvalidArchive);
        }
        if size > MAX_ENTRY_BYTES {
            return Err(Rejection::TooLarge);
        }
        entries.push(ArchiveEntry { name: name.to_owned(), declared_size: size });
    }
    if entries.len() > MAX_ENTRIES {
        return Err(Rejection::InvalidArchive);
    }
    if !entries.iter().any(|entry| entry.name == MANIFEST_FILE_NAME) {
        return Err(Rejection::InvalidArchive);
    }
    Ok(entries)
}

/// Benchmark manifest, schema version 1.
#[derive(Debug, Deserialize)]
pub(super) struct BenchmarkManifest {
    schema_version: u32,
    kind: String,
    trigger: String,
    destination: String,
    commit: ManifestCommit,
    github: ManifestGithub,
    runner: ManifestRunner,
    reports: Vec<String>,
}

/// Commit measured by a benchmark run.
#[derive(Debug, Deserialize)]
struct ManifestCommit {
    sha: String,
    /// RFC 3339 with the committer's offset; stored normalized to UTC.
    committed_at: Option<DateTime<FixedOffset>>,
}

/// Run identity recorded by the producing job.
#[derive(Debug, Deserialize)]
struct ManifestGithub {
    repository: String,
    run_id: i64,
    run_attempt: i32,
    #[serde(default)]
    job_id: Option<i64>,
}

/// Runner that executed the benchmark.
#[derive(Debug, Deserialize)]
struct ManifestRunner {
    label: String,
    cpus: Option<u32>,
    memory_bytes: Option<u64>,
}

impl BenchmarkManifest {
    /// Returns the run attempt that produced the manifest.
    pub(super) fn run_attempt(&self) -> i32 {
        self.github.run_attempt
    }

    /// Returns the producing job id, when the manifest records it.
    pub(super) fn job_id(&self) -> Option<i64> {
        self.github.job_id
    }

    /// Returns the expected display name of the producing job, used only
    /// when the manifest has no job id.
    pub(super) fn job_name(&self) -> String {
        format!("Benchmark ({})", self.destination)
    }

    /// Returns the measured commit.
    pub(super) fn commit_sha(&self) -> &str {
        &self.commit.sha
    }

    /// Returns the schema version.
    pub(super) fn schema_version(&self) -> i32 {
        // Validated to equal 1 by `parse_benchmark_manifest`.
        i32::try_from(self.schema_version).unwrap_or(i32::MAX)
    }

    /// Returns the report file names the manifest describes.
    pub(super) fn reports(&self) -> &[String] {
        &self.reports
    }
}

/// Parses and validates a benchmark manifest from `repo` run `run_id`.
pub(super) fn parse_benchmark_manifest(
    bytes: &[u8],
    repo: &str,
    run_id: i64,
) -> Result<BenchmarkManifest, Rejection> {
    let manifest: BenchmarkManifest =
        serde_json::from_slice(bytes).map_err(|_| Rejection::Invalid)?;
    if manifest.kind != "benchmark" || manifest.schema_version != 1 {
        return Err(Rejection::Unsupported);
    }
    if manifest.github.repository != repo || manifest.github.run_id != run_id {
        return Err(Rejection::WrongRun);
    }
    let valid = manifest.github.run_attempt >= 1
        && manifest.github.job_id.is_none_or(|id| id > 0)
        && is_identifier(&manifest.trigger)
        && is_identifier(&manifest.destination)
        && is_commit_sha(&manifest.commit.sha)
        && is_identifier(&manifest.runner.label)
        && !manifest.reports.is_empty()
        && manifest.reports.len() < MAX_ENTRIES
        && manifest
            .reports
            .iter()
            .all(|name| is_safe_json_name(name) && name != MANIFEST_FILE_NAME);
    if !valid {
        return Err(Rejection::Invalid);
    }
    Ok(manifest)
}

/// Builds the stored payload from a validated manifest and its report files.
///
/// Reports keep allowlisted configuration keys with scalar values and every
/// other top-level finite number as a metric. Strings outside the config
/// allowlist, nested objects and arrays are dropped.
pub(super) fn benchmark_payload(
    manifest: &BenchmarkManifest,
    reports: &BTreeMap<String, Vec<u8>>,
) -> Result<Value, Rejection> {
    let mut stored_reports = Map::new();
    for name in &manifest.reports {
        let bytes = reports.get(name).ok_or(Rejection::Invalid)?;
        let Value::Object(report) =
            serde_json::from_slice(bytes).map_err(|_| Rejection::Invalid)?
        else {
            return Err(Rejection::Invalid);
        };

        let mut config = Map::new();
        let mut metrics = Map::new();
        for (key, value) in report {
            if CONFIG_KEYS.contains(&key.as_str()) {
                let keep = match &value {
                    Value::String(text) => text.len() <= MAX_STRING_LEN,
                    Value::Number(_) | Value::Bool(_) => true,
                    _ => false,
                };
                if keep {
                    config.insert(key, value);
                }
            } else if !DROPPED_METRICS.contains(&key.as_str())
                && value.as_f64().is_some_and(f64::is_finite)
            {
                metrics.insert(key, value);
            }
        }

        let stem = name.strip_suffix(".json").unwrap_or(name);
        stored_reports.insert(stem.to_owned(), json!({ "config": config, "metrics": metrics }));
    }

    Ok(json!({
        "trigger": manifest.trigger,
        "destination": manifest.destination,
        "commit": {
            "sha": manifest.commit.sha,
            "committed_at": manifest
                .commit
                .committed_at
                .map(|at| at.with_timezone(&Utc).to_rfc3339_opts(SecondsFormat::Secs, true)),
        },
        "runner": {
            "label": manifest.runner.label,
            "cpus": manifest.runner.cpus,
            "memory_bytes": manifest.runner.memory_bytes,
        },
        "reports": stored_reports,
    }))
}

/// Parses and validates a test manifest from `repo` run `run_id`, uploaded as
/// the artifact of job `job_id`.
pub(super) fn parse_test_manifest(
    bytes: &[u8],
    repo: &str,
    run_id: i64,
    job_id: i64,
) -> Result<TestManifest, Rejection> {
    let manifest: TestManifest = serde_json::from_slice(bytes).map_err(|_| Rejection::Invalid)?;
    if !manifest.is_supported() {
        return Err(Rejection::Unsupported);
    }
    let github = manifest.github();
    if github.repository() != repo || github.run_id() != run_id || github.job_id() != job_id {
        return Err(Rejection::WrongRun);
    }
    let tests = manifest.tests();
    let mut seen = HashSet::new();
    let valid = github.run_attempt() >= 1
        && tests.len() <= MAX_TESTS
        && tests.iter().all(|test| {
            is_test_name(test.binary())
                && is_test_name(test.name())
                // Stored as `integer`; a larger value would fail the insert.
                && i32::try_from(test.duration_ms()).is_ok()
                && seen.insert((test.binary(), test.name()))
        });
    if !valid {
        return Err(Rejection::Invalid);
    }
    Ok(manifest)
}

/// Dependency audit manifest, schema version 1.
#[derive(Debug, Deserialize)]
pub(super) struct AuditManifest {
    schema_version: i32,
    kind: String,
    github: AuditJob,
    tool: AuditTool,
    summary: AuditSummary,
    findings: Vec<AuditFinding>,
}

/// GitHub identity of the job that ran the audit.
#[derive(Debug, Deserialize)]
struct AuditJob {
    repository: String,
    run_id: i64,
    run_attempt: i32,
    job_id: i64,
}

/// Audit tool and version.
#[derive(Debug, Deserialize)]
struct AuditTool {
    name: String,
    version: String,
}

/// Diagnostic counts of the audit, including advisories that `deny.toml`
/// ignores, which `cargo deny` reports as notes.
#[derive(Debug, Deserialize)]
struct AuditSummary {
    errors: u32,
    warnings: u32,
    notes: u32,
    helps: u32,
}

/// One advisory affecting one crate version.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub(super) struct AuditFinding {
    /// Advisory id, such as `RUSTSEC-2026-0435`.
    pub(super) advisory_id: String,
    /// `cargo deny` diagnostic code, such as `vulnerability` or
    /// `unmaintained`.
    pub(super) kind: String,
    /// Diagnostic severity: `error`, `warning`, `note` or `help`.
    pub(super) severity: String,
    /// Affected crate.
    pub(super) package: String,
    /// Affected crate version.
    pub(super) version: String,
    /// Advisory title, at most [`MAX_STRING_LEN`] characters.
    pub(super) title: String,
}

impl AuditManifest {
    /// Returns the run attempt that ran the audit.
    pub(super) fn run_attempt(&self) -> i32 {
        self.github.run_attempt
    }

    /// Returns the stored payload: the tool and the diagnostic counts.
    pub(super) fn payload(&self) -> Value {
        json!({
            "tool": self.tool.name,
            "tool_version": self.tool.version,
            "errors": self.summary.errors,
            "warnings": self.summary.warnings,
            "notes": self.summary.notes,
            "helps": self.summary.helps,
            "findings": self.findings.len(),
        })
    }

    /// Returns the findings, consuming the manifest.
    pub(super) fn into_findings(self) -> Vec<AuditFinding> {
        self.findings
    }
}

/// Parses and validates an audit manifest from `repo` run `run_id`, uploaded
/// as the artifact of job `job_id`.
pub(super) fn parse_audit_manifest(
    bytes: &[u8],
    repo: &str,
    run_id: i64,
    job_id: i64,
) -> Result<AuditManifest, Rejection> {
    let manifest: AuditManifest = serde_json::from_slice(bytes).map_err(|_| Rejection::Invalid)?;
    if manifest.kind != AUDIT_KIND || manifest.schema_version != AUDIT_SCHEMA_VERSION {
        return Err(Rejection::Unsupported);
    }
    let github = &manifest.github;
    if github.repository != repo || github.run_id != run_id || github.job_id != job_id {
        return Err(Rejection::WrongRun);
    }
    let mut seen = HashSet::new();
    let valid = github.run_attempt >= 1
        && manifest.tool.name == AUDIT_TOOL
        && is_audit_token(&manifest.tool.version, b"._-+")
        && manifest.findings.len() <= MAX_FINDINGS
        && manifest.findings.iter().all(|finding| {
            is_audit_token(&finding.advisory_id, b"-")
                && is_identifier(&finding.kind)
                && AUDIT_SEVERITIES.contains(&finding.severity.as_str())
                && is_audit_token(&finding.package, b"_-")
                && is_audit_token(&finding.version, b"._-+")
                && is_title(&finding.title)
                && seen.insert((&finding.advisory_id, &finding.package, &finding.version))
        });
    if !valid {
        return Err(Rejection::Invalid);
    }
    Ok(manifest)
}

/// Returns whether `value` is a short token of ASCII letters, digits and the
/// given punctuation, such as an advisory id, crate name or version.
fn is_audit_token(value: &str, punctuation: &[u8]) -> bool {
    !value.is_empty()
        && value.len() <= MAX_AUDIT_FIELD_LEN
        && value.bytes().all(|byte| byte.is_ascii_alphanumeric() || punctuation.contains(&byte))
}

/// Returns whether `value` is a non-empty single-line title of at most
/// [`MAX_STRING_LEN`] characters.
fn is_title(value: &str) -> bool {
    !value.is_empty()
        && value.chars().count() <= MAX_STRING_LEN
        && !value.chars().any(char::is_control)
}

/// Returns whether `value` is a plausible nextest binary id or Rust test name.
fn is_test_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_TEST_NAME_LEN
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b':' | b'/' | b'.' | b'-')
        })
}

/// Returns whether `value` is a short lowercase identifier.
fn is_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-' | b'.')
        })
}

/// Returns whether `value` is a full lowercase hex commit SHA.
fn is_commit_sha(value: &str) -> bool {
    value.len() == 40
        && value.bytes().all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[cfg(test)]
#[path = "manifest_test.rs"]
mod tests;
