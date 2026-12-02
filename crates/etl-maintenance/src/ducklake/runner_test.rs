use std::sync::Arc;

use tokio::sync::Semaphore;

use super::*;

fn metrics(
    active_data_files: i64,
    active_delete_files: i64,
    deleted_rows: i64,
) -> DuckLakeTableStorageMetrics {
    DuckLakeTableStorageMetrics {
        active_data_files,
        active_data_bytes: active_data_files.saturating_mul(10 * 1024 * 1024),
        small_data_files: 0,
        active_data_rows: 100,
        active_delete_files,
        deleted_rows,
    }
}

fn merge_metrics(
    active_data_files: i64,
    active_data_bytes: i64,
    small_data_files: i64,
) -> DuckLakeTableStorageMetrics {
    DuckLakeTableStorageMetrics {
        active_data_files,
        active_data_bytes,
        small_data_files,
        active_data_rows: 100,
        active_delete_files: 0,
        deleted_rows: 0,
    }
}

fn make_maintenance_test_executor() -> DuckDbMaintenanceExecutor {
    let manager = DuckLakeConnectionManager {
        setup_plan: Arc::new(DuckLakeSetupPlan::default()),
        disable_extension_autoload: cfg!(target_os = "linux"),
    };
    let pool = r2d2::Pool::builder()
        .max_size(1)
        .min_idle(Some(0))
        .connection_timeout(Duration::from_secs(1))
        .test_on_check_out(true)
        .error_handler(Box::new(r2d2::NopErrorHandler))
        .build(manager)
        .expect("failed to build maintenance test pool");

    DuckDbMaintenanceExecutor { pool: Arc::new(pool), blocking_slots: Arc::new(Semaphore::new(1)) }
}

/// Attaches one in-memory catalog for helper-table cleanup tests.
fn attach_lake_catalog(conn: &duckdb::Connection) {
    conn.execute_batch("attach ':memory:' as lake;").unwrap();
}

/// Counts every row in one helper table.
fn count_rows(conn: &duckdb::Connection, table_name: &str) -> i64 {
    let sql = format!("select count(*) from {}", ducklake_helper_table_name(table_name));
    conn.query_row(&sql, [], |row| row.get(0)).unwrap()
}

/// Counts helper rows belonging to one destination table.
fn count_rows_for_table(
    conn: &duckdb::Connection,
    helper_table_name: &str,
    table_name: &str,
) -> i64 {
    let sql = format!(
        "select count(*) from {} where table_name = {}",
        ducklake_helper_table_name(helper_table_name),
        quote_literal(table_name),
    );
    conn.query_row(&sql, [], |row| row.get(0)).unwrap()
}

/// Returns the retained applied-marker kind for one destination table.
fn retained_batch_kind(conn: &duckdb::Connection, table_name: &str) -> String {
    let sql = format!(
        "select batch_kind from {} where table_name = {}",
        ducklake_helper_table_name(APPLIED_BATCHES_TABLE),
        quote_literal(table_name),
    );
    conn.query_row(&sql, [], |row| row.get(0)).unwrap()
}

/// Completed copies retain one completion marker, while incomplete copies
/// retain their current per-batch markers.
#[test]
fn replay_helper_cleanup_keeps_only_useful_current_epoch_rows() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    attach_lake_catalog(&conn);
    conn.execute_batch(
        r#"create table lake."__etl_applied_table_batches" (
                 table_name varchar not null,
                 replay_epoch varchar,
                 batch_id varchar not null,
                 batch_kind varchar not null
               );
               create table lake."__etl_streaming_progress" (
                 table_name varchar not null,
                 replay_epoch varchar,
                 last_commit_lsn ubigint not null,
                 last_tx_ordinal ubigint not null,
                 updated_at timestamptz not null
               );
               insert into lake."__etl_applied_table_batches" values
                 ('public.users', 'current', 'drop-after-streaming', 'copy'),
                 ('public.users', 'old', 'drop-old', 'copy'),
                 ('public.users', null, 'drop-legacy', 'copy'),
                 ('public.products', 'current', 'drop-copy-current', 'copy'),
                 ('public.products', 'current', 'keep-copy-complete', 'copy_complete'),
                 ('public.products', 'old', 'drop-copy-old', 'copy'),
                 ('public.incomplete', 'current', 'keep-incomplete-copy', 'copy'),
                 ('public.orders', 'old', 'drop-unknown-table', 'copy');
               insert into lake."__etl_streaming_progress" values
                 ('public.users', 'current', 20, 1, current_timestamp),
                 ('public.users', 'current', 30, 0, current_timestamp),
                 ('public.users', 'current', 30, 2, current_timestamp),
                 ('public.users', 'old', 10, 0, current_timestamp),
                 ('public.users', null, 5, 0, current_timestamp),
                 ('public.orders', 'old', 999, 0, current_timestamp);"#,
    )
    .unwrap();

    let cleanup = cleanup_replay_helper_rows(
        &conn,
        &[
            DuckLakeReplayEpoch {
                table_name: "public.users".to_owned(),
                replay_epoch: "current".to_owned(),
            },
            DuckLakeReplayEpoch {
                table_name: "public.products".to_owned(),
                replay_epoch: "current".to_owned(),
            },
            DuckLakeReplayEpoch {
                table_name: "public.incomplete".to_owned(),
                replay_epoch: "current".to_owned(),
            },
        ],
        &[
            "public.users".to_owned(),
            "public.products".to_owned(),
            "public.incomplete".to_owned(),
            "public.orders".to_owned(),
        ],
        &[],
    )
    .unwrap();

    assert_eq!(
        cleanup,
        ReplayHelperCleanupOutcome {
            applied_batch_rows: 6,
            streaming_progress_rows: 5,
            ..ReplayHelperCleanupOutcome::default()
        }
    );
    assert_eq!(count_rows(&conn, APPLIED_BATCHES_TABLE), 2);
    assert_eq!(count_rows(&conn, STREAMING_PROGRESS_TABLE), 1);
    assert_eq!(count_rows_for_table(&conn, APPLIED_BATCHES_TABLE, "public.users"), 0);
    assert_eq!(count_rows_for_table(&conn, APPLIED_BATCHES_TABLE, "public.products"), 1);
    assert_eq!(count_rows_for_table(&conn, APPLIED_BATCHES_TABLE, "public.incomplete"), 1);
    assert_eq!(retained_batch_kind(&conn, "public.products"), "copy_complete");
    assert_eq!(retained_batch_kind(&conn, "public.incomplete"), "copy");
    let retained_progress: (u64, u64) = conn
        .query_row(
            r#"select last_commit_lsn, last_tx_ordinal
                   from lake."__etl_streaming_progress"
                   where table_name = 'public.users'"#,
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(retained_progress, (30, 2));
}

/// Legacy helper tables without epoch columns remain cleanable.
#[test]
fn replay_helper_cleanup_deletes_legacy_rows_when_helper_table_has_no_epoch_column() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    attach_lake_catalog(&conn);
    conn.execute_batch(
        r#"create table lake."__etl_applied_table_batches" (
                 table_name varchar not null,
                 batch_id varchar not null
               );
               insert into lake."__etl_applied_table_batches" values
                 ('public.users', 'drop-a'),
                 ('public.users', 'drop-b'),
                 ('public.orders', 'keep-other-table');"#,
    )
    .unwrap();

    let cleanup = cleanup_replay_helper_rows(
        &conn,
        &[DuckLakeReplayEpoch {
            table_name: "public.users".to_owned(),
            replay_epoch: "current".to_owned(),
        }],
        &[],
        &[],
    )
    .unwrap();

    assert_eq!(
        cleanup,
        ReplayHelperCleanupOutcome {
            applied_batch_rows: 2,
            streaming_progress_rows: 0,
            ..ReplayHelperCleanupOutcome::default()
        }
    );
    assert_eq!(count_rows(&conn, APPLIED_BATCHES_TABLE), 1);
}

/// One current streaming watermark is already minimal.
#[test]
fn replay_helper_cleanup_does_not_rewrite_one_current_progress_row() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    attach_lake_catalog(&conn);
    conn.execute_batch(
        r#"create table lake."__etl_streaming_progress" (
                 table_name varchar not null,
                 replay_epoch varchar,
                 last_commit_lsn ubigint not null,
                 last_tx_ordinal ubigint not null,
                 updated_at timestamptz not null
               );
               insert into lake."__etl_streaming_progress" values
                 ('public.users', 'current', 20, 1, current_timestamp);"#,
    )
    .unwrap();

    let cleanup = cleanup_replay_helper_rows(
        &conn,
        &[DuckLakeReplayEpoch {
            table_name: "public.users".to_owned(),
            replay_epoch: "current".to_owned(),
        }],
        &[],
        &[],
    )
    .unwrap();

    assert_eq!(cleanup, ReplayHelperCleanupOutcome::default());
    assert_eq!(count_rows(&conn, STREAMING_PROGRESS_TABLE), 1);
}

/// Legacy streaming progress is reduced to its greatest event position.
#[test]
fn replay_helper_cleanup_deduplicates_implicit_legacy_progress() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    attach_lake_catalog(&conn);
    conn.execute_batch(
        r#"create table lake."__etl_applied_table_batches" (
                 table_name varchar not null,
                 batch_id varchar not null
               );
               create table lake."__etl_streaming_progress" (
                 table_name varchar not null,
                 last_commit_lsn ubigint not null,
                 last_tx_ordinal ubigint not null,
                 updated_at timestamptz not null
               );
               insert into lake."__etl_applied_table_batches" values
                 ('public.users', 'drop-copy-a'),
                 ('public.users', 'drop-copy-b');
               insert into lake."__etl_streaming_progress" values
                 ('public.users', 20, 1, current_timestamp),
                 ('public.users', 30, 0, current_timestamp),
                 ('public.users', 30, 2, current_timestamp);"#,
    )
    .unwrap();

    let cleanup =
        cleanup_replay_helper_rows(&conn, &[], &["public.users".to_owned()], &[]).unwrap();

    assert_eq!(
        cleanup,
        ReplayHelperCleanupOutcome {
            applied_batch_rows: 2,
            streaming_progress_rows: 2,
            ..ReplayHelperCleanupOutcome::default()
        }
    );
    assert_eq!(count_rows(&conn, APPLIED_BATCHES_TABLE), 0);
    let retained_progress: (u64, u64) = conn
        .query_row(
            r#"select last_commit_lsn, last_tx_ordinal
                   from lake."__etl_streaming_progress""#,
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(retained_progress, (30, 2));
}

/// Pending replay transitions protect both committed and pending markers.
#[test]
fn replay_helper_cleanup_skips_tables_with_pending_epoch_transitions() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    attach_lake_catalog(&conn);
    conn.execute_batch(
        r#"create table lake."__etl_applied_table_batches" (
                 table_name varchar not null,
                 replay_epoch varchar,
                 batch_id varchar not null
               );
               create table lake."__etl_streaming_progress" (
                 table_name varchar not null,
                 replay_epoch varchar,
                 last_commit_lsn ubigint not null,
                 last_tx_ordinal ubigint not null,
                 updated_at timestamptz not null
               );
               insert into lake."__etl_applied_table_batches" values
                 ('public.users', 'current', 'keep-current'),
                 ('public.users', 'pending', 'keep-pending');
               insert into lake."__etl_streaming_progress" values
                 ('public.users', 'current', 20, 1, current_timestamp),
                 ('public.users', 'pending', 30, 2, current_timestamp);"#,
    )
    .unwrap();

    let cleanup = cleanup_replay_helper_rows(
        &conn,
        &[],
        &["public.users".to_owned()],
        &["public.users".to_owned()],
    )
    .unwrap();

    assert_eq!(cleanup, ReplayHelperCleanupOutcome::default());
    assert_eq!(count_rows(&conn, APPLIED_BATCHES_TABLE), 2);
    assert_eq!(count_rows(&conn, STREAMING_PROGRESS_TABLE), 2);
}

/// Maintenance accepts both supported formats without migrating existing
/// data.
#[test]
fn setup_creates_v1_1_and_preserves_existing_catalog_versions() {
    for (initial_version, expected_version) in
        [(None, "1.1"), (Some("1.0"), "1.0"), (Some("1.1"), "1.1")]
    {
        let temp = tempfile::TempDir::new().unwrap();
        let catalog_url = Url::from_file_path(temp.path().join("catalog.duckdb")).unwrap();
        let data_url = Url::from_directory_path(temp.path().join("data")).unwrap();
        let plan =
            build_setup_plan(&catalog_url, &data_url, None, None, &DuckLakeWriterConfig::default())
                .unwrap();
        let conn = duckdb::Connection::open_in_memory().unwrap();

        for step in plan.steps() {
            if step.label == "attach_catalog"
                && let Some(version) = initial_version
            {
                // Seed an existing catalog after loading the matching
                // extension.
                conn.execute_batch(&format!(
                    "attach {} as seed (data_path {}, ducklake_version {}); create table \
                     seed.items (id integer); insert into seed.items values (7); detach seed;",
                    quote_literal(&format!("ducklake:{}", catalog_url.as_str())),
                    quote_literal(data_url.as_str()),
                    quote_literal(version),
                ))
                .unwrap();
            }
            conn.execute_batch(&step.sql).unwrap();
        }

        let version: String = conn
            .query_row(
                &format!(
                    "select value from {LAKE_CATALOG}.options() where option_name = 'version'"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(version, expected_version);

        if initial_version.is_some() {
            let id: i32 = conn
                .query_row(&format!("select id from {LAKE_CATALOG}.items"), [], |row| row.get(0))
                .unwrap();
            assert_eq!(id, 7);
        } else {
            conn.execute_batch(&format!("create table {LAKE_CATALOG}.items (id integer)")).unwrap();
        }
        conn.execute_batch(&format!("insert into {LAKE_CATALOG}.items values (8)")).unwrap();
        let count: i64 = conn
            .query_row(&format!("select count(*) from {LAKE_CATALOG}.items"), [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, if initial_version.is_some() { 2 } else { 1 });
    }
}

/// Maintenance rejects an older catalog with a clear version mismatch
/// before it can migrate or operate on any metadata tables.
#[test]
fn setup_rejects_legacy_catalog_without_migrating() {
    let temp = tempfile::TempDir::new().unwrap();
    let catalog_path = temp.path().join("legacy.duckdb");
    let catalog_url = Url::from_file_path(&catalog_path).unwrap();
    let data_url = Url::from_directory_path(temp.path().join("data")).unwrap();
    {
        let metadata = duckdb::Connection::open(&catalog_path).unwrap();
        metadata
            .execute_batch(
                "create table ducklake_metadata (key varchar, value varchar); insert into \
                 ducklake_metadata values ('version', '0.3');",
            )
            .unwrap();
    }

    let plan =
        build_setup_plan(&catalog_url, &data_url, None, None, &DuckLakeWriterConfig::default())
            .unwrap();
    let conn = duckdb::Connection::open_in_memory().unwrap();
    let error = plan
        .steps()
        .iter()
        .find_map(|step| {
            conn.execute_batch(&step.sql)
                .err()
                .map(|error| DuckLakeConnectionError::setup_phase(step, error))
        })
        .unwrap();

    let message = error.to_string();
    assert!(message.contains("attach_catalog"));
    assert!(message.contains("catalog version is 0.3"));
    assert!(message.contains("requires version 1.1"));
    drop(conn);
    let metadata = duckdb::Connection::open(&catalog_path).unwrap();
    let version: String = metadata
        .query_row("select value from ducklake_metadata where key = 'version'", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(version, "0.3");
}

#[test]
fn build_setup_plan_configures_scoped_s3_secret() {
    let catalog_url = Url::parse("postgres://user:pass@host/db").unwrap();
    let data_url = Url::parse("s3://warehouse/tenant/").unwrap();
    let s3 = S3Config {
        access_key_id: "key".to_owned(),
        secret_access_key: "secret".to_owned(),
        region: "eu-west-3".to_owned(),
        endpoint: Some("storage.example.com/storage/v1/s3".to_owned()),
        url_style: "path".to_owned(),
        use_ssl: true,
    };
    let plan = build_setup_plan_with_strategy(
        &catalog_url,
        &data_url,
        Some(&s3),
        Some("ducklake"),
        &DuckLakeWriterConfig::default(),
        DuckDbExtensionStrategy::InstallFromRepository,
        None,
    )
    .unwrap();

    assert_eq!(plan.steps()[0].label, "validate_duckdb_version");
    duckdb::Connection::open_in_memory().unwrap().execute_batch(&plan.steps()[0].sql).unwrap();
    assert_eq!(plan.steps()[1].label, "load_extensions");
    assert!(plan.steps()[1].sql.contains("LOAD icu"));
    assert_eq!(plan.steps()[2].label, "configure_writer_session");
    assert_eq!(plan.steps()[2].sql, "SET preserve_insertion_order = false; SET TimeZone = 'UTC';");
    assert_eq!(plan.steps()[3].label, "configure_object_store");
    assert!(plan.steps()[3].sql.contains("CREATE OR REPLACE SECRET"));
    assert!(plan.steps()[3].sql.contains("PROVIDER config"));
    assert!(plan.steps()[3].sql.contains(&format!("SCOPE {}", quote_literal(data_url.as_str()))));
    assert!(plan.steps()[3].sql.contains("URL_COMPATIBILITY_MODE true"));
    assert!(plan.steps()[3].sql.contains("URL_STYLE 'path'"));
    assert!(plan.steps()[3].sql.contains("USE_SSL true"));
    assert!(plan.steps()[4].sql.contains("AUTOMATIC_MIGRATION false"));
    assert!(!plan.steps()[4].sql.contains("DUCKLAKE_VERSION"));
    assert!(plan.steps()[4].sql.contains("METADATA_CATALOG '__ducklake_metadata_lake'"));
    assert!(plan.steps()[5].sql.contains("'parquet_row_group_size_bytes', '128MiB'"));
    assert!(plan.steps()[5].sql.contains("'parquet_row_group_size', '2500000'"));
}

/// A non-attach step can still surface the catalog conninfo, so redaction
/// must not depend on the step.
#[test]
fn ducklake_connection_error_redacts_password_for_any_setup_step() {
    let step = DuckLakeSetupStep {
        label: "configure_parquet",
        sql: "CALL lake.set_option('parquet_compression', 'zstd');".to_owned(),
    };
    let error = duckdb::Error::DuckDBFailure(
        duckdb::ffi::Error::new(1),
        Some(
            "IO Error: Unable to connect to Postgres at \"host='localhost' password='secret'\""
                .to_owned(),
        ),
    );

    assert_eq!(
        DuckLakeConnectionError::setup_phase(&step, error).to_string(),
        "ducklake duckdb connection setup phase `configure_parquet` failed: IO Error: Unable to \
         connect to Postgres at \"host='localhost' password='[redacted]'\""
    );
}

/// DuckDB parser errors echo the failing statement, so redaction must
/// remove credentials from the setup SQL exactly as the plan builder
/// escapes them, including quotes and backslashes.
#[test]
fn setup_sql_echoed_in_errors_redacts_escaped_credentials() {
    // Each credential mixes a quote and a backslash between unique words.
    let password = r"alphapw'betapw\gammapw";
    let mut catalog_url = Url::parse("postgres://user@host/db").unwrap();
    catalog_url.set_password(Some(password)).unwrap();
    let s3 = S3Config {
        access_key_id: r"alphakey'betakey\gammakey".to_owned(),
        secret_access_key: r"alphasec'betasec\gammasec".to_owned(),
        region: "eu-west-3".to_owned(),
        endpoint: None,
        url_style: "path".to_owned(),
        use_ssl: true,
    };
    let plan = build_setup_plan_with_strategy(
        &catalog_url,
        &Url::parse("s3://warehouse/tenant/").unwrap(),
        Some(&s3),
        None,
        &DuckLakeWriterConfig::default(),
        DuckDbExtensionStrategy::InstallFromRepository,
        None,
    )
    .unwrap();
    let echoed_sql =
        plan.steps().iter().map(|step| step.sql.as_str()).collect::<Vec<_>>().join("\n");
    // Guards the test itself: the plan carries every credential word.
    for word in ["betapw", "gammapw", "betakey", "gammakey", "betasec", "gammasec"] {
        assert!(echoed_sql.contains(word));
    }

    let error = DuckLakeConnectionError::setup_phase(
        &plan.steps()[0],
        duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error::new(1),
            Some(format!("Parser Error: syntax error\n{echoed_sql}")),
        ),
    )
    .to_string();

    for word in [
        "alphapw", "betapw", "gammapw", "alphakey", "betakey", "gammakey", "alphasec", "betasec",
        "gammasec",
    ] {
        assert!(!error.contains(word), "{word}");
    }
}

#[test]
fn should_rewrite_preserves_file_count_threshold() {
    assert!(!should_rewrite(&metrics(39, 1, 50), 40));
    assert!(!should_rewrite(&metrics(40, 1, 50), 40));
    assert!(should_rewrite(&metrics(41, 0, 0), 40));
}

/// Small tables with mostly deleted rows must not wait for file-count
/// pressure.
#[test]
fn should_rewrite_heavily_deleted_small_tables() {
    assert!(should_rewrite(&metrics(1, 1, 98), 40));
    assert!(should_rewrite(&metrics(2, 2, 96), 40));
    assert!(should_rewrite(&metrics(1, 1, 100), 40));
}

/// Excludes tables below the deletion threshold or without materialized
/// rows.
#[test]
fn should_rewrite_respects_deleted_row_ratio_boundary() {
    assert!(!should_rewrite(&metrics(1, 1, 95), 40));
    assert!(!should_rewrite(&metrics(1, 0, 0), 40));
    assert!(!should_rewrite(&metrics(0, 1, 100), 40));

    let mut empty = metrics(1, 1, 100);
    empty.active_data_rows = 0;
    assert!(!should_rewrite(&empty, 40));
}

#[test]
fn should_merge_uses_small_file_pressure_or_target_size() {
    assert!(should_merge(&merge_metrics(2, 1_000_000_000, 1), Some(500_000_000)));
    assert!(should_merge(&merge_metrics(2, 800_000_000, 0), Some(500_000_000)));
    assert!(!should_merge(&merge_metrics(2, 1_000_000_000, 0), Some(500_000_000)));
    assert!(!should_merge(&merge_metrics(2, 800_000_000, 0), None));
    assert!(!should_merge(&merge_metrics(1, 100_000_000, 1), Some(500_000_000)));
}

#[test]
fn parse_size_bytes_supports_common_duckdb_size_units() {
    assert_eq!(parse_size_bytes("256MiB"), Some(268_435_456));
    assert_eq!(parse_size_bytes("128MiB"), Some(134_217_728));
    assert_eq!(parse_size_bytes("500MB"), Some(500_000_000));
    assert_eq!(parse_size_bytes("20 MiB"), Some(20 * 1024 * 1024));
    assert_eq!(parse_size_bytes("0.5GB"), Some(500_000_000));
    assert_eq!(parse_size_bytes("4096"), Some(4096));
    assert_eq!(parse_size_bytes("not-a-size"), None);
}

#[test]
fn outcome_reports_applied_work() {
    assert!(!DuckLakeMaintenanceOutcome::default().applied());
    assert!(
        DuckLakeMaintenanceOutcome {
            replay_helper_rows_deleted: 1,
            ..DuckLakeMaintenanceOutcome::default()
        }
        .applied()
    );
    assert!(
        DuckLakeMaintenanceOutcome {
            replay_helper_files_created: 1,
            ..DuckLakeMaintenanceOutcome::default()
        }
        .applied()
    );
    assert!(
        DuckLakeMaintenanceOutcome {
            replay_helper_tables_rewritten: 1,
            ..DuckLakeMaintenanceOutcome::default()
        }
        .applied()
    );
    assert!(
        DuckLakeMaintenanceOutcome {
            inline_flush_rows: 1,
            ..DuckLakeMaintenanceOutcome::default()
        }
        .applied()
    );
    assert!(
        DuckLakeMaintenanceOutcome {
            rewrite_data_files_tables: 1,
            ..DuckLakeMaintenanceOutcome::default()
        }
        .applied()
    );
    assert!(
        DuckLakeMaintenanceOutcome {
            expired_snapshots: 1,
            ..DuckLakeMaintenanceOutcome::default()
        }
        .applied()
    );
    assert!(
        DuckLakeMaintenanceOutcome { cleaned_up_files: 1, ..DuckLakeMaintenanceOutcome::default() }
            .applied()
    );
}

#[test]
fn cleanup_old_files_sql_uses_one_hour_retention() {
    assert_eq!(
        cleanup_old_files_sql(),
        "CALL ducklake_cleanup_old_files('lake', older_than => CAST(now() AS TIMESTAMP) - CAST('1 \
         hour' AS INTERVAL));"
    );
}

#[test]
fn catalog_conninfo_from_postgres_ipv6_url_uses_libpq_host_syntax() {
    let catalog_url = Url::parse(
        "postgres://postgres@[2406:da18:1d63:9b01:df66:7be6:5158:2151]:5432/postgres?\
         sslmode=prefer",
    )
    .unwrap();
    let conninfo = catalog_conninfo_from_url(&catalog_url).unwrap();
    let parsed = PgConfig::from_str(conninfo.strip_prefix("postgres:").unwrap()).unwrap();

    assert!(!conninfo.contains("[2406:da18"));
    assert_eq!(
        serialize_hosts(parsed.get_hosts()).unwrap(),
        "2406:da18:1d63:9b01:df66:7be6:5158:2151"
    );
    assert_eq!(parsed.get_ports(), &[5432]);
    assert_eq!(parsed.get_ssl_mode(), SslMode::Prefer);
}

/// Rejects unsafe or malformed intervals before maintenance starts.
#[tokio::test]
async fn validate_expire_snapshots_older_than_enforces_minimum_retention() {
    let executor = make_maintenance_test_executor();

    validate_expire_snapshots_older_than(&executor, "1 day").await.unwrap();
    validate_expire_snapshots_older_than(&executor, "7 days").await.unwrap();

    for older_than in [
        "0 seconds",
        "-1 day",
        "23 hours",
        "1 day -1 microsecond",
        // DuckDB compares years as 12 * 30 days: -360 + 361 = 1 day, exactly the old minimum.
        // Calendar subtraction instead moves the cutoff 4 or 5 days into the future.
        "-1 year 361 days",
        "",
        "not an interval",
    ] {
        let error = validate_expire_snapshots_older_than(&executor, older_than).await.unwrap_err();

        assert_eq!(error.kind(), ErrorKind::ConfigError);
        assert_eq!(
            error.description(),
            Some("DuckLake expire_snapshots_older_than configuration failed")
        );
    }
}

/// Passes the exact validated calendar cutoff, including fractional
/// seconds.
#[test]
fn expire_snapshots_uses_validated_cutoff() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "create macro now() as timestamp '2026-03-01 12:00:00.123456';
             create macro ducklake_expire_snapshots(catalog, older_than := null) as table
                 select older_than where older_than = timestamp '2026-02-01 12:00:00.123456';",
    )
    .unwrap();

    assert_eq!(expire_snapshots(&conn, "1 month").unwrap(), 1);
}

/// Rechecks calendar retention when expiration runs after initial
/// validation.
#[tokio::test]
async fn expire_snapshots_rechecks_retention_at_execution() {
    let executor = make_maintenance_test_executor();
    executor
        .run(|conn| {
            conn.execute_batch(
                "create macro now() as timestamp '2026-02-01 12:00:00';
                     create macro ducklake_expire_snapshots(catalog, older_than := null)
                         as table select older_than;",
            )
            .unwrap();
            Ok(())
        })
        .await
        .unwrap();

    validate_expire_snapshots_older_than(&executor, "1 month -29 days").await.unwrap();
    executor
        .run(|conn| {
            conn.execute_batch("create or replace macro now() as timestamp '2026-03-01 12:00:00';")
                .unwrap();
            Ok(())
        })
        .await
        .unwrap();

    let config = ExpireSnapshotsMaintenanceConfig {
        enabled: true,
        older_than: "1 month -29 days".to_owned(),
    };
    let mut outcome = DuckLakeMaintenanceOutcome::default();
    let error = run_expire_snapshots(&executor, &config, &mut outcome).await.unwrap_err();

    assert_eq!(error.kind(), ErrorKind::ConfigError);
    assert_eq!(outcome.expired_snapshots, 0);
}

/// Caller cancellation must not stop the watchdog while DuckDB is running.
#[tokio::test]
async fn cancelled_maintenance_caller_retains_watchdog() {
    let executor = make_maintenance_test_executor();
    let slots = Arc::clone(&executor.blocking_slots);
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let (interrupted_tx, interrupted_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        executor
            .run_with_timeout(Duration::from_secs(1), move |conn| {
                started_tx.send(()).unwrap();
                let result = conn.query_row(
                    "select count(*) from range(10000000) t1, range(1000000) t2",
                    [],
                    |row| row.get::<_, i64>(0),
                );
                interrupted_tx.send(result.is_err()).unwrap();
                Ok(())
            })
            .await
    });
    started_rx.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(tokio::time::timeout(Duration::from_secs(5), interrupted_rx).await.unwrap().unwrap());
    let _permit =
        tokio::time::timeout(Duration::from_secs(5), slots.acquire()).await.unwrap().unwrap();
}

#[tokio::test]
async fn maintenance_executor_timeout_releases_resources_for_follow_up_queries() {
    let executor = make_maintenance_test_executor();

    // Run a long DuckDB query so the watchdog's interrupt handle aborts it
    // at the deadline. This avoids racing `thread::sleep` against the
    // watchdog's scheduler time, which was flaky under CI load.
    let error = executor
        .run_with_timeout(Duration::from_millis(50), |conn| -> EtlResult<()> {
            let _ = conn.query_row("SELECT COUNT(*) FROM range(0, 10_000_000_000)", [], |row| {
                row.get::<_, i64>(0)
            });
            Ok(())
        })
        .await
        .expect_err("expected maintenance operation timeout");

    assert_eq!(error.kind(), ErrorKind::DestinationQueryFailed);
    assert_eq!(error.description(), Some("DuckLake maintenance blocking operation timed out"));
    assert!(
        error.detail().is_some_and(|detail| {
            detail.contains("stage=pool_checkout") || detail.contains("stage=query_execution")
        }),
        "unexpected error detail: {error:?}"
    );

    let value = executor
        .run_with_timeout(Duration::from_secs(1), |conn| -> EtlResult<i64> {
            conn.query_row("SELECT 1;", [], |row| row.get::<_, i64>(0)).map_err(|source| {
                etl_error!(
                    ErrorKind::DestinationQueryFailed,
                    "DuckLake maintenance timeout verification query failed",
                    source: RedactedDuckDbError::from(source)
                )
            })
        })
        .await
        .expect("expected follow-up query to succeed");

    assert_eq!(value, 1);
}
