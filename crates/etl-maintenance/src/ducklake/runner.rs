//! One-shot DuckLake maintenance execution.

use std::{
    collections::{BTreeMap, BTreeSet},
    env, fmt,
    path::{Path, PathBuf},
    process,
    str::FromStr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant as StdInstant},
};

use etl::{
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
};
use etl_config::{
    DUCKLAKE_CATALOG_ACQUIRE_TIMEOUT, ducklake_catalog_metadata_connect_options,
    libpq_ssl_cert_path, libpq_ssl_key_path, libpq_ssl_root_cert_path, libpq_tcp_host,
    shared::{
        DuckLakeTableName as DuckLakeMaintenanceTableName, DuckLakeWriterConfig,
        validate_ducklake_table_namespace,
    },
    validate_libpq_ssl_key_permissions,
};
use etl_postgres::tls;
use metrics::{gauge, histogram};
use pg_escape::{quote_identifier, quote_literal};
use sqlx::{AssertSqlSafe, postgres::PgPoolOptions};
use tokio::{
    sync::{Semaphore, oneshot},
    time::Instant,
};
use tokio_postgres::{
    Config as PgConfig,
    config::{Host, SslMode},
};
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, info, trace, warn};
use url::Url;

use crate::{
    coordination::report::{InlineFlushSummaries, InlineFlushSummary},
    ducklake::{
        DataFileRewriteReason, DuckLakeMetadataPool, RedactedDuckDbError,
        configure_parquet_settings_sql, duckdb_version_check_sql, namespace_version_check_sql,
        namespaced_tables_query, table_namespace_filter,
    },
};

const LAKE_CATALOG: &str = "lake";
const APPLIED_BATCHES_TABLE: &str = "__etl_applied_table_batches";
const STREAMING_PROGRESS_TABLE: &str = "__etl_streaming_progress";
const REPLAY_EPOCHS_TABLE: &str = "__etl_replay_epochs";
const REPLAY_EPOCH_COLUMN: &str = "replay_epoch";
/// Pending replay epoch column used while a table reset is incomplete.
const PENDING_REPLAY_EPOCH_COLUMN: &str = "pending_replay_epoch";
/// Batch-kind column used to distinguish copy completion markers.
const BATCH_KIND_COLUMN: &str = "batch_kind";
/// Batch kind written by the terminal table-copy barrier.
const COPY_COMPLETE_BATCH_KIND: &str = "copy_complete";
const LEGACY_REPLAY_EPOCH: &str = "__legacy__";
const ATTACH_DATA_INLINING_ROW_LIMIT: u64 = 10_000;
const DUCKDB_EXTENSION_ROOT_ENV_VAR: &str = "ETL_DUCKDB_EXTENSION_ROOT";
const CONTAINER_DUCKDB_EXTENSION_ROOT: &str = "/app/duckdb_extensions";
const DUCKDB_EXTENSION_VERSION: &str = "2.0.1";
const ICU_EXTENSION_FILE: &str = "icu.duckdb_extension";
const DUCKLAKE_EXTENSION_FILE: &str = "ducklake.duckdb_extension";
const HTTPFS_EXTENSION_FILE: &str = "httpfs.duckdb_extension";
const POSTGRES_SCANNER_EXTENSION_FILE: &str = "postgres_scanner.duckdb_extension";
const TARGET_FILE_SIZE_OPTION_NAME: &str = "target_file_size";
/// Minimum snapshot-retention interval accepted by the maintenance runner.
const MIN_EXPIRE_SNAPSHOTS_OLDER_THAN: &str = "1 day";
/// Minimum old-file cleanup grace window used by DuckLake cleanup.
const CLEANUP_OLD_FILES_OLDER_THAN: &str = "1 hour";
const PRESERVE_INSERTION_ORDER_OPTION_NAME: &str = "preserve_insertion_order";
const MAINTENANCE_QUERY_TIMEOUT: Duration = Duration::from_secs(6 * 60);
/// Helper-table repair timeout, leaving five minutes inside the default
/// thirty-minute maintenance job deadline.
const REPLAY_HELPER_MAINTENANCE_TIMEOUT: Duration = Duration::from_secs(25 * 60);
const MAINTENANCE_DUCKDB_POOL_SIZE: u32 = 1;
const BLOCKING_ABORT_GRACE: Duration = Duration::from_secs(30);
const DUCKDB_MAINTENANCE_OPERATION_KIND: &str = "maintenance";
const ETL_DUCKLAKE_INLINE_FLUSH_ROWS: &str = "etl_ducklake_inline_flush_rows";
const ETL_DUCKLAKE_INLINE_FLUSH_DURATION_SECONDS: &str =
    "etl_ducklake_inline_flush_duration_seconds";
const ETL_DUCKLAKE_TABLE_ACTIVE_INLINED_DATA_BYTES: &str =
    "etl_ducklake_table_active_inlined_data_bytes";
const RESULT_LABEL: &str = "result";
const TABLE_LABEL: &str = "table";
const SMALL_FILE_SIZE_BYTES: i64 = 5 * 1024 * 1024;

/// Current replay epoch for one destination table.
#[derive(Clone, Debug, Eq, PartialEq)]
struct DuckLakeReplayEpoch {
    table_name: String,
    replay_epoch: String,
}

/// Committed replay epochs and tables whose reset has not completed.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct DuckLakeReplayEpochState {
    current_epochs: Vec<DuckLakeReplayEpoch>,
    pending_table_names: BTreeSet<String>,
}

/// Work performed while maintaining ETL replay helper tables.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct ReplayHelperCleanupOutcome {
    applied_batch_rows: u64,
    streaming_progress_rows: u64,
    replay_helper_files_created: u64,
    replay_helper_tables_rewritten: u32,
}

/// Latest retained streaming watermark for one table and replay epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct StreamingProgressWatermark {
    last_commit_lsn: u64,
    last_tx_ordinal: u64,
}

/// Current streaming progress and total helper rows for one table.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct StreamingProgressRows {
    current: Option<StreamingProgressWatermark>,
    total_rows: u64,
}

/// Result of cleaning one table's streaming progress rows.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct StreamingProgressCleanupOutcome {
    current_exists: bool,
    deleted_rows: u64,
}

impl ReplayHelperCleanupOutcome {
    /// Returns the total number of helper rows removed.
    fn total_rows(self) -> u64 {
        self.applied_batch_rows.saturating_add(self.streaming_progress_rows)
    }
}

/// S3-compatible storage credentials for DuckDB's httpfs extension.
#[derive(Clone)]
pub struct S3Config {
    /// S3 access key id.
    pub access_key_id: String,
    /// S3 secret access key.
    pub secret_access_key: String,
    /// AWS region or equivalent.
    pub region: String,
    /// Optional S3-compatible endpoint.
    pub endpoint: Option<String>,
    /// S3 URL style.
    pub url_style: String,
    /// Whether to use HTTPS.
    pub use_ssl: bool,
}

impl fmt::Debug for S3Config {
    /// Formats storage options without access keys.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Config")
            .field("access_key_id", &"[redacted]")
            .field("secret_access_key", &"[redacted]")
            .field("region", &self.region)
            .field("endpoint", &self.endpoint)
            .field("url_style", &self.url_style)
            .field("use_ssl", &self.use_ssl)
            .finish()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct DuckLakeSetupStep {
    label: &'static str,
    sql: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct DuckLakeSetupPlan {
    steps: Vec<DuckLakeSetupStep>,
}

impl DuckLakeSetupPlan {
    fn steps(&self) -> &[DuckLakeSetupStep] {
        &self.steps
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DuckDbExtensionStrategy {
    VendoredLocal { platform_dir: &'static str },
    InstallFromRepository,
}

impl DuckDbExtensionStrategy {
    fn disables_autoload(self) -> bool {
        matches!(self, Self::VendoredLocal { .. })
    }
}

fn configure_writer_session_sql() -> String {
    // Calendar transforms of timestamptz must use the same timezone across
    // writers and maintenance, regardless of the host timezone selected
    // when ICU loads.
    format!("SET {PRESERVE_INSERTION_ORDER_OPTION_NAME} = false; SET TimeZone = 'UTC';")
}

fn maintenance_target_file_size_sql(target_file_size: &str) -> String {
    format!(
        "CALL ducklake_set_option({}, {}, {});",
        quote_literal(LAKE_CATALOG),
        quote_literal(TARGET_FILE_SIZE_OPTION_NAME),
        quote_literal(target_file_size),
    )
}

fn current_duckdb_extension_strategy() -> EtlResult<DuckDbExtensionStrategy> {
    duckdb_extension_strategy(
        env::consts::OS,
        env::consts::ARCH,
        env::var_os(DUCKDB_EXTENSION_ROOT_ENV_VAR).map(PathBuf::from),
        Path::new(CONTAINER_DUCKDB_EXTENSION_ROOT),
        &repo_vendored_extension_root(),
    )
}

fn duckdb_extension_strategy(
    os: &str,
    arch: &str,
    env_override: Option<PathBuf>,
    container_root: &Path,
    repo_root: &Path,
) -> EtlResult<DuckDbExtensionStrategy> {
    match os {
        "linux" => {
            let platform_dir = match arch {
                "x86_64" | "amd64" => "linux_amd64",
                "aarch64" | "arm64" => "linux_arm64",
                _ => {
                    return Err(etl_error!(
                        ErrorKind::ConfigError,
                        "Unsupported DuckDB extension platform",
                        format!(
                            "linux architecture `{arch}` is not supported for vendored DuckDB \
                             extensions"
                        )
                    ));
                }
            };

            if vendored_extension_dir(platform_dir, env_override, container_root, repo_root)?
                .is_some()
            {
                Ok(DuckDbExtensionStrategy::VendoredLocal { platform_dir })
            } else {
                Ok(DuckDbExtensionStrategy::InstallFromRepository)
            }
        }
        "macos" => {
            let platform_dir = match arch {
                "x86_64" | "amd64" => "osx_amd64",
                "aarch64" | "arm64" => "osx_arm64",
                _ => {
                    return Err(etl_error!(
                        ErrorKind::ConfigError,
                        "Unsupported DuckDB extension platform",
                        format!(
                            "macos architecture `{arch}` is not supported for vendored DuckDB \
                             extensions"
                        )
                    ));
                }
            };

            if vendored_extension_dir(platform_dir, env_override, container_root, repo_root)?
                .is_some()
            {
                Ok(DuckDbExtensionStrategy::VendoredLocal { platform_dir })
            } else {
                Ok(DuckDbExtensionStrategy::InstallFromRepository)
            }
        }
        "windows" => Ok(DuckDbExtensionStrategy::InstallFromRepository),
        _ => Err(etl_error!(
            ErrorKind::ConfigError,
            "Unsupported DuckDB extension platform",
            format!("operating system `{os}` is not supported for DuckDB extensions")
        )),
    }
}

fn repo_vendored_extension_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")))
        .join("vendor/duckdb/extensions")
}

fn vendored_extension_dir(
    platform_dir: &str,
    env_override: Option<PathBuf>,
    container_root: &Path,
    repo_root: &Path,
) -> EtlResult<Option<PathBuf>> {
    if let Some(root) = env_override {
        let directory = root.join(DUCKDB_EXTENSION_VERSION).join(platform_dir);
        ensure_vendored_extension_dir(&directory)?;
        return Ok(Some(directory));
    }

    for root in [container_root, repo_root] {
        let directory = root.join(DUCKDB_EXTENSION_VERSION).join(platform_dir);
        if !directory.exists() {
            continue;
        }
        ensure_vendored_extension_dir(&directory)?;
        return Ok(Some(directory));
    }

    Ok(None)
}

fn require_vendored_extension_dir(
    platform_dir: &str,
    env_override: Option<PathBuf>,
    container_root: &Path,
    repo_root: &Path,
) -> EtlResult<PathBuf> {
    vendored_extension_dir(platform_dir, env_override, container_root, repo_root)?.ok_or_else(
        || {
            etl_error!(
                ErrorKind::ConfigError,
                "Vendored DuckDB extensions not found",
                format!(
                    "expected vendored DuckDB extensions in one of: {}, {}",
                    container_root.join(DUCKDB_EXTENSION_VERSION).join(platform_dir).display(),
                    repo_root.join(DUCKDB_EXTENSION_VERSION).join(platform_dir).display()
                )
            )
        },
    )
}

fn ensure_vendored_extension_dir(directory: &Path) -> EtlResult<()> {
    let missing = [DUCKLAKE_EXTENSION_FILE, ICU_EXTENSION_FILE]
        .into_iter()
        .filter(|filename| !directory.join(filename).is_file())
        .collect::<Vec<_>>();

    if missing.is_empty() {
        Ok(())
    } else {
        Err(etl_error!(
            ErrorKind::ConfigError,
            "Vendored DuckDB extensions not found",
            format!("missing {} in `{}`", missing.join(", "), directory.display())
        ))
    }
}

fn vendored_extension_path(extension_dir: &Path, filename: &str) -> EtlResult<String> {
    extension_dir.join(filename).to_str().map(str::to_owned).ok_or_else(|| {
        etl_error!(
            ErrorKind::ConfigError,
            "Vendored DuckDB extension path contains non-utf8 characters",
            extension_dir.display().to_string()
        )
    })
}

fn catalog_conninfo_from_url(catalog_url: &Url) -> EtlResult<String> {
    match catalog_url.scheme() {
        "postgres" | "postgresql" => {}
        scheme => {
            return Err(etl_error!(
                ErrorKind::ConfigError,
                "Unsupported DuckLake catalog URL scheme",
                format!("catalog URL scheme `{scheme}` is not supported")
            ));
        }
    }

    let config = PgConfig::from_str(catalog_url.as_str()).map_err(|source| {
        etl_error!(
            ErrorKind::ConfigError,
            "Invalid DuckLake PostgreSQL catalog URL",
            source: source
        )
    })?;
    let explicit_query_options = explicit_query_options(catalog_url);
    reject_unsupported_query_options(&explicit_query_options)?;

    let mut parts = Vec::new();

    let hosts = serialize_hosts(config.get_hosts())?;
    if !hosts.is_empty() {
        push_conninfo_pair(&mut parts, "host", &hosts);
    }

    let hostaddrs = config
        .get_hostaddrs()
        .iter()
        .map(std::string::ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    if !hostaddrs.is_empty() {
        push_conninfo_pair(&mut parts, "hostaddr", &hostaddrs);
    }

    let ports = config
        .get_ports()
        .iter()
        .map(std::string::ToString::to_string)
        .collect::<Vec<_>>()
        .join(",");
    if !ports.is_empty() {
        push_conninfo_pair(&mut parts, "port", &ports);
    }

    if let Some(dbname) = config.get_dbname() {
        push_conninfo_pair(&mut parts, "dbname", dbname);
    }
    if let Some(user) = config.get_user() {
        push_conninfo_pair(&mut parts, "user", user);
    }
    if let Some(password) = config.get_password() {
        let password = std::str::from_utf8(password).map_err(|source| {
            etl_error!(
                ErrorKind::ConfigError,
                "DuckLake PostgreSQL catalog URL contains non-utf8 password",
                source: source
            )
        })?;
        push_conninfo_pair(&mut parts, "password", password);
    }
    if let Some(options) = config.get_options() {
        push_conninfo_pair(&mut parts, "options", options);
    }
    if let Some(application_name) = config.get_application_name() {
        push_conninfo_pair(&mut parts, "application_name", application_name);
    }

    let has_tls_client_cert =
        config.get_ssl_mode() != SslMode::Disable && config.get_ssl_cert().is_some();
    // PgConfig holds the file contents, but libpq expects filenames here.
    for (parameter, path) in [
        ("sslcert", libpq_ssl_cert_path(catalog_url)),
        ("sslkey", libpq_ssl_key_path(catalog_url)),
        ("sslrootcert", libpq_ssl_root_cert_path(catalog_url)),
    ] {
        if let Some(path) = path.map_err(|source| {
            etl_error!(
                ErrorKind::ConfigError,
                "Invalid DuckLake PostgreSQL catalog TLS filename",
                format!("parameter={parameter}"),
                source: source
            )
        })? {
            if parameter == "sslkey" && has_tls_client_cert {
                validate_libpq_ssl_key_permissions(Path::new(path.as_ref())).map_err(|source| {
                    etl_error!(
                        ErrorKind::ConfigError,
                        "Invalid DuckLake PostgreSQL catalog client key permissions",
                        source: source
                    )
                })?;
            }

            push_conninfo_pair(&mut parts, parameter, &path);
        }
    }

    if explicit_query_options.contains("sslmode") {
        parts.push(format!("sslmode={}", ssl_mode_to_str(config.get_ssl_mode())?));
    }

    if explicit_query_options.contains("connect_timeout")
        && let Some(connect_timeout) = config.get_connect_timeout()
    {
        parts.push(format!("connect_timeout={}", connect_timeout.as_secs()));
    }
    if explicit_query_options.contains("tcp_user_timeout")
        && let Some(tcp_user_timeout) = config.get_tcp_user_timeout()
    {
        parts.push(format!("tcp_user_timeout={}", tcp_user_timeout.as_millis()));
    }

    if explicit_query_options.contains("keepalives") {
        parts.push(format!("keepalives={}", if config.get_keepalives() { "1" } else { "0" }));
    }
    if explicit_query_options.contains("keepalives_idle") {
        parts.push(format!("keepalives_idle={}", config.get_keepalives_idle().as_secs()));
    }
    if explicit_query_options.contains("keepalives_interval")
        && let Some(keepalives_interval) = config.get_keepalives_interval()
    {
        parts.push(format!("keepalives_interval={}", keepalives_interval.as_secs()));
    }
    if explicit_query_options.contains("keepalives_retries")
        && let Some(keepalives_retries) = config.get_keepalives_retries()
    {
        parts.push(format!("keepalives_retries={keepalives_retries}"));
    }

    Ok(format!("postgres:{}", parts.join(" ")))
}

fn explicit_query_options(catalog_url: &Url) -> BTreeSet<String> {
    catalog_url.query_pairs().map(|(key, _)| key.into_owned()).collect()
}

fn reject_unsupported_query_options(explicit_query_options: &BTreeSet<String>) -> EtlResult<()> {
    let unsupported = [
        "channel_binding",
        "load_balance_hosts",
        "replication",
        "sslcert_inline",
        "sslkey_inline",
        "sslrootcert_inline",
        "target_session_attrs",
    ]
    .into_iter()
    .filter(|key| explicit_query_options.contains(*key))
    .collect::<Vec<_>>();

    if unsupported.is_empty() {
        Ok(())
    } else {
        Err(etl_error!(
            ErrorKind::ConfigError,
            "DuckLake PostgreSQL catalog URL uses unsupported query parameters",
            format!("unsupported parameters: {}", unsupported.join(", "))
        ))
    }
}

fn catalog_attach_target(catalog_url: &Url) -> EtlResult<String> {
    match catalog_url.scheme() {
        "file" => Ok(catalog_url.as_str().to_owned()),
        "postgres" | "postgresql" => catalog_conninfo_from_url(catalog_url),
        scheme => Err(etl_error!(
            ErrorKind::ConfigError,
            "Unsupported DuckLake catalog URL scheme",
            format!("catalog URL scheme `{scheme}` is not supported")
        )),
    }
}

fn serialize_hosts(hosts: &[Host]) -> EtlResult<String> {
    let mut values = Vec::with_capacity(hosts.len());
    for host in hosts {
        match host {
            Host::Tcp(host) => values.push(libpq_tcp_host(host).to_owned()),
            #[cfg(unix)]
            Host::Unix(path) => {
                let path = path.to_str().ok_or_else(|| {
                    etl_error!(
                        ErrorKind::ConfigError,
                        "DuckLake PostgreSQL catalog URL contains non-utf8 unix socket path"
                    )
                })?;
                values.push(path.to_owned());
            }
        }
    }

    Ok(values.join(","))
}

fn push_conninfo_pair(parts: &mut Vec<String>, key: &str, value: &str) {
    parts.push(format!("{key}={}", quote_libpq_conninfo_value(value)));
}

fn quote_libpq_conninfo_value(value: &str) -> String {
    let mut quoted = String::from("'");
    for ch in value.chars() {
        if matches!(ch, '\'' | '\\') {
            quoted.push('\\');
        }
        quoted.push(ch);
    }
    quoted.push('\'');
    quoted
}

fn ssl_mode_to_str(ssl_mode: SslMode) -> EtlResult<&'static str> {
    match ssl_mode {
        SslMode::Disable => Ok("disable"),
        SslMode::Prefer => Ok("prefer"),
        SslMode::Require => Ok("require"),
        SslMode::VerifyCa => Ok("verify-ca"),
        SslMode::VerifyFull => Ok("verify-full"),
        _ => Err(etl_error!(
            ErrorKind::ConfigError,
            "DuckLake PostgreSQL catalog URL uses an unsupported sslmode"
        )),
    }
}

fn validate_data_path(data_path: &Url) -> EtlResult<&str> {
    match data_path.scheme() {
        "file" | "s3" | "gs" => Ok(data_path.as_str()),
        scheme => Err(etl_error!(
            ErrorKind::ConfigError,
            "Unsupported DuckLake data URL scheme",
            format!("data URL scheme `{scheme}` is not supported")
        )),
    }
}

fn build_setup_plan(
    catalog_url: &Url,
    data_path: &Url,
    s3: Option<&S3Config>,
    metadata_schema: Option<&str>,
    writer_config: &DuckLakeWriterConfig,
) -> EtlResult<DuckLakeSetupPlan> {
    let strategy = current_duckdb_extension_strategy()?;
    let vendored_root = match strategy {
        DuckDbExtensionStrategy::VendoredLocal { platform_dir } => {
            Some(require_vendored_extension_dir(
                platform_dir,
                env::var_os(DUCKDB_EXTENSION_ROOT_ENV_VAR).map(PathBuf::from),
                Path::new(CONTAINER_DUCKDB_EXTENSION_ROOT),
                &repo_vendored_extension_root(),
            )?)
        }
        DuckDbExtensionStrategy::InstallFromRepository => None,
    };
    build_setup_plan_with_strategy(
        catalog_url,
        data_path,
        s3,
        metadata_schema,
        writer_config,
        strategy,
        vendored_root.as_deref(),
    )
}

fn build_setup_plan_with_strategy(
    catalog_url: &Url,
    data_path: &Url,
    s3: Option<&S3Config>,
    metadata_schema: Option<&str>,
    writer_config: &DuckLakeWriterConfig,
    strategy: DuckDbExtensionStrategy,
    vendored_root: Option<&Path>,
) -> EtlResult<DuckLakeSetupPlan> {
    let catalog_target = catalog_attach_target(catalog_url)?;
    let data_path = validate_data_path(data_path)?;

    let needs_postgres = matches!(catalog_url.scheme(), "postgres" | "postgresql");
    let needs_httpfs = matches!(data_path.split(':').next(), Some("s3" | "gs"));
    let lake_catalog = quote_identifier(LAKE_CATALOG);
    let mut steps = vec![DuckLakeSetupStep {
        label: "validate_duckdb_version",
        sql: duckdb_version_check_sql(DUCKDB_EXTENSION_VERSION),
    }];
    let mut secret_options = BTreeMap::from([
        ("KEY_ID", quote_literal(s3.map(|s| s.access_key_id.as_str()).unwrap_or_default())),
        ("REGION", quote_literal(s3.map(|s| s.region.as_str()).unwrap_or_default())),
        ("SECRET", quote_literal(s3.map(|s| s.secret_access_key.as_str()).unwrap_or_default())),
        ("SCOPE", quote_literal(data_path)),
        ("URL_COMPATIBILITY_MODE", "true".to_owned()),
        ("URL_STYLE", quote_literal(s3.map(|s| s.url_style.as_str()).unwrap_or_default())),
    ]);

    let extension_sql = match strategy {
        DuckDbExtensionStrategy::VendoredLocal { .. } => {
            let extension_root = vendored_root.ok_or_else(|| {
                etl_error!(
                    ErrorKind::ConfigError,
                    "Vendored DuckDB extensions not found",
                    "Missing vendored DuckDB extension root"
                )
            })?;
            let ducklake_extension =
                vendored_extension_path(extension_root, DUCKLAKE_EXTENSION_FILE)?;
            let icu_extension = vendored_extension_path(extension_root, ICU_EXTENSION_FILE)?;
            let mut sql = format!(
                "LOAD {}; LOAD {};",
                quote_literal(&ducklake_extension),
                quote_literal(&icu_extension),
            );
            if needs_postgres {
                let postgres_extension =
                    vendored_extension_path(extension_root, POSTGRES_SCANNER_EXTENSION_FILE)?;
                sql.push_str(&format!(" LOAD {};", quote_literal(&postgres_extension)));
            }
            if needs_httpfs {
                let httpfs_extension =
                    vendored_extension_path(extension_root, HTTPFS_EXTENSION_FILE)?;
                sql.push_str(&format!(" LOAD {};", quote_literal(&httpfs_extension)));
            }
            sql
        }
        DuckDbExtensionStrategy::InstallFromRepository => {
            let mut sql = String::from("INSTALL ducklake; LOAD ducklake; INSTALL icu; LOAD icu;");
            if needs_postgres {
                sql.push_str(" INSTALL postgres; LOAD postgres;");
            }
            if needs_httpfs {
                sql.push_str(" INSTALL httpfs; LOAD httpfs;");
            }
            sql
        }
    };
    steps.push(DuckLakeSetupStep { label: "load_extensions", sql: extension_sql });
    // TimeZone is registered by ICU, so session settings must follow extension
    // loading.
    steps.push(DuckLakeSetupStep {
        label: "configure_writer_session",
        sql: configure_writer_session_sql(),
    });

    if needs_httpfs && let Some(s3) = s3 {
        let secret_name = quote_identifier("ducklake_s3");
        if let Some(endpoint) = &s3.endpoint {
            secret_options.insert("ENDPOINT", quote_literal(endpoint));
        }

        let secret_body = secret_options
            .iter()
            .map(|(key, value)| format!("{key} {value}"))
            .collect::<Vec<_>>()
            .join(", ");

        steps.push(DuckLakeSetupStep {
            label: "configure_object_store",
            sql: format!(
                "SET enable_http_metadata_cache = true; SET parquet_metadata_cache = true; CREATE \
                 OR REPLACE SECRET {secret_name} (TYPE S3, PROVIDER config, {secret_body}, \
                 USE_SSL {});",
                if s3.use_ssl { "true" } else { "false" }
            ),
        });
    }
    let metadata_schema_clause = metadata_schema
        .map(|schema| format!(", METADATA_SCHEMA {}", quote_literal(schema)))
        .unwrap_or_default();

    // Preserve existing catalog versions while new catalogs use the extension's
    // default format. Expose the metadata catalog for schema discovery.
    steps.push(DuckLakeSetupStep {
        label: "attach_catalog",
        sql: format!(
            "ATTACH {} AS {lake_catalog} (DATA_PATH {}, DATA_INLINING_ROW_LIMIT {}, \
             AUTOMATIC_MIGRATION false, METADATA_CATALOG {}{metadata_schema_clause});",
            quote_literal(&format!("ducklake:{catalog_target}")),
            quote_literal(data_path),
            ATTACH_DATA_INLINING_ROW_LIMIT,
            quote_literal(&format!("__ducklake_metadata_{LAKE_CATALOG}")),
        ),
    });
    steps.push(DuckLakeSetupStep {
        label: "configure_parquet",
        sql: configure_parquet_settings_sql(LAKE_CATALOG, writer_config),
    });

    Ok(DuckLakeSetupPlan { steps })
}

#[derive(Debug, thiserror::Error)]
#[error("{message}")]
struct DuckLakeConnectionError {
    message: String,
}

impl DuckLakeConnectionError {
    fn setup_phase(step: &DuckLakeSetupStep, error: duckdb::Error) -> Self {
        // Any step can fail with the catalog conninfo in DuckDB's message.
        let error = RedactedDuckDbError::from(error);
        Self {
            message: format!(
                "ducklake duckdb connection setup phase `{}` failed: {error}",
                step.label
            ),
        }
    }

    fn validation(error: duckdb::Error) -> Self {
        let error = RedactedDuckDbError::from(error);
        Self { message: format!("DuckLake DuckDB connection validation failed: {error}") }
    }
}

fn remaining_ms_until(deadline: Instant) -> u64 {
    deadline.checked_duration_since(Instant::now()).unwrap_or(Duration::ZERO).as_millis() as u64
}

/// One DuckDB connection tracked by the maintenance pool.
struct ManagedDuckLakeConnection {
    conn: duckdb::Connection,
    broken: bool,
}

/// Async watchdog that interrupts one timed maintenance query when its deadline
/// expires.
struct DuckDbMaintenanceWatchdog {
    timeout: Duration,
    timed_out: Arc<AtomicBool>,
    interrupt_tx: Option<oneshot::Sender<Arc<duckdb::InterruptHandle>>>,
    done_tx: Option<oneshot::Sender<()>>,
    task: Option<AbortOnDropHandle<()>>,
}

impl DuckDbMaintenanceWatchdog {
    fn spawn(deadline: Instant, timeout: Duration) -> Self {
        let timed_out = Arc::new(AtomicBool::new(false));
        let timeout_flag = Arc::clone(&timed_out);
        let (interrupt_tx, interrupt_rx) = oneshot::channel::<Arc<duckdb::InterruptHandle>>();
        let (done_tx, done_rx) = oneshot::channel();
        let task = AbortOnDropHandle::new(tokio::spawn(async move {
            info!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                timeout_ms = timeout.as_millis() as u64,
                deadline_remaining_ms = remaining_ms_until(deadline),
                "ducklake maintenance query watchdog task started: operation_kind={}, \
                 timeout_ms={}, deadline_remaining_ms={}",
                DUCKDB_MAINTENANCE_OPERATION_KIND,
                timeout.as_millis(),
                remaining_ms_until(deadline)
            );
            let mut interrupt_rx = Box::pin(interrupt_rx);
            let mut done_rx = Box::pin(done_rx);
            let interrupt_handle = tokio::select! {
                biased;

                _ = &mut done_rx => {
                    info!(
                        operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                        "ducklake maintenance query watchdog finished before interrupt handle: \
                         operation_kind={}",
                        DUCKDB_MAINTENANCE_OPERATION_KIND
                    );
                    return;
                },

                result = &mut interrupt_rx => match result {
                    Ok(handle) => {
                        info!(
                            operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                            deadline_remaining_ms = remaining_ms_until(deadline),
                            "ducklake maintenance query watchdog received interrupt handle before \
                             deadline: operation_kind={}, deadline_remaining_ms={}",
                            DUCKDB_MAINTENANCE_OPERATION_KIND,
                            remaining_ms_until(deadline)
                        );
                        handle
                    },
                    Err(_) => {
                        warn!(
                            operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                            "ducklake maintenance query watchdog interrupt sender dropped before \
                             deadline: operation_kind={}",
                            DUCKDB_MAINTENANCE_OPERATION_KIND
                        );
                        return;
                    },
                },

                _ = tokio::time::sleep_until(deadline) => {
                    timeout_flag.store(true, Ordering::Relaxed);
                    warn!(
                        operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                        timeout_ms = timeout.as_millis() as u64,
                        "ducklake maintenance query watchdog deadline elapsed before interrupt \
                         handle: operation_kind={}, timeout_ms={}",
                        DUCKDB_MAINTENANCE_OPERATION_KIND,
                        timeout.as_millis()
                    );
                    tokio::select! {
                        biased;

                        _ = &mut done_rx => {
                            info!(
                                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                                "ducklake maintenance query watchdog received done after deadline \
                                 before interrupt handle: operation_kind={}",
                                DUCKDB_MAINTENANCE_OPERATION_KIND
                            );
                            return;
                        },

                        result = &mut interrupt_rx => match result {
                            Ok(handle) => {
                                warn!(
                                    operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                                    "ducklake maintenance query watchdog received interrupt handle \
                                     after deadline: operation_kind={}",
                                    DUCKDB_MAINTENANCE_OPERATION_KIND
                                );
                                handle
                            },
                            Err(_) => {
                                warn!(
                                    operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                                    "ducklake maintenance query watchdog interrupt sender dropped \
                                     after deadline: operation_kind={}",
                                    DUCKDB_MAINTENANCE_OPERATION_KIND
                                );
                                return;
                            },
                        },
                    }
                },
            };

            if timeout_flag.load(Ordering::Relaxed) {
                warn!(
                    operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                    "ducklake maintenance query watchdog calling interrupt after timeout: \
                     operation_kind={}",
                    DUCKDB_MAINTENANCE_OPERATION_KIND
                );
                interrupt_handle.interrupt();
                warn!(
                    operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                    "ducklake maintenance query watchdog interrupt returned after timeout: \
                     operation_kind={}",
                    DUCKDB_MAINTENANCE_OPERATION_KIND
                );
                return;
            }

            tokio::select! {
                biased;

                _ = &mut done_rx => {
                    info!(
                        operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                        deadline_remaining_ms = remaining_ms_until(deadline),
                        "ducklake maintenance query watchdog received done before deadline after \
                         interrupt handle: operation_kind={}, deadline_remaining_ms={}",
                        DUCKDB_MAINTENANCE_OPERATION_KIND,
                        remaining_ms_until(deadline)
                    );
                }

                _ = tokio::time::sleep_until(deadline) => {
                    timeout_flag.store(true, Ordering::Relaxed);
                    warn!(
                        operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                        timeout_ms = timeout.as_millis() as u64,
                        "ducklake maintenance query watchdog deadline elapsed after interrupt \
                         handle; calling interrupt: operation_kind={}, timeout_ms={}",
                        DUCKDB_MAINTENANCE_OPERATION_KIND,
                        timeout.as_millis()
                    );
                    interrupt_handle.interrupt();
                    warn!(
                        operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                        "ducklake maintenance query watchdog interrupt returned after \
                         handle/deadline path: operation_kind={}",
                        DUCKDB_MAINTENANCE_OPERATION_KIND
                    );
                }
            }
        }));

        Self {
            timeout,
            timed_out,
            interrupt_tx: Some(interrupt_tx),
            done_tx: Some(done_tx),
            task: Some(task),
        }
    }

    fn publish_interrupt_handle(&mut self, handle: Arc<duckdb::InterruptHandle>) {
        if let Some(interrupt_tx) = self.interrupt_tx.take() {
            info!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                timeout_ms = self.timeout.as_millis() as u64,
                "ducklake maintenance query watchdog publishing interrupt handle: \
                 operation_kind={}, timeout_ms={}",
                DUCKDB_MAINTENANCE_OPERATION_KIND,
                self.timeout.as_millis()
            );
            let _ = interrupt_tx.send(handle);
        } else {
            warn!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                "ducklake maintenance query watchdog interrupt handle publish skipped because \
                 sender is gone: operation_kind={}",
                DUCKDB_MAINTENANCE_OPERATION_KIND
            );
        }
    }

    fn finish(&mut self) {
        if let Some(done_tx) = self.done_tx.take() {
            info!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                timed_out = self.timed_out(),
                "ducklake maintenance query watchdog finish signal sent: operation_kind={}, \
                 timed_out={}",
                DUCKDB_MAINTENANCE_OPERATION_KIND,
                self.timed_out()
            );
            let _ = done_tx.send(());
        } else {
            warn!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                timed_out = self.timed_out(),
                "ducklake maintenance query watchdog finish skipped because sender is gone: \
                 operation_kind={}, timed_out={}",
                DUCKDB_MAINTENANCE_OPERATION_KIND,
                self.timed_out()
            );
        }
    }

    fn timed_out(&self) -> bool {
        self.timed_out.load(Ordering::Relaxed)
    }

    fn async_task_handle(&mut self) -> EtlResult<AbortOnDropHandle<()>> {
        self.task.take().ok_or_else(|| {
            etl_error!(
                ErrorKind::DestinationError,
                "Cannot get async task handle from DuckLake maintenance watchdog: task is None"
            )
        })
    }
}

fn duckdb_maintenance_timeout_error(timeout: Duration, stage: &'static str) -> EtlError {
    etl_error!(
        ErrorKind::DestinationQueryFailed,
        "DuckLake maintenance blocking operation timed out",
        format!(
            "operation_kind={}, stage={stage}, timeout_ms={}",
            DUCKDB_MAINTENANCE_OPERATION_KIND,
            timeout.as_millis()
        )
    )
}

fn abort_stuck_duckdb_maintenance_operation(timeout: Duration, abort_grace: Duration) -> ! {
    tracing::error!(
        operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
        timeout_ms = timeout.as_millis() as u64,
        abort_grace_ms = abort_grace.as_millis() as u64,
        "ducklake maintenance blocking operation did not return after interrupt grace; aborting \
         process: operation_kind={}, timeout_ms={}, abort_grace_ms={}",
        DUCKDB_MAINTENANCE_OPERATION_KIND,
        timeout.as_millis(),
        abort_grace.as_millis()
    );
    process::abort();
}

#[derive(Clone)]
struct DuckLakeConnectionManager {
    setup_plan: Arc<DuckLakeSetupPlan>,
    disable_extension_autoload: bool,
}

impl r2d2::ManageConnection for DuckLakeConnectionManager {
    type Connection = ManagedDuckLakeConnection;
    type Error = DuckLakeConnectionError;

    fn connect(&self) -> Result<ManagedDuckLakeConnection, DuckLakeConnectionError> {
        let conn = if self.disable_extension_autoload {
            duckdb::Connection::open_in_memory_with_flags(
                duckdb::Config::default()
                    .enable_autoload_extension(false)
                    .map_err(DuckLakeConnectionError::validation)?,
            )
            .map_err(DuckLakeConnectionError::validation)?
        } else {
            duckdb::Connection::open_in_memory().map_err(DuckLakeConnectionError::validation)?
        };
        for step in self.setup_plan.steps() {
            info!(phase = step.label, "starting ducklake duckdb connection setup phase");
            conn.execute_batch(&step.sql)
                .map_err(|error| DuckLakeConnectionError::setup_phase(step, error))?;
            info!(phase = step.label, "ducklake duckdb connection setup phase finished");
        }
        Ok(ManagedDuckLakeConnection { conn, broken: false })
    }

    fn is_valid(
        &self,
        conn: &mut ManagedDuckLakeConnection,
    ) -> Result<(), DuckLakeConnectionError> {
        conn.conn.execute_batch("SELECT 1").map_err(DuckLakeConnectionError::validation)
    }

    fn has_broken(&self, conn: &mut ManagedDuckLakeConnection) -> bool {
        conn.broken
    }
}

#[derive(Clone)]
struct DuckDbMaintenanceExecutor {
    pool: Arc<r2d2::Pool<DuckLakeConnectionManager>>,
    blocking_slots: Arc<Semaphore>,
}

impl DuckDbMaintenanceExecutor {
    async fn run<R, F>(&self, operation: F) -> EtlResult<R>
    where
        R: Send + 'static,
        F: FnOnce(&duckdb::Connection) -> EtlResult<R> + Send + 'static,
    {
        self.run_with_timeout(MAINTENANCE_QUERY_TIMEOUT, operation).await
    }

    async fn run_with_timeout<R, F>(&self, timeout: Duration, operation: F) -> EtlResult<R>
    where
        R: Send + 'static,
        F: FnOnce(&duckdb::Connection) -> EtlResult<R> + Send + 'static,
    {
        let pool = Arc::clone(&self.pool);
        let blocking_slots = Arc::clone(&self.blocking_slots);
        let deadline = Instant::now() + timeout;

        info!(
            operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
            timeout_ms = timeout.as_millis() as u64,
            abort_grace_ms = BLOCKING_ABORT_GRACE.as_millis() as u64,
            available_permits = blocking_slots.available_permits(),
            "ducklake maintenance blocking operation starting: operation_kind={}, timeout_ms={}, \
             abort_grace_ms={}, available_permits={}",
            DUCKDB_MAINTENANCE_OPERATION_KIND,
            timeout.as_millis(),
            BLOCKING_ABORT_GRACE.as_millis(),
            blocking_slots.available_permits()
        );

        let slot_wait_started = Instant::now();
        info!(
            operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
            deadline_remaining_ms = remaining_ms_until(deadline),
            available_permits = blocking_slots.available_permits(),
            "ducklake maintenance blocking operation waiting for semaphore slot: \
             operation_kind={}, deadline_remaining_ms={}, available_permits={}",
            DUCKDB_MAINTENANCE_OPERATION_KIND,
            remaining_ms_until(deadline),
            blocking_slots.available_permits()
        );
        let permit =
            match tokio::time::timeout_at(deadline, Arc::clone(&blocking_slots).acquire_owned())
                .await
            {
                Ok(Ok(permit)) => permit,
                Ok(Err(error)) => {
                    tracing::error!(
                        operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                        "ducklake maintenance blocking operation semaphore closed: \
                         operation_kind={}",
                        DUCKDB_MAINTENANCE_OPERATION_KIND
                    );
                    return Err(etl_error!(
                        ErrorKind::InvalidState,
                        "DuckLake maintenance blocking slot acquisition failed",
                        source: error
                    ));
                }
                Err(_) => {
                    warn!(
                        operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                        timeout_ms = timeout.as_millis() as u64,
                        slot_wait_ms = slot_wait_started.elapsed().as_millis() as u64,
                        "ducklake maintenance blocking operation timed out waiting for semaphore \
                         slot: operation_kind={}, timeout_ms={}, slot_wait_ms={}",
                        DUCKDB_MAINTENANCE_OPERATION_KIND,
                        timeout.as_millis(),
                        slot_wait_started.elapsed().as_millis()
                    );
                    return Err(duckdb_maintenance_timeout_error(timeout, "slot_wait"));
                }
            };
        trace!(
            wait_ms = slot_wait_started.elapsed().as_millis() as u64,
            "wait for ducklake maintenance blocking slot"
        );
        info!(
            operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
            slot_wait_ms = slot_wait_started.elapsed().as_millis() as u64,
            deadline_remaining_ms = remaining_ms_until(deadline),
            "ducklake maintenance blocking operation acquired semaphore slot: operation_kind={}, \
             slot_wait_ms={}, deadline_remaining_ms={}",
            DUCKDB_MAINTENANCE_OPERATION_KIND,
            slot_wait_started.elapsed().as_millis(),
            remaining_ms_until(deadline)
        );

        let mut watchdog = DuckDbMaintenanceWatchdog::spawn(deadline, timeout);
        let watchdog_task = watchdog.async_task_handle()?;
        let watchdog_timed_out = Arc::clone(&watchdog.timed_out);
        let abort_deadline = deadline + BLOCKING_ABORT_GRACE;

        // The blocking closure owns both guards: cancelling its async caller
        // must not disable native interruption or the hard deadline.
        let (blocking_done_tx, blocking_done_rx) = oneshot::channel::<()>();
        let abort_task = AbortOnDropHandle::new(tokio::spawn(async move {
            tokio::select! {
                biased;

                _ = blocking_done_rx => {}

                _ = tokio::time::sleep_until(abort_deadline) => {
                    abort_stuck_duckdb_maintenance_operation(timeout, BLOCKING_ABORT_GRACE);
                }
            }
        }));

        let blocking_work = move || -> EtlResult<R> {
            info!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                deadline_remaining_ms = remaining_ms_until(deadline),
                "ducklake maintenance blocking operation entered spawn_blocking task: \
                 operation_kind={}, deadline_remaining_ms={}",
                DUCKDB_MAINTENANCE_OPERATION_KIND,
                remaining_ms_until(deadline)
            );
            let _permit = permit;
            let checkout_timeout =
                deadline.checked_duration_since(Instant::now()).unwrap_or(Duration::ZERO);
            if checkout_timeout.is_zero() {
                warn!(
                    operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                    "ducklake maintenance blocking operation deadline reached before pool \
                     checkout: operation_kind={}",
                    DUCKDB_MAINTENANCE_OPERATION_KIND
                );
                return Err(duckdb_maintenance_timeout_error(timeout, "pool_checkout"));
            }

            let checkout_started = Instant::now();
            info!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                checkout_timeout_ms = checkout_timeout.as_millis() as u64,
                "ducklake maintenance blocking operation checking out pooled connection: \
                 operation_kind={}, checkout_timeout_ms={}",
                DUCKDB_MAINTENANCE_OPERATION_KIND,
                checkout_timeout.as_millis()
            );
            let mut pooled_conn = match pool.get_timeout(checkout_timeout) {
                Ok(pooled_conn) => pooled_conn,
                Err(error) if Instant::now() >= deadline => {
                    warn!(
                        operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                        checkout_wait_ms = checkout_started.elapsed().as_millis() as u64,
                        timeout_ms = timeout.as_millis() as u64,
                        error = %error,
                        "ducklake maintenance blocking operation timed out checking out pooled \
                         connection: operation_kind={}, checkout_wait_ms={}, timeout_ms={}, \
                         error={}",
                        DUCKDB_MAINTENANCE_OPERATION_KIND,
                        checkout_started.elapsed().as_millis(),
                        timeout.as_millis(),
                        error
                    );
                    return Err(duckdb_maintenance_timeout_error(timeout, "pool_checkout"));
                }
                Err(error) => {
                    warn!(
                        operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                        checkout_wait_ms = checkout_started.elapsed().as_millis() as u64,
                        error = %error,
                        "ducklake maintenance blocking operation failed checking out pooled \
                         connection: operation_kind={}, checkout_wait_ms={}, error={}",
                        DUCKDB_MAINTENANCE_OPERATION_KIND,
                        checkout_started.elapsed().as_millis(),
                        error
                    );
                    return Err(etl_error!(
                        ErrorKind::DestinationConnectionFailed,
                        "Failed to check out DuckLake maintenance connection",
                        source: error
                    ));
                }
            };
            trace!(
                wait_ms = checkout_started.elapsed().as_millis() as u64,
                "wait for ducklake maintenance pool checkout"
            );
            info!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                checkout_wait_ms = checkout_started.elapsed().as_millis() as u64,
                deadline_remaining_ms = remaining_ms_until(deadline),
                "ducklake maintenance blocking operation checked out pooled connection: \
                 operation_kind={}, checkout_wait_ms={}, deadline_remaining_ms={}",
                DUCKDB_MAINTENANCE_OPERATION_KIND,
                checkout_started.elapsed().as_millis(),
                remaining_ms_until(deadline)
            );

            let operation_timeout =
                deadline.checked_duration_since(Instant::now()).unwrap_or(Duration::ZERO);
            if operation_timeout.is_zero() {
                warn!(
                    operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                    "ducklake maintenance blocking operation deadline reached before query \
                     execution: operation_kind={}",
                    DUCKDB_MAINTENANCE_OPERATION_KIND
                );
                pooled_conn.broken = true;
                return Err(duckdb_maintenance_timeout_error(timeout, "query_execution"));
            }

            let interrupt_handle = pooled_conn.conn.interrupt_handle();
            info!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                operation_timeout_ms = operation_timeout.as_millis() as u64,
                "ducklake maintenance blocking operation publishing interrupt handle before query \
                 execution: operation_kind={}, operation_timeout_ms={}",
                DUCKDB_MAINTENANCE_OPERATION_KIND,
                operation_timeout.as_millis()
            );
            watchdog.publish_interrupt_handle(interrupt_handle);
            if watchdog.timed_out() {
                warn!(
                    operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                    "ducklake maintenance blocking operation timed out before query started; \
                     marking pooled connection broken: operation_kind={}",
                    DUCKDB_MAINTENANCE_OPERATION_KIND
                );
                pooled_conn.broken = true;
                return Err(duckdb_maintenance_timeout_error(timeout, "query_execution"));
            }

            let operation_started = Instant::now();
            info!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                deadline_remaining_ms = remaining_ms_until(deadline),
                "invoking duckdb maintenance blocking operation"
            );
            let res = operation(&pooled_conn.conn);
            let operation_duration_ms = operation_started.elapsed().as_millis() as u64;
            info!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                duration_ms = operation_duration_ms,
                timed_out = watchdog.timed_out(),
                result_is_error = res.is_err(),
                "duckdb maintenance blocking operation returned"
            );
            watchdog.finish();
            trace!(
                duration_ms = operation_duration_ms,
                "ducklake maintenance blocking operation finished"
            );
            if watchdog.timed_out() {
                warn!(
                    operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                    duration_ms = operation_duration_ms,
                    "ducklake maintenance blocking operation returned after timeout; marking \
                     pooled connection broken: operation_kind={}, duration_ms={}",
                    DUCKDB_MAINTENANCE_OPERATION_KIND,
                    operation_duration_ms
                );
                pooled_conn.broken = true;
                return Err(duckdb_maintenance_timeout_error(timeout, "query_execution"));
            }
            if res.is_err() {
                warn!(
                    operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                    duration_ms = operation_duration_ms,
                    "ducklake maintenance blocking operation returned error; marking pooled \
                     connection broken: operation_kind={}, duration_ms={}",
                    DUCKDB_MAINTENANCE_OPERATION_KIND,
                    operation_duration_ms
                );
                pooled_conn.broken = true;
            } else {
                info!(
                    operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                    duration_ms = operation_duration_ms,
                    "ducklake maintenance blocking operation returned success; pooled connection \
                     remains healthy: operation_kind={}, duration_ms={}",
                    DUCKDB_MAINTENANCE_OPERATION_KIND,
                    operation_duration_ms
                );
            }

            res
        };

        let blocking_task = AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
            let _blocking_done = blocking_done_tx;
            (blocking_work(), watchdog_task, abort_task)
        }));

        info!(
            operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
            abort_deadline_remaining_ms = remaining_ms_until(abort_deadline),
            "ducklake maintenance blocking operation waiting for supervised blocking task: \
             operation_kind={}, abort_deadline_remaining_ms={}",
            DUCKDB_MAINTENANCE_OPERATION_KIND,
            remaining_ms_until(abort_deadline)
        );
        let (blocking_result, watchdog_task, abort_task) =
            blocking_task.await.map_err(EtlError::from)?;

        match &blocking_result {
            Ok(_) => info!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                timed_out = watchdog_timed_out.load(Ordering::Relaxed),
                "ducklake maintenance blocking operation completed"
            ),
            Err(error) => warn!(
                operation_kind = DUCKDB_MAINTENANCE_OPERATION_KIND,
                timed_out = watchdog_timed_out.load(Ordering::Relaxed),
                error = %error,
                "ducklake maintenance blocking operation failed"
            ),
        }

        // Native work has returned, so failed operations can drop their
        // monitors.
        let result = blocking_result?;
        watchdog_task.await.map_err(EtlError::from)?;
        abort_task.await.map_err(EtlError::from)?;

        Ok(result)
    }
}

async fn build_warm_ducklake_pool(
    manager: DuckLakeConnectionManager,
) -> EtlResult<r2d2::Pool<DuckLakeConnectionManager>> {
    AbortOnDropHandle::new(tokio::task::spawn_blocking(move || -> EtlResult<_> {
        let pool = r2d2::Pool::builder()
            .max_size(MAINTENANCE_DUCKDB_POOL_SIZE)
            .min_idle(Some(0))
            .connection_timeout(Duration::from_secs(4 * 60))
            .test_on_check_out(true)
            .error_handler(Box::new(r2d2::NopErrorHandler))
            .build(manager)
            .map_err(|source| {
                etl_error!(
                    ErrorKind::DestinationConnectionFailed,
                    "Failed to build DuckLake maintenance connection pool",
                    source: source
                )
            })?;

        let mut warmed_connections = Vec::with_capacity(MAINTENANCE_DUCKDB_POOL_SIZE as usize);
        for _ in 0..MAINTENANCE_DUCKDB_POOL_SIZE {
            warmed_connections.push(pool.get().map_err(|source| {
                etl_error!(
                    ErrorKind::DestinationConnectionFailed,
                    "Failed to warm DuckLake maintenance connection pool",
                    source: source
                )
            })?);
        }
        drop(warmed_connections);

        trace!(
            pool_size = MAINTENANCE_DUCKDB_POOL_SIZE,
            "ducklake maintenance connection pool warmed"
        );
        Ok(pool)
    }))
    .await
    .map_err(EtlError::from)?
}

fn format_query_error_detail(sql: &str) -> String {
    let compact_sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    format!("sql: {compact_sql}")
}

/// Configuration for one external DuckLake maintenance run.
#[derive(Clone)]
pub struct DuckLakeMaintenanceConfig {
    /// Direct DuckLake PostgreSQL catalog URL used by maintenance writes.
    pub catalog_url: Url,
    /// Optional transaction-pooler URL for SQLx catalog metadata queries.
    pub catalog_pooler_url: Option<Url>,
    /// DuckLake data path.
    pub data_path: Url,
    /// Optional S3-compatible storage config.
    pub s3: Option<S3Config>,
    /// Optional DuckLake metadata schema.
    pub metadata_schema: Option<String>,
    /// Immutable source namespace; absent for existing flat destinations.
    /// ASCII letters must be lowercase, matching the destination configuration.
    pub table_namespace: Option<String>,
    /// DuckLake writer options shared with the replicator.
    pub writer_config: DuckLakeWriterConfig,
    /// Inline flush operation config.
    pub inline_flush: InlineFlushMaintenanceConfig,
    /// Merge-adjacent-files operation config.
    pub merge_adjacent_files: MergeAdjacentFilesMaintenanceConfig,
    /// Rewrite-data-files operation config.
    pub rewrite_data_files: RewriteDataFilesMaintenanceConfig,
    /// Snapshot-expiration operation config.
    pub expire_snapshots: ExpireSnapshotsMaintenanceConfig,
    /// Old-file cleanup operation config.
    pub cleanup_old_files: CleanupOldFilesMaintenanceConfig,
}

impl fmt::Debug for DuckLakeMaintenanceConfig {
    /// Omits catalog credentials and storage keys from debug reports.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckLakeMaintenanceConfig")
            .field("catalog_url", &"[redacted]")
            .field("catalog_pooler_url", &"[redacted]")
            .field("s3", &self.s3)
            .field("metadata_schema", &self.metadata_schema)
            .finish_non_exhaustive()
    }
}

/// Inline flush operation config.
#[derive(Clone, Copy, Debug)]
pub struct InlineFlushMaintenanceConfig {
    /// Whether inline flush is enabled.
    pub enabled: bool,
    /// Minimum pending inlined bytes before flushing a table.
    pub min_inlined_bytes: u64,
}

/// Merge-adjacent-files operation config.
#[derive(Clone, Debug)]
pub struct MergeAdjacentFilesMaintenanceConfig {
    /// Whether merge-adjacent-files is enabled.
    pub enabled: bool,
    /// Maximum compacted output files per table.
    pub max_compacted_files: u16,
    /// Maximum tables selected in one run.
    pub max_tables_per_run: u16,
    /// Target file size used during compaction.
    pub target_file_size: String,
}

/// Rewrite-data-files operation config.
#[derive(Clone, Copy, Debug)]
pub struct RewriteDataFilesMaintenanceConfig {
    /// Whether rewrite-data-files is enabled.
    pub enabled: bool,
    /// File-count threshold for rewrite; deletion pressure can also select a
    /// table.
    pub min_active_data_files: i64,
    /// Maximum tables selected in one run.
    pub max_tables_per_run: u16,
}

/// Snapshot-expiration operation config.
#[derive(Clone, Debug)]
pub struct ExpireSnapshotsMaintenanceConfig {
    /// Whether snapshot expiration is enabled.
    pub enabled: bool,
    /// Retention window passed to DuckLake.
    pub older_than: String,
}

/// Old-file cleanup operation config.
#[derive(Clone, Debug)]
pub struct CleanupOldFilesMaintenanceConfig {
    /// Whether old-file cleanup is enabled.
    pub enabled: bool,
}

/// Structured outcome for one external maintenance run.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct DuckLakeMaintenanceOutcome {
    /// Bounded successful inline-flush observations for durable job reporting.
    pub inline_flush_summaries: InlineFlushSummaries,
    /// Obsolete rows deleted from ETL replay helper tables.
    pub replay_helper_rows_deleted: u64,
    /// Files created while compacting ETL replay helper tables.
    pub replay_helper_files_created: u64,
    /// ETL replay helper tables passed to rewrite-data-files.
    pub replay_helper_tables_rewritten: u32,
    /// Tables whose inline data was flushed.
    pub inline_flush_tables: u32,
    /// Rows flushed from inlined storage.
    pub inline_flush_rows: u64,
    /// Tables passed to merge-adjacent-files.
    pub merge_adjacent_files_tables: u32,
    /// Files created by merge-adjacent-files.
    pub merge_adjacent_files_created: u64,
    /// Tables passed to rewrite-data-files.
    pub rewrite_data_files_tables: u32,
    /// Files created by rewrite-data-files.
    pub rewrite_data_files_created: u64,
    /// Snapshots expired by snapshot expiration.
    pub expired_snapshots: u64,
    /// Files removed by old-file cleanup.
    pub cleaned_up_files: u64,
}

impl DuckLakeMaintenanceOutcome {
    /// Returns whether any operation did work.
    pub fn applied(&self) -> bool {
        self.replay_helper_rows_deleted > 0
            || self.replay_helper_files_created > 0
            || self.replay_helper_tables_rewritten > 0
            || self.inline_flush_rows > 0
            || self.merge_adjacent_files_created > 0
            || self.rewrite_data_files_tables > 0
            || self.rewrite_data_files_created > 0
            || self.expired_snapshots > 0
            || self.cleaned_up_files > 0
    }
}

/// Runs one external DuckLake maintenance attempt.
pub async fn run_maintenance_once(
    config: DuckLakeMaintenanceConfig,
) -> EtlResult<DuckLakeMaintenanceOutcome> {
    validate_config(&config)?;
    let cleanup_old_files_enabled =
        config.cleanup_old_files.enabled || config.rewrite_data_files.enabled;

    info!(
        pool_size = MAINTENANCE_DUCKDB_POOL_SIZE,
        metadata_schema = config.metadata_schema.as_deref(),
        inline_flush_enabled = config.inline_flush.enabled,
        inline_flush_min_inlined_bytes = config.inline_flush.min_inlined_bytes,
        merge_adjacent_files_enabled = config.merge_adjacent_files.enabled,
        merge_adjacent_files_max_compacted_files = config.merge_adjacent_files.max_compacted_files,
        merge_adjacent_files_max_tables_per_run = config.merge_adjacent_files.max_tables_per_run,
        merge_adjacent_files_target_file_size = %config.merge_adjacent_files.target_file_size,
        rewrite_data_files_enabled = config.rewrite_data_files.enabled,
        rewrite_data_files_min_active_data_files = config.rewrite_data_files.min_active_data_files,
        rewrite_data_files_max_tables_per_run = config.rewrite_data_files.max_tables_per_run,
        expire_snapshots_enabled = config.expire_snapshots.enabled,
        expire_snapshots_older_than = %config.expire_snapshots.older_than,
        cleanup_old_files_enabled,
        cleanup_old_files_explicitly_enabled = config.cleanup_old_files.enabled,
        "ducklake external maintenance runner configured"
    );

    let duckdb = open_maintenance_executor(&config).await?;
    if config.expire_snapshots.enabled {
        validate_expire_snapshots_older_than(&duckdb, &config.expire_snapshots.older_than).await?;
    }
    if config.table_namespace.is_some() {
        duckdb
            .run(|conn| {
                conn.execute_batch(&namespace_version_check_sql(LAKE_CATALOG)).map_err(|source| {
                    etl_error!(
                        ErrorKind::ConfigError,
                        "DuckLake namespace requires catalog format 1.1",
                        source: RedactedDuckDbError::from(source)
                    )
                })
            })
            .await?;
    }

    let metadata_schema = match config.metadata_schema.clone() {
        Some(metadata_schema) => metadata_schema,
        None => resolve_metadata_schema(&duckdb).await?,
    };
    info!(
        metadata_schema = %metadata_schema,
        "ducklake external maintenance metadata schema resolved"
    );
    let metadata_options =
        ducklake_catalog_metadata_connect_options(&config.catalog_url).map_err(|source| {
            etl_error!(
                ErrorKind::ConfigError,
                "Invalid DuckLake PostgreSQL catalog URL",
                source: source
            )
        })?;
    let pool =
        PgPoolOptions::new().max_connections(1).acquire_timeout(DUCKLAKE_CATALOG_ACQUIRE_TIMEOUT);
    let direct_pg_pool = tls::connect_lazy(pool, metadata_options, "catalog_direct");
    let metadata_pg_pool =
        DuckLakeMetadataPool::new(direct_pg_pool, config.catalog_pooler_url.as_ref()).map_err(
            |source| {
                etl_error!(
                    ErrorKind::ConfigError,
                    "Invalid DuckLake PostgreSQL pooler URL",
                    source: source
                )
            },
        )?;
    let table_names = list_ducklake_tables(
        &metadata_pg_pool,
        &metadata_schema,
        config.table_namespace.as_deref(),
    )
    .await?;
    info!(
        table_count = table_names.len(),
        tables = ?table_names,
        "ducklake external maintenance discovered active tables"
    );
    let mut outcome = DuckLakeMaintenanceOutcome::default();

    let replay_helper_cleanup = run_replay_helper_cleanup(
        &duckdb,
        &metadata_pg_pool,
        &metadata_schema,
        &table_names,
        config.merge_adjacent_files.max_compacted_files,
        config.table_namespace.as_deref(),
    )
    .await?;
    outcome.replay_helper_rows_deleted = replay_helper_cleanup.total_rows();
    outcome.replay_helper_files_created = replay_helper_cleanup.replay_helper_files_created;
    outcome.replay_helper_tables_rewritten = replay_helper_cleanup.replay_helper_tables_rewritten;

    if config.inline_flush.enabled {
        run_inline_flush(
            &duckdb,
            &metadata_pg_pool,
            &metadata_schema,
            &table_names,
            config.inline_flush,
            &mut outcome,
        )
        .await?;
    }

    if config.merge_adjacent_files.enabled {
        run_merge_adjacent_files(
            &duckdb,
            &metadata_pg_pool,
            &metadata_schema,
            &table_names,
            &config.merge_adjacent_files,
            &mut outcome,
        )
        .await?;
    }

    if config.rewrite_data_files.enabled {
        merge_adjacent_files_for_rewrite(&duckdb).await?;
        run_rewrite_data_files(
            &duckdb,
            &metadata_pg_pool,
            &metadata_schema,
            &table_names,
            config.rewrite_data_files,
            &mut outcome,
        )
        .await?;
    }

    if config.expire_snapshots.enabled {
        run_expire_snapshots(&duckdb, &config.expire_snapshots, &mut outcome).await?;
    }

    if cleanup_old_files_enabled {
        run_cleanup_old_files(&duckdb, &mut outcome).await?;
    }

    info!(outcome = ?outcome, applied = outcome.applied(), "ducklake external maintenance completed");
    Ok(outcome)
}

/// Validates one maintenance runner config.
fn validate_config(config: &DuckLakeMaintenanceConfig) -> EtlResult<()> {
    validate_ducklake_table_namespace(config.table_namespace.as_deref()).map_err(|source| {
        etl_error!(ErrorKind::ConfigError, "Invalid DuckLake table namespace", source: source)
    })?;
    if !matches!(config.catalog_url.scheme(), "postgres" | "postgresql") {
        return Err(etl_error!(
            ErrorKind::ConfigError,
            "DuckLake external maintenance requires a PostgreSQL catalog",
            format!("unsupported catalog URL scheme `{}`", config.catalog_url.scheme())
        ));
    }
    Ok(())
}

/// Computes a snapshot-expiration timestamp and checks its actual retention.
///
/// The returned timestamp must be used directly for expiration because calendar
/// arithmetic can change an interval's effective retention between queries.
fn expire_snapshots_cutoff(conn: &duckdb::Connection, older_than: &str) -> EtlResult<String> {
    // Compare timestamps because interval ordering assumes every month has 30
    // days.
    let sql = format!(
        "select cast(cutoff as varchar), cutoff <= cast(now() as timestamp) - cast({} as \
         interval) from (select cast(now() as timestamp) - cast({} as interval) as cutoff);",
        quote_literal(MIN_EXPIRE_SNAPSHOTS_OLDER_THAN),
        quote_literal(older_than),
    );
    let (cutoff, retention_is_safe): (String, bool) =
        conn.query_row(&sql, [], |row| Ok((row.get(0)?, row.get(1)?))).map_err(|source| {
            etl_error!(
                ErrorKind::ConfigError,
                "DuckLake expire_snapshots_older_than configuration failed",
                format!("Invalid expire_snapshots_older_than value `{older_than}`"),
                source: RedactedDuckDbError::from(source)
            )
        })?;

    if retention_is_safe {
        return Ok(cutoff);
    }

    Err(etl_error!(
        ErrorKind::ConfigError,
        "DuckLake expire_snapshots_older_than configuration failed",
        format!(
            "Snapshot retention must be at least {}, got `{}`",
            MIN_EXPIRE_SNAPSHOTS_OLDER_THAN, older_than
        )
    ))
}

/// Validates the configured snapshot-retention interval on DuckDB.
async fn validate_expire_snapshots_older_than(
    duckdb: &DuckDbMaintenanceExecutor,
    older_than: &str,
) -> EtlResult<()> {
    let older_than = older_than.to_owned();
    duckdb.run(move |conn| expire_snapshots_cutoff(conn, &older_than).map(|_| ())).await
}

/// Opens initialized DuckDB connections for maintenance.
async fn open_maintenance_executor(
    config: &DuckLakeMaintenanceConfig,
) -> EtlResult<DuckDbMaintenanceExecutor> {
    let extension_strategy = current_duckdb_extension_strategy()?;
    let target_file_size = config.writer_config.target_file_size();
    info!(target_file_size, "opening ducklake external maintenance connection");
    let setup_plan = Arc::new(build_setup_plan(
        &config.catalog_url,
        &config.data_path,
        config.s3.as_ref(),
        config.metadata_schema.as_deref(),
        &config.writer_config,
    )?);
    let manager = DuckLakeConnectionManager {
        setup_plan,
        disable_extension_autoload: extension_strategy.disables_autoload(),
    };
    let pool = Arc::new(build_warm_ducklake_pool(manager).await?);
    let blocking_slots = Arc::new(Semaphore::new(MAINTENANCE_DUCKDB_POOL_SIZE as usize));
    let executor = DuckDbMaintenanceExecutor { pool, blocking_slots };
    let sql = maintenance_target_file_size_sql(target_file_size);
    executor
        .run(move |conn| {
            conn.execute_batch(&sql).map_err(|source| {
                etl_error!(
                    ErrorKind::DestinationQueryFailed,
                    "DuckLake target_file_size configuration failed",
                    format_query_error_detail(&sql),
                    source: RedactedDuckDbError::from(source)
                )
            })?;
            Ok(())
        })
        .await?;
    info!(target_file_size, "ducklake external maintenance connection ready");
    Ok(executor)
}

/// Resolves the hidden DuckLake metadata schema.
async fn resolve_metadata_schema(duckdb: &DuckDbMaintenanceExecutor) -> EtlResult<String> {
    duckdb.run(resolve_ducklake_metadata_schema_blocking).await
}

/// Lists active DuckLake table names from the metadata catalog.
async fn list_ducklake_tables(
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    table_namespace: Option<&str>,
) -> EtlResult<Vec<DuckLakeMaintenanceTableName>> {
    let sql = namespaced_tables_query(metadata_schema);
    let rows: Vec<(Option<String>, String, String)> = metadata_pg_pool
        .read("list_tables", (sql, table_namespace), |connection, (sql, table_namespace)| {
            Box::pin(
                sqlx::query_as(AssertSqlSafe(sql.as_str()))
                    .persistent(false)
                    .bind(*table_namespace)
                    .fetch_all(connection),
            )
        })
        .await
        .map_err(|source| {
            etl_error!(
                ErrorKind::DestinationQueryFailed,
                "DuckLake table list query failed",
                format!("metadata_schema={metadata_schema}"),
                source: source
            )
        })?;
    Ok(rows
        .into_iter()
        .map(|(namespace, schema_name, table_name)| {
            DuckLakeMaintenanceTableName::new(schema_name, table_name).with_namespace(namespace)
        })
        .collect())
}

/// Loads committed and pending replay epochs from the DuckLake metadata
/// catalog.
async fn load_replay_epoch_state(
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
) -> EtlResult<DuckLakeReplayEpochState> {
    if !postgres_metadata_table_exists(metadata_pg_pool, metadata_schema, REPLAY_EPOCHS_TABLE)
        .await?
    {
        debug!(
            metadata_schema,
            "ducklake replay epoch table is absent, skipping helper table cleanup"
        );
        return Ok(DuckLakeReplayEpochState::default());
    }

    let has_pending_replay_epoch = postgres_metadata_column_exists(
        metadata_pg_pool,
        metadata_schema,
        REPLAY_EPOCHS_TABLE,
        PENDING_REPLAY_EPOCH_COLUMN,
    )
    .await?;
    let pending_replay_epoch_expression = if has_pending_replay_epoch {
        quote_identifier(PENDING_REPLAY_EPOCH_COLUMN).into_owned()
    } else {
        "null::text".to_owned()
    };
    let sql = format!(
        "select table_name, replay_epoch, {pending_replay_epoch_expression} from {}.{} order by \
         table_name;",
        quote_identifier(metadata_schema),
        quote_identifier(REPLAY_EPOCHS_TABLE)
    );
    let rows: Vec<(String, String, Option<String>)> = metadata_pg_pool
        .read("replay_epochs", sql, |connection, sql| {
            Box::pin(
                sqlx::query_as(AssertSqlSafe(sql.as_str())).persistent(false).fetch_all(connection),
            )
        })
        .await
        .map_err(|source| {
            etl_error!(
                ErrorKind::DestinationQueryFailed,
                "DuckLake replay epoch query failed",
                format!("metadata_schema={metadata_schema}"),
                source: source
            )
        })?;

    let mut state = DuckLakeReplayEpochState::default();
    for (table_name, replay_epoch, pending_replay_epoch) in rows {
        if pending_replay_epoch.is_some() {
            state.pending_table_names.insert(table_name);
        } else {
            state.current_epochs.push(DuckLakeReplayEpoch { table_name, replay_epoch });
        }
    }

    Ok(state)
}

/// Returns whether one metadata table exists in the DuckLake PostgreSQL schema.
async fn postgres_metadata_table_exists(
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    table_name: &str,
) -> EtlResult<bool> {
    let exists: bool = metadata_pg_pool
        .read(
            "table_exists",
            (metadata_schema, table_name),
            |connection, (metadata_schema, table_name)| {
                Box::pin(
                    sqlx::query_scalar(
                        "select exists (
                             select 1
                             from information_schema.tables
                             where table_schema = $1 and table_name = $2
                         );",
                    )
                    .persistent(false)
                    .bind(*metadata_schema)
                    .bind(*table_name)
                    .fetch_one(connection),
                )
            },
        )
        .await
        .map_err(|source| {
            etl_error!(
                ErrorKind::DestinationQueryFailed,
                "DuckLake metadata table existence query failed",
                format!("metadata_schema={metadata_schema}, table_name={table_name}"),
                source: source
            )
        })?;

    Ok(exists)
}

/// Returns whether one metadata table contains a column.
async fn postgres_metadata_column_exists(
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    table_name: &str,
    column_name: &str,
) -> EtlResult<bool> {
    let column = (metadata_schema, table_name, column_name);
    let exists: bool = metadata_pg_pool
        .read("column_exists", column, |connection, &(metadata_schema, table_name, column_name)| {
            Box::pin(
                sqlx::query_scalar(
                    "select exists (
                         select 1
                         from information_schema.columns
                         where table_schema = $1 and table_name = $2 and column_name = $3
                     )",
                )
                .persistent(false)
                .bind(metadata_schema)
                .bind(table_name)
                .bind(column_name)
                .fetch_one(connection),
            )
        })
        .await
        .map_err(|source| {
            etl_error!(
                ErrorKind::DestinationQueryFailed,
                "DuckLake metadata column lookup failed",
                format!(
                    "metadata_schema={metadata_schema}, table_name={table_name}, column_name={column_name}"
                ),
                source: source
            )
        })?;

    Ok(exists)
}

/// Runs inline flush for tables that crossed the pending-inline threshold.
async fn run_inline_flush(
    duckdb: &DuckDbMaintenanceExecutor,
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    table_names: &[DuckLakeMaintenanceTableName],
    config: InlineFlushMaintenanceConfig,
    outcome: &mut DuckLakeMaintenanceOutcome,
) -> EtlResult<()> {
    info!(
        min_inlined_bytes = config.min_inlined_bytes,
        table_count = table_names.len(),
        "ducklake inline flush evaluation started"
    );
    let sampler =
        DuckLakePendingInlineSizeSampler::new(metadata_schema.to_owned(), metadata_pg_pool.clone());
    for table_name in table_names {
        let sizes = sampler.sample_table(table_name).await?;
        if sizes.inlined_bytes < config.min_inlined_bytes {
            info!(
                table = %table_name,
                inlined_bytes = sizes.inlined_bytes,
                min_inlined_bytes = config.min_inlined_bytes,
                "ducklake inline flush skipped below threshold"
            );
            continue;
        }
        info!(
            table = %table_name,
            inlined_bytes = sizes.inlined_bytes,
            min_inlined_bytes = config.min_inlined_bytes,
            "ducklake inline flush executing"
        );
        let table_name_for_query = table_name.clone();
        let observation = duckdb
            .run(move |conn| {
                flush_table_inlined_data_summary(
                    conn,
                    &table_name_for_query.schema_path(),
                    table_name_for_query.table(),
                )
            })
            .await?;
        let rows = observation.rows;
        let summary = if rows > 0 {
            &mut outcome.inline_flush_summaries.flushed
        } else {
            &mut outcome.inline_flush_summaries.noop
        };
        summary.count = summary.count.saturating_add(observation.count);
        summary.rows = summary.rows.saturating_add(rows);
        summary.duration_seconds += observation.duration_seconds;
        outcome.inline_flush_tables = outcome.inline_flush_tables.saturating_add(1);
        outcome.inline_flush_rows = outcome.inline_flush_rows.saturating_add(rows);
        info!(
            table = %table_name,
            rows,
            "ducklake inline flush completed"
        );
    }
    info!(
        inline_flush_tables = outcome.inline_flush_tables,
        inline_flush_rows = outcome.inline_flush_rows,
        "ducklake inline flush evaluation finished"
    );
    Ok(())
}

/// Runs bounded merge-adjacent-files on selected tables.
async fn run_merge_adjacent_files(
    duckdb: &DuckDbMaintenanceExecutor,
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    table_names: &[DuckLakeMaintenanceTableName],
    config: &MergeAdjacentFilesMaintenanceConfig,
    outcome: &mut DuckLakeMaintenanceOutcome,
) -> EtlResult<()> {
    info!(
        max_compacted_files = config.max_compacted_files,
        max_tables_per_run = config.max_tables_per_run,
        target_file_size = %config.target_file_size,
        table_count = table_names.len(),
        "ducklake merge-adjacent-files evaluation started"
    );
    let target_file_size_bytes = parse_size_bytes(&config.target_file_size);
    if target_file_size_bytes.is_none() {
        warn!(
            target_file_size = %config.target_file_size,
            "ducklake merge-adjacent-files target file size could not be parsed for selection; \
             falling back to small-file ratio"
        );
    }
    let selected = select_merge_tables(
        metadata_pg_pool,
        metadata_schema,
        table_names,
        target_file_size_bytes,
        config.max_tables_per_run,
    )
    .await?;
    info!(
        selected_tables = ?selected,
        selected_count = selected.len(),
        "ducklake merge-adjacent-files selected tables"
    );
    for table_name in selected {
        info!(
            table = %table_name,
            max_compacted_files = config.max_compacted_files,
            "ducklake merge-adjacent-files executing"
        );
        let table_name_for_query = table_name.clone();
        let max_compacted_files = config.max_compacted_files;
        let files_created = duckdb
            .run(move |conn| merge_adjacent_files(conn, &table_name_for_query, max_compacted_files))
            .await?;
        outcome.merge_adjacent_files_tables = outcome.merge_adjacent_files_tables.saturating_add(1);
        outcome.merge_adjacent_files_created =
            outcome.merge_adjacent_files_created.saturating_add(files_created);
        info!(
            table = %table_name,
            files_created,
            "ducklake merge-adjacent-files completed"
        );
    }
    Ok(())
}

/// Runs DuckLake's whole-lake adjacent-file merge before rewrite-data-files.
async fn merge_adjacent_files_for_rewrite(duckdb: &DuckDbMaintenanceExecutor) -> EtlResult<()> {
    let sql = format!("CALL ducklake_merge_adjacent_files({});", quote_literal(LAKE_CATALOG));
    info!(
        sql = %sql,
        "ducklake rewrite-triggered merge-adjacent-files executing"
    );
    duckdb
        .run(move |conn| {
            conn.execute_batch(&sql).map_err(|source| {
                etl_error!(
                    ErrorKind::DestinationQueryFailed,
                    "DuckLake rewrite-triggered merge adjacent files failed",
                    format_query_error_detail(&sql),
                    source: RedactedDuckDbError::from(source)
                )
            })?;
            Ok(())
        })
        .await?;
    info!("ducklake rewrite-triggered merge-adjacent-files completed");
    Ok(())
}

/// Runs bounded rewrite-data-files on selected tables.
async fn run_rewrite_data_files(
    duckdb: &DuckDbMaintenanceExecutor,
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    table_names: &[DuckLakeMaintenanceTableName],
    config: RewriteDataFilesMaintenanceConfig,
    outcome: &mut DuckLakeMaintenanceOutcome,
) -> EtlResult<()> {
    info!(
        min_active_data_files = config.min_active_data_files,
        max_tables_per_run = config.max_tables_per_run,
        table_count = table_names.len(),
        "ducklake rewrite-data-files evaluation started"
    );
    let selected = select_rewrite_tables(
        metadata_pg_pool,
        metadata_schema,
        table_names,
        config.min_active_data_files,
        config.max_tables_per_run,
    )
    .await?;
    info!(
        selected_tables = ?selected,
        selected_count = selected.len(),
        "ducklake rewrite-data-files selected tables"
    );
    for table_name in selected {
        info!(
            table = %table_name,
            "ducklake rewrite-data-files executing"
        );
        let table_name_for_query = table_name.clone();
        let files_created =
            duckdb.run(move |conn| rewrite_data_files(conn, &table_name_for_query)).await?;
        outcome.rewrite_data_files_tables = outcome.rewrite_data_files_tables.saturating_add(1);
        outcome.rewrite_data_files_created =
            outcome.rewrite_data_files_created.saturating_add(files_created);
        info!(
            table = %table_name,
            files_created,
            "ducklake rewrite-data-files completed"
        );
    }
    Ok(())
}

/// Runs DuckLake snapshot expiration.
async fn run_expire_snapshots(
    duckdb: &DuckDbMaintenanceExecutor,
    config: &ExpireSnapshotsMaintenanceConfig,
    outcome: &mut DuckLakeMaintenanceOutcome,
) -> EtlResult<()> {
    info!(
        older_than = %config.older_than,
        "ducklake expire-snapshots executing"
    );
    let older_than = config.older_than.clone();
    let expired_snapshots = duckdb.run(move |conn| expire_snapshots(conn, &older_than)).await?;
    outcome.expired_snapshots = outcome.expired_snapshots.saturating_add(expired_snapshots);
    info!(
        older_than = %config.older_than,
        expired_snapshots,
        "ducklake expire-snapshots completed"
    );
    Ok(())
}

/// Runs DuckLake old-file cleanup.
async fn run_cleanup_old_files(
    duckdb: &DuckDbMaintenanceExecutor,
    outcome: &mut DuckLakeMaintenanceOutcome,
) -> EtlResult<()> {
    info!(older_than = CLEANUP_OLD_FILES_OLDER_THAN, "ducklake cleanup-old-files executing");
    let cleaned_up_files = duckdb.run(cleanup_old_files).await?;
    outcome.cleaned_up_files = outcome.cleaned_up_files.saturating_add(cleaned_up_files);
    info!(
        older_than = CLEANUP_OLD_FILES_OLDER_THAN,
        cleaned_up_files, "ducklake cleanup-old-files completed"
    );
    Ok(())
}

/// Removes obsolete ETL helper rows and compacts helper tables on every run.
async fn run_replay_helper_cleanup(
    duckdb: &DuckDbMaintenanceExecutor,
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    table_names: &[DuckLakeMaintenanceTableName],
    max_compacted_files: u16,
    table_namespace: Option<&str>,
) -> EtlResult<ReplayHelperCleanupOutcome> {
    let mut replay_epoch_state = load_replay_epoch_state(metadata_pg_pool, metadata_schema).await?;
    replay_epoch_state.current_epochs.retain(|epoch| {
        DuckLakeMaintenanceTableName::replay_key_matches_namespace(
            &epoch.table_name,
            table_namespace,
        )
    });
    replay_epoch_state.pending_table_names.retain(|name| {
        DuckLakeMaintenanceTableName::replay_key_matches_namespace(name, table_namespace)
    });
    let current_epochs = replay_epoch_state.current_epochs;
    let pending_table_names: Vec<_> = replay_epoch_state.pending_table_names.into_iter().collect();
    let epoch_count = current_epochs.len();
    let pending_epoch_count = pending_table_names.len();
    let helper_tables: Vec<_> =
        table_names.iter().filter(|table_name| table_name.is_internal_helper()).cloned().collect();
    let active_table_ids: Vec<_> = table_names
        .iter()
        .filter(|table_name| !table_name.is_internal_helper())
        .map(DuckLakeMaintenanceTableName::id)
        .collect();
    let helper_table_count = helper_tables.len();
    let cleanup = duckdb
        .run_with_timeout(REPLAY_HELPER_MAINTENANCE_TIMEOUT, move |conn| {
            let mut cleanup = ReplayHelperCleanupOutcome::default();

            // Compact before inspecting helper rows. A catalog that has
            // accumulated thousands of tiny progress files can otherwise time
            // out while finding the latest watermark, preventing the very
            // maintenance needed to repair it.
            for table_name in &helper_tables {
                info!(table = %table_name, "ducklake etl helper table pre-cleanup compaction executing");
                let files_created =
                    merge_adjacent_files(conn, table_name, max_compacted_files)?;
                cleanup.replay_helper_files_created =
                    cleanup.replay_helper_files_created.saturating_add(files_created);
                rewrite_data_files(conn, table_name)?;
                cleanup.replay_helper_tables_rewritten =
                    cleanup.replay_helper_tables_rewritten.saturating_add(1);
                info!(table = %table_name, "ducklake etl helper table pre-cleanup compaction completed");
            }

            let row_cleanup = cleanup_replay_helper_rows(
                conn,
                &current_epochs,
                &active_table_ids,
                &pending_table_names,
            )?;
            cleanup.applied_batch_rows = row_cleanup.applied_batch_rows;
            cleanup.streaming_progress_rows = row_cleanup.streaming_progress_rows;

            // Materialize the cleanup deletes immediately so the next
            // maintenance or restart does not have to scan rows that are only
            // logically removed by delete files.
            if row_cleanup.total_rows() > 0 {
                for table_name in &helper_tables {
                    info!(table = %table_name, "ducklake etl helper table post-cleanup rewrite executing");
                    rewrite_data_files(conn, table_name)?;
                    info!(table = %table_name, "ducklake etl helper table post-cleanup rewrite completed");
                }
            }
            Ok(cleanup)
        })
        .await?;

    info!(
        epoch_count,
        pending_epoch_count,
        applied_batch_rows = cleanup.applied_batch_rows,
        streaming_progress_rows = cleanup.streaming_progress_rows,
        total_rows = cleanup.total_rows(),
        replay_helper_files_created = cleanup.replay_helper_files_created,
        replay_helper_tables_rewritten = cleanup.replay_helper_tables_rewritten,
        helper_table_count,
        "ducklake etl helper table maintenance completed"
    );

    Ok(cleanup)
}

/// Selects tables with small-file pressure for merge-adjacent-files.
async fn select_merge_tables(
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    table_names: &[DuckLakeMaintenanceTableName],
    target_file_size_bytes: Option<i64>,
    max_tables_per_run: u16,
) -> EtlResult<Vec<DuckLakeMaintenanceTableName>> {
    let max_tables_per_run = usize::from(max_tables_per_run);
    let mut selected = Vec::new();
    for table_name in table_names {
        if table_name.is_internal_helper() {
            info!(
                table = %table_name,
                "ducklake rewrite-data-files table skipped because it is internal etl metadata"
            );
            continue;
        }

        let metrics =
            query_table_storage_metrics(metadata_pg_pool, metadata_schema, table_name).await?;
        if should_merge(&metrics, target_file_size_bytes) {
            info!(
                table = %table_name,
                active_data_files = metrics.active_data_files,
                active_data_file_avg_size_bytes = metrics.average_data_file_size_bytes(),
                small_file_ratio = metrics.small_file_ratio(),
                target_file_size_bytes,
                "ducklake merge-adjacent-files table selected"
            );
            selected.push(table_name.clone());
        } else {
            info!(
                table = %table_name,
                active_data_files = metrics.active_data_files,
                active_data_file_avg_size_bytes = metrics.average_data_file_size_bytes(),
                small_file_ratio = metrics.small_file_ratio(),
                target_file_size_bytes,
                "ducklake merge-adjacent-files table skipped"
            );
        }
        if selected.len() >= max_tables_per_run {
            break;
        }
    }
    Ok(selected)
}

fn should_merge(
    metrics: &DuckLakeTableStorageMetrics,
    target_file_size_bytes: Option<i64>,
) -> bool {
    if metrics.active_data_files <= 1 {
        return false;
    }

    if metrics.small_file_ratio() > 0.0 {
        return true;
    }

    target_file_size_bytes.is_some_and(|target_file_size_bytes| {
        metrics.average_data_file_size_bytes() < target_file_size_bytes as f64
    })
}

/// Selects tables with delete pressure for rewrite-data-files.
async fn select_rewrite_tables(
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    table_names: &[DuckLakeMaintenanceTableName],
    min_active_data_files: i64,
    max_tables_per_run: u16,
) -> EtlResult<Vec<DuckLakeMaintenanceTableName>> {
    let max_tables_per_run = usize::from(max_tables_per_run);
    let mut selected = Vec::new();
    for table_name in table_names {
        if table_name.is_internal_helper() {
            info!(
                table = %table_name,
                "ducklake rewrite-data-files table skipped because it is internal etl metadata"
            );
            continue;
        }

        let metrics =
            query_table_storage_metrics(metadata_pg_pool, metadata_schema, table_name).await?;
        if should_rewrite(&metrics, min_active_data_files) {
            info!(
                table = %table_name,
                active_data_files = metrics.active_data_files,
                active_delete_files = metrics.active_delete_files,
                deleted_row_ratio = metrics.deleted_row_ratio(),
                min_active_data_files,
                "ducklake rewrite-data-files table selected"
            );
            selected.push(table_name.clone());
        } else {
            info!(
                table = %table_name,
                active_data_files = metrics.active_data_files,
                active_delete_files = metrics.active_delete_files,
                deleted_row_ratio = metrics.deleted_row_ratio(),
                min_active_data_files,
                "ducklake rewrite-data-files table skipped"
            );
        }
        if selected.len() >= max_tables_per_run {
            break;
        }
    }
    Ok(selected)
}

/// Returns whether a table should be rewritten.
fn should_rewrite(metrics: &DuckLakeTableStorageMetrics, min_active_data_files: i64) -> bool {
    DataFileRewriteReason::for_table(
        metrics.active_data_files,
        metrics.deleted_row_ratio(),
        min_active_data_files,
    )
    .is_some()
}

/// Returns the same observation used by the existing inline-flush metrics.
fn flush_table_inlined_data_summary(
    conn: &duckdb::Connection,
    schema_name: &str,
    table_name: &str,
) -> EtlResult<InlineFlushSummary> {
    let flush_started = StdInstant::now();
    let sql = format!(
        r#"SELECT COALESCE(SUM(rows_flushed), 0)
         FROM ducklake_flush_inlined_data({}, schema_name => {}, table_name => {});"#,
        quote_literal(LAKE_CATALOG),
        quote_literal(schema_name),
        quote_literal(table_name),
    );
    let rows_flushed: i64 = conn.query_row(&sql, [], |row| row.get(0)).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            "DuckLake inlined data flush failed",
            format_query_error_detail(&sql),
            source: RedactedDuckDbError::from(source)
        )
    })?;
    let rows_flushed = rows_flushed.max(0) as u64;
    let flush_result = if rows_flushed > 0 { "flushed" } else { "noop" };
    histogram!(
        ETL_DUCKLAKE_INLINE_FLUSH_ROWS,
        RESULT_LABEL => flush_result,
    )
    .record(rows_flushed as f64);
    let duration_seconds = flush_started.elapsed().as_secs_f64();
    histogram!(
        ETL_DUCKLAKE_INLINE_FLUSH_DURATION_SECONDS,
        RESULT_LABEL => flush_result,
    )
    .record(duration_seconds);

    if rows_flushed > 0 {
        debug!(
            table = %format!("{schema_name}.{table_name}"),
            rows_flushed,
            "ducklake inlined data flushed"
        );
    } else {
        debug!(
            table = %format!("{schema_name}.{table_name}"),
            "ducklake inlined data already flushed"
        );
    }
    Ok(InlineFlushSummary { count: 1, rows: rows_flushed, duration_seconds })
}

/// Flushes inlined user data for one table.
#[doc(hidden)]
pub fn flush_table_inlined_data(
    conn: &duckdb::Connection,
    schema_name: &str,
    table_name: &str,
) -> EtlResult<u64> {
    flush_table_inlined_data_summary(conn, schema_name, table_name).map(|summary| summary.rows)
}

/// Calls DuckLake merge-adjacent-files for one table.
fn merge_adjacent_files(
    conn: &duckdb::Connection,
    table_name: &DuckLakeMaintenanceTableName,
    max_compacted_files: u16,
) -> EtlResult<u64> {
    let sql = format!(
        "SELECT COALESCE(SUM(files_created), 0) FROM ducklake_merge_adjacent_files({}, {}, schema \
         => {}, max_compacted_files => {});",
        quote_literal(LAKE_CATALOG),
        quote_literal(table_name.table()),
        quote_literal(&table_name.schema_path()),
        max_compacted_files
    );
    count_maintenance_files(conn, &sql, "DuckLake merge adjacent files failed")
}

/// Calls DuckLake rewrite-data-files for one table.
fn rewrite_data_files(
    conn: &duckdb::Connection,
    table_name: &DuckLakeMaintenanceTableName,
) -> EtlResult<u64> {
    let sql = format!(
        "CALL ducklake_rewrite_data_files({}, {}, schema => {});",
        quote_literal(LAKE_CATALOG),
        quote_literal(table_name.table()),
        quote_literal(&table_name.schema_path())
    );
    conn.execute_batch(&sql).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            "DuckLake rewrite data files failed",
            format_query_error_detail(&sql),
            source: RedactedDuckDbError::from(source)
        )
    })?;
    Ok(0)
}

/// Calls DuckLake snapshot expiration.
fn expire_snapshots(conn: &duckdb::Connection, older_than: &str) -> EtlResult<u64> {
    let cutoff = expire_snapshots_cutoff(conn, older_than)?;
    let sql = format!(
        "call ducklake_expire_snapshots({}, older_than => cast({} as timestamp));",
        quote_literal(LAKE_CATALOG),
        quote_literal(&cutoff),
    );
    count_maintenance_rows(conn, &sql, "DuckLake expire snapshots failed")
}

/// Calls DuckLake old-file cleanup.
fn cleanup_old_files(conn: &duckdb::Connection) -> EtlResult<u64> {
    let sql = cleanup_old_files_sql();
    count_maintenance_rows(conn, &sql, "DuckLake cleanup old files failed")
}

/// Builds DuckLake old-file cleanup SQL.
fn cleanup_old_files_sql() -> String {
    format!(
        "CALL ducklake_cleanup_old_files({}, older_than => CAST(now() AS TIMESTAMP) - CAST({} AS \
         INTERVAL));",
        quote_literal(LAKE_CATALOG),
        quote_literal(CLEANUP_OLD_FILES_OLDER_THAN),
    )
}

/// Removes obsolete rows from all ETL replay helper tables.
fn cleanup_replay_helper_rows(
    conn: &duckdb::Connection,
    current_epochs: &[DuckLakeReplayEpoch],
    active_table_ids: &[String],
    pending_table_names: &[String],
) -> EtlResult<ReplayHelperCleanupOutcome> {
    let applied_batches_has_epoch = helper_table_replay_epoch_support(conn, APPLIED_BATCHES_TABLE)?;
    let streaming_progress_has_epoch =
        helper_table_replay_epoch_support(conn, STREAMING_PROGRESS_TABLE)?;
    if applied_batches_has_epoch.is_none() && streaming_progress_has_epoch.is_none() {
        return Ok(ReplayHelperCleanupOutcome::default());
    }
    let applied_batches_has_batch_kind = match applied_batches_has_epoch {
        Some(_) => {
            ducklake_helper_table_has_column(conn, APPLIED_BATCHES_TABLE, BATCH_KIND_COLUMN)?
        }
        None => false,
    };
    let current_epochs =
        load_replay_helper_current_epochs(current_epochs, active_table_ids, pending_table_names);
    if current_epochs.is_empty() {
        return Ok(ReplayHelperCleanupOutcome::default());
    }

    conn.execute_batch("begin transaction").map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            "DuckLake replay helper cleanup transaction failed to begin",
            source: RedactedDuckDbError::from(source)
        )
    })?;

    let result = (|| -> EtlResult<ReplayHelperCleanupOutcome> {
        let mut cleanup = ReplayHelperCleanupOutcome::default();
        for current_epoch in &current_epochs {
            let streaming_progress = match streaming_progress_has_epoch {
                Some(has_replay_epoch_column) => cleanup_streaming_progress_rows_for_table(
                    conn,
                    has_replay_epoch_column,
                    current_epoch,
                )?,
                None => StreamingProgressCleanupOutcome::default(),
            };
            cleanup.streaming_progress_rows =
                cleanup.streaming_progress_rows.saturating_add(streaming_progress.deleted_rows);

            if let Some(has_replay_epoch_column) = applied_batches_has_epoch {
                let copy_complete = if applied_batches_has_batch_kind {
                    copy_complete_marker_exists(conn, has_replay_epoch_column, current_epoch)?
                } else {
                    false
                };
                cleanup.applied_batch_rows = cleanup.applied_batch_rows.saturating_add(
                    cleanup_applied_batch_rows_for_table(
                        conn,
                        has_replay_epoch_column,
                        current_epoch,
                        streaming_progress.current_exists,
                        copy_complete,
                    )?,
                );
            }
        }
        Ok(cleanup)
    })();

    match result {
        Ok(cleanup) => {
            conn.execute_batch("commit").map_err(|source| {
                etl_error!(
                    ErrorKind::DestinationQueryFailed,
                    "DuckLake replay helper cleanup transaction failed to commit",
                    source: RedactedDuckDbError::from(source)
                )
            })?;
            Ok(cleanup)
        }
        Err(error) => {
            if let Err(rollback_error) = conn.execute_batch("rollback") {
                let rollback_error = RedactedDuckDbError::from(rollback_error);
                warn!(
                    error = %rollback_error,
                    "ducklake replay helper cleanup transaction failed to roll back"
                );
            }
            Err(error)
        }
    }
}

/// Returns replay epoch support for an existing helper table.
fn helper_table_replay_epoch_support(
    conn: &duckdb::Connection,
    helper_table_name: &str,
) -> EtlResult<Option<bool>> {
    if !ducklake_helper_table_exists(conn, helper_table_name)? {
        debug!(
            helper_table = helper_table_name,
            "ducklake replay helper cleanup skipped missing helper table"
        );
        return Ok(None);
    }

    ducklake_helper_table_has_column(conn, helper_table_name, REPLAY_EPOCH_COLUMN).map(Some)
}

/// Adds implicit legacy epochs for helper rows without explicit epoch metadata.
fn load_replay_helper_current_epochs(
    current_epochs: &[DuckLakeReplayEpoch],
    active_table_ids: &[String],
    pending_table_names: &[String],
) -> Vec<DuckLakeReplayEpoch> {
    let pending_table_names: BTreeSet<_> = pending_table_names.iter().map(String::as_str).collect();
    let mut epochs: BTreeMap<_, _> = current_epochs
        .iter()
        .filter(|epoch| !pending_table_names.contains(epoch.table_name.as_str()))
        .map(|epoch| (epoch.table_name.clone(), epoch.replay_epoch.clone()))
        .collect();
    for table_name in active_table_ids {
        if pending_table_names.contains(table_name.as_str()) {
            continue;
        }
        epochs.entry(table_name.clone()).or_insert_with(|| LEGACY_REPLAY_EPOCH.to_owned());
    }

    epochs
        .into_iter()
        .map(|(table_name, replay_epoch)| DuckLakeReplayEpoch { table_name, replay_epoch })
        .collect()
}

/// Removes obsolete streaming progress and returns the retained watermark.
fn cleanup_streaming_progress_rows_for_table(
    conn: &duckdb::Connection,
    has_replay_epoch_column: bool,
    current_epoch: &DuckLakeReplayEpoch,
) -> EtlResult<StreamingProgressCleanupOutcome> {
    let progress = read_streaming_progress_rows(conn, has_replay_epoch_column, current_epoch)?;
    if progress.total_rows == 0 {
        return Ok(StreamingProgressCleanupOutcome::default());
    }
    if progress.total_rows == 1 && progress.current.is_some() {
        return Ok(StreamingProgressCleanupOutcome { current_exists: true, deleted_rows: 0 });
    }

    delete_all_replay_helper_rows_for_table(
        conn,
        STREAMING_PROGRESS_TABLE,
        &current_epoch.table_name,
    )?;
    if let Some(current) = progress.current {
        insert_streaming_progress_watermark(conn, has_replay_epoch_column, current_epoch, current)?;
    }

    Ok(StreamingProgressCleanupOutcome {
        current_exists: progress.current.is_some(),
        deleted_rows: progress.total_rows.saturating_sub(u64::from(progress.current.is_some())),
    })
}

/// Reads the latest current-epoch watermark and total rows for one table.
fn read_streaming_progress_rows(
    conn: &duckdb::Connection,
    has_replay_epoch_column: bool,
    current_epoch: &DuckLakeReplayEpoch,
) -> EtlResult<StreamingProgressRows> {
    let helper_table = ducklake_helper_table_name(STREAMING_PROGRESS_TABLE);
    let epoch_expression = if has_replay_epoch_column {
        format!(
            "coalesce({}, {}) = {}",
            quote_identifier(REPLAY_EPOCH_COLUMN),
            quote_literal(LEGACY_REPLAY_EPOCH),
            quote_literal(&current_epoch.replay_epoch),
        )
    } else if current_epoch.replay_epoch == LEGACY_REPLAY_EPOCH {
        "true".to_owned()
    } else {
        "false".to_owned()
    };
    let sql = format!(
        "select last_commit_lsn, last_tx_ordinal, {epoch_expression} as is_current, count(*) over \
         () as total_rows from {helper_table} where table_name = {} order by is_current desc, \
         last_commit_lsn desc, last_tx_ordinal desc limit 1;",
        quote_literal(&current_epoch.table_name),
    );
    let mut statement = conn.prepare(&sql).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            "DuckLake streaming progress cleanup query preparation failed",
            format_query_error_detail(&sql),
            source: RedactedDuckDbError::from(source)
        )
    })?;
    let mut rows = statement.query([]).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            "DuckLake streaming progress cleanup query failed",
            format_query_error_detail(&sql),
            source: RedactedDuckDbError::from(source)
        )
    })?;
    let Some(row) = rows.next().map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            "DuckLake streaming progress cleanup row fetch failed",
            format_query_error_detail(&sql),
            source: RedactedDuckDbError::from(source)
        )
    })?
    else {
        return Ok(StreamingProgressRows::default());
    };

    let is_current: bool = row.get(2).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            "DuckLake streaming progress cleanup epoch read failed",
            format_query_error_detail(&sql),
            source: RedactedDuckDbError::from(source)
        )
    })?;
    let total_rows: u64 = row.get(3).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            "DuckLake streaming progress cleanup row count read failed",
            format_query_error_detail(&sql),
            source: RedactedDuckDbError::from(source)
        )
    })?;
    let current = if is_current {
        Some(StreamingProgressWatermark {
            last_commit_lsn: row.get(0).map_err(|source| {
                etl_error!(
                    ErrorKind::DestinationQueryFailed,
                    "DuckLake streaming progress cleanup commit lsn read failed",
                    format_query_error_detail(&sql),
                    source: RedactedDuckDbError::from(source)
                )
            })?,
            last_tx_ordinal: row.get(1).map_err(|source| {
                etl_error!(
                    ErrorKind::DestinationQueryFailed,
                    "DuckLake streaming progress cleanup tx ordinal read failed",
                    format_query_error_detail(&sql),
                    source: RedactedDuckDbError::from(source)
                )
            })?,
        })
    } else {
        None
    };

    Ok(StreamingProgressRows { current, total_rows })
}

/// Inserts one retained current-epoch streaming watermark.
fn insert_streaming_progress_watermark(
    conn: &duckdb::Connection,
    has_replay_epoch_column: bool,
    current_epoch: &DuckLakeReplayEpoch,
    progress: StreamingProgressWatermark,
) -> EtlResult<()> {
    let helper_table = ducklake_helper_table_name(STREAMING_PROGRESS_TABLE);
    let sql = if has_replay_epoch_column {
        format!(
            "insert into {helper_table} (table_name, replay_epoch, last_commit_lsn, \
             last_tx_ordinal, updated_at) values ({}, {}, {}, {}, current_timestamp);",
            quote_literal(&current_epoch.table_name),
            quote_literal(&current_epoch.replay_epoch),
            progress.last_commit_lsn,
            progress.last_tx_ordinal,
        )
    } else {
        format!(
            "insert into {helper_table} (table_name, last_commit_lsn, last_tx_ordinal, \
             updated_at) values ({}, {}, {}, current_timestamp);",
            quote_literal(&current_epoch.table_name),
            progress.last_commit_lsn,
            progress.last_tx_ordinal,
        )
    };
    conn.execute_batch(&sql).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            "DuckLake streaming progress cleanup insert failed",
            format_query_error_detail(&sql),
            source: RedactedDuckDbError::from(source)
        )
    })
}

/// Removes obsolete applied copy-batch markers for one table.
fn cleanup_applied_batch_rows_for_table(
    conn: &duckdb::Connection,
    has_replay_epoch_column: bool,
    current_epoch: &DuckLakeReplayEpoch,
    has_current_streaming_progress: bool,
    copy_complete: bool,
) -> EtlResult<u64> {
    if has_current_streaming_progress {
        return delete_all_replay_helper_rows_for_table(
            conn,
            APPLIED_BATCHES_TABLE,
            &current_epoch.table_name,
        );
    }
    if copy_complete {
        return delete_completed_copy_batch_rows(conn, has_replay_epoch_column, current_epoch);
    }
    if !has_replay_epoch_column && current_epoch.replay_epoch != LEGACY_REPLAY_EPOCH {
        return delete_all_replay_helper_rows_for_table(
            conn,
            APPLIED_BATCHES_TABLE,
            &current_epoch.table_name,
        );
    }
    if !has_replay_epoch_column {
        return Ok(0);
    }

    let helper_table = ducklake_helper_table_name(APPLIED_BATCHES_TABLE);
    let sql = format!(
        "delete from {helper_table} where table_name = {} and coalesce({}, {}) <> {};",
        quote_literal(&current_epoch.table_name),
        quote_identifier(REPLAY_EPOCH_COLUMN),
        quote_literal(LEGACY_REPLAY_EPOCH),
        quote_literal(&current_epoch.replay_epoch),
    );
    execute_replay_helper_delete(conn, &sql)
}

/// Returns whether the current replay epoch has completed its table copy.
fn copy_complete_marker_exists(
    conn: &duckdb::Connection,
    has_replay_epoch_column: bool,
    current_epoch: &DuckLakeReplayEpoch,
) -> EtlResult<bool> {
    let helper_table = ducklake_helper_table_name(APPLIED_BATCHES_TABLE);
    let epoch_predicate = if has_replay_epoch_column {
        format!(
            "coalesce({}, {}) = {}",
            quote_identifier(REPLAY_EPOCH_COLUMN),
            quote_literal(LEGACY_REPLAY_EPOCH),
            quote_literal(&current_epoch.replay_epoch),
        )
    } else if current_epoch.replay_epoch == LEGACY_REPLAY_EPOCH {
        "true".to_owned()
    } else {
        "false".to_owned()
    };
    let sql = format!(
        "select 1 from {helper_table} where table_name = {} and {} = {} and {epoch_predicate} \
         limit 1;",
        quote_literal(&current_epoch.table_name),
        quote_identifier(BATCH_KIND_COLUMN),
        quote_literal(COPY_COMPLETE_BATCH_KIND),
    );
    duckdb_exists(conn, &sql, "DuckLake copy completion marker query failed")
}

/// Removes per-batch COPY markers while retaining one completion marker.
fn delete_completed_copy_batch_rows(
    conn: &duckdb::Connection,
    has_replay_epoch_column: bool,
    current_epoch: &DuckLakeReplayEpoch,
) -> EtlResult<u64> {
    let helper_table = ducklake_helper_table_name(APPLIED_BATCHES_TABLE);
    let stale_epoch_predicate = if has_replay_epoch_column {
        format!(
            "coalesce({}, {}) <> {} or ",
            quote_identifier(REPLAY_EPOCH_COLUMN),
            quote_literal(LEGACY_REPLAY_EPOCH),
            quote_literal(&current_epoch.replay_epoch),
        )
    } else {
        String::new()
    };
    let sql = format!(
        "delete from {helper_table} where table_name = {} and ({stale_epoch_predicate}{} <> {});",
        quote_literal(&current_epoch.table_name),
        quote_identifier(BATCH_KIND_COLUMN),
        quote_literal(COPY_COMPLETE_BATCH_KIND),
    );
    execute_replay_helper_delete(conn, &sql)
}

/// Deletes every helper row for one destination table.
fn delete_all_replay_helper_rows_for_table(
    conn: &duckdb::Connection,
    helper_table_name: &str,
    table_name: &str,
) -> EtlResult<u64> {
    let helper_table = ducklake_helper_table_name(helper_table_name);
    let sql =
        format!("delete from {helper_table} where table_name = {};", quote_literal(table_name),);
    execute_replay_helper_delete(conn, &sql)
}

/// Executes one replay-helper delete and returns the affected row count.
fn execute_replay_helper_delete(conn: &duckdb::Connection, sql: &str) -> EtlResult<u64> {
    conn.execute(sql, []).map(|rows| u64::try_from(rows).unwrap_or(u64::MAX)).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            "DuckLake replay helper cleanup failed",
            format_query_error_detail(sql),
            source: RedactedDuckDbError::from(source)
        )
    })
}

/// Returns the qualified DuckLake helper table name.
fn ducklake_helper_table_name(helper_table_name: &str) -> String {
    format!("{}.{}", quote_identifier(LAKE_CATALOG), quote_identifier(helper_table_name))
}

/// Returns whether one DuckLake helper table exists.
fn ducklake_helper_table_exists(
    conn: &duckdb::Connection,
    helper_table_name: &str,
) -> EtlResult<bool> {
    let sql = format!(
        "SELECT 1 FROM information_schema.tables WHERE table_catalog = {} AND table_name = {} \
         LIMIT 1;",
        quote_literal(LAKE_CATALOG),
        quote_literal(helper_table_name),
    );
    duckdb_exists(conn, &sql, "DuckLake helper table existence query failed")
}

/// Returns whether one DuckLake helper table has a column.
fn ducklake_helper_table_has_column(
    conn: &duckdb::Connection,
    helper_table_name: &str,
    column_name: &str,
) -> EtlResult<bool> {
    let sql = format!(
        "SELECT 1 FROM information_schema.columns WHERE table_catalog = {} AND table_name = {} \
         AND column_name = {} LIMIT 1;",
        quote_literal(LAKE_CATALOG),
        quote_literal(helper_table_name),
        quote_literal(column_name),
    );
    duckdb_exists(conn, &sql, "DuckLake helper table column query failed")
}

/// Returns whether one DuckDB query returns at least one row.
fn duckdb_exists(
    conn: &duckdb::Connection,
    sql: &str,
    description: &'static str,
) -> EtlResult<bool> {
    let mut statement = conn.prepare(sql).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            description,
            format_query_error_detail(sql),
            source: RedactedDuckDbError::from(source)
        )
    })?;
    let mut rows = statement.query([]).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            description,
            format_query_error_detail(sql),
            source: RedactedDuckDbError::from(source)
        )
    })?;

    rows.next().map(|row| row.is_some()).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            description,
            format_query_error_detail(sql),
            source: RedactedDuckDbError::from(source)
        )
    })
}

/// Counts rows returned by one DuckLake maintenance call.
fn count_maintenance_rows(
    conn: &duckdb::Connection,
    sql: &str,
    description: &'static str,
) -> EtlResult<u64> {
    let mut statement = conn.prepare(sql).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            description,
            format_query_error_detail(sql),
            source: RedactedDuckDbError::from(source)
        )
    })?;
    let mut rows = statement.query([]).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            description,
            format_query_error_detail(sql),
            source: RedactedDuckDbError::from(source)
        )
    })?;
    let mut count = 0u64;

    while let Some(_row) = rows.next().map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            description,
            format_query_error_detail(sql),
            source: RedactedDuckDbError::from(source)
        )
    })? {
        count = count.saturating_add(1);
    }

    Ok(count)
}

/// Counts files returned by one DuckLake maintenance function.
fn count_maintenance_files(
    conn: &duckdb::Connection,
    sql: &str,
    description: &'static str,
) -> EtlResult<u64> {
    let files_created: i64 = conn.query_row(sql, [], |row| row.get(0)).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            description,
            format_query_error_detail(sql),
            source: RedactedDuckDbError::from(source)
        )
    })?;
    Ok(files_created.max(0) as u64)
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct DuckLakePendingInlineDataSizes {
    inlined_bytes: u64,
}

#[derive(Clone)]
struct DuckLakePendingInlineSizeSampler {
    metadata_schema: String,
    pool: DuckLakeMetadataPool,
}

impl DuckLakePendingInlineSizeSampler {
    fn new(metadata_schema: String, pool: DuckLakeMetadataPool) -> Self {
        Self { metadata_schema, pool }
    }

    async fn sample_table(
        &self,
        table_name: &DuckLakeMaintenanceTableName,
    ) -> EtlResult<DuckLakePendingInlineDataSizes> {
        let sql = pending_inline_data_bytes_query(&self.metadata_schema);
        let inlined_bytes: i64 = self
            .pool
            .read("inline_size", (sql, table_name), |connection, (sql, table_name)| {
                Box::pin(
                    sqlx::query_scalar(AssertSqlSafe(sql.as_str()))
                        .persistent(false)
                        .bind(table_name.schema())
                        .bind(table_name.table())
                        .bind(table_name.namespace())
                        .fetch_one(connection),
                )
            })
            .await
            .map_err(|source| {
                etl_error!(
                    ErrorKind::DestinationQueryFailed,
                    "DuckLake inline-size sampler query failed",
                    source: source
                )
            })?;
        Ok(record_pending_inline_data_sizes(inlined_bytes, &table_name.metric_label()))
    }
}

fn record_pending_inline_data_sizes(
    inlined_bytes: i64,
    table_name: &str,
) -> DuckLakePendingInlineDataSizes {
    let inlined_bytes = inlined_bytes.max(0) as u64;
    gauge!(ETL_DUCKLAKE_TABLE_ACTIVE_INLINED_DATA_BYTES, TABLE_LABEL => table_name.to_owned())
        .set(inlined_bytes as f64);
    DuckLakePendingInlineDataSizes { inlined_bytes }
}

/// Returns the PostgreSQL query that measures one table's pending inlined size.
///
/// `metadata_schema` is the unquoted name of the DuckLake catalog's PostgreSQL
/// schema and is escaped as both an identifier and a literal. Bind the source
/// schema name to `$1`, the source table name to `$2`, and the optional
/// namespace to `$3`. The query returns one
/// `BIGINT` containing the total relation size in bytes of the table's
/// registered inline insert tables and its inline delete table, or zero when
/// none exist.
pub fn pending_inline_data_bytes_query(metadata_schema: &str) -> String {
    let metadata_schema_literal = quote_literal(metadata_schema);
    let namespace_filter = table_namespace_filter(metadata_schema);
    let metadata_schema = quote_identifier(metadata_schema);
    let ducklake_schema = quote_identifier("ducklake_schema");
    let ducklake_table = quote_identifier("ducklake_table");
    let ducklake_inlined_data_tables = quote_identifier("ducklake_inlined_data_tables");

    // DuckLake uses one inlined insert table per (table_id, schema_version),
    // but one inlined delete table per table_id. We therefore sum every
    // registered inlined data table for the current table and add the single
    // deterministic delete-table relation size.
    format!(
        r"WITH target_table AS (
             SELECT t.table_id
             FROM {metadata_schema}.{ducklake_table} AS t
             JOIN {metadata_schema}.{ducklake_schema} AS s ON s.schema_id = t.schema_id
             WHERE t.end_snapshot IS NULL
               AND s.end_snapshot IS NULL
               AND s.schema_name = $1
               AND t.table_name = $2
               AND {namespace_filter}
             LIMIT 1
         ),
         target_inline_tables AS (
             SELECT DISTINCT table_name
             FROM {metadata_schema}.{ducklake_inlined_data_tables}
             WHERE table_id = (SELECT table_id FROM target_table)
         ),
         inline_data_bytes AS (
             SELECT COALESCE(
                 SUM(
                     pg_total_relation_size(
                         to_regclass(
                             format('%I.%I', {metadata_schema_literal}, table_name)
                         )
                     )
                 ),
                 0
             )::BIGINT AS total_bytes
             FROM target_inline_tables
         ),
         inline_delete_bytes AS (
             SELECT COALESCE(
                 pg_total_relation_size(
                     to_regclass(
                         format(
                             '%I.%I',
                             {metadata_schema_literal},
                             format('ducklake_inlined_delete_%s', (SELECT table_id FROM target_table))
                         )
                     )
                 ),
                 0
             )::BIGINT AS total_bytes
         )
         SELECT
             (SELECT total_bytes FROM inline_data_bytes)
             + (SELECT total_bytes FROM inline_delete_bytes);"
    )
}

#[derive(Clone, Debug)]
struct DuckLakeTableStorageMetrics {
    active_data_files: i64,
    active_data_bytes: i64,
    small_data_files: i64,
    active_data_rows: i64,
    active_delete_files: i64,
    deleted_rows: i64,
}

impl DuckLakeTableStorageMetrics {
    fn average_data_file_size_bytes(&self) -> f64 {
        if self.active_data_files > 0 {
            self.active_data_bytes.max(0) as f64 / self.active_data_files as f64
        } else {
            0.0
        }
    }

    fn small_file_ratio(&self) -> f64 {
        if self.active_data_files > 0 {
            self.small_data_files.max(0) as f64 / self.active_data_files as f64
        } else {
            0.0
        }
    }

    fn deleted_row_ratio(&self) -> f64 {
        if self.active_data_rows > 0 {
            self.deleted_rows.max(0) as f64 / self.active_data_rows as f64
        } else {
            0.0
        }
    }
}

async fn query_table_storage_metrics(
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    table_name: &DuckLakeMaintenanceTableName,
) -> EtlResult<DuckLakeTableStorageMetrics> {
    let sql = table_storage_metrics_query(metadata_schema);
    let (
        active_data_files,
        active_data_bytes,
        small_data_files,
        active_data_rows,
        active_delete_files,
        _active_delete_bytes,
        deleted_rows,
    ): (i64, i64, i64, i64, i64, i64, i64) = metadata_pg_pool
        .read("table_storage_metrics", (sql, table_name), |connection, (sql, table_name)| {
            Box::pin(
                sqlx::query_as(AssertSqlSafe(sql.as_str()))
                    .persistent(false)
                    .bind(table_name.schema())
                    .bind(table_name.table())
                    .bind(table_name.namespace())
                    .fetch_one(connection),
            )
        })
        .await
        .map_err(|source| {
            etl_error!(
                ErrorKind::DestinationQueryFailed,
                "DuckLake table storage metrics query failed",
                format!("table={table_name}, metadata_schema={metadata_schema}"),
                source: source
            )
        })?;

    Ok(DuckLakeTableStorageMetrics {
        active_data_files,
        active_data_bytes,
        small_data_files,
        active_data_rows,
        active_delete_files,
        deleted_rows,
    })
}

fn parse_size_bytes(value: &str) -> Option<i64> {
    parse_size::parse_size(value)
        .ok()
        .filter(|bytes| *bytes > 0)
        .and_then(|bytes| i64::try_from(bytes).ok())
}

fn table_storage_metrics_query(metadata_schema: &str) -> String {
    let namespace_filter = table_namespace_filter(metadata_schema);
    let metadata_schema = quote_identifier(metadata_schema);
    let ducklake_schema = quote_identifier("ducklake_schema");
    let ducklake_table = quote_identifier("ducklake_table");
    let ducklake_data_file = quote_identifier("ducklake_data_file");
    let ducklake_delete_file = quote_identifier("ducklake_delete_file");

    format!(
        r#"WITH target_table AS (
             SELECT t.table_id
             FROM {metadata_schema}.{ducklake_table} AS t
             JOIN {metadata_schema}.{ducklake_schema} AS s ON s.schema_id = t.schema_id
             WHERE t.end_snapshot IS NULL
               AND s.end_snapshot IS NULL
               AND s.schema_name = $1
               AND t.table_name = $2
               AND {namespace_filter}
             LIMIT 1
         ),
         data_stats AS (
             SELECT
                 COUNT(*)::BIGINT AS active_data_files,
                 COALESCE(SUM(file_size_bytes), 0)::BIGINT AS active_data_bytes,
                 COALESCE(SUM(CASE WHEN file_size_bytes < {SMALL_FILE_SIZE_BYTES} THEN 1 ELSE 0 END), 0)::BIGINT AS small_data_files,
                 COALESCE(SUM(record_count), 0)::BIGINT AS active_data_rows
             FROM {metadata_schema}.{ducklake_data_file}
             WHERE end_snapshot IS NULL AND table_id = (SELECT table_id FROM target_table)
         ),
         delete_stats AS (
             SELECT
                 COUNT(*)::BIGINT AS active_delete_files,
                 COALESCE(SUM(file_size_bytes), 0)::BIGINT AS active_delete_bytes,
                 COALESCE(SUM(delete_count), 0)::BIGINT AS deleted_rows
             FROM {metadata_schema}.{ducklake_delete_file}
             WHERE end_snapshot IS NULL AND table_id = (SELECT table_id FROM target_table)
         )
         SELECT
             active_data_files,
             active_data_bytes,
             small_data_files,
             active_data_rows,
             active_delete_files,
             active_delete_bytes,
             deleted_rows
         FROM data_stats CROSS JOIN delete_stats;"#
    )
}

fn resolve_ducklake_metadata_schema_blocking(conn: &duckdb::Connection) -> EtlResult<String> {
    let metadata_catalog = format!("__ducklake_metadata_{LAKE_CATALOG}");
    let sql = format!(
        r#"SELECT table_schema
           FROM information_schema.tables
           WHERE table_catalog = {}
             AND table_name = 'ducklake_snapshot'
           ORDER BY CASE
               WHEN table_schema = 'main' THEN 0
               WHEN table_schema = 'ducklake' THEN 1
               ELSE 2
           END,
           table_schema
           LIMIT 1;"#,
        quote_literal(&metadata_catalog),
    );
    conn.query_row(&sql, [], |row| row.get::<_, String>(0)).map_err(|source| {
        etl_error!(
            ErrorKind::DestinationQueryFailed,
            "DuckLake metadata schema query failed",
            format_query_error_detail(&sql),
            source: RedactedDuckDbError::from(source)
        )
    })
}

#[cfg(test)]
mod tests {
    //! DuckLake rewrite decisions, scheduling, and helper table cleanup.

    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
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

        DuckDbMaintenanceExecutor {
            pool: Arc::new(pool),
            blocking_slots: Arc::new(Semaphore::new(1)),
        }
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
            let plan = build_setup_plan(
                &catalog_url,
                &data_url,
                None,
                None,
                &DuckLakeWriterConfig::default(),
            )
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
                    .query_row(&format!("select id from {LAKE_CATALOG}.items"), [], |row| {
                        row.get(0)
                    })
                    .unwrap();
                assert_eq!(id, 7);
            } else {
                conn.execute_batch(&format!("create table {LAKE_CATALOG}.items (id integer)"))
                    .unwrap();
            }
            conn.execute_batch(&format!("insert into {LAKE_CATALOG}.items values (8)")).unwrap();
            let count: i64 = conn
                .query_row(&format!("select count(*) from {LAKE_CATALOG}.items"), [], |row| {
                    row.get(0)
                })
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
        assert_eq!(
            plan.steps()[2].sql,
            "SET preserve_insertion_order = false; SET TimeZone = 'UTC';"
        );
        assert_eq!(plan.steps()[3].label, "configure_object_store");
        assert!(plan.steps()[3].sql.contains("CREATE OR REPLACE SECRET"));
        assert!(plan.steps()[3].sql.contains("PROVIDER config"));
        assert!(
            plan.steps()[3].sql.contains(&format!("SCOPE {}", quote_literal(data_url.as_str())))
        );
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
            "ducklake duckdb connection setup phase `configure_parquet` failed: IO Error: Unable \
             to connect to Postgres at \"host='localhost' password='[redacted]'\""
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
            "alphapw", "betapw", "gammapw", "alphakey", "betakey", "gammakey", "alphasec",
            "betasec", "gammasec",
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
            DuckLakeMaintenanceOutcome {
                cleaned_up_files: 1,
                ..DuckLakeMaintenanceOutcome::default()
            }
            .applied()
        );
    }

    #[test]
    fn cleanup_old_files_sql_uses_one_hour_retention() {
        assert_eq!(
            cleanup_old_files_sql(),
            "CALL ducklake_cleanup_old_files('lake', older_than => CAST(now() AS TIMESTAMP) - \
             CAST('1 hour' AS INTERVAL));"
        );
    }

    #[test]
    fn catalog_conninfo_preserves_tls_paths() {
        let dir = tempfile::tempdir().unwrap();
        let mut url = Url::parse("postgres://localhost/catalog?sslmode=verify-full").unwrap();
        let root = dir.path().join("catalog + 'root'.pem");
        let cert = dir.path().join("catalog + 'client'.pem");
        let key = dir.path().join("catalog + 'key'.pem");
        for (parameter, path) in [("sslrootcert", &root), ("sslcert", &cert), ("sslkey", &key)] {
            std::fs::write(path, "test TLS file contents").unwrap();
            url.query_pairs_mut().append_pair(parameter, path.to_str().unwrap());
        }
        #[cfg(unix)]
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();

        // Use raw `+` and `%20` to distinguish a literal plus from a space.
        let query = url.query().unwrap().replace('+', "%20").replace("%2B", "+");
        url.set_query(Some(&query));

        let conninfo = catalog_conninfo_from_url(&url).unwrap();
        let parsed = PgConfig::from_str(conninfo.strip_prefix("postgres:").unwrap()).unwrap();

        assert_eq!(parsed.get_ssl_root_cert(), Some(b"test TLS file contents".as_slice()));
        assert_eq!(parsed.get_ssl_cert(), Some(b"test TLS file contents".as_slice()));
        assert_eq!(parsed.get_ssl_key(), Some(b"test TLS file contents".as_slice()));
        assert_eq!(parsed.get_ssl_mode(), SslMode::VerifyFull);
        assert!(!conninfo.contains("test TLS file contents"));

        #[cfg(unix)]
        {
            std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o644)).unwrap();

            let error = catalog_conninfo_from_url(&url).unwrap_err();

            assert_eq!(error.kind(), ErrorKind::ConfigError);
            assert!(error.to_string().contains("0600 or tighter (0640 or tighter if root-owned)"));
            assert!(!error.to_string().contains(key.to_str().unwrap()));
        }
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
            let error =
                validate_expire_snapshots_older_than(&executor, older_than).await.unwrap_err();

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
                conn.execute_batch(
                    "create or replace macro now() as timestamp '2026-03-01 12:00:00';",
                )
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
        assert!(
            tokio::time::timeout(Duration::from_secs(5), interrupted_rx).await.unwrap().unwrap()
        );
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
                let _ =
                    conn.query_row("SELECT COUNT(*) FROM range(0, 10_000_000_000)", [], |row| {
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
}
