use std::{
    collections::{BTreeMap, BTreeSet},
    env, fmt,
    path::{Path, PathBuf},
    str::FromStr,
};

use etl::{
    error::{ErrorKind, EtlResult},
    etl_error,
};
use etl_config::{libpq_tcp_host, shared::DuckLakeWriterConfig};
use etl_maintenance::ducklake::{configure_parquet_settings_sql, duckdb_version_check_sql};
use pg_escape::{quote_identifier, quote_literal};
use tokio_postgres::{
    Config as PgConfig,
    config::{Host, SslMode},
};
use url::Url;

use crate::{ducklake::LAKE_CATALOG, retry::classified_error};

const DUCKDB_EXTENSION_ROOT_ENV_VAR: &str = "ETL_DUCKDB_EXTENSION_ROOT";
const CONTAINER_DUCKDB_EXTENSION_ROOT: &str = "/app/duckdb_extensions";
const DUCKDB_EXTENSION_VERSION: &str = "2.0.1";
const ICU_EXTENSION_FILE: &str = "icu.duckdb_extension";
const DUCKLAKE_EXTENSION_FILE: &str = "ducklake.duckdb_extension";
const HTTPFS_EXTENSION_FILE: &str = "httpfs.duckdb_extension";
const POSTGRES_SCANNER_EXTENSION_FILE: &str = "postgres_scanner.duckdb_extension";
pub(super) const TARGET_FILE_SIZE_OPTION_NAME: &str = "target_file_size";
pub(super) const EXPIRE_SNAPSHOTS_OLDER_THAN: &str = "7 days";
/// Minimum snapshot-retention interval accepted for DuckLake maintenance.
pub(super) const MIN_EXPIRE_SNAPSHOTS_OLDER_THAN: &str = "1 day";
const PRESERVE_INSERTION_ORDER_OPTION_NAME: &str = "preserve_insertion_order";

/// Builds the SQL that configures deterministic session-level writes.
fn configure_writer_session_sql() -> String {
    // Calendar transforms of timestamptz must use the same timezone across
    // writers and maintenance, regardless of the host timezone selected
    // when ICU loads.
    format!("SET {PRESERVE_INSERTION_ORDER_OPTION_NAME} = false; SET TimeZone = 'UTC';")
}

/// Builds the SQL that sets DuckLake's maintenance target file size.
pub(super) fn maintenance_target_file_size_sql(target_file_size: &str) -> String {
    format!(
        "CALL ducklake_set_option({}, {}, {});",
        quote_literal(LAKE_CATALOG),
        quote_literal(TARGET_FILE_SIZE_OPTION_NAME),
        quote_literal(target_file_size),
    )
}

/// Resolves the configured snapshot-retention window or falls back to the
/// default.
pub(super) fn resolve_expire_snapshots_older_than(
    expire_snapshots_older_than: Option<&str>,
) -> &str {
    expire_snapshots_older_than.unwrap_or(EXPIRE_SNAPSHOTS_OLDER_THAN)
}

/// Builds the SQL that checks the configured snapshot-retention window against
/// the minimum and returns it as a DuckDB interval.
pub(super) fn validate_expire_snapshots_older_than_sql(
    expire_snapshots_older_than: &str,
) -> String {
    // Interval ordering treats months as 30 days, unlike timestamp arithmetic.
    format!(
        "select cast(now() as timestamp) - cast({0} as interval) <= cast(now() as timestamp) - \
         cast({1} as interval), cast({0} as interval);",
        quote_literal(expire_snapshots_older_than),
        quote_literal(MIN_EXPIRE_SNAPSHOTS_OLDER_THAN),
    )
}

/// One named DuckDB setup phase for a DuckLake connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DuckLakeSetupStep {
    /// Log-friendly setup phase name.
    pub(super) label: &'static str,
    /// SQL batch executed for this phase.
    pub(super) sql: String,
}

/// Ordered DuckDB setup phases for one DuckLake connection.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct DuckLakeSetupPlan {
    steps: Vec<DuckLakeSetupStep>,
}

impl DuckLakeSetupPlan {
    /// Returns the ordered setup steps.
    pub(super) fn steps(&self) -> &[DuckLakeSetupStep] {
        &self.steps
    }

    /// Returns setup steps that must run for every connection cloned from one
    /// initialized DuckDB database.
    ///
    /// Extension loading, object-store secrets, DuckLake attachment, and
    /// catalog options belong to the shared database instance. Writer session
    /// settings remain connection-local.
    pub(super) fn connection_steps(&self) -> impl Iterator<Item = &DuckLakeSetupStep> {
        self.steps.iter().filter(|step| step.label == "configure_writer_session")
    }

    /// Builds a setup plan from explicit setup steps.
    #[cfg(test)]
    pub(super) fn from_steps(steps: Vec<DuckLakeSetupStep>) -> Self {
        Self { steps }
    }

    /// Returns all setup SQL concatenated into one batch.
    #[cfg(test)]
    pub(super) fn combined_sql(&self) -> String {
        self.steps.iter().map(|step| step.sql.as_str()).collect::<Vec<_>>().join(" ")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DuckDbExtensionStrategy {
    VendoredLocal { platform_dir: &'static str },
    InstallFromRepository,
}

/// Resolved extension-loading inputs for one setup plan.
#[derive(Debug, Clone, Copy)]
struct DuckDbExtensionSetup<'a> {
    /// Strategy used to load DuckDB extensions.
    strategy: DuckDbExtensionStrategy,
    /// Vendored extension root required by local-loading strategies.
    vendored_root: Option<&'a Path>,
}

impl DuckDbExtensionStrategy {
    pub(super) fn disables_autoload(self) -> bool {
        matches!(self, Self::VendoredLocal { .. })
    }
}

/// Returns the DuckDB extension strategy for the current platform.
pub(super) fn current_duckdb_extension_strategy() -> EtlResult<DuckDbExtensionStrategy> {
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

/// S3-compatible storage credentials for DuckDB's httpfs extension.
///
/// Used when `data_path` points to an S3 or GCS URI. The `endpoint` field
/// supports an optional path prefix (e.g. `localhost:5000/s3` for Supabase
/// Storage or other S3-compatible services mounted at a sub-path).
#[derive(Clone)]
pub struct S3Config {
    pub access_key_id: String,
    pub secret_access_key: String,
    /// AWS region or equivalent (e.g. `"us-east-1"`).
    pub region: String,
    /// Host, host:port, or host:port/path of the S3-compatible endpoint.
    /// Defaults to AWS S3 if not set.
    pub endpoint: Option<String>,
    /// `"path"` (default for MinIO / Supabase Storage) or `"vhost"` (AWS S3
    /// default).
    pub url_style: String,
    /// Whether to use HTTPS. Set to `false` for local S3-compatible services.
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

/// Serializes a PostgreSQL catalog [`Url`] to the libpq key=value format that
/// DuckLake expects for `postgres:` catalog attachments.
pub(super) fn catalog_conninfo_from_url(catalog_url: &Url) -> EtlResult<String> {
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

    let config = PgConfig::from_str(catalog_url.as_str()).map_err(|e| {
        classified_error(ErrorKind::ConfigError, "Invalid DuckLake PostgreSQL catalog URL", e)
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
        let password = std::str::from_utf8(password).map_err(|e| {
            classified_error(
                ErrorKind::ConfigError,
                "DuckLake PostgreSQL catalog URL contains non-utf8 password",
                e,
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
    if let Some(ssl_cert) = config.get_ssl_cert() {
        let ssl_cert = std::str::from_utf8(ssl_cert).map_err(|e| {
            classified_error(
                ErrorKind::ConfigError,
                "DuckLake PostgreSQL catalog URL contains non-utf8 sslcert",
                e,
            )
        })?;
        push_conninfo_pair(&mut parts, "sslcert", ssl_cert);
    }
    if let Some(ssl_key) = config.get_ssl_key() {
        let ssl_key = std::str::from_utf8(ssl_key).map_err(|e| {
            classified_error(
                ErrorKind::ConfigError,
                "DuckLake PostgreSQL catalog URL contains non-utf8 sslkey",
                e,
            )
        })?;
        push_conninfo_pair(&mut parts, "sslkey", ssl_key);
    }
    if let Some(ssl_root_cert) = config.get_ssl_root_cert() {
        let ssl_root_cert = std::str::from_utf8(ssl_root_cert).map_err(|e| {
            classified_error(
                ErrorKind::ConfigError,
                "DuckLake PostgreSQL catalog URL contains non-utf8 sslrootcert",
                e,
            )
        })?;
        push_conninfo_pair(&mut parts, "sslrootcert", ssl_root_cert);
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
    let unsupported =
        ["channel_binding", "load_balance_hosts", "replication", "target_session_attrs"]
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

/// Converts a supported DuckLake catalog URL into the target string used by
/// DuckDB's `ATTACH 'ducklake:...'`.
pub(super) fn catalog_attach_target(catalog_url: &Url) -> EtlResult<String> {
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

/// Serializes hosts from [`PgConfig`] into a libpq-compatible host string.
pub(super) fn serialize_hosts(hosts: &[Host]) -> EtlResult<String> {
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

/// Adds a `key='value'` pair to a libpq conninfo string.
pub(super) fn push_conninfo_pair(parts: &mut Vec<String>, key: &str, value: &str) {
    parts.push(format!("{key}={}", quote_libpq_conninfo_value(value)));
}

/// Quotes a libpq conninfo value.
///
/// This is not SQL quoting. DuckLake expects the PostgreSQL catalog connection
/// as libpq `key=value` conninfo.
pub(super) fn quote_libpq_conninfo_value(value: &str) -> String {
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

pub(super) fn ssl_mode_to_str(ssl_mode: SslMode) -> EtlResult<&'static str> {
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

/// Returns a validated DuckLake data path string.
pub(super) fn validate_data_path(data_path: &Url) -> EtlResult<&str> {
    match data_path.scheme() {
        "file" | "s3" | "gs" => Ok(data_path.as_str()),
        scheme => Err(etl_error!(
            ErrorKind::ConfigError,
            "Unsupported DuckLake data URL scheme",
            format!("data URL scheme `{scheme}` is not supported")
        )),
    }
}

/// Builds the one-time setup SQL executed for each new pool connection.
///
/// On Linux and macOS, required extensions are loaded from vendored local files
/// when a vendored directory is available. Otherwise, DuckDB falls back to the
/// legacy `INSTALL` + `LOAD` flow. The vendored root can be forced with
/// `ETL_DUCKDB_EXTENSION_ROOT`. On Windows, the legacy `INSTALL` + `LOAD` flow
/// is always retained for local development.
#[cfg(test)]
pub(super) fn build_setup_sql(
    catalog_url: &Url,
    data_path: &Url,
    s3: Option<&S3Config>,
    metadata_schema: Option<&str>,
) -> EtlResult<String> {
    Ok(build_setup_plan(
        catalog_url,
        data_path,
        s3,
        metadata_schema,
        &DuckLakeWriterConfig::default(),
        super::ATTACH_DATA_INLINING_ROW_LIMIT,
    )?
    .combined_sql())
}

/// Builds the ordered setup phases executed for each new pool connection.
pub(super) fn build_setup_plan(
    catalog_url: &Url,
    data_path: &Url,
    s3: Option<&S3Config>,
    metadata_schema: Option<&str>,
    writer_config: &DuckLakeWriterConfig,
    data_inlining_row_limit: u64,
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
        DuckDbExtensionSetup { strategy, vendored_root: vendored_root.as_deref() },
        data_inlining_row_limit,
    )
}

#[cfg(test)]
fn build_setup_sql_with_strategy(
    catalog_url: &Url,
    data_path: &Url,
    s3: Option<&S3Config>,
    metadata_schema: Option<&str>,
    strategy: DuckDbExtensionStrategy,
    vendored_root: Option<&Path>,
) -> EtlResult<String> {
    Ok(build_setup_plan_with_strategy(
        catalog_url,
        data_path,
        s3,
        metadata_schema,
        &DuckLakeWriterConfig::default(),
        DuckDbExtensionSetup { strategy, vendored_root },
        super::ATTACH_DATA_INLINING_ROW_LIMIT,
    )?
    .combined_sql())
}

fn build_setup_plan_with_strategy(
    catalog_url: &Url,
    data_path: &Url,
    s3: Option<&S3Config>,
    metadata_schema: Option<&str>,
    writer_config: &DuckLakeWriterConfig,
    extension_setup: DuckDbExtensionSetup<'_>,
    data_inlining_row_limit: u64,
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

    let extension_sql = match extension_setup.strategy {
        DuckDbExtensionStrategy::VendoredLocal { .. } => {
            let extension_root = extension_setup.vendored_root.ok_or_else(|| {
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
            data_inlining_row_limit,
            quote_literal(&format!("__ducklake_metadata_{LAKE_CATALOG}")),
        ),
    });
    steps.push(DuckLakeSetupStep {
        label: "configure_parquet",
        sql: configure_parquet_settings_sql(LAKE_CATALOG, writer_config),
    });

    Ok(DuckLakeSetupPlan { steps })
}

#[cfg(test)]
#[path = "config_test.rs"]
mod tests;
