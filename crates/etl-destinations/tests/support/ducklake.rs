#![allow(dead_code)]

use std::{
    env,
    path::{Path, PathBuf},
    str::FromStr,
};

use etl::config::{PgConnectionConfig, TcpKeepaliveConfig};
use etl_destinations::ducklake::DuckLakeTableName;
use etl_maintenance::ducklake::RedactedDuckDbError;
use etl_postgres::{
    test_utils::{local_tls_config_from_env, test_database_port_from_env},
    tokio::test_utils::PgDatabase,
};
use pg_escape::{quote_identifier, quote_literal};
use tempfile::TempDir;
use tokio_postgres::{
    Client, Config as PgConfig,
    config::{Host, SslMode},
};
use url::Url;
use uuid::Uuid;

use crate::support::verification_connection::VerificationConnection;

const DUCKDB_EXTENSION_VERSION: &str = "2.0.1";
const ICU_EXTENSION_FILE: &str = "icu.duckdb_extension";
const DUCKLAKE_EXTENSION_FILE: &str = "ducklake.duckdb_extension";
const POSTGRES_SCANNER_EXTENSION_FILE: &str = "postgres_scanner.duckdb_extension";
pub struct DuckLakeTestEnv {
    catalog_database: PgDatabase<Client>,
    _data_root: TempDir,
    pub catalog_url: Url,
    pub data_dir: PathBuf,
    pub data_url: Url,
}

impl DuckLakeTestEnv {
    /// Reads the persisted format version without attaching or migrating the
    /// lake.
    pub async fn catalog_version(&self) -> String {
        let client = self.catalog_database.client.as_ref().unwrap();
        let schema: String = client
            .query_one(
                "select table_schema from information_schema.tables where table_name = \
                 'ducklake_metadata' and table_type = 'BASE TABLE'",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        client
            .query_one(
                &format!(
                    "select value from {}.ducklake_metadata where key = 'version'",
                    quote_identifier(&schema)
                ),
                &[],
            )
            .await
            .unwrap()
            .get(0)
    }
}

fn current_vendored_extension_dir() -> Option<PathBuf> {
    let platform_dir = match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64" | "amd64") => "linux_amd64",
        ("linux", "aarch64" | "arm64") => "linux_arm64",
        ("macos", "x86_64" | "amd64") => "osx_amd64",
        ("macos", "aarch64" | "arm64") => "osx_arm64",
        _ => return None,
    };
    let env_override = std::env::var_os("ETL_DUCKDB_EXTENSION_ROOT").map(PathBuf::from);
    let candidate_roots = env_override
        .into_iter()
        .chain([
            PathBuf::from("/app/duckdb_extensions"),
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../vendor/duckdb/extensions"),
        ])
        .collect::<Vec<_>>();

    for root in candidate_roots {
        let extension_dir = root.join(DUCKDB_EXTENSION_VERSION).join(platform_dir);
        let ducklake_extension = extension_dir.join(DUCKLAKE_EXTENSION_FILE);
        let postgres_scanner_extension = extension_dir.join(POSTGRES_SCANNER_EXTENSION_FILE);

        if ducklake_extension.is_file() && postgres_scanner_extension.is_file() {
            return Some(extension_dir);
        }
    }

    None
}

pub(crate) fn open_verification_connection() -> VerificationConnection {
    VerificationConnection::open(current_vendored_extension_dir().is_some())
}

pub fn ducklake_load_sql() -> String {
    if let Some(extension_dir) = current_vendored_extension_dir() {
        let ducklake_extension = extension_dir.join(DUCKLAKE_EXTENSION_FILE);
        let postgres_scanner_extension = extension_dir.join(POSTGRES_SCANNER_EXTENSION_FILE);

        return format!(
            "LOAD {}; LOAD {}; LOAD {}; LOAD json; LOAD parquet;",
            quote_literal(&ducklake_extension.display().to_string()),
            quote_literal(&postgres_scanner_extension.display().to_string()),
            quote_literal(&extension_dir.join(ICU_EXTENSION_FILE).display().to_string()),
        );
    }

    "INSTALL ducklake; LOAD ducklake; INSTALL icu; LOAD icu; INSTALL json; LOAD json; INSTALL \
     parquet; LOAD parquet; INSTALL postgres_scanner; LOAD postgres_scanner;"
        .to_owned()
}

pub async fn create_test_lake(test_name: &str) -> DuckLakeTestEnv {
    let data_root = tempfile::Builder::new()
        .prefix(&format!("etl_ducklake_{test_name}_"))
        .tempdir()
        .expect("failed to create temp dir");
    let data_dir = data_root.path().join("data");
    std::fs::create_dir_all(&data_dir).expect("failed to create DuckLake data dir");

    let (catalog_database, catalog_url) = create_catalog_database().await;
    let data_url = path_to_file_url(&data_dir);

    println!("[{test_name}] data    : {}", data_dir.display());

    DuckLakeTestEnv { catalog_database, _data_root: data_root, catalog_url, data_dir, data_url }
}

/// Runs a test that pauses Tokio time while its fixture stays on the
/// multithreaded runtime required for catalog cleanup.
#[cfg(feature = "test-utils")]
pub(crate) async fn run_lake_test_on_current_thread<F, Fut>(test_name: &str, test: F)
where
    F: FnOnce(Url, Url) -> Fut + Send + 'static,
    Fut: Future<Output = ()>,
{
    let lake = create_test_lake(test_name).await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async { test(catalog_url, data_url).await });
    })
    .await
    .unwrap();
}

pub fn catalog_attach_target(catalog_url: &Url) -> String {
    match catalog_url.scheme() {
        "postgres" | "postgresql" => postgres_catalog_attach_target(catalog_url),
        scheme => panic!("unsupported DuckLake catalog URL scheme `{scheme}`"),
    }
}

pub fn path_to_file_url(path: &Path) -> Url {
    Url::from_file_path(path).expect("failed to convert path to file url")
}

/// Opens a DuckLake verification connection using blocking DuckDB APIs.
///
/// Production async code must wrap equivalent DuckDB work in
/// `run_duckdb_blocking`.
pub(crate) fn open_lake_conn(catalog: &Url, data: &Url) -> VerificationConnection {
    let conn = open_verification_connection();
    let catalog_attach_target = catalog_attach_target(catalog);
    conn.execute_batch(&format!(
        "{} attach {} as {} (data_path {}, automatic_migration false);",
        ducklake_load_sql(),
        quote_literal(&format!("ducklake:{catalog_attach_target}")),
        quote_identifier("lake"),
        quote_literal(data.as_str())
    ))
    .map_err(RedactedDuckDbError::from)
    .unwrap();

    conn
}

/// Forces DuckLake to checkpoint catalog metadata before cross-connection
/// verification.
///
/// These end-to-end tests shut the destination down and then attach a fresh
/// DuckDB connection to verify the final lake state. Without an explicit
/// checkpoint here, that new connection can observe stale catalog metadata for
/// a short period even though the pipeline shutdown has already completed,
/// which makes the assertions flaky in CI. Running `checkpoint` makes the final
/// durable state visible to the verification connection deterministically.
///
/// Production async code must wrap equivalent blocking DuckDB work in
/// `run_duckdb_blocking`.
pub fn checkpoint_lake(catalog: &Url, data: &Url) {
    let conn = open_lake_conn(catalog, data);
    conn.execute_batch("checkpoint").map_err(RedactedDuckDbError::from).unwrap();
}

/// Returns the quoted `lake.schema.table` name of a DuckLake table.
pub fn qualified_lake_table_name(table_name: &DuckLakeTableName) -> String {
    format!(
        "{}.{}.{}",
        quote_identifier("lake"),
        quote_identifier(table_name.schema()),
        quote_identifier(table_name.table())
    )
}

async fn create_catalog_database() -> (PgDatabase<Client>, Url) {
    let database_name = Uuid::new_v4().to_string();
    let host = env::var("TESTS_DATABASE_HOST").expect("TESTS_DATABASE_HOST must be set");
    let port = test_database_port_from_env();
    let username =
        env::var("TESTS_DATABASE_USERNAME").expect("TESTS_DATABASE_USERNAME must be set");
    let password = env::var("TESTS_DATABASE_PASSWORD").ok();
    let database = PgDatabase::new(local_pg_connection_config(database_name.clone())).await;

    let mut catalog_url = Url::parse("postgres://localhost").expect("failed to parse base url");
    catalog_url.set_host(Some(&host)).expect("failed to set catalog host");
    catalog_url.set_port(Some(port)).expect("failed to set catalog port");
    catalog_url.set_username(&username).expect("failed to set catalog username");
    catalog_url.set_password(password.as_deref()).expect("failed to set catalog password");
    catalog_url.set_path(&database_name);

    (database, catalog_url)
}

fn local_pg_connection_config(database_name: String) -> PgConnectionConfig {
    PgConnectionConfig {
        host: env::var("TESTS_DATABASE_HOST").expect("TESTS_DATABASE_HOST must be set"),
        hostaddr: None,
        port: test_database_port_from_env(),
        name: database_name,
        username: env::var("TESTS_DATABASE_USERNAME").expect("TESTS_DATABASE_USERNAME must be set"),
        password: env::var("TESTS_DATABASE_PASSWORD").ok().map(Into::into),
        tls: local_tls_config_from_env(),
        keepalive: TcpKeepaliveConfig::default(),
    }
}

fn postgres_catalog_attach_target(catalog_url: &Url) -> String {
    let config =
        PgConfig::from_str(catalog_url.as_str()).expect("failed to parse Postgres catalog url");
    let mut parts = Vec::new();

    let hosts = serialize_hosts(config.get_hosts());
    if !hosts.is_empty() {
        push_conninfo_pair(&mut parts, "host", &hosts);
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
        let password = std::str::from_utf8(password).expect("catalog password must be valid utf-8");
        push_conninfo_pair(&mut parts, "password", password);
    }
    if config.get_ssl_mode() != SslMode::Prefer {
        parts.push(format!("sslmode={}", ssl_mode_to_str(config.get_ssl_mode())));
    }

    format!("postgres:{}", parts.join(" "))
}

fn serialize_hosts(hosts: &[Host]) -> String {
    let mut values = Vec::with_capacity(hosts.len());
    for host in hosts {
        match host {
            Host::Tcp(host) => values.push(host.clone()),
            #[cfg(unix)]
            Host::Unix(path) => values.push(
                path.to_str().expect("catalog unix socket path must be valid utf-8").to_owned(),
            ),
        }
    }

    values.join(",")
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

fn ssl_mode_to_str(ssl_mode: SslMode) -> &'static str {
    match ssl_mode {
        SslMode::Disable => "disable",
        SslMode::Prefer => "prefer",
        SslMode::Require => "require",
        SslMode::VerifyCa => "verify-ca",
        SslMode::VerifyFull => "verify-full",
        _ => panic!("unsupported sslmode"),
    }
}
