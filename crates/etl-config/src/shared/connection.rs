use std::{net::IpAddr, time::Duration};

use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions as SqlxConnectOptions, PgSslMode as SqlxSslMode};
use tokio_postgres::{Config as TokioPgConnectOptions, config::SslMode as TokioPgSslMode};

use crate::{Config, shared::Validate};

/// Common Postgres settings shared across all ETL connection types.
///
/// These settings ensure consistent behavior across different Postgres
/// installations:
/// - `datestyle = "ISO"`: Provides consistent date formatting for reliable
///   parsing
/// - `intervalstyle = "postgres"`: Uses standard Postgres interval format
/// - `extra_float_digits = 3`: Ensures sufficient precision for numeric
///   replication
/// - `client_encoding = "UTF8"`: Supports international character sets
/// - `timezone = "UTC"`: Eliminates timezone ambiguity in distributed ETL
///   systems
/// - `bytea_output = "hex"`: Matches the hex-only bytea decoder, regardless of
///   the database or role default
const COMMON_DATESTYLE: &str = "ISO";
const COMMON_INTERVALSTYLE: &str = "postgres";
const COMMON_EXTRA_FLOAT_DIGITS: i32 = 3;
const COMMON_CLIENT_ENCODING: &str = "UTF8";
const COMMON_TIMEZONE: &str = "UTC";
const COMMON_BYTEA_OUTPUT: &str = "hex";
/// Default statement timeout in milliseconds for bounded ETL queries.
///
/// The session timeouts mirror Postgres' 32-bit millisecond settings, so they
/// stay `u32` instead of following the wider default for durations.
const DEFAULT_STATEMENT_TIMEOUT: u32 = 30_000;
/// Default lock timeout in milliseconds for bounded ETL queries.
const DEFAULT_LOCK_TIMEOUT: u32 = 10_000;
/// Default idle-in-transaction timeout in milliseconds for bounded ETL queries.
const DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT: u32 = 60_000;

/// Postgres server options for ETL workloads.
///
/// Configures session-specific settings that are applied during connection
/// establishment to optimize Postgres behavior for ETL operations.
#[derive(Debug, Clone)]
pub struct PgConnectionOptions {
    /// Sets the display format for date values.
    pub datestyle: String,
    /// Sets the display format for interval values.
    pub intervalstyle: String,
    /// Controls the number of digits displayed for floating-point values.
    pub extra_float_digits: i32,
    /// Sets the client-side character set encoding.
    pub client_encoding: String,
    /// Sets the time zone for displaying and interpreting time stamps.
    pub timezone: String,
    /// Sets the output format for bytea values.
    pub bytea_output: String,
    /// Aborts any statement that takes more than the specified number of
    /// milliseconds.
    pub statement_timeout: u32,
    /// Aborts any statement that waits longer than the specified milliseconds
    /// to acquire a lock.
    pub lock_timeout: u32,
    /// Terminates any session that has been idle within a transaction for
    /// longer than the specified milliseconds.
    pub idle_in_transaction_session_timeout: u32,
    /// Sets the application name to be reported in statistics views and logs
    /// for connection identification.
    pub application_name: String,
}

impl PgConnectionOptions {
    /// Starts building connection options with common ETL Postgres defaults.
    ///
    /// The `application_name` must be provided by each workload so database
    /// sessions can be identified in Postgres logs and activity views.
    pub fn builder(application_name: impl Into<String>) -> PgConnectionOptionsBuilder {
        PgConnectionOptionsBuilder {
            options: PgConnectionOptions {
                datestyle: COMMON_DATESTYLE.to_owned(),
                intervalstyle: COMMON_INTERVALSTYLE.to_owned(),
                extra_float_digits: COMMON_EXTRA_FLOAT_DIGITS,
                client_encoding: COMMON_CLIENT_ENCODING.to_owned(),
                timezone: COMMON_TIMEZONE.to_owned(),
                bytea_output: COMMON_BYTEA_OUTPUT.to_owned(),
                statement_timeout: DEFAULT_STATEMENT_TIMEOUT,
                lock_timeout: DEFAULT_LOCK_TIMEOUT,
                idle_in_transaction_session_timeout: DEFAULT_IDLE_IN_TRANSACTION_SESSION_TIMEOUT,
                application_name: application_name.into(),
            },
        }
    }

    /// Formats options as a string for tokio-postgres connection.
    ///
    /// Returns space-separated `-c key=value` pairs suitable for the options
    /// parameter.
    pub fn to_options_string(&self) -> String {
        format!(
            "-c datestyle={} -c intervalstyle={} -c extra_float_digits={} -c client_encoding={} \
             -c timezone={} -c bytea_output={} -c statement_timeout={} -c lock_timeout={} -c \
             idle_in_transaction_session_timeout={} -c application_name={}",
            self.datestyle,
            self.intervalstyle,
            self.extra_float_digits,
            self.client_encoding,
            self.timezone,
            self.bytea_output,
            self.statement_timeout,
            self.lock_timeout,
            self.idle_in_transaction_session_timeout,
            self.application_name
        )
    }

    /// Formats options as key-value pairs for sqlx connection.
    ///
    /// Returns a vector of (key, value) tuples suitable for sqlx configuration.
    pub fn to_key_value_pairs(&self) -> Vec<(String, String)> {
        vec![
            ("datestyle".to_owned(), self.datestyle.clone()),
            ("intervalstyle".to_owned(), self.intervalstyle.clone()),
            ("extra_float_digits".to_owned(), self.extra_float_digits.to_string()),
            ("client_encoding".to_owned(), self.client_encoding.clone()),
            ("timezone".to_owned(), self.timezone.clone()),
            ("bytea_output".to_owned(), self.bytea_output.clone()),
            ("statement_timeout".to_owned(), self.statement_timeout.to_string()),
            ("lock_timeout".to_owned(), self.lock_timeout.to_string()),
            (
                "idle_in_transaction_session_timeout".to_owned(),
                self.idle_in_transaction_session_timeout.to_string(),
            ),
            ("application_name".to_owned(), self.application_name.clone()),
        ]
    }
}

/// Builder for [`PgConnectionOptions`] with common ETL defaults.
///
/// Workload-specific options should prefer this builder over constructing
/// [`PgConnectionOptions`] directly so shared Postgres session invariants
/// remain consistent across connection types.
#[derive(Debug, Clone)]
pub struct PgConnectionOptionsBuilder {
    /// Options being configured.
    options: PgConnectionOptions,
}

impl PgConnectionOptionsBuilder {
    /// Overrides the statement timeout in milliseconds.
    pub fn statement_timeout(mut self, statement_timeout: u32) -> Self {
        self.options.statement_timeout = statement_timeout;
        self
    }

    /// Overrides the lock timeout in milliseconds.
    pub fn lock_timeout(mut self, lock_timeout: u32) -> Self {
        self.options.lock_timeout = lock_timeout;
        self
    }

    /// Overrides the idle-in-transaction session timeout in milliseconds.
    pub fn idle_in_transaction_session_timeout(
        mut self,
        idle_in_transaction_session_timeout: u32,
    ) -> Self {
        self.options.idle_in_transaction_session_timeout = idle_in_transaction_session_timeout;
        self
    }

    /// Builds the finalized connection options.
    pub fn build(self) -> PgConnectionOptions {
        self.options
    }
}

/// Postgres database connection configuration.
///
/// Contains all parameters required to establish a connection to a Postgres
/// database, including authentication, TLS settings, and connection options.
///
/// This intentionally does not implement [`Serialize`] to avoid accidentally
/// leaking secrets in the config into serialized forms.
#[derive(Debug, Clone, Deserialize)]
pub struct PgConnectionConfig {
    /// Hostname or IP address of the Postgres server.
    pub host: String,
    /// Numeric IP address used for the TCP connection.
    ///
    /// When present, this is used as the network target while [`Self::host`]
    /// remains the database hostname used for TLS identity. This matches
    /// libpq's `hostaddr` behavior for Postgres clients that support separate
    /// host and hostaddr values.
    pub hostaddr: Option<IpAddr>,
    /// Port number on which the Postgres server is listening.
    pub port: u16,
    /// Name of the Postgres database to connect to.
    pub name: String,
    /// Username for authenticating with the Postgres server.
    pub username: String,
    /// Password for the specified user. This field is sensitive and redacted in
    /// debug output.
    pub password: Option<SecretString>,
    /// TLS configuration for secure connections.
    pub tls: TlsConfig,
    /// TCP keepalive configuration for connection health monitoring.
    #[serde(default)]
    pub keepalive: TcpKeepaliveConfig,
}

impl Validate for PgConnectionConfig {}

impl Config for PgConnectionConfig {
    const LIST_PARSE_KEYS: &'static [&'static str] = &[];
}

/// Same as [`PgConnectionConfig`] but without secrets. This type implements
/// [`Serialize`] because it does not contains secrets so is safe to serialize.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PgConnectionConfigWithoutSecrets {
    /// Hostname or IP address of the Postgres server.
    pub host: String,
    /// Numeric IP address used for the TCP connection.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hostaddr: Option<IpAddr>,
    /// Port number on which the Postgres server is listening.
    pub port: u16,
    /// Name of the Postgres database to connect to.
    pub name: String,
    /// Username for authenticating with the Postgres server.
    pub username: String,
    /// TLS configuration for secure connections.
    pub tls: TlsConfig,
    /// TCP keepalive configuration for connection health monitoring.
    #[serde(default)]
    pub keepalive: TcpKeepaliveConfig,
}

impl Validate for PgConnectionConfigWithoutSecrets {}

impl From<PgConnectionConfig> for PgConnectionConfigWithoutSecrets {
    fn from(value: PgConnectionConfig) -> Self {
        // An exhaustive pattern makes new fields a compile error here until
        // the conversion explicitly forwards or discards them.
        let PgConnectionConfig {
            host,
            hostaddr,
            port,
            name,
            username,
            password: _,
            tls,
            keepalive,
        } = value;

        Self { host, hostaddr, port, name, username, tls, keepalive }
    }
}

/// TLS configuration for secure Postgres connections.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TlsConfig {
    /// PEM-encoded trusted root certificates.
    pub trusted_root_certs: String,
    /// Whether TLS is enabled for the connection.
    pub enabled: bool,
}

impl Validate for TlsConfig {}

impl TlsConfig {
    /// Returns a TLS configuration that disables TLS.
    pub fn disabled() -> Self {
        Self { trusted_root_certs: "".to_owned(), enabled: false }
    }
}

/// TCP keepalive configuration for Postgres connections.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TcpKeepaliveConfig {
    /// Time in seconds a connection must be idle before sending keepalive
    /// probes.
    pub idle_secs: u64,
    /// Time in seconds between individual keepalive probes.
    pub interval_secs: u64,
    /// Number of keepalive probes to send before considering the connection
    /// dead.
    pub retries: u16,
}

impl Validate for TcpKeepaliveConfig {}

impl Default for TcpKeepaliveConfig {
    fn default() -> Self {
        Self { idle_secs: 30, interval_secs: 10, retries: 3 }
    }
}

/// Trait for converting configuration to database client connection options.
///
/// Provides a common interface for creating connection options for different
/// Postgres client libraries (sqlx and tokio-postgres) while centralizing
/// configuration in [`PgConnectionConfig`].
pub trait IntoConnectOptions<Output> {
    /// Creates connection options without specifying a database.
    ///
    /// Used for administrative operations like database creation that require
    /// connecting to the Postgres server without targeting a specific database.
    ///
    /// When `options` is `None`, no Postgres session parameters are applied.
    /// When `options` is `Some`, applies connection-type-specific options.
    fn without_db(&self, options: Option<&PgConnectionOptions>) -> Output;

    /// Creates connection options for connecting to the configured database.
    ///
    /// Includes all connection parameters including the specific database name.
    ///
    /// When `options` is `None`, no Postgres session parameters are applied.
    /// When `options` is `Some`, applies connection-type-specific options.
    fn with_db(&self, options: Option<&PgConnectionOptions>) -> Output;
}

impl IntoConnectOptions<SqlxConnectOptions> for PgConnectionConfig {
    /// Creates sqlx connection options without database name.
    fn without_db(&self, options: Option<&PgConnectionOptions>) -> SqlxConnectOptions {
        let ssl_mode = if self.tls.enabled { SqlxSslMode::VerifyFull } else { SqlxSslMode::Prefer };
        let mut connect_options = SqlxConnectOptions::new_without_pgpass()
            .host(&self.host)
            .clear_hostaddr()
            .username(&self.username)
            .port(self.port)
            .ssl_mode(ssl_mode)
            .ssl_root_cert_from_pem(self.tls.trusted_root_certs.clone().into_bytes());

        if let Some(hostaddr) = self.hostaddr {
            connect_options = connect_options.hostaddr(hostaddr);

            // Address-only TCP configurations have no DNS identity to verify.
            if self.host.is_empty() || self.host.starts_with('/') {
                connect_options = connect_options.host(&hostaddr.to_string());
            }
        }

        // Always override SQLx's inherited PGPASSWORD, including when no
        // password is configured.
        connect_options = connect_options
            .password(self.password.as_ref().map_or("", |password| password.expose_secret()));

        // TODO: Apply the configured TCP keepalive settings when SQLx supports
        // them for Postgres.

        // Apply options if provided
        if let Some(opts) = options {
            connect_options = connect_options.options(opts.to_key_value_pairs());
        }

        connect_options
    }

    /// Creates sqlx connection options with database name.
    fn with_db(&self, options: Option<&PgConnectionOptions>) -> SqlxConnectOptions {
        let connect_options: SqlxConnectOptions = self.without_db(options);
        connect_options.database(&self.name)
    }
}

impl IntoConnectOptions<TokioPgConnectOptions> for PgConnectionConfig {
    /// Creates tokio-postgres connection options without database name.
    fn without_db(&self, options: Option<&PgConnectionOptions>) -> TokioPgConnectOptions {
        let ssl_mode =
            if self.tls.enabled { TokioPgSslMode::VerifyFull } else { TokioPgSslMode::Prefer };
        let mut config = TokioPgConnectOptions::new();
        config
            .host(self.host.clone())
            .port(self.port)
            .user(self.username.clone())
            //
            // We set only ssl_mode from the tls config here and not trusted_root_certs because we
            // are using rustls for tls connections and rust_postgres crate doesn't yet support
            // rustls. See the following for details:
            //
            // * PgReplicationClient::connect_tls method
            // * https://github.com/sfackler/rust-postgres/issues/421
            //
            // TODO: Does setting ssl mode has an effect here?
            .ssl_mode(ssl_mode);

        if let Some(hostaddr) = self.hostaddr {
            config.hostaddr(hostaddr);
        }

        if let Some(password) = &self.password {
            config.password(password.expose_secret());
        }

        // Always enable TCP keepalive to prevent idle connection timeouts,
        // especially on managed Postgres services like Supabase. This is
        // critical during parallel table copies where the main connection holds
        // an exported snapshot but sits idle while child connections perform
        // the actual data copy.
        config
            .keepalives(true)
            .keepalives_idle(Duration::from_secs(self.keepalive.idle_secs))
            .keepalives_interval(Duration::from_secs(self.keepalive.interval_secs))
            .keepalives_retries(u32::from(self.keepalive.retries));

        // Apply options if provided
        if let Some(opts) = options {
            config.options(opts.to_options_string());
        }

        config
    }

    /// Creates tokio-postgres connection options with database name.
    fn with_db(&self, options: Option<&PgConnectionOptions>) -> TokioPgConnectOptions {
        let mut config: TokioPgConnectOptions = self.without_db(options);
        config.dbname(self.name.clone());
        config
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use serde_json::{json, to_value};
    use sqlx::ConnectOptions;

    use super::*;

    fn pg_connection_config(hostaddr: Option<IpAddr>) -> PgConnectionConfig {
        PgConnectionConfig {
            host: "db.abcdefghijklmnopqrst.supabase.co".to_owned(),
            hostaddr,
            port: 5432,
            name: "postgres".to_owned(),
            username: "postgres".to_owned(),
            password: None,
            tls: TlsConfig { trusted_root_certs: "root-certs".to_owned(), enabled: true },
            keepalive: TcpKeepaliveConfig::default(),
        }
    }

    #[test]
    fn replication_options_string_format() {
        let options = PgConnectionOptions::builder("supabase_etl_replicator_streaming")
            .statement_timeout(0)
            .lock_timeout(0)
            .idle_in_transaction_session_timeout(0)
            .build();
        let options_string = options.to_options_string();

        assert_eq!(
            options_string,
            "-c datestyle=ISO -c intervalstyle=postgres -c extra_float_digits=3 -c \
             client_encoding=UTF8 -c timezone=UTC -c bytea_output=hex -c statement_timeout=0 -c \
             lock_timeout=0 -c idle_in_transaction_session_timeout=0 -c \
             application_name=supabase_etl_replicator_streaming"
        );
    }

    #[test]
    fn out_of_band_options_key_value_pairs() {
        let options = PgConnectionOptions::builder("supabase_etl_replicator_out_of_band").build();
        let pairs = options.to_key_value_pairs();

        assert_eq!(pairs.len(), 10);
        assert!(pairs.contains(&("datestyle".to_owned(), "ISO".to_owned())));
        assert!(pairs.contains(&("intervalstyle".to_owned(), "postgres".to_owned())));
        assert!(pairs.contains(&("extra_float_digits".to_owned(), "3".to_owned())));
        assert!(pairs.contains(&("client_encoding".to_owned(), "UTF8".to_owned())));
        assert!(pairs.contains(&("timezone".to_owned(), "UTC".to_owned())));
        assert!(pairs.contains(&("bytea_output".to_owned(), "hex".to_owned())));
        assert!(pairs.contains(&("statement_timeout".to_owned(), "30000".to_owned())));
        assert!(pairs.contains(&("lock_timeout".to_owned(), "10000".to_owned())));
        assert!(
            pairs.contains(&("idle_in_transaction_session_timeout".to_owned(), "60000".to_owned()))
        );
        assert!(pairs.contains(&(
            "application_name".to_owned(),
            "supabase_etl_replicator_out_of_band".to_owned()
        )));
    }

    #[test]
    fn builder_applies_common_defaults_and_overrides() {
        let options = PgConnectionOptions::builder("custom_workload")
            .statement_timeout(45_000)
            .lock_timeout(6_000)
            .build();

        assert_eq!(options.datestyle, "ISO");
        assert_eq!(options.intervalstyle, "postgres");
        assert_eq!(options.extra_float_digits, 3);
        assert_eq!(options.client_encoding, "UTF8");
        assert_eq!(options.timezone, "UTC");
        assert_eq!(options.bytea_output, "hex");
        assert_eq!(options.statement_timeout, 45_000);
        assert_eq!(options.lock_timeout, 6_000);
        assert_eq!(options.idle_in_transaction_session_timeout, 60_000);
        assert_eq!(options.application_name, "custom_workload");
    }

    /// Verifies that explicit options override the ambient password and
    /// address.
    #[test]
    fn sqlx_options_ignore_ambient_password_and_address() {
        if std::env::var_os("ETL_CONFIG_TEST_OPTIONS_CHILD").is_none() {
            // Set the variables before starting the child to avoid mutating the
            // environment while other tests or libraries may read it.
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "shared::connection::tests::sqlx_options_ignore_ambient_password_and_address",
                ])
                .env("ETL_CONFIG_TEST_OPTIONS_CHILD", "1")
                .env("PGHOSTADDR", "192.0.2.99")
                .env("PGPASSWORD", "placeholderambientpassword")
                .output()
                .unwrap();
            let stdout = String::from_utf8(output.stdout).unwrap();
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert!(output.status.success(), "{stdout}\n{stderr}");
            assert!(stdout.contains("1 passed;"), "{stdout}");
            return;
        }

        for password in [None, Some(""), Some("placeholderconfiguredpassword")] {
            let mut config = pg_connection_config(None);
            config.host = "example.com".to_owned();
            config.password = password.map(SecretString::from);
            let options: SqlxConnectOptions = config.with_db(None);

            let url = options.to_url_lossy();
            assert!(!url.query_pairs().any(|(key, _)| key == "hostaddr"));
            // URL serialization normalizes an empty password to absence.
            assert_eq!(url.password(), password.filter(|password| !password.is_empty()));
        }
    }

    #[test]
    fn sqlx_options_use_hostaddr_as_network_target() {
        for address in ["192.0.2.10", "2001:db8::10"] {
            let config = pg_connection_config(Some(address.parse().unwrap()));

            let options: SqlxConnectOptions = config.with_db(None);

            assert_eq!(options.get_host(), config.host);
            assert!(
                options
                    .to_url_lossy()
                    .query_pairs()
                    .any(|(key, value)| { key == "hostaddr" && value == address })
            );
            assert!(matches!(options.get_ssl_mode(), SqlxSslMode::VerifyFull));
        }
    }

    /// The TLS flag controls verification regardless of address selection.
    #[test]
    fn sqlx_options_preserve_tls_policy() {
        for hostaddr in [None, Some("192.0.2.10".parse().unwrap())] {
            let mut config = pg_connection_config(hostaddr);
            let options: SqlxConnectOptions = config.with_db(None);

            assert_eq!(options.get_host(), config.host);
            assert!(matches!(options.get_ssl_mode(), SqlxSslMode::VerifyFull));

            config.tls.enabled = false;
            let options: SqlxConnectOptions = config.with_db(None);

            assert!(matches!(options.get_ssl_mode(), SqlxSslMode::Prefer));
        }
    }

    /// An address-only pin verifies the IP rather than an ambient hostname.
    #[test]
    fn sqlx_address_only_pin_uses_ip_identity() {
        for host in ["", "/tmp"] {
            let mut config = pg_connection_config(Some("192.0.2.10".parse().unwrap()));
            config.host = host.to_owned();

            let options: SqlxConnectOptions = config.with_db(None);

            assert_eq!(options.get_host(), "192.0.2.10");
            assert!(options.get_socket().is_none());
            assert!(matches!(options.get_ssl_mode(), SqlxSslMode::VerifyFull));
        }
    }

    #[test]
    fn config_without_secrets_serializes_only_public_fields() {
        let hostaddr = "2001:db8::10".parse().unwrap();
        let mut config = pg_connection_config(Some(hostaddr));
        config.password = Some(SecretString::from("placeholder-password"));
        config.keepalive = TcpKeepaliveConfig { idle_secs: 45, interval_secs: 15, retries: 5 };

        let config_without_secrets = PgConnectionConfigWithoutSecrets::from(config);
        let serialized = to_value(&config_without_secrets).unwrap();

        assert_eq!(
            serialized,
            json!({
                "host": "db.abcdefghijklmnopqrst.supabase.co",
                "hostaddr": "2001:db8::10",
                "port": 5432,
                "name": "postgres",
                "username": "postgres",
                "tls": { "trusted_root_certs": "root-certs", "enabled": true },
                "keepalive": { "idle_secs": 45, "interval_secs": 15, "retries": 5 },
            })
        );
    }

    #[test]
    fn tokio_postgres_options_keep_host_and_hostaddr_separate() {
        let hostaddr = "2a05:d014:1c06:5f0c:d7a9:8616:bee2:30df".parse().unwrap();
        let config = pg_connection_config(Some(hostaddr));

        let options: TokioPgConnectOptions = config.with_db(None);

        assert_eq!(options.get_hostaddrs(), &[hostaddr]);
        match options.get_hosts().first().expect("host is configured") {
            tokio_postgres::config::Host::Tcp(host) => {
                assert_eq!(host, "db.abcdefghijklmnopqrst.supabase.co");
            }
            #[cfg(unix)]
            tokio_postgres::config::Host::Unix(_) => panic!("expected tcp host"),
        }
    }
}
