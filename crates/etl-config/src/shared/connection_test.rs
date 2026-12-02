use std::process::Command;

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
fn config_without_secrets_preserves_hostaddr() {
    let hostaddr = "2a05:d014:1c06:5f0c:d7a9:8616:bee2:30df".parse().unwrap();
    let config = pg_connection_config(Some(hostaddr));

    let config_without_secrets = PgConnectionConfigWithoutSecrets::from(config);
    let serialized = serde_json::to_value(&config_without_secrets).unwrap();

    assert_eq!(config_without_secrets.hostaddr, Some(hostaddr));
    assert_eq!(serialized["hostaddr"], hostaddr.to_string());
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
