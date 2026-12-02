use std::fs;

use duckdb::Connection;
use tempfile::TempDir;

use super::*;

fn vendored_root_with_files(platform_dir: &str) -> TempDir {
    let tempdir = TempDir::new().unwrap();
    let extension_dir = tempdir.path().join(DUCKDB_EXTENSION_VERSION).join(platform_dir);
    fs::create_dir_all(&extension_dir).unwrap();
    for filename in [
        DUCKLAKE_EXTENSION_FILE,
        ICU_EXTENSION_FILE,
        HTTPFS_EXTENSION_FILE,
        POSTGRES_SCANNER_EXTENSION_FILE,
    ] {
        fs::write(extension_dir.join(filename), []).unwrap();
    }

    tempdir
}

/// Ensures the release label and vendored extensions match the linked
/// sources.
#[test]
fn extension_version_matches_linked_duckdb() {
    let connection = Connection::open_in_memory().unwrap();
    let (version, source_id): (String, String) = connection
        .query_row("select library_version, source_id from pragma_version()", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();

    assert_eq!(version, format!("v{DUCKDB_EXTENSION_VERSION}"));
    assert_eq!(source_id, "8d78114e90");
}

/// Setup creates the current format but preserves existing catalog versions
/// and data.
#[test]
fn setup_creates_v1_1_and_preserves_existing_catalog_versions() {
    for (initial_version, expected_version) in
        [(None, "1.1"), (Some("1.0"), "1.0"), (Some("1.1"), "1.1")]
    {
        let temp = TempDir::new().unwrap();
        let catalog_url = Url::from_file_path(temp.path().join("catalog.duckdb")).unwrap();
        let data_url = Url::from_directory_path(temp.path().join("data")).unwrap();
        let plan = build_setup_plan(
            &catalog_url,
            &data_url,
            None,
            None,
            &DuckLakeWriterConfig::default(),
            crate::ducklake::ATTACH_DATA_INLINING_ROW_LIMIT,
        )
        .unwrap();
        let conn = Connection::open_in_memory().unwrap();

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

/// An older catalog fails before schema migration, with an actionable
/// version mismatch instead of silently changing its format.
#[test]
fn setup_rejects_legacy_catalog_without_migrating() {
    let temp = TempDir::new().unwrap();
    let catalog_path = temp.path().join("legacy.duckdb");
    let catalog_url = Url::from_file_path(&catalog_path).unwrap();
    let data_url = Url::from_directory_path(temp.path().join("data")).unwrap();
    {
        let metadata = Connection::open(&catalog_path).unwrap();
        // Only the version record is needed: the format check must happen
        // before the extension uses or migrates any other metadata tables.
        metadata
            .execute_batch(
                "create table ducklake_metadata (key varchar, value varchar); insert into \
                 ducklake_metadata values ('version', '0.3');",
            )
            .unwrap();
    }

    let plan = build_setup_plan(
        &catalog_url,
        &data_url,
        None,
        None,
        &DuckLakeWriterConfig::default(),
        crate::ducklake::ATTACH_DATA_INLINING_ROW_LIMIT,
    )
    .unwrap();
    let conn = Connection::open_in_memory().unwrap();
    let (phase, error) = plan
        .steps()
        .iter()
        .find_map(|step| conn.execute_batch(&step.sql).err().map(|error| (step.label, error)))
        .unwrap();

    assert_eq!(phase, "attach_catalog");
    assert!(error.to_string().contains("catalog version is 0.3"));
    assert!(error.to_string().contains("requires version 1.1"));
    drop(conn);
    let metadata = Connection::open(&catalog_path).unwrap();
    let version: String = metadata
        .query_row("select value from ducklake_metadata where key = 'version'", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(version, "0.3");
}

#[test]
fn catalog_conninfo_from_file_url() {
    let catalog_url = Url::from_file_path("/tmp/catalog.ducklake").unwrap();
    assert_eq!(catalog_attach_target(&catalog_url).unwrap(), catalog_url.as_str());
}

#[test]
fn quote_libpq_conninfo_value_test() {
    assert_eq!(quote_libpq_conninfo_value("pa'ss\\word"), "'pa\\'ss\\\\word'");
    assert_eq!(quote_libpq_conninfo_value("value with spaces"), "'value with spaces'");
}

#[test]
fn catalog_conninfo_from_postgres_url_round_trip() {
    let url = Url::parse("postgres://bnj@localhost:5432/ducklake_catalog").unwrap();
    let conninfo = catalog_conninfo_from_url(&url).unwrap();
    let parsed = PgConfig::from_str(conninfo.strip_prefix("postgres:").unwrap()).unwrap();

    assert!(!conninfo.contains("load_balance_hosts"));
    assert!(!conninfo.contains("channel_binding"));
    assert!(!conninfo.contains("target_session_attrs"));
    assert!(!conninfo.contains("sslmode="));
    assert!(!conninfo.contains("keepalives="));
    assert_eq!(parsed.get_user(), Some("bnj"));
    assert_eq!(parsed.get_dbname(), Some("ducklake_catalog"));
    assert_eq!(parsed.get_ports(), &[5432]);
    assert_eq!(serialize_hosts(parsed.get_hosts()).unwrap(), "localhost");
}

#[test]
fn catalog_conninfo_from_postgres_ipv6_url_uses_libpq_host_syntax() {
    let url = Url::parse(
        "postgres://user@[2406:da18:1d63:9b01:df66:7be6:5158:2151]:5432/postgres?sslmode=prefer",
    )
    .unwrap();
    let conninfo = catalog_conninfo_from_url(&url).unwrap();
    let parsed = PgConfig::from_str(conninfo.strip_prefix("postgres:").unwrap()).unwrap();

    assert!(!conninfo.contains("[2406:da18"));
    assert_eq!(
        serialize_hosts(parsed.get_hosts()).unwrap(),
        "2406:da18:1d63:9b01:df66:7be6:5158:2151"
    );
    assert_eq!(parsed.get_ports(), &[5432]);
    assert_eq!(parsed.get_ssl_mode(), SslMode::Prefer);
}

#[test]
fn catalog_conninfo_from_postgres_ipv6_url_with_password_matches_expected_shape() {
    let url = Url::parse(
        "postgres://postgres:debug-password@[2406:da18:1d63:9b01:7f24:6b65:7aa:cac8]:5432/\
         postgres?sslmode=prefer",
    )
    .unwrap();
    let conninfo = catalog_conninfo_from_url(&url).unwrap();

    assert_eq!(
        conninfo,
        "postgres:host='2406:da18:1d63:9b01:7f24:6b65:7aa:cac8' port='5432' dbname='postgres' \
         user='postgres' password='debug-password' sslmode=prefer"
    );
}

#[test]
fn sqlx_connect_options_from_postgres_ipv6_url_keeps_bracketed_host() {
    let options = sqlx::postgres::PgConnectOptions::from_str(
        "postgres://postgres:debug-password@[2406:da18:1d63:9b01:7f24:6b65:7aa:cac8]:5432/\
         postgres?sslmode=prefer",
    )
    .unwrap();

    assert_eq!(options.get_host(), "[2406:da18:1d63:9b01:7f24:6b65:7aa:cac8]");
    assert_eq!(options.get_port(), 5432);
    assert_eq!(options.get_database(), Some("postgres"));
    assert_eq!(options.get_username(), "postgres");
    assert!(matches!(options.get_ssl_mode(), sqlx::postgres::PgSslMode::Prefer));
}

#[test]
fn catalog_conninfo_from_postgres_url_with_password_and_query_params_round_trip() {
    let url = Url::parse(
        "postgres://user:pa%27ss%5Cword@localhost:5433/mydb?sslmode=disable&connect_timeout=10&\
         tcp_user_timeout=1500&application_name=myapp",
    )
    .unwrap();
    let conninfo = catalog_conninfo_from_url(&url).unwrap();
    let parsed = PgConfig::from_str(conninfo.strip_prefix("postgres:").unwrap()).unwrap();

    assert_eq!(parsed.get_user(), Some("user"));
    assert_eq!(parsed.get_dbname(), Some("mydb"));
    assert_eq!(parsed.get_ports(), &[5433]);
    assert_eq!(std::str::from_utf8(parsed.get_password().unwrap()).unwrap(), "pa'ss\\word");
    assert_eq!(parsed.get_ssl_mode(), SslMode::Disable);
    assert_eq!(parsed.get_connect_timeout().unwrap().as_secs(), 10);
    assert!(conninfo.contains("tcp_user_timeout=1500"));
    assert_eq!(parsed.get_application_name(), Some("myapp"));
}

#[test]
fn catalog_conninfo_rejects_explicit_unsupported_query_parameters() {
    for parameter in [
        "channel_binding=require",
        "load_balance_hosts=random",
        "replication=database",
        "target_session_attrs=read-write",
    ] {
        let url = Url::parse(&format!("postgres://user@localhost/mydb?{parameter}")).unwrap();
        let err = catalog_conninfo_from_url(&url).unwrap_err();

        assert_eq!(err.kind(), ErrorKind::ConfigError);
        assert!(err.to_string().contains(parameter.split('=').next().unwrap()));
    }
}

#[test]
fn catalog_conninfo_rejects_unsupported_catalog_scheme() {
    let err =
        catalog_attach_target(&Url::parse("https://example.com/catalog").unwrap()).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigError);
}

#[test]
fn validate_data_path_rejects_unsupported_scheme() {
    let err = build_setup_sql(
        &Url::from_file_path("/tmp/catalog.ducklake").unwrap(),
        &Url::parse("https://example.com/lake").unwrap(),
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigError);

    let err = build_setup_sql(
        &Url::from_file_path("/tmp/catalog.ducklake").unwrap(),
        &Url::parse("az://container/lake").unwrap(),
        None,
        None,
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigError);
}

#[test]
fn duckdb_extension_strategy_linux_amd64_uses_install_flow_without_vendored_extensions() {
    let tempdir = TempDir::new().unwrap();

    assert_eq!(
        duckdb_extension_strategy("linux", "x86_64", None, tempdir.path(), tempdir.path()).unwrap(),
        DuckDbExtensionStrategy::InstallFromRepository
    );
}

#[test]
fn duckdb_extension_strategy_linux_arm64_uses_vendored_extensions_when_present() {
    let repo_root = vendored_root_with_files("linux_arm64");
    let container_root = TempDir::new().unwrap();

    assert_eq!(
        duckdb_extension_strategy(
            "linux",
            "aarch64",
            None,
            container_root.path(),
            repo_root.path(),
        )
        .unwrap(),
        DuckDbExtensionStrategy::VendoredLocal { platform_dir: "linux_arm64" }
    );
}

#[test]
fn duckdb_extension_strategy_macos_uses_install_flow_without_vendored_extensions() {
    let tempdir = TempDir::new().unwrap();

    assert_eq!(
        duckdb_extension_strategy("macos", "aarch64", None, tempdir.path(), tempdir.path())
            .unwrap(),
        DuckDbExtensionStrategy::InstallFromRepository
    );
}

#[test]
fn duckdb_extension_strategy_macos_arm64_uses_vendored_extensions_when_present() {
    let repo_root = vendored_root_with_files("osx_arm64");
    let container_root = TempDir::new().unwrap();

    assert_eq!(
        duckdb_extension_strategy(
            "macos",
            "aarch64",
            None,
            container_root.path(),
            repo_root.path(),
        )
        .unwrap(),
        DuckDbExtensionStrategy::VendoredLocal { platform_dir: "osx_arm64" }
    );
}

#[test]
fn duckdb_extension_strategy_windows_uses_install_flow() {
    let tempdir = TempDir::new().unwrap();

    assert_eq!(
        duckdb_extension_strategy("windows", "x86_64", None, tempdir.path(), tempdir.path())
            .unwrap(),
        DuckDbExtensionStrategy::InstallFromRepository
    );
}

#[test]
fn duckdb_extension_strategy_rejects_unsupported_linux_architecture() {
    let tempdir = TempDir::new().unwrap();
    let err = duckdb_extension_strategy("linux", "riscv64", None, tempdir.path(), tempdir.path())
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigError);
}

#[test]
fn vendored_extension_dir_uses_env_override_first() {
    let env_root = vendored_root_with_files("linux_amd64");
    let fallback_root = TempDir::new().unwrap();

    let resolved = vendored_extension_dir(
        "linux_amd64",
        Some(env_root.path().to_path_buf()),
        fallback_root.path(),
        fallback_root.path(),
    )
    .unwrap();

    assert_eq!(
        resolved.unwrap(),
        env_root.path().join(DUCKDB_EXTENSION_VERSION).join("linux_amd64")
    );
}

#[test]
fn vendored_extension_dir_falls_back_to_repo_root() {
    let repo_root = vendored_root_with_files("linux_arm64");
    let container_root = TempDir::new().unwrap();

    let resolved =
        vendored_extension_dir("linux_arm64", None, container_root.path(), repo_root.path())
            .unwrap();

    assert_eq!(
        resolved.unwrap(),
        repo_root.path().join(DUCKDB_EXTENSION_VERSION).join("linux_arm64")
    );
}

#[test]
fn vendored_extension_dir_falls_back_to_container_root() {
    let container_root = vendored_root_with_files("linux_amd64");
    let repo_root = TempDir::new().unwrap();

    let resolved =
        vendored_extension_dir("linux_amd64", None, container_root.path(), repo_root.path())
            .unwrap();

    assert_eq!(
        resolved.unwrap(),
        container_root.path().join(DUCKDB_EXTENSION_VERSION).join("linux_amd64")
    );
}

#[test]
fn vendored_extension_dir_rejects_missing_extensions() {
    let tempdir = TempDir::new().unwrap();
    let err = vendored_extension_dir(
        "linux_amd64",
        Some(tempdir.path().to_path_buf()),
        tempdir.path(),
        tempdir.path(),
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigError);
}

#[test]
fn vendored_extension_dir_returns_none_when_not_present() {
    let tempdir = TempDir::new().unwrap();
    let resolved =
        vendored_extension_dir("linux_amd64", None, tempdir.path(), tempdir.path()).unwrap();

    assert!(resolved.is_none());
}

#[test]
fn build_setup_sql_linux_vendored_local() {
    let vendored_root = vendored_root_with_files("linux_amd64");
    let catalog_url = Url::from_file_path("/tmp/catalog.ducklake").unwrap();
    let data_url = Url::from_file_path("/tmp/lake_data").unwrap();
    let sql = build_setup_sql_with_strategy(
        &catalog_url,
        &data_url,
        None,
        None,
        DuckDbExtensionStrategy::VendoredLocal { platform_dir: "linux_amd64" },
        Some(vendored_root.path().join(DUCKDB_EXTENSION_VERSION).join("linux_amd64").as_path()),
    )
    .unwrap();

    assert!(!sql.contains("INSTALL"));
    assert!(sql.contains("LOAD '/"));
    assert!(sql.contains(DUCKLAKE_EXTENSION_FILE));
    assert!(!sql.contains("postgres"));
    assert!(!sql.contains("httpfs"));
    assert!(!sql.contains("json"));
    assert!(sql.contains(&quote_literal(&format!("ducklake:{}", catalog_url.as_str()))));
    assert!(sql.contains(&format!("DATA_PATH {}", quote_literal(data_url.as_str()))));
    assert!(sql.contains(&format!(
        "DATA_INLINING_ROW_LIMIT {}",
        crate::ducklake::ATTACH_DATA_INLINING_ROW_LIMIT
    )));
    assert!(sql.contains("AUTOMATIC_MIGRATION false"));
    assert!(!sql.contains("DUCKLAKE_VERSION"));
}

#[test]
fn build_setup_sql_macos_vendored_local() {
    let vendored_root = vendored_root_with_files("osx_arm64");
    let catalog_url = Url::from_file_path("/tmp/catalog.ducklake").unwrap();
    let data_url = Url::from_file_path("/tmp/lake_data").unwrap();
    let extension_dir = vendored_root.path().join(DUCKDB_EXTENSION_VERSION).join("osx_arm64");
    let sql = build_setup_sql_with_strategy(
        &catalog_url,
        &data_url,
        None,
        None,
        DuckDbExtensionStrategy::VendoredLocal { platform_dir: "osx_arm64" },
        Some(&extension_dir),
    )
    .unwrap();

    assert!(!sql.contains("INSTALL"));
    assert!(sql.contains("LOAD '/"));
    assert!(sql.contains(DUCKLAKE_EXTENSION_FILE));
    assert!(!sql.contains("postgres"));
    assert!(!sql.contains("httpfs"));
    assert!(!sql.contains("json"));
}

#[test]
fn build_setup_sql_legacy_install_postgres_local_data() {
    let catalog_url = Url::parse("postgres://bnj@localhost:5432/ducklake_catalog").unwrap();
    let data_url = Url::from_file_path("/tmp/lake_data").unwrap();
    let sql = build_setup_sql_with_strategy(
        &catalog_url,
        &data_url,
        None,
        None,
        DuckDbExtensionStrategy::InstallFromRepository,
        None,
    )
    .unwrap();

    assert!(sql.contains("INSTALL ducklake"));
    assert!(sql.contains("LOAD ducklake"));
    assert!(sql.contains("INSTALL postgres"));
    assert!(sql.contains("LOAD postgres"));
    assert!(!sql.contains("httpfs"));
    assert!(!sql.contains("json"));
    assert!(!sql.contains("ducklake:postgres://"));
    assert!(sql.contains("ducklake:postgres:"));
    assert!(sql.contains(&format!("DATA_PATH {}", quote_literal(data_url.as_str()))));
    assert!(sql.contains(&format!(
        "DATA_INLINING_ROW_LIMIT {}",
        crate::ducklake::ATTACH_DATA_INLINING_ROW_LIMIT
    )));
    assert!(sql.contains("AUTOMATIC_MIGRATION false"));
    assert!(!sql.contains("DUCKLAKE_VERSION"));
}

#[test]
fn build_setup_sql_linux_vendored_postgres_s3_data() {
    let vendored_root = vendored_root_with_files("linux_arm64");
    let catalog_url = Url::parse("postgres://user:pass@host/db").unwrap();
    let data_url = Url::parse("s3://my-bucket/lake/").unwrap();
    let extension_dir = vendored_root.path().join(DUCKDB_EXTENSION_VERSION).join("linux_arm64");
    let sql = build_setup_sql_with_strategy(
        &catalog_url,
        &data_url,
        None,
        None,
        DuckDbExtensionStrategy::VendoredLocal { platform_dir: "linux_arm64" },
        Some(&extension_dir),
    )
    .unwrap();

    assert!(!sql.contains("INSTALL"));
    assert!(sql.contains(DUCKLAKE_EXTENSION_FILE));
    assert!(sql.contains(POSTGRES_SCANNER_EXTENSION_FILE));
    assert!(sql.contains(HTTPFS_EXTENSION_FILE));
    assert!(!sql.contains("json"));
    assert!(!sql.contains("ducklake:postgres://"));
    assert!(sql.contains(&format!("DATA_PATH {}", quote_literal(data_url.as_str()))));
    assert!(sql.contains(&format!(
        "DATA_INLINING_ROW_LIMIT {}",
        crate::ducklake::ATTACH_DATA_INLINING_ROW_LIMIT
    )));
    assert!(sql.contains("AUTOMATIC_MIGRATION false"));
    assert!(!sql.contains("DUCKLAKE_VERSION"));
}

#[test]
fn build_setup_plan_linux_vendored_postgres_s3_data_has_expected_phases() {
    let vendored_root = vendored_root_with_files("linux_arm64");
    let catalog_url = Url::parse("postgres://user:pass@host/db").unwrap();
    let data_url = Url::parse("s3://my-bucket/lake/").unwrap();
    let s3 = S3Config {
        access_key_id: "key".to_owned(),
        secret_access_key: "secret".to_owned(),
        region: "eu-west-3".to_owned(),
        endpoint: Some("localhost:9000".to_owned()),
        url_style: "path".to_owned(),
        use_ssl: false,
    };
    let extension_dir = vendored_root.path().join(DUCKDB_EXTENSION_VERSION).join("linux_arm64");
    let plan = build_setup_plan_with_strategy(
        &catalog_url,
        &data_url,
        Some(&s3),
        Some("ducklake"),
        &DuckLakeWriterConfig::default(),
        DuckDbExtensionSetup {
            strategy: DuckDbExtensionStrategy::VendoredLocal { platform_dir: "linux_arm64" },
            vendored_root: Some(&extension_dir),
        },
        crate::ducklake::COPY_DATA_INLINING_ROW_LIMIT,
    )
    .unwrap();

    assert_eq!(plan.steps()[0].label, "validate_duckdb_version");
    duckdb::Connection::open_in_memory().unwrap().execute_batch(&plan.steps()[0].sql).unwrap();
    assert_eq!(plan.steps().len(), 6);
    assert_eq!(plan.steps()[1].label, "load_extensions");
    assert_eq!(plan.steps()[2].label, "configure_writer_session");
    assert_eq!(plan.steps()[3].label, "configure_object_store");
    assert_eq!(plan.steps()[4].label, "attach_catalog");
    assert_eq!(plan.steps()[5].label, "configure_parquet");
    assert!(plan.steps()[4].sql.contains("DATA_INLINING_ROW_LIMIT 0"));
    assert_eq!(plan.steps()[2].sql, "SET preserve_insertion_order = false; SET TimeZone = 'UTC';");
    assert_eq!(plan.connection_steps().count(), 1);
    assert_eq!(plan.connection_steps().next().unwrap().sql, plan.steps()[2].sql);
    assert!(plan.steps()[1].sql.contains(ICU_EXTENSION_FILE));
    assert!(plan.steps()[1].sql.contains(HTTPFS_EXTENSION_FILE));
    assert!(!plan.steps()[1].sql.contains("json"));
    assert!(plan.steps()[3].sql.contains("CREATE OR REPLACE SECRET"));
    assert!(plan.steps()[3].sql.contains("PROVIDER config"));
    assert!(plan.steps()[3].sql.contains(&format!("SCOPE {}", quote_literal(data_url.as_str()))));
    assert!(plan.steps()[3].sql.contains("URL_COMPATIBILITY_MODE true"));
    assert!(plan.steps()[4].sql.contains("ATTACH"));
    assert!(plan.steps()[4].sql.contains("METADATA_SCHEMA 'ducklake'"));
    assert!(plan.steps()[4].sql.contains("METADATA_CATALOG '__ducklake_metadata_lake'"));
    assert_eq!(
        plan.steps()[5].sql,
        configure_parquet_settings_sql(LAKE_CATALOG, &DuckLakeWriterConfig::default())
    );
}

#[test]
fn maintenance_target_file_size_uses_recommended_default() {
    let writer_config = DuckLakeWriterConfig::default();

    assert_eq!(
        maintenance_target_file_size_sql(writer_config.target_file_size()),
        "CALL ducklake_set_option('lake', 'target_file_size', '256MiB');"
    );
}

#[test]
fn maintenance_target_file_size_uses_configured_override() {
    let writer_config = DuckLakeWriterConfig::new(
        Some("64MB".to_owned()),
        Some("32MB".to_owned()),
        Some("500000".to_owned()),
    );

    assert_eq!(
        maintenance_target_file_size_sql(writer_config.target_file_size()),
        "CALL ducklake_set_option('lake', 'target_file_size', '64MB');"
    );
}

#[test]
fn resolve_expire_snapshots_older_than_uses_default() {
    assert_eq!(resolve_expire_snapshots_older_than(None), EXPIRE_SNAPSHOTS_OLDER_THAN);
    assert_eq!(resolve_expire_snapshots_older_than(Some("2 days")), "2 days");
}

/// Checks actual elapsed retention across calendar and mixed-sign
/// intervals.
#[test]
fn validate_expire_snapshots_older_than_sql_checks_minimum_retention() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    conn.execute_batch("create macro now() as timestamp '2026-03-01 12:00:00';").unwrap();

    for (retention, expected) in [
        ("1 day", true),
        ("24 hours", true),
        ("7 days", true),
        ("1 month", true),
        ("1 year", true),
        ("2 days -12 hours", true),
        ("0 seconds", false),
        ("-1 day", false),
        ("23 hours", false),
        ("1 day -1 microsecond", false),
        ("-1 year 361 days", false),
        ("1 month -29 days", false),
    ] {
        let sql = validate_expire_snapshots_older_than_sql(retention);
        let actual: bool = conn.query_row(&sql, [], |row| row.get(0)).unwrap();
        assert_eq!(actual, expected, "retention: {retention}");
    }

    for retention in ["", "not an interval", "1 day'"] {
        let sql = validate_expire_snapshots_older_than_sql(retention);
        assert!(conn.query_row(&sql, [], |row| row.get::<_, bool>(0)).is_err());
    }
}

#[test]
fn vendored_extension_strategy_disables_autoload() {
    assert!(
        DuckDbExtensionStrategy::VendoredLocal { platform_dir: "osx_arm64" }.disables_autoload()
    );
    assert!(!DuckDbExtensionStrategy::InstallFromRepository.disables_autoload());
}

#[test]
fn build_setup_sql_uses_pg_escape_for_literals() {
    let catalog_url = Url::parse("postgres://user:pa%27ss%5Cword@localhost:5432/mydb").unwrap();
    let data_url = Url::parse("s3://bucket/path").unwrap();
    let s3 = S3Config {
        access_key_id: "key'with".to_owned(),
        secret_access_key: "sec\\ret".to_owned(),
        region: "eu-west-1".to_owned(),
        endpoint: Some("localhost:9000/o'hare".to_owned()),
        url_style: "path".to_owned(),
        use_ssl: false,
    };
    let metadata_schema = "duck'lake";
    let sql = build_setup_sql(&catalog_url, &data_url, Some(&s3), Some(metadata_schema)).unwrap();

    assert!(sql.contains(&format!("KEY_ID {}", quote_literal(&s3.access_key_id))));
    assert!(sql.contains(&format!("SECRET {}", quote_literal(&s3.secret_access_key))));
    assert!(sql.contains(&format!("SCOPE {}", quote_literal(data_url.as_str()))));
    assert!(sql.contains(&format!("ENDPOINT {}", quote_literal(s3.endpoint.as_deref().unwrap()))));
    assert!(sql.contains(&format!("METADATA_SCHEMA {}", quote_literal(metadata_schema))));
}
