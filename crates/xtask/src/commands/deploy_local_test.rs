use std::{fs, path::PathBuf};

use serde_json::{Value, json};

use crate::commands::deploy_local::{DeployFiles, DeployLocalConfig};

/// Generated config has private Unix permissions and remains readable until
/// cleanup.
#[test]
fn prepare_keeps_config_private_until_cleanup() {
    let config = DeployLocalConfig {
        workspace_root: PathBuf::new(),
        context: "orbstack".to_owned(),
        namespace: "etl-data-plane".to_owned(),
        name: "local-replicator".to_owned(),
        image: "etl-replicator:local".to_owned(),
        app_environment: "dev".to_owned(),
        rust_log: "info".to_owned(),
        enable_tracing: "1".to_owned(),
        cpu_request: "125m".to_owned(),
        memory_request: "250Mi".to_owned(),
        skip_build: true,
        skip_wait: true,
        allow_non_local_context: false,
        pipeline_id: "03dg2o5teb2eucxr9ggh3uie6".into(),
        publication_name: "seed_pub".to_owned(),
        postgres_host: "127.0.0.1".to_owned(),
        postgres_port: 5430,
        postgres_database: "etl_testdata".to_owned(),
        postgres_user: "postgres".to_owned(),
        postgres_password: "placeholder-postgres-password".to_owned(),
        clickhouse_url: "http://127.0.0.1:8123".to_owned(),
        clickhouse_user: "etl".to_owned(),
        clickhouse_password: "placeholder-clickhouse-password".to_owned(),
        clickhouse_database: "default".to_owned(),
    };

    let files = DeployFiles::prepare(&config).unwrap();
    let directory = files._temp_dir.path().to_path_buf();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;

        assert_eq!(fs::metadata(&directory).unwrap().permissions().mode() & 0o777, 0o700);
    }

    assert_eq!(files.base_path, directory.join("base.json"));
    assert_eq!(files.environment_file_name, "dev.json");
    assert_eq!(files.environment_path, directory.join("dev.json"));
    assert_eq!(files.build_context_dir, directory.join("build-context"));
    assert_eq!(fs::read_to_string(&files.base_path).unwrap(), "{}\n");
    let generated: Value =
        serde_json::from_slice(&fs::read(&files.environment_path).unwrap()).unwrap();
    assert_eq!(
        generated,
        json!({
            "destination": {
                "clickhouse": {
                    "url": "http://127.0.0.1:8123",
                    "user": "etl",
                    "password": "placeholder-clickhouse-password",
                    "database": "default",
                }
            },
            "pipeline": {
                "id": "03dg2o5teb2eucxr9ggh3uie6",
                "publication_name": "seed_pub",
                "pg_connection": {
                    "host": "127.0.0.1",
                    "port": 5430,
                    "name": "etl_testdata",
                    "username": "postgres",
                    "password": "placeholder-postgres-password",
                    "tls": {
                        "trusted_root_certs": "",
                        "enabled": false,
                    }
                }
            }
        })
    );

    drop(files);

    assert!(!directory.exists());
}
