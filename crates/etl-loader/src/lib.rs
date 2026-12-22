//! File and environment loading for standalone ETL applications and tools.

use std::{
    env, io,
    path::{Path, PathBuf},
};

use config::{Config, ConfigError, File, Map};
use etl_config::{Environment, EnvironmentError};
use serde::de::DeserializeOwned;
use thiserror::Error;

const EXTENSIONS: [&str; 3] = ["yaml", "yml", "json"];

/// Configuration failures that can be reported without exposing values.
#[derive(Debug, Error)]
pub enum LoadConfigError {
    /// The process environment is unsupported.
    #[error("Failed to determine runtime environment")]
    Environment(#[from] EnvironmentError),

    /// Neither a YAML nor a JSON file was found for a required layer.
    #[error(
        "Could not locate {stem} configuration in `{directory}` (expected .yaml, .yml or .json)"
    )]
    MissingFile { directory: PathBuf, stem: String },

    /// An input file or environment override could not be read.
    #[error("Failed to load configuration")]
    Builder(#[source] ConfigError),

    /// A setting did not match the requested configuration type.
    #[error("Failed to deserialize configuration")]
    Deserialization(#[source] ConfigError),
}

/// Redacts parser errors that can quote configuration values, retaining
/// structural context.
fn redact_config_error(error: ConfigError) -> ConfigError {
    match error {
        ConfigError::Type { expected, key, .. } => {
            let key = key.unwrap_or_else(|| "<root>".to_owned());

            ConfigError::Message(format!(
                "Invalid configuration value for `{key}`; expected {expected}"
            ))
        }
        ConfigError::FileParse { uri, .. } => ConfigError::FileParse {
            uri,
            cause: io::Error::new(io::ErrorKind::InvalidData, "Invalid configuration file syntax")
                .into(),
        },
        ConfigError::At { error, key, .. } => {
            ConfigError::At { error: Box::new(redact_config_error(*error)), key, origin: None }
        }
        ConfigError::Message(message) if message.starts_with("unknown field `") => {
            ConfigError::Message("Unknown configuration field".to_owned())
        }
        ConfigError::Message(message)
            if message.starts_with("unknown variant `")
                || (message.starts_with("enum ")
                    && message.contains(" does not have variant constructor ")) =>
        {
            ConfigError::Message("Unknown configuration variant".to_owned())
        }
        ConfigError::Foreign(cause) => match cause.downcast::<io::Error>() {
            Ok(error) => ConfigError::Foreign(
                error
                    .raw_os_error()
                    .map_or_else(|| io::Error::from(error.kind()), io::Error::from_raw_os_error)
                    .into(),
            ),
            Err(_) => ConfigError::Message("Invalid configuration value".to_owned()),
        },
        ConfigError::NotFound(_) => error,
        _ => ConfigError::Message("Invalid configuration value".to_owned()),
    }
}

/// Prefer YAML when both file formats are present.
fn config_file(directory: &Path, stem: &str) -> Result<PathBuf, LoadConfigError> {
    EXTENSIONS
        .iter()
        .map(|extension| directory.join(format!("{stem}.{extension}")))
        .find(|path| path.is_file())
        .ok_or_else(|| LoadConfigError::MissingFile {
            directory: directory.to_owned(),
            stem: stem.to_owned(),
        })
}

/// Load the base and environment files, then apply nested `APP_` overrides.
pub fn load_config<T: DeserializeOwned>() -> Result<T, LoadConfigError> {
    let directory =
        env::var_os("APP_CONFIG_DIR").map_or_else(|| PathBuf::from("configuration"), PathBuf::from);

    load_config_from(&directory, Environment::load()?)
}

/// Load a specific environment without changing the process environment.
pub fn load_config_from<T: DeserializeOwned>(
    directory: &Path,
    environment: Environment,
) -> Result<T, LoadConfigError> {
    load(directory, environment, None)
}

fn load<T: DeserializeOwned>(
    directory: &Path,
    environment: Environment,
    overrides: Option<Map<String, String>>,
) -> Result<T, LoadConfigError> {
    let settings = Config::builder()
        .add_source(File::from(config_file(directory, "base")?))
        .add_source(File::from(config_file(directory, &environment.to_string())?))
        .add_source(
            config::Environment::with_prefix("APP")
                .prefix_separator("_")
                .separator("__")
                .source(overrides),
        )
        .build()
        .map_err(redact_config_error)
        .map_err(LoadConfigError::Builder)?;

    settings
        .try_deserialize()
        .map_err(redact_config_error)
        .map_err(LoadConfigError::Deserialization)
}

#[cfg(test)]
mod tests {
    //! Replicator file formats, environment overrides and safe diagnostics.
    use std::fs;

    use etl_config::{
        SerializableSecretString,
        shared::{
            DeploymentConfig, ReplicationSlotConfig, ReplicationSlotPersistence, ReplicatorConfig,
            Validate,
        },
    };
    use serde::Deserialize;
    use tempfile::tempdir;

    use super::*;

    #[derive(Debug, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum StorageMode {
        Memory,
    }

    #[test]
    fn production_files_and_overrides_merge_in_order() {
        #[derive(Deserialize)]
        struct Settings {
            deployment: DeploymentConfig,
            port: u16,
            enabled: bool,
        }

        for extension in EXTENSIONS {
            let directory = tempdir().unwrap();
            let (base, prod) = if extension == "json" {
                (
                    r#"{"deployment":{"region":"base","version":"old"},"port":80}"#,
                    r#"{"deployment":{"region":"region-a","version":"prod"}}"#,
                )
            } else {
                (
                    "deployment: {region: base, version: old}\nport: 80",
                    "deployment: {region: region-a, version: prod}",
                )
            };
            fs::write(directory.path().join(format!("base.{extension}")), base).unwrap();
            fs::write(directory.path().join(format!("prod.{extension}")), prod).unwrap();
            let overrides = Some(Map::from([
                ("APP_DEPLOYMENT__CLUSTER".into(), "007".into()),
                ("APP_DEPLOYMENT__VERSION".into(), "1.10".into()),
                ("APP_ENABLED".into(), "true".into()),
            ]));

            let settings: Settings = load(directory.path(), Environment::Prod, overrides).unwrap();

            assert_eq!(settings.deployment.region.as_deref(), Some("region-a"));
            assert_eq!(settings.deployment.cluster.as_deref(), Some("007"));
            assert_eq!(settings.deployment.version.as_deref(), Some("1.10"));
            assert_eq!(settings.port, 80);
            assert!(settings.enabled);
        }
    }

    #[test]
    fn yaml_takes_precedence_over_json_for_each_layer() {
        let directory = tempdir().unwrap();
        fs::write(directory.path().join("base.json"), r#"{"region":"base"}"#).unwrap();
        fs::write(directory.path().join("prod.json"), r#"{"version":"json"}"#).unwrap();
        fs::write(directory.path().join("prod.yaml"), "version: yaml").unwrap();

        let settings: DeploymentConfig =
            load(directory.path(), Environment::Prod, Some(Map::new())).unwrap();

        assert_eq!(settings.region.as_deref(), Some("base"));
        assert_eq!(settings.version.as_deref(), Some("yaml"));
    }

    #[test]
    fn production_json_accepts_nested_overrides_with_or_without_metadata() {
        let directory = tempdir().unwrap();
        fs::write(directory.path().join("base.json"), "{}").unwrap();
        fs::write(
            directory.path().join("prod.json"),
            r#"{
            "destination": {"big_query": {"project_id": "example", "dataset_id": "example"}},
            "pipeline": {
                "id": "03dg2o5teb2eucxr9ggh3uie6",
                "publication_name": "example",
                "pg_connection": {
                    "host": "localhost", "port": 5432, "name": "example", "username": "example",
                    "tls": {"enabled": false, "trusted_root_certs": ""}
                }
            }
        }"#,
        )
        .unwrap();

        let mut vars = Map::from([
            ("APP_PIPELINE__PG_CONNECTION__PASSWORD".into(), "placeholder".into()),
            ("APP_DESTINATION__BIG_QUERY__SERVICE_ACCOUNT_KEY".into(), "placeholder".into()),
        ]);
        for version in [None, Some("00123")] {
            if let Some(value) = version {
                vars.insert("APP_DEPLOYMENT__VERSION".into(), value.into());
            }
            let overrides = Some(vars.clone());
            let config: ReplicatorConfig =
                load(directory.path(), Environment::Prod, overrides).unwrap();

            config.validate().unwrap();
            assert!(config.pipeline.pg_connection.password.is_some());
            assert_eq!(config.deployment.version.as_deref(), version);
        }
    }

    /// YAML uses the same tagged persistence shape as JSON.
    #[test]
    fn replication_slot_config_deserializes_tagged_yaml() {
        let config = config::Config::builder()
            .add_source(config::File::from_str(
                "persistence:\n  type: temporary\n",
                config::FileFormat::Yaml,
            ))
            .build()
            .unwrap()
            .try_deserialize::<ReplicationSlotConfig>()
            .unwrap();

        assert_eq!(config.persistence, ReplicationSlotPersistence::Temporary);
        assert!(!config.failover);
    }

    /// Malformed secret fields cannot reach debug output or an error source
    /// chain.
    #[test]
    fn configuration_errors_omit_secret_values() {
        use std::error::Error as _;

        #[derive(Debug, Deserialize)]
        struct SecretConfig {
            #[serde(rename = "password")]
            _password: SerializableSecretString,
        }

        for value in [
            serde_json::json!({"password": {"placeholder-secret": "placeholder-value"}}),
            serde_json::json!({"password": ["placeholder-secret"]}),
        ] {
            let settings = config::Config::builder()
                .add_source(config::File::from_str(&value.to_string(), config::FileFormat::Json))
                .build()
                .unwrap();

            let error = settings.try_deserialize::<SecretConfig>().unwrap_err();
            let error = LoadConfigError::Deserialization(redact_config_error(error));

            assert!(!format!("{error:?}").contains("placeholder-secret"));

            let mut source = error.source();

            while let Some(error) = source {
                assert!(!format!("{error:?}").contains("placeholder-secret"));
                assert!(!error.to_string().contains("placeholder-secret"));

                source = error.source();
            }
        }

        let error = config::Config::builder()
            .add_source(config::File::from_str(
                "password: [placeholder-secret",
                config::FileFormat::Yaml,
            ))
            .build()
            .unwrap_err();
        let error = LoadConfigError::Builder(redact_config_error(error));

        assert!(!format!("{error:?}").contains("placeholder-secret"));
    }

    #[test]
    fn configuration_errors_preserve_structural_diagnostics() {
        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Settings {
            #[serde(rename = "mode")]
            _mode: StorageMode,
        }

        for (value, expected) in [
            (serde_json::json!({}), r#"missing configuration field "mode""#),
            (
                serde_json::json!({"mode": "memory", "placeholder-secret": true}),
                "Unknown configuration field",
            ),
            (
                serde_json::json!({"mode": "placeholder-secret"}),
                "Unknown configuration variant for key `mode`",
            ),
        ] {
            let settings = config::Config::builder()
                .add_source(config::File::from_str(&value.to_string(), config::FileFormat::Json))
                .build()
                .unwrap();

            let error = redact_config_error(settings.try_deserialize::<Settings>().unwrap_err());

            assert_eq!(error.to_string(), expected);
        }
    }

    #[test]
    fn configuration_io_errors_preserve_codes_without_custom_messages() {
        for error in [io::Error::from_raw_os_error(13), io::Error::other("placeholder-secret")] {
            let expected_kind = error.kind();
            let expected_code = error.raw_os_error();
            let error = redact_config_error(ConfigError::Foreign(error.into()));
            let ConfigError::Foreign(source) = &error else {
                unreachable!("I/O errors remain foreign errors");
            };
            let source = source.downcast_ref::<io::Error>().unwrap();

            assert_eq!(source.kind(), expected_kind);
            assert_eq!(source.raw_os_error(), expected_code);
            assert!(!error.to_string().contains("placeholder-secret"));
        }
    }
}
