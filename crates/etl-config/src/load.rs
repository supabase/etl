//! Optional file and environment loading for Serde configuration types.

use std::{
    env, io,
    path::{Path, PathBuf},
};

use config::{Config, ConfigError, File, Map, Source, Value, ValueKind};
use serde::de::DeserializeOwned;
use thiserror::Error;

use crate::{Environment, EnvironmentError};

/// Configuration failures that can be reported without exposing values.
#[derive(Debug, Error)]
pub enum LoadConfigError {
    /// The process environment is unsupported.
    #[error("Failed to determine runtime environment")]
    Environment(#[from] EnvironmentError),

    /// A required file was missing in the selected formats.
    #[error("Missing {stem} configuration in `{directory}`")]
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

/// Split only declared environment lists. Automatic scalar inference would
/// change identifiers such as `007` and `1.10` before Serde sees them.
#[derive(Clone, Debug)]
struct EnvironmentOverrides {
    source: config::Environment,
    list_keys: &'static [&'static str],
}

impl Source for EnvironmentOverrides {
    fn clone_into_box(&self) -> Box<dyn Source + Send + Sync> {
        Box::new(self.clone())
    }

    fn collect(&self) -> Result<Map<String, Value>, ConfigError> {
        let mut values = self.source.collect()?;
        for &key in self.list_keys {
            if let Some(value) = values.get_mut(key)
                && let ValueKind::String(raw) = &value.kind
            {
                value.kind = ValueKind::Array(raw.split(',').map(Value::from).collect());
            }
        }

        Ok(values)
    }
}

/// Loads base and environment files followed by nested `APP_` overrides.
pub struct ConfigLoader {
    extensions: &'static [&'static str],
    list_keys: &'static [&'static str],
}

impl ConfigLoader {
    /// Accept only YAML, preferring `.yaml` over `.yml`.
    pub const fn yaml() -> Self {
        Self { extensions: &["yaml", "yml"], list_keys: &[] }
    }

    /// Also accept JSON when a layer has no YAML file.
    #[cfg(feature = "loader-json")]
    pub const fn yaml_and_json() -> Self {
        Self { extensions: &["yaml", "yml", "json"], list_keys: &[] }
    }

    /// Split comma-separated environment variables for these lower-case,
    /// dot-separated paths. File values must still be arrays.
    pub const fn with_list_keys(mut self, keys: &'static [&'static str]) -> Self {
        self.list_keys = keys;
        self
    }

    /// Read `APP_CONFIG_DIR` (default `configuration`) and `APP_ENVIRONMENT`.
    pub fn load<T: DeserializeOwned>(&self) -> Result<T, LoadConfigError> {
        let directory = env::var_os("APP_CONFIG_DIR")
            .map_or_else(|| PathBuf::from("configuration"), PathBuf::from);

        self.load_from(&directory, Environment::load()?, None)
    }

    /// Load from a specific directory and environment. Supplying an override
    /// map replaces the process environment for `APP_` overrides.
    pub fn load_from<T: DeserializeOwned>(
        &self,
        directory: &Path,
        environment: Environment,
        overrides: Option<Map<String, String>>,
    ) -> Result<T, LoadConfigError> {
        let settings = Config::builder()
            .add_source(File::from(self.config_file(directory, "base")?))
            .add_source(File::from(self.config_file(directory, &environment.to_string())?))
            .add_source(EnvironmentOverrides {
                source: config::Environment::with_prefix("APP")
                    .prefix_separator("_")
                    .separator("__")
                    .source(overrides),
                list_keys: self.list_keys,
            })
            .build()
            .map_err(redact_config_error)
            .map_err(LoadConfigError::Builder)?;

        settings
            .try_deserialize()
            .map_err(redact_config_error)
            .map_err(LoadConfigError::Deserialization)
    }

    fn config_file(&self, directory: &Path, stem: &str) -> Result<PathBuf, LoadConfigError> {
        self.extensions
            .iter()
            .map(|extension| directory.join(format!("{stem}.{extension}")))
            .find(|path| path.is_file())
            .ok_or_else(|| LoadConfigError::MissingFile {
                directory: directory.to_owned(),
                stem: stem.to_owned(),
            })
    }
}

#[cfg(test)]
mod tests {
    //! File formats, environment overrides and safe diagnostics.
    use std::fs;

    use serde::Deserialize;
    use tempfile::tempdir;

    use super::*;
    use crate::{
        SerializableSecretString,
        shared::{DeploymentConfig, ReplicationSlotConfig, ReplicationSlotPersistence},
    };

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

        for extension in ["yaml", "yml"] {
            let directory = tempdir().unwrap();
            let base = "deployment: {region: base, version: old}\nport: 80";
            let prod = "deployment: {region: region-a, version: prod}";
            fs::write(directory.path().join(format!("base.{extension}")), base).unwrap();
            fs::write(directory.path().join(format!("prod.{extension}")), prod).unwrap();
            let overrides = Some(Map::from([
                ("APP_DEPLOYMENT__CLUSTER".into(), "007".into()),
                ("APP_DEPLOYMENT__VERSION".into(), "1.10".into()),
                ("APP_ENABLED".into(), "true".into()),
            ]));

            let settings: Settings = ConfigLoader::yaml()
                .load_from(directory.path(), Environment::Prod, overrides)
                .unwrap();

            assert_eq!(settings.deployment.region.as_deref(), Some("region-a"));
            assert_eq!(settings.deployment.cluster.as_deref(), Some("007"));
            assert_eq!(settings.deployment.version.as_deref(), Some("1.10"));
            assert_eq!(settings.port, 80);
            assert!(settings.enabled);
        }
    }

    #[test]
    fn only_selected_environment_overrides_are_lists() {
        #[derive(Deserialize)]
        struct Settings {
            ids: Vec<String>,
            label: String,
        }

        let directory = tempdir().unwrap();
        fs::write(directory.path().join("base.yaml"), "ids: [original]").unwrap();
        fs::write(directory.path().join("prod.yaml"), "").unwrap();
        let overrides = Some(Map::from([
            ("APP_IDS".into(), "007,1.10".into()),
            ("APP_LABEL".into(), "a,b".into()),
        ]));

        let settings: Settings = ConfigLoader::yaml()
            .with_list_keys(&["ids"])
            .load_from(directory.path(), Environment::Prod, overrides)
            .unwrap();

        assert_eq!(settings.ids, ["007", "1.10"]);
        assert_eq!(settings.label, "a,b");
    }

    #[cfg(feature = "loader-json")]
    #[test]
    fn production_json_accepts_nested_overrides_with_or_without_metadata() {
        use crate::shared::{ReplicatorConfig, Validate};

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

        assert!(matches!(
            ConfigLoader::yaml().load_from::<ReplicatorConfig>(
                directory.path(),
                Environment::Prod,
                Some(Map::new())
            ),
            Err(LoadConfigError::MissingFile { .. })
        ));

        let mut vars = Map::from([
            ("APP_PIPELINE__PG_CONNECTION__PASSWORD".into(), "placeholder".into()),
            ("APP_DESTINATION__BIG_QUERY__SERVICE_ACCOUNT_KEY".into(), "placeholder".into()),
        ]);
        for version in [None, Some("00123")] {
            if let Some(value) = version {
                vars.insert("APP_DEPLOYMENT__VERSION".into(), value.into());
            }
            let overrides = Some(vars.clone());
            let config: ReplicatorConfig = ConfigLoader::yaml_and_json()
                .load_from(directory.path(), Environment::Prod, overrides)
                .unwrap();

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
                .add_source(config::File::from_str(&value.to_string(), config::FileFormat::Yaml))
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
                .add_source(config::File::from_str(&value.to_string(), config::FileFormat::Yaml))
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
