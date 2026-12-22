use std::{
    borrow::Cow,
    io,
    path::{Path, PathBuf},
};

use config::{ConfigError, Map, Source, Value, ValueKind};
use serde::de::DeserializeOwned;
use thiserror::Error;

use crate::environment::{Environment, EnvironmentError};

/// Directory containing configuration files relative to the application root.
const CONFIGURATION_DIR: &str = "configuration";

/// Environment variable for specifying an absolute path to the configuration
/// directory.
const CONFIG_DIR_ENV_VAR: &str = "APP_CONFIG_DIR";

/// Supported extensions for base and environment configuration files.
const CONFIG_FILE_EXTENSIONS: &[&str] = &["yaml", "yml", "json"];

/// Prefix for environment variable configuration overrides.
const ENV_PREFIX: &str = "APP";

/// Separator between environment variable prefix and key segments.
const ENV_PREFIX_SEPARATOR: &str = "_";

/// Separator for nested configuration keys in environment variables.
const ENV_SEPARATOR: &str = "__";

/// Separator for list elements in environment variables.
const LIST_SEPARATOR: &str = ",";

/// Trait implemented by configuration structures that require list parsing
/// help.
pub trait Config {
    /// Lowercase, dot-separated paths for comma-separated environment lists.
    /// File values must still be arrays. Other overrides keep their spelling
    /// until deserialized into the field's type.
    const LIST_PARSE_KEYS: &'static [&'static str];
}

/// Identifies which configuration file is currently being loaded.
#[derive(Debug, Clone, Copy)]
enum ConfigFileKind {
    /// Always-present base configuration that every service loads.
    Base,
    /// Environment-specific overrides (dev/staging/prod).
    Environment(Environment),
}

impl ConfigFileKind {
    fn stem(&self) -> Cow<'static, str> {
        match self {
            ConfigFileKind::Base => Cow::Borrowed("base"),
            ConfigFileKind::Environment(env) => Cow::Owned(env.to_string()),
        }
    }

    /// Returns a static string describing this configuration file kind for
    /// error messages.
    fn as_str(&self) -> &'static str {
        match self {
            ConfigFileKind::Base => "base",
            ConfigFileKind::Environment(Environment::Dev) => "dev",
            ConfigFileKind::Environment(Environment::Staging) => "staging",
            ConfigFileKind::Environment(Environment::Prod) => "prod",
        }
    }
}

/// Errors that can occur while loading configuration files and overrides.
#[derive(Debug, Error)]
pub enum LoadConfigError {
    /// Failed to determine the current working directory.
    #[error("Failed to determine the current directory")]
    CurrentDir(#[source] io::Error),

    /// The configured `configuration` directory does not exist.
    #[error("Configuration directory `{0}` does not exist")]
    MissingConfigurationDirectory(PathBuf),

    /// Could not locate one of the required configuration files.
    #[error("Could not locate {kind} configuration in `{directory}`; attempted: {attempted}")]
    ConfigurationFileMissing { kind: &'static str, directory: PathBuf, attempted: String },

    /// Environment variable overrides failed to merge into the configuration.
    #[error("Failed to load configuration from environment variables")]
    EnvironmentVariables(#[source] ConfigError),

    /// The configuration files were parsed but deserialization failed.
    #[error("Failed to deserialize configuration")]
    Deserialization(#[source] ConfigError),

    /// Failed to determine the runtime environment (`APP_ENVIRONMENT`).
    #[error("Failed to determine runtime environment")]
    Environment(#[source] EnvironmentError),

    /// Failed to initialize the configuration builder.
    #[error("Failed to initialize configuration builder")]
    Builder(#[source] ConfigError),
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

/// Split only declared lists. Automatic scalar inference would also change
/// string identifiers like `007` and `1.10` before Serde sees their target
/// type.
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
                value.kind = ValueKind::Array(raw.split(LIST_SEPARATOR).map(Value::from).collect());
            }
        }

        Ok(values)
    }
}

/// Apply the same prefix and nested key separators to real and synthetic
/// inputs.
fn environment_overrides<T: Config>(source: Option<Map<String, String>>) -> EnvironmentOverrides {
    EnvironmentOverrides {
        source: config::Environment::with_prefix(ENV_PREFIX)
            .prefix_separator(ENV_PREFIX_SEPARATOR)
            .separator(ENV_SEPARATOR)
            .source(source),
        list_keys: T::LIST_PARSE_KEYS,
    }
}

/// Loads hierarchical configuration from base, environment, and
/// environment-variable sources.
///
/// The configuration directory is determined by:
/// - First checking the `APP_CONFIG_DIR` environment variable for an absolute
///   path
/// - If not set, using `<current_dir>/configuration`
///
/// Loads files from `base.(yaml|yml|json)` and `{environment}.(yaml|yml|json)`
/// before applying overrides from `APP_`-prefixed environment variables.
///
/// Nested keys use double underscores (`APP_SERVICE__HOST`), and list values
/// are comma-separated.
pub fn load_config<T>() -> Result<T, LoadConfigError>
where
    T: Config + DeserializeOwned,
{
    let configuration_directory = if let Ok(config_dir) = std::env::var(CONFIG_DIR_ENV_VAR) {
        // Use the absolute path provided by APP_CONFIG_DIR
        PathBuf::from(config_dir)
    } else {
        let base_path = std::env::current_dir().map_err(LoadConfigError::CurrentDir)?;
        base_path.join(CONFIGURATION_DIR)
    };

    if !configuration_directory.is_dir() {
        return Err(LoadConfigError::MissingConfigurationDirectory(configuration_directory));
    }

    let environment = Environment::load().map_err(LoadConfigError::Environment)?;

    let base_file = find_configuration_file(&configuration_directory, ConfigFileKind::Base)?;
    let environment_file = find_configuration_file(
        &configuration_directory,
        ConfigFileKind::Environment(environment),
    )?;

    let base_file_source = config::File::from(base_file);
    let environment_file_source = config::File::from(environment_file);

    let builder = config::Config::builder()
        .add_source(base_file_source)
        .add_source(environment_file_source)
        .add_source(environment_overrides::<T>(None));

    let settings =
        builder.build().map_err(redact_config_error).map_err(LoadConfigError::Builder)?;

    settings
        .try_deserialize::<T>()
        .map_err(redact_config_error)
        .map_err(LoadConfigError::Deserialization)
}

/// Finds the configuration file that matches the requested kind and supported
/// extensions.
fn find_configuration_file(
    directory: &Path,
    kind: ConfigFileKind,
) -> Result<PathBuf, LoadConfigError> {
    let stem = kind.stem();
    let mut attempted_paths = Vec::with_capacity(CONFIG_FILE_EXTENSIONS.len());

    for extension in CONFIG_FILE_EXTENSIONS {
        let path = directory.join(format!("{stem}.{extension}"));
        attempted_paths.push(path.clone());

        if path.is_file() {
            return Ok(path);
        }
    }

    let attempted = attempted_paths
        .iter()
        .map(|path| format!("`{}`", path.display()))
        .collect::<Vec<_>>()
        .join(", ");

    Err(LoadConfigError::ConfigurationFileMissing {
        kind: kind.as_str(),
        directory: directory.to_path_buf(),
        attempted,
    })
}

#[cfg(test)]
mod tests {
    //! Configuration discovery, format loading, and credential-safe
    //! diagnostics.

    use std::{
        fs,
        sync::{Mutex, OnceLock},
    };

    use serde::{Deserialize, Serialize};
    use tempfile::TempDir;

    use super::*;

    /// Mutex to serialize tests that modify environment variables or current
    /// directory.
    fn env_lock() -> &'static Mutex<()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    struct ApplicationConfig {
        /// Application name.
        name: String,
        /// Storage mode configuration.
        mode: StorageMode,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum StorageMode {
        Memory,
        Disk { path: String, max_size: u64 },
    }

    impl Config for ApplicationConfig {
        const LIST_PARSE_KEYS: &'static [&'static str] = &[];
    }

    fn create_mock_config() -> ApplicationConfig {
        ApplicationConfig {
            name: "test-app".to_owned(),
            mode: StorageMode::Disk { path: "/tmp/data".to_owned(), max_size: 1024 },
        }
    }

    fn test_roundtrip_with_extension(extension: &str) {
        let _guard = env_lock().lock().unwrap();

        let temp_dir = TempDir::new().unwrap();
        let config_dir = temp_dir.path().join("configuration");
        fs::create_dir(&config_dir).unwrap();

        let original_config = create_mock_config();

        let base_file = config_dir.join(format!("base.{extension}"));
        let base_content = match extension {
            "json" => "{}",
            "yaml" | "yml" => "",
            _ => panic!("Unsupported extension: {extension}"),
        };
        fs::write(&base_file, base_content).unwrap();

        let env_file = config_dir.join(format!("prod.{extension}"));
        let env_content = match extension {
            "json" => serde_json::to_string_pretty(&original_config).unwrap(),
            "yaml" | "yml" => {
                // The config crate expects a mapping key for the variant.
                // serde_yaml serializes the variant as a YAML tag.
                format!(
                    "name: \"{}\"\nmode:\n  disk:\n    path: \"{}\"\n    max_size: {}\n",
                    original_config.name,
                    match &original_config.mode {
                        StorageMode::Disk { path, .. } => path.as_str(),
                        _ => panic!("Expected Disk variant"),
                    },
                    match &original_config.mode {
                        StorageMode::Disk { max_size, .. } => max_size,
                        _ => panic!("Expected Disk variant"),
                    }
                )
            }
            _ => panic!("Unsupported extension: {extension}"),
        };
        fs::write(&env_file, env_content).unwrap();

        unsafe {
            std::env::remove_var("APP_CONFIG_DIR");
            std::env::set_var("APP_ENVIRONMENT", "prod");
        }
        std::env::set_current_dir(temp_dir.path()).unwrap();

        let loaded_config: ApplicationConfig = load_config().unwrap();

        assert_eq!(loaded_config, original_config);
    }

    /// Also verifies fallback to ./configuration when APP_CONFIG_DIR is unset.
    /// Malformed secret fields cannot reach debug output or an error source
    /// chain.
    #[test]
    fn configuration_errors_omit_secret_values() {
        use std::error::Error as _;

        #[derive(Debug, Deserialize)]
        struct SecretConfig {
            #[serde(rename = "password")]
            _password: crate::SerializableSecretString,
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

    #[test]
    fn roundtrip_json() {
        test_roundtrip_with_extension("json");
    }

    #[test]
    fn roundtrip_yaml() {
        test_roundtrip_with_extension("yaml");
    }

    #[test]
    fn roundtrip_yml() {
        test_roundtrip_with_extension("yml");
    }

    #[test]
    fn all_supported_extensions_detected() {
        let temp_dir = TempDir::new().unwrap();
        let config_dir = temp_dir.path().join("configuration");
        fs::create_dir(&config_dir).unwrap();

        for extension in CONFIG_FILE_EXTENSIONS {
            let test_file = config_dir.join(format!("base.{extension}"));
            fs::write(&test_file, "{}").unwrap();

            let result = find_configuration_file(&config_dir, ConfigFileKind::Base);
            assert!(result.is_ok());
            assert_eq!(result.unwrap(), test_file);

            // Clear the candidate so the next extension is tested in isolation.
            fs::remove_file(&test_file).unwrap();
        }
    }

    #[test]
    fn only_declared_environment_lists_are_split() {
        #[derive(Deserialize)]
        struct Settings {
            ids: Vec<String>,
            labels: Vec<String>,
            version: String,
            name: String,
            enabled: bool,
            port: u16,
        }

        impl Config for Settings {
            const LIST_PARSE_KEYS: &'static [&'static str] = &["ids", "labels"];
        }

        let overrides = Map::from([
            ("APP_IDS".into(), "007".into()),
            ("APP_LABELS".into(), "true,1.10".into()),
            ("APP_VERSION".into(), "1.10".into()),
            ("APP_NAME".into(), "one,two".into()),
            ("APP_ENABLED".into(), "true".into()),
            ("APP_PORT".into(), "8080".into()),
        ]);
        let settings = config::Config::builder()
            .add_source(environment_overrides::<Settings>(Some(overrides)))
            .build()
            .unwrap()
            .try_deserialize::<Settings>()
            .unwrap();

        assert_eq!(settings.ids, ["007"]);
        assert_eq!(settings.labels, ["true", "1.10"]);
        assert_eq!(settings.version, "1.10");
        assert_eq!(settings.name, "one,two");
        assert!(settings.enabled);
        assert_eq!(settings.port, 8080);
    }

    #[test]
    fn deployment_overrides_merge_with_file_settings() {
        use crate::shared::{DeploymentConfig, ReplicatorConfig};

        let overrides = std::collections::HashMap::from([
            ("APP_DEPLOYMENT__CLUSTER".to_owned(), "007".to_owned()),
            ("APP_DEPLOYMENT__VERSION".to_owned(), "1.10".to_owned()),
        ]);
        let settings = config::Config::builder()
            .add_source(config::File::from_str(
                r#"{"deployment":{"region":"region-a","version":"old"}}"#,
                config::FileFormat::Json,
            ))
            .add_source(environment_overrides::<ReplicatorConfig>(Some(overrides)))
            .build()
            .unwrap();
        let deployment = settings.get::<DeploymentConfig>("deployment").unwrap();

        assert_eq!(deployment.region.as_deref(), Some("region-a"));
        assert_eq!(deployment.cluster.as_deref(), Some("007"));
        assert_eq!(deployment.version.as_deref(), Some("1.10"));
    }

    #[test]
    fn app_config_dir_env_var() {
        let _guard = env_lock().lock().unwrap();

        let temp_dir = TempDir::new().unwrap();
        let custom_config_dir = temp_dir.path().join("my-custom-config");
        fs::create_dir(&custom_config_dir).unwrap();

        let original_config = create_mock_config();

        let base_file = custom_config_dir.join("base.json");
        fs::write(&base_file, "{}").unwrap();

        let env_file = custom_config_dir.join("prod.json");
        let env_content = serde_json::to_string_pretty(&original_config).unwrap();
        fs::write(&env_file, env_content).unwrap();

        unsafe {
            std::env::set_var("APP_CONFIG_DIR", custom_config_dir.to_str().unwrap());
            std::env::set_var("APP_ENVIRONMENT", "prod");
        }

        let loaded_config: ApplicationConfig = load_config().unwrap();

        assert_eq!(loaded_config, original_config);

        unsafe {
            std::env::remove_var("APP_CONFIG_DIR");
        }
    }
}
