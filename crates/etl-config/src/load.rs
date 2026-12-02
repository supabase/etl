use std::{
    borrow::Cow,
    io,
    path::{Path, PathBuf},
};

use serde::de::DeserializeOwned;
use thiserror::Error;

use crate::environment::Environment;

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
    /// Keys whose values should be parsed as lists when loading the
    /// configuration.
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
    EnvironmentVariables(#[source] config::ConfigError),

    /// The configuration files were parsed but deserialization failed.
    #[error("Failed to deserialize configuration")]
    Deserialization(#[source] config::ConfigError),

    /// Failed to determine the runtime environment (`APP_ENVIRONMENT`).
    #[error("Failed to determine runtime environment")]
    Environment(#[source] io::Error),

    /// Failed to initialize the configuration builder.
    #[error("Failed to initialize configuration builder")]
    Builder(#[source] config::ConfigError),
}

/// Redacts parser errors that can quote configuration values, retaining
/// structural context.
fn redact_config_error(error: config::ConfigError) -> config::ConfigError {
    match error {
        config::ConfigError::Type { expected, key, .. } => {
            let key = key.unwrap_or_else(|| "<root>".to_owned());

            config::ConfigError::Message(format!(
                "Invalid configuration value for `{key}`; expected {expected}"
            ))
        }
        config::ConfigError::FileParse { uri, .. } => config::ConfigError::FileParse {
            uri,
            cause: io::Error::new(io::ErrorKind::InvalidData, "Invalid configuration file syntax")
                .into(),
        },
        config::ConfigError::Message(ref message)
            if message.starts_with("missing field `") && message.ends_with('`') =>
        {
            error
        }
        config::ConfigError::Message(message) if message.starts_with("unknown field `") => {
            config::ConfigError::Message("Unknown configuration field".to_owned())
        }
        config::ConfigError::Message(message)
            if message.starts_with("unknown variant `")
                || (message.starts_with("enum ")
                    && message.contains(" does not have variant constructor ")) =>
        {
            config::ConfigError::Message("Unknown configuration variant".to_owned())
        }
        config::ConfigError::Foreign(cause) => match cause.downcast::<io::Error>() {
            Ok(error) => config::ConfigError::Foreign(
                error
                    .raw_os_error()
                    .map_or_else(|| io::Error::from(error.kind()), io::Error::from_raw_os_error)
                    .into(),
            ),
            Err(_) => config::ConfigError::Message("Invalid configuration value".to_owned()),
        },
        config::ConfigError::Message(_) => {
            config::ConfigError::Message("Invalid configuration value".to_owned())
        }
        error => error,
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
        // Fallback to <current_dir>/configuration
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

    let mut environment_source = config::Environment::with_prefix(ENV_PREFIX)
        .prefix_separator(ENV_PREFIX_SEPARATOR)
        .separator(ENV_SEPARATOR);

    if !T::LIST_PARSE_KEYS.is_empty() {
        environment_source = environment_source.try_parsing(true).list_separator(LIST_SEPARATOR);

        for key in <T as Config>::LIST_PARSE_KEYS {
            environment_source = environment_source.with_list_parse_key(key);
        }
    }

    let base_file_source = config::File::from(base_file);
    let environment_file_source = config::File::from(environment_file);

    let builder = config::Config::builder()
        .add_source(base_file_source)
        .add_source(environment_file_source)
        .add_source(environment_source);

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
#[path = "load_test.rs"]
mod tests;
