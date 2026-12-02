use std::{
    fs,
    sync::{Mutex, OnceLock},
};

use serde::{Deserialize, Serialize};
use tempfile::TempDir;

use super::*;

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
        (serde_json::json!({}), "missing field `mode`"),
        (
            serde_json::json!({"mode": "memory", "placeholder-secret": true}),
            "Unknown configuration field",
        ),
        (serde_json::json!({"mode": "placeholder-secret"}), "Unknown configuration variant"),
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
        let error = redact_config_error(config::ConfigError::Foreign(error.into()));
        let config::ConfigError::Foreign(source) = &error else {
            unreachable!("I/O errors remain foreign errors");
        };
        let source = source.downcast_ref::<io::Error>().unwrap();

        assert_eq!(source.kind(), expected_kind);
        assert_eq!(source.raw_os_error(), expected_code);
        assert!(!error.to_string().contains("placeholder-secret"));
    }
}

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

    // Write base file (empty)
    let base_file = config_dir.join(format!("base.{extension}"));
    let base_content = match extension {
        "json" => "{}",
        "yaml" | "yml" => "",
        _ => panic!("Unsupported extension: {extension}"),
    };
    fs::write(&base_file, base_content).unwrap();

    // Write environment file with actual config
    let env_file = config_dir.join(format!("prod.{extension}"));
    let env_content = match extension {
        "json" => serde_json::to_string_pretty(&original_config).unwrap(),
        "yaml" | "yml" => {
            // YAML serialization for externally tagged enums doesn't match
            // what config crate expects For now, manually construct YAML
            // that config crate can deserialize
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

    // Set environment and working directory
    unsafe {
        std::env::remove_var("APP_CONFIG_DIR");
        std::env::set_var("APP_ENVIRONMENT", "prod");
    }
    std::env::set_current_dir(temp_dir.path()).unwrap();

    // Load config
    let loaded_config: ApplicationConfig = load_config().unwrap();

    // Verify the loaded config matches the original exactly
    assert_eq!(loaded_config, original_config);
}

/// Also verifies fallback to ./configuration when APP_CONFIG_DIR is unset.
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

    // Test each supported extension is correctly detected
    for extension in CONFIG_FILE_EXTENSIONS {
        let test_file = config_dir.join(format!("base.{extension}"));
        fs::write(&test_file, "{}").unwrap();

        let result = find_configuration_file(&config_dir, ConfigFileKind::Base);
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), test_file);

        // Clean up for next iteration
        fs::remove_file(&test_file).unwrap();
    }
}

#[test]
fn app_config_dir_env_var() {
    let _guard = env_lock().lock().unwrap();

    let temp_dir = TempDir::new().unwrap();
    // Note: NOT using "configuration" subdirectory, using a custom path
    let custom_config_dir = temp_dir.path().join("my-custom-config");
    fs::create_dir(&custom_config_dir).unwrap();

    let original_config = create_mock_config();

    // Write base and environment files
    let base_file = custom_config_dir.join("base.json");
    fs::write(&base_file, "{}").unwrap();

    let env_file = custom_config_dir.join("prod.json");
    let env_content = serde_json::to_string_pretty(&original_config).unwrap();
    fs::write(&env_file, env_content).unwrap();

    // Set APP_CONFIG_DIR to the custom path (absolute path)
    unsafe {
        std::env::set_var("APP_CONFIG_DIR", custom_config_dir.to_str().unwrap());
        std::env::set_var("APP_ENVIRONMENT", "prod");
    }

    // Load config - should use APP_CONFIG_DIR, not
    // current_dir/configuration
    let loaded_config: ApplicationConfig = load_config().unwrap();

    // Verify the loaded config matches the original
    assert_eq!(loaded_config, original_config);

    // Clean up
    unsafe {
        std::env::remove_var("APP_CONFIG_DIR");
    }
}
