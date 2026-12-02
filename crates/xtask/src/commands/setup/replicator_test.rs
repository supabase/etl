use tempfile::TempDir;

use super::*;

fn test_setup(destination: DestinationPreset) -> ReplicatorSetup {
    ReplicatorSetup::for_destination(&InitConfig::from_env(), destination)
}

fn write_replicator_yaml(yaml: &str) -> TempDir {
    let directory = TempDir::new().unwrap();
    fs::write(directory.path().join("base.yaml"), REPLICATOR_BASE_YAML).unwrap();
    fs::write(directory.path().join("dev.yaml"), yaml).unwrap();
    directory
}

fn load_replicator_yaml(yaml: &str) -> ReplicatorConfig {
    let directory = write_replicator_yaml(yaml);
    load_local_replicator_config(directory.path()).expect("generated replicator config should load")
}

#[test]
fn replicator_dev_yaml_uses_fake_bigquery_secret() {
    let yaml = test_setup(DestinationPreset::BigQuery).to_yaml();
    assert!(yaml.contains("  big_query:"));
    assert!(yaml.contains(&format!("service_account_key: \"{PLACEHOLDER_SERVICE_ACCOUNT_KEY}\"")));
    assert!(!yaml.contains(REPLACE_ME));
    load_replicator_yaml(&yaml);
}

#[test]
fn replicator_dev_yaml_clickhouse_includes_local_password() {
    let yaml = test_setup(DestinationPreset::ClickHouse).to_yaml();
    assert!(yaml.contains("  clickhouse:"));
    assert!(yaml.contains("password: \"etl\""));
    assert!(yaml.contains("  id: 03dg2o5teb2eucxr9ggh3uie6"));
    assert!(yaml.contains("name: \"etl_testdata\""));
    load_replicator_yaml(&yaml);
}

#[test]
fn replicator_dev_yaml_ducklake_omits_s3_secrets() {
    let yaml = test_setup(DestinationPreset::DuckLake).to_yaml();
    assert!(yaml.contains("  ducklake:"));
    assert!(yaml.contains("catalog_url:"));
    assert!(yaml.contains("data_path:"));
    assert!(!yaml.contains("s3_access_key_id"));
    assert!(!yaml.contains("s3_secret_access_key"));
    load_replicator_yaml(&yaml);
}

#[test]
fn replicator_dev_yaml_snowflake_uses_fake_private_key() {
    let yaml = test_setup(DestinationPreset::Snowflake).to_yaml();
    assert!(yaml.contains("  snowflake:"));
    assert!(yaml.contains("account_id: \"exampleorg-exampleaccount\""));
    assert!(yaml.contains(&format!("private_key: \"{PLACEHOLDER_SNOWFLAKE_PRIVATE_KEY}\"")));
    load_replicator_yaml(&yaml);
}

#[test]
fn detect_replicator_destination_reads_generated_yaml() {
    let yaml = test_setup(DestinationPreset::ClickHouse).to_yaml();
    let directory = write_replicator_yaml(&yaml);
    let detected = detect_replicator_destination(directory.path()).unwrap();
    assert_eq!(detected, DestinationPreset::ClickHouse);
}

#[test]
fn replicator_config_has_placeholders_for_generated_bigquery() {
    let yaml = test_setup(DestinationPreset::BigQuery).to_yaml();
    let directory = write_replicator_yaml(&yaml);
    let has_placeholders = replicator_config_has_placeholders(directory.path()).unwrap();
    assert!(has_placeholders);
}

#[test]
fn replicator_config_has_no_placeholders_for_clickhouse() {
    let yaml = test_setup(DestinationPreset::ClickHouse).to_yaml();
    let directory = write_replicator_yaml(&yaml);
    let has_placeholders = replicator_config_has_placeholders(directory.path()).unwrap();
    assert!(!has_placeholders);
}

#[test]
fn existing_replicator_config_remains_effective_without_force() {
    let options = test_setup(DestinationPreset::ClickHouse);
    let directory =
        write_replicator_yaml(&options.to_yaml().replace("etl_testdata", "existing_database"));
    let loaded = write_replicator_config_to(directory.path(), &options, false).unwrap();

    assert_eq!(loaded.pipeline.pg_connection.name, "existing_database");
}
