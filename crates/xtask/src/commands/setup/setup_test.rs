use tempfile::TempDir;

use super::*;

#[test]
fn parse_destination_accepts_every_built_in() {
    for destination in DestinationPreset::all() {
        assert_eq!(DestinationPreset::parse(destination.feature()).unwrap(), destination);
    }
}

#[test]
fn local_default_destination_is_clickhouse() {
    assert_eq!(DestinationPreset::local_default(), DestinationPreset::ClickHouse);
    assert_eq!(DestinationPreset::all()[0], DestinationPreset::ClickHouse);
}

#[test]
fn ensure_config_dir_creates_missing_directory() {
    let temp_dir = TempDir::new().unwrap();
    let directory = temp_dir.path().join("configuration");
    assert!(!directory.exists());
    ensure_config_dir(&directory).unwrap();
    assert!(directory.is_dir());
    temp_dir.close().unwrap();
}
