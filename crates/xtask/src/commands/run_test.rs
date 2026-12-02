use super::*;

#[test]
fn resolve_replicator_destination_uses_detected_when_unspecified() {
    let destination = resolve_replicator_destination(None, DestinationPreset::ClickHouse).unwrap();
    assert_eq!(destination, DestinationPreset::ClickHouse);
}

#[test]
fn resolve_replicator_destination_accepts_matching_flag() {
    let destination = resolve_replicator_destination(
        Some(DestinationPreset::BigQuery),
        DestinationPreset::BigQuery,
    )
    .unwrap();
    assert_eq!(destination, DestinationPreset::BigQuery);
}

#[test]
fn resolve_replicator_destination_rejects_mismatch() {
    let error = resolve_replicator_destination(
        Some(DestinationPreset::BigQuery),
        DestinationPreset::ClickHouse,
    )
    .unwrap_err();
    assert!(
        error.to_string().contains("--destination bigquery does not match config (clickhouse)")
    );
}
