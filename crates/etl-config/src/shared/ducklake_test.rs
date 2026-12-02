use serde_json::json;
use tokio_postgres::types::Type;

use crate::shared::{DuckLakePartitionTransform, DuckLakeTablePartitioningConfig, Validate};

/// Rejects expressions, misspelled arguments, duplicate keys and invalid
/// buckets.
#[test]
fn partition_configuration_rejects_invalid_keys() {
    for transform in [
        json!({"kind": "sql", "expression": "year(created_at)"}),
        json!({"kind": "year", "expression": "ignored"}),
    ] {
        assert!(serde_json::from_value::<DuckLakePartitionTransform>(transform).is_err());
    }
    let bucket = |count: u32| {
        serde_json::from_value::<DuckLakeTablePartitioningConfig>(json!({
            "tables": [{"schema": "public", "table": "events", "partition_by": [
                {"column": "id", "transform": {"kind": "bucket", "count": count}}
            ]}]
        }))
    };
    // Zero cannot be represented, so it fails while deserializing.
    assert!(bucket(0).is_err());
    // Counts beyond DuckLake's signed integer argument fail validation.
    assert!(bucket(u32::MAX).unwrap().validate().is_err());
    bucket(i32::MAX.cast_unsigned()).unwrap().validate().unwrap();
    let config: DuckLakeTablePartitioningConfig = serde_json::from_value(json!({
        "tables": [{"schema": "public", "table": "events", "partition_by": [
            {"column": "id", "transform": {"kind": "identity"}},
            {"column": "id", "transform": {"kind": "identity"}}
        ]}]
    }))
    .unwrap();
    assert!(config.validate().is_err());
}

/// Calendar transforms use date components, with hours restricted to
/// timestamps.
#[test]
fn partition_transforms_check_temporal_types() {
    for transform in [
        DuckLakePartitionTransform::Year {},
        DuckLakePartitionTransform::Month {},
        DuckLakePartitionTransform::Day {},
        DuckLakePartitionTransform::Hour {},
    ] {
        assert!(transform.supports_postgres_type(&Type::TIMESTAMP));
        assert!(transform.supports_postgres_type(&Type::TIMESTAMPTZ));
        assert!(!transform.supports_postgres_type(&Type::TEXT));
        assert!(!transform.supports_postgres_type(&Type::INT8));
    }
    assert!(DuckLakePartitionTransform::Day {}.supports_postgres_type(&Type::DATE));
    assert!(!DuckLakePartitionTransform::Hour {}.supports_postgres_type(&Type::DATE));
}
