use serde_json::{from_value, json};

use super::*;

/// Omitted pool sizes keep their defaults and explicit nonzero sizes are
/// preserved, in both public configuration forms.
#[test]
fn destination_pool_sizes_default_and_accept_nonzero_values() {
    for (pool_size, expected_bigquery, expected_ducklake) in [
        (None, DestinationConfig::DEFAULT_CONNECTION_POOL_SIZE.get(), 4),
        (Some(1), 1, 1),
        (Some(32), 32, 32),
    ] {
        let mut bigquery = json!({
            "big_query": {
                "project_id": "placeholder-project",
                "dataset_id": "placeholder_dataset",
                "service_account_key": "{}"
            }
        });
        let mut ducklake = json!({
            "ducklake": {
                "catalog_url": "postgres://placeholder@catalog.example.com/catalog",
                "data_path": "s3://example-bucket/"
            }
        });
        if let Some(pool_size) = pool_size {
            bigquery["big_query"]["connection_pool_size"] = json!(pool_size);
            ducklake["ducklake"]["pool_size"] = json!(pool_size);
        }

        let DestinationConfig::BigQuery { connection_pool_size, .. } =
            from_value(bigquery.clone()).unwrap()
        else {
            panic!("expected a BigQuery destination");
        };
        let DestinationConfig::Ducklake { pool_size: ducklake_pool_size, .. } =
            from_value(ducklake.clone()).unwrap()
        else {
            panic!("expected a DuckLake destination");
        };

        assert_eq!(connection_pool_size.get(), expected_bigquery);
        assert_eq!(ducklake_pool_size.get(), expected_ducklake);
        from_value::<DestinationConfigWithoutSecrets>(bigquery).unwrap();
        from_value::<DestinationConfigWithoutSecrets>(ducklake).unwrap();
    }
}

/// A zero pool size cannot be represented, so both public configuration
/// forms reject it while deserializing.
#[test]
fn destination_pool_sizes_reject_zero() {
    let bigquery = json!({
        "big_query": {
            "project_id": "placeholder-project",
            "dataset_id": "placeholder_dataset",
            "service_account_key": "{}",
            "connection_pool_size": 0
        }
    });
    let ducklake = json!({
        "ducklake": {
            "catalog_url": "postgres://placeholder@catalog.example.com/catalog",
            "data_path": "s3://example-bucket/",
            "pool_size": 0
        }
    });

    for value in [bigquery, ducklake] {
        from_value::<DestinationConfig>(value.clone()).unwrap_err();
        from_value::<DestinationConfigWithoutSecrets>(value).unwrap_err();
    }
}

/// Both public configuration forms reject namespace case aliases.
#[test]
fn ducklake_configs_validate_namespace_case() {
    for namespace in [None, Some("projecta"), Some("ProjectA")] {
        let config: DestinationConfig = from_value(json!({
            "ducklake": {
                "catalog_url": "postgres://placeholder@catalog.example.com/catalog",
                "data_path": "s3://example-bucket/",
                "table_namespace": namespace
            }
        }))
        .unwrap();
        let expected_valid = namespace != Some("ProjectA");
        assert_eq!(config.validate().is_ok(), expected_valid);
        assert_eq!(
            DestinationConfigWithoutSecrets::from(config).validate().is_ok(),
            expected_valid
        );
    }
}

#[test]
fn ducklake_writer_config_resolves_defaults_and_overrides() {
    let defaults = DuckLakeWriterConfig::default();
    assert_eq!(defaults.target_file_size(), "256MiB");
    assert_eq!(defaults.parquet_row_group_size_bytes(), "128MiB");
    assert_eq!(defaults.parquet_row_group_size(), "2500000");

    let configured = DuckLakeWriterConfig::new(
        Some("64MB".to_owned()),
        Some("32MB".to_owned()),
        Some("500000".to_owned()),
    );
    assert_eq!(configured.target_file_size(), "64MB");
    assert_eq!(configured.parquet_row_group_size_bytes(), "32MB");
    assert_eq!(configured.parquet_row_group_size(), "500000");
}

/// Existing configs stay valid and pooler credentials remain
/// secret-bearing.
#[test]
fn ducklake_catalog_pooler_url_is_optional_and_redacted() {
    let mut json = serde_json::json!({"ducklake": {
        "catalog_url": "postgres://placeholder@direct.example.com/catalog",
        "data_path": "s3://example-bucket/"
    }});
    for pooler in [None, Some("postgres://placeholder@pooler.example.com:6543/catalog")] {
        json["ducklake"]["catalog_pooler_url"] = serde_json::json!(pooler);
        let config: DestinationConfig = serde_json::from_value(json.clone()).unwrap();
        assert!(!format!("{config:?}").contains("pooler.example.com"));
        let DestinationConfig::Ducklake { catalog_pooler_url, .. } = config else {
            unreachable!();
        };
        assert_eq!(catalog_pooler_url.is_some(), pooler.is_some());
    }
    json["ducklake"].as_object_mut().unwrap().remove("catalog_pooler_url");
    let config: DestinationConfig = serde_json::from_value(json).unwrap();
    assert!(matches!(config, DestinationConfig::Ducklake { catalog_pooler_url: None, .. }));
}

#[test]
fn ducklake_without_secrets_omits_catalog_url() {
    let config = DestinationConfig::Ducklake {
        catalog_url: "postgres://user:pass@localhost:5432/ducklake_catalog".to_owned().into(),
        catalog_pooler_url: Some("postgres://placeholder@pooler.example.com/catalog".into()),
        data_path: "s3://bucket/path".to_owned(),
        pool_size: DestinationConfig::DEFAULT_DUCKLAKE_POOL_SIZE,
        s3_access_key_id: None,
        s3_secret_access_key: None,
        s3_region: None,
        s3_endpoint: None,
        s3_url_style: None,
        s3_use_ssl: None,
        metadata_schema: None,
        table_namespace: None,
        maintenance_target_file_size: None,
        parquet_row_group_size_bytes: None,
        parquet_row_group_size: None,
        expire_snapshots_older_than: None,
        maintenance_mode: DuckLakeMaintenanceMode::Kubernetes,
        copy_buffer: DuckLakeCopyBufferConfig::default(),
        table_partitioning: DuckLakeTablePartitioningConfig::default(),
        table_sorting: DuckLakeTableSortingConfig {
            tables: vec![DuckLakeTableSortConfig {
                schema: "public".to_owned(),
                table: "events".to_owned(),
                sort_by: DuckLakeSortBy::PrimaryKey,
            }],
        },
    };

    let without_secrets = DestinationConfigWithoutSecrets::from(config);
    let json = serde_json::to_value(without_secrets).unwrap();
    let serialized = json.to_string();

    assert!(!serialized.contains("catalog_url"));
    assert!(!serialized.contains("catalog_pooler_url"));
    assert!(!serialized.contains("pooler.example.com"));
    assert!(!serialized.contains("user:pass"));
    assert_eq!(json["ducklake"]["table_sorting"]["tables"][0]["sort_by"]["kind"], "primary_key");
}

#[test]
fn clickhouse_config_rejects_credentials_embedded_in_url() {
    let json = serde_json::json!({
        "clickhouse": {
            "url": "https://alice:s3cr3t@clickhouse.example:8443",
            "user": "alice",
            "password": "s3cr3t",
            "database": "default"
        }
    });

    let err = serde_json::from_value::<DestinationConfig>(json).unwrap_err().to_string();
    assert!(err.contains("must not embed credentials"));
    assert!(!err.contains("s3cr3t"));
}

#[test]
fn clickhouse_without_secrets_serializes_only_the_credential_free_url() {
    let config: DestinationConfig = serde_json::from_value(serde_json::json!({
        "clickhouse": {
            "url": "https://clickhouse.example:8443/proxy",
            "user": "alice",
            "password": "s3cr3t",
            "database": "default"
        }
    }))
    .unwrap();

    let serialized =
        serde_json::to_value(DestinationConfigWithoutSecrets::from(config)).unwrap().to_string();

    assert!(serialized.contains("https://clickhouse.example:8443/proxy"));
    assert!(!serialized.contains("s3cr3t"));
    assert!(!serialized.contains("password"));
}

#[test]
fn ducklake_table_sorting_deserializes_column_and_primary_key_modes() {
    let config: DuckLakeTableSortingConfig = serde_json::from_value(serde_json::json!({
        "tables": [
            {
                "schema": "public",
                "table": "events",
                "sort_by": {
                    "kind": "columns",
                    "columns": [
                        {
                            "name": "tenant_id"
                        },
                        {
                            "name": "created_at",
                            "direction": "desc",
                            "nulls": "first"
                        }
                    ]
                }
            },
            {
                "schema": "public",
                "table": "accounts",
                "sort_by": {
                    "kind": "primary_key"
                }
            }
        ]
    }))
    .unwrap();

    assert_eq!(config.tables.len(), 2);
    let DuckLakeSortBy::Columns { columns } = &config.tables[0].sort_by else {
        panic!("Expected explicit columns");
    };
    assert_eq!(columns[0].direction, DuckLakeSortDirection::Asc);
    assert_eq!(columns[0].nulls, None);
    assert_eq!(columns[1].direction, DuckLakeSortDirection::Desc);
    assert_eq!(columns[1].nulls, Some(DuckLakeSortNulls::First));
    assert_eq!(config.tables[1].sort_by, DuckLakeSortBy::PrimaryKey);
}

#[test]
fn ducklake_copy_buffer_is_enabled_by_default() {
    let config: DuckLakeCopyBufferConfig = serde_json::from_value(serde_json::json!({})).unwrap();

    assert_eq!(config, DuckLakeCopyBufferConfig::default());
    assert!(config.enabled);
}

#[test]
fn ducklake_copy_buffer_validates_bounds() {
    let target_bytes = |bytes: u64| NonZeroU64::new(bytes).unwrap();

    DuckLakeCopyBufferConfig {
        enabled: true,
        target_bytes: target_bytes(256),
        max_total_bytes: 1024,
    }
    .validate()
    .unwrap();

    let ValidationError::InvalidFieldValue { field, .. } = (DuckLakeCopyBufferConfig {
        enabled: true,
        target_bytes: target_bytes(1024),
        max_total_bytes: 256,
    })
    .validate()
    .unwrap_err();
    assert_eq!(field, "copy_buffer.max_total_bytes");

    let ValidationError::InvalidFieldValue { field, .. } = DuckLakeCopyBufferConfig {
        enabled: true,
        target_bytes: target_bytes(1),
        max_total_bytes: u64::from(u32::MAX) + 1,
    }
    .validate()
    .unwrap_err();
    assert_eq!(field, "copy_buffer.max_total_bytes");
}

/// A zero staged byte target cannot be represented, so it fails while
/// deserializing.
#[test]
fn ducklake_copy_buffer_rejects_zero_target_bytes() {
    serde_json::from_str::<DuckLakeCopyBufferConfig>(r#"{"target_bytes":0}"#).unwrap_err();
}

#[test]
fn ducklake_table_sorting_rejects_duplicate_tables() {
    let config = DuckLakeTableSortingConfig {
        tables: vec![
            DuckLakeTableSortConfig {
                schema: "public".to_owned(),
                table: "events".to_owned(),
                sort_by: DuckLakeSortBy::PrimaryKey,
            },
            DuckLakeTableSortConfig {
                schema: "public".to_owned(),
                table: "events".to_owned(),
                sort_by: DuckLakeSortBy::Columns { columns: vec![] },
            },
        ],
    };

    config.validate().unwrap_err();
}

#[test]
fn bigquery_table_options_deserialize_typed_partitioning_and_clustering() {
    let config: BigQueryTableOptionsConfig = serde_json::from_value(serde_json::json!({
        "tables": [
            {
                "table_id": 16384,
                "partition_by": {
                    "kind": "time_column",
                    "column": "created_at",
                    "granularity": "month"
                },
                "cluster_by": ["tenant_id", "event_type"]
            },
            {
                "table_id": 16385,
                "partition_by": {
                    "kind": "integer_range",
                    "column": "id",
                    "start": 0,
                    "end": 1000,
                    "interval": 100
                }
            },
            {
                "table_id": 16386,
                "cluster_by": ["tenant_id"]
            }
        ]
    }))
    .unwrap();

    assert_eq!(config.tables.len(), 3);
    assert_eq!(config.tables[0].table_id, 16384);
    assert_eq!(
        config.tables[0].partition_by,
        Some(BigQueryPartitionBy::TimeColumn {
            column: "created_at".to_owned(),
            granularity: BigQueryTimePartitionGranularity::Month,
        })
    );
    assert_eq!(config.tables[0].cluster_by, ["tenant_id", "event_type"]);
    assert_eq!(
        config.tables[1].partition_by,
        Some(BigQueryPartitionBy::IntegerRange {
            column: "id".to_owned(),
            start: 0,
            end: 1000,
            interval: 100,
        })
    );
    assert_eq!(config.tables[1].table_id, 16385);
    assert!(config.tables[1].cluster_by.is_empty());
    assert_eq!(config.tables[2].table_id, 16386);
    assert_eq!(config.tables[2].partition_by, None);
    assert_eq!(config.tables[2].cluster_by, ["tenant_id"]);

    let serialized = serde_json::to_value(&config).unwrap();
    assert!(serialized["tables"][1].get("cluster_by").is_none());
    assert!(serialized["tables"][2].get("partition_by").is_none());
}

#[test]
fn empty_bigquery_table_options_use_the_default_layout() {
    let config: BigQueryTableOptionsConfig = serde_json::from_value(serde_json::json!({})).unwrap();

    assert!(config.is_empty());
    assert_eq!(serde_json::to_value(config).unwrap(), serde_json::json!({}));
}

#[test]
fn bigquery_table_options_validate_etl_owned_invariants() {
    let table = |table_id, partition_by, cluster_by: &[&str]| BigQueryTableOptions {
        table_id,
        partition_by,
        cluster_by: cluster_by.iter().map(|column| (*column).to_owned()).collect(),
    };
    let config = |tables| BigQueryTableOptionsConfig { tables };

    let valid = config(vec![
        table(
            1,
            Some(BigQueryPartitionBy::IntegerRange {
                column: "id".to_owned(),
                start: 0,
                end: 100,
                interval: 10,
            }),
            &[],
        ),
        table(2, None, &["tenant_id"]),
    ]);
    valid.validate().unwrap();

    let invalid = [
        (config(vec![table(1, None, &[])]), "table_options.tables[0]"),
        (
            config(vec![table(1, None, &["id"]), table(1, None, &["tenant_id"])]),
            "table_options.tables[1].table_id",
        ),
        (
            config(vec![table(
                1,
                Some(BigQueryPartitionBy::TimeColumn {
                    column: String::new(),
                    granularity: BigQueryTimePartitionGranularity::Day,
                }),
                &[],
            )]),
            "table_options.tables[0].partition_by.column",
        ),
        (config(vec![table(1, None, &[""])]), "table_options.tables[0].cluster_by[0]"),
        (
            config(vec![table(
                1,
                Some(BigQueryPartitionBy::IntegerRange {
                    column: "id".to_owned(),
                    start: 100,
                    end: 100,
                    interval: 10,
                }),
                &[],
            )]),
            "table_options.tables[0].partition_by.end",
        ),
        (
            config(vec![table(
                1,
                Some(BigQueryPartitionBy::IntegerRange {
                    column: "id".to_owned(),
                    start: 0,
                    end: 100,
                    interval: 0,
                }),
                &[],
            )]),
            "table_options.tables[0].partition_by.interval",
        ),
    ];

    for (config, expected_field) in invalid {
        let ValidationError::InvalidFieldValue { field, .. } = config.validate().unwrap_err();
        assert_eq!(field, expected_field);
    }
}

/// Retired destination configurations must fail before a pipeline can
/// start.
#[test]
fn retired_destination_configs_are_rejected() {
    for value in [
        serde_json::json!({
            "iceberg": {
                "rest": {
                    "catalog_uri": "https://example.com/catalog",
                    "warehouse_name": "example-warehouse",
                    "namespace": "public",
                    "s3_access_key_id": "placeholder-access-key",
                    "s3_secret_access_key": "placeholder-secret-key",
                    "s3_endpoint": "https://example.com/storage"
                }
            }
        }),
        serde_json::json!({
            "iceberg": {
                "supabase": {
                    "project_ref": "example-project",
                    "warehouse_name": "example-warehouse",
                    "namespace": "public",
                    "catalog_token": "placeholder-token",
                    "s3_access_key_id": "placeholder-access-key",
                    "s3_secret_access_key": "placeholder-secret-key",
                    "s3_region": "example-region"
                }
            }
        }),
    ] {
        let error = serde_json::from_value::<DestinationConfig>(value.clone()).unwrap_err();
        assert!(error.to_string().contains("unknown variant `iceberg`"));
        let error = serde_json::from_value::<DestinationConfigWithoutSecrets>(value).unwrap_err();
        assert!(error.to_string().contains("unknown variant `iceberg`"));
    }
}

/// Retired destination names cannot select a pipeline destination.
#[test]
fn retired_destination_kind_is_rejected() {
    let error = serde_json::from_str::<DestinationKind>("\"iceberg\"").unwrap_err();
    assert!(error.to_string().contains("unknown variant `iceberg`"));
}

#[test]
fn destination_kind_names_match_metrics_labels() {
    assert_eq!(DestinationKind::BigQuery.as_str(), "bigquery");
    assert_eq!(DestinationKind::ClickHouse.as_str(), "clickhouse");
    assert_eq!(DestinationKind::Ducklake.as_str(), "ducklake");
    assert_eq!(DestinationKind::Snowflake.as_str(), "snowflake");
}
