use super::*;
use crate::shared::TcpKeepaliveConfig;

fn pg_connection(host: &str, port: u16) -> PgConnectionConfig {
    PgConnectionConfig {
        host: host.to_owned(),
        hostaddr: None,
        port,
        name: "postgres".to_owned(),
        username: "postgres".to_owned(),
        password: None,
        tls: TlsConfig::disabled(),
        keepalive: TcpKeepaliveConfig::default(),
    }
}

/// Builds a pipeline configuration through its external JSON
/// representation.
fn pipeline_config_json() -> serde_json::Value {
    serde_json::json!({
        "id": "1",
        "publication_name": "publication",
        "pg_connection": {
            "host": "127.0.0.1",
            "port": 5432,
            "name": "postgres",
            "username": "postgres",
            "tls": { "enabled": false, "trusted_root_certs": "" }
        }
    })
}

/// Pipeline identities retain their exact string contents in both forms.
#[test]
fn pipeline_id_requires_a_string() {
    for id in ["150", "00150", "03dg2o5teb2eucxr9ggh3uie6"] {
        let mut json = pipeline_config_json();
        json["id"] = serde_json::json!(id);
        let config: PipelineConfig = serde_json::from_value(json.clone()).unwrap();
        assert_eq!(config.id, id);
        let public: PipelineConfigWithoutSecrets = serde_json::from_value(json).unwrap();
        assert_eq!(serde_json::to_value(public).unwrap()["id"], id);
    }
    let mut json = pipeline_config_json();
    json["id"] = serde_json::json!(150);
    assert!(serde_json::from_value::<PipelineConfig>(json.clone()).is_err());
    assert!(serde_json::from_value::<PipelineConfigWithoutSecrets>(json).is_err());
}

/// Both config representations reject blank source trust bundles when
/// TLS is enabled.
#[test]
fn pipeline_source_tls_rejects_blank_trust_bundle() {
    for trusted_root_certs in ["", " \t\r\n"] {
        let mut json = pipeline_config_json();
        json["pg_connection"]["tls"] = serde_json::json!({
            "enabled": true,
            "trusted_root_certs": trusted_root_certs,
        });
        let config: PipelineConfig = serde_json::from_value(json).unwrap();
        let without_secrets = PipelineConfigWithoutSecrets::from(config.clone());

        for result in [config.validate(), without_secrets.validate()] {
            let ValidationError::InvalidFieldValue { field, constraint } = result.unwrap_err();
            assert_eq!(field, "pg_connection.tls.trusted_root_certs");
            assert_eq!(constraint, "must not be blank when source TLS is enabled");
        }
    }
}

/// Disabled TLS permits blank roots, and validation leaves certificate
/// parsing to connection setup.
#[test]
fn pipeline_source_tls_accepts_disabled_or_nonblank_trust_bundle() {
    for (enabled, trusted_root_certs) in
        [(false, ""), (false, " \t\r\n"), (true, "placeholder-certificate")]
    {
        let mut json = pipeline_config_json();
        json["pg_connection"]["tls"] = serde_json::json!({
            "enabled": enabled,
            "trusted_root_certs": trusted_root_certs,
        });
        let config: PipelineConfig = serde_json::from_value(json).unwrap();

        config.validate().unwrap();
        PipelineConfigWithoutSecrets::from(config).validate().unwrap();
    }
}

/// SQLx store connections may use default trust roots independently of
/// the source's explicit bundle.
#[test]
fn pipeline_store_tls_accepts_empty_custom_trust_bundle() {
    let mut config: PipelineConfig = serde_json::from_value(pipeline_config_json()).unwrap();
    config.pg_connection.tls =
        TlsConfig { enabled: true, trusted_root_certs: "placeholder-certificate".to_owned() };
    let mut store_pg_connection = pg_connection("127.0.0.1", 6432);
    store_pg_connection.tls.enabled = true;
    config.store_pg_connection = Some(store_pg_connection);

    config.validate().unwrap();
    PipelineConfigWithoutSecrets::from(config).validate().unwrap();
}

/// Both config representations enforce the aggregate copy connection
/// ceiling.
#[test]
fn pipeline_copy_concurrency_validation() {
    for (workers, connections, expected_field) in [
        (1, 1, None),
        (4, 4, None),
        (1, 256, None),
        (256, 1, None),
        (8, 32, None),
        (3, 85, None),
        (1, 257, Some("max_copy_connections_per_table")),
        (257, 1, Some("max_copy_connections_per_table")),
        (3, 86, Some("max_copy_connections_per_table")),
        (256, 256, Some("max_copy_connections_per_table")),
        (u16::MAX, u16::MAX, Some("max_copy_connections_per_table")),
    ] {
        let mut json = pipeline_config_json();
        json["max_table_sync_workers"] = workers.into();
        json["max_copy_connections_per_table"] = connections.into();
        let config: PipelineConfig = serde_json::from_value(json).unwrap();
        let without_secrets = PipelineConfigWithoutSecrets::from(config.clone());

        for result in [config.validate(), without_secrets.validate()] {
            let field = result.err().map(|ValidationError::InvalidFieldValue { field, .. }| field);
            assert_eq!(field.as_deref(), expected_field, "{workers} x {connections}");
        }
    }
}

/// Zero counts and intervals cannot be represented, so both config
/// representations reject them while deserializing.
#[test]
fn pipeline_rejects_zero_counts_and_intervals() {
    for field in [
        "max_table_sync_workers",
        "max_copy_connections_per_table",
        "table_error_retry_max_attempts",
        "memory_refresh_interval_ms",
        "table_sync_monitor_refresh_interval_ms",
        "replication_lag_refresh_interval_ms",
    ] {
        for value in [0, 1] {
            let mut json = pipeline_config_json();
            json[field] = value.into();

            let config = serde_json::from_value::<PipelineConfig>(json.clone());
            let without_secrets = serde_json::from_value::<PipelineConfigWithoutSecrets>(json);

            assert_eq!(config.is_err(), value == 0, "{field} = {value}");
            assert_eq!(without_secrets.is_err(), value == 0, "{field} = {value}");
        }
    }
}

/// Both runtime config representations enforce the same inclusive retry
/// bounds.
#[test]
fn pipeline_retry_delay_validation() {
    for (delay_ms, valid) in [
        (0, false),
        (999, false),
        (1_000, true),
        (10_000, true),
        (86_400_000, true),
        (86_400_001, false),
        (u64::try_from(i64::MAX).unwrap(), false),
        (u64::try_from(i64::MAX).unwrap() + 1, false),
        (u64::MAX, false),
    ] {
        let mut json = pipeline_config_json();
        json["table_error_retry_delay_ms"] = delay_ms.into();
        // Deserialization remains available so invalid stored values can be
        // repaired.
        let config: PipelineConfig = serde_json::from_value(json).unwrap();
        let without_secrets = PipelineConfigWithoutSecrets::from(config.clone());
        for result in [config.validate(), without_secrets.validate()] {
            assert_eq!(result.is_ok(), valid, "delay_ms={delay_ms}");
            if let Err(ValidationError::InvalidFieldValue { field, .. }) = result {
                assert_eq!(field, "table_error_retry_delay_ms");
            }
        }
    }
}

/// Missing lag intervals use their own default even with custom copy
/// checks.
#[test]
fn pipeline_refresh_interval_defaults_and_overrides() {
    for (copy_ms, lag_ms) in [(None, None), (Some(1_000), None), (Some(1_000), Some(30_000))] {
        let mut json = pipeline_config_json();
        if let Some(copy_ms) = copy_ms {
            json["table_sync_monitor_refresh_interval_ms"] = copy_ms.into();
        }
        if let Some(lag_ms) = lag_ms {
            json["replication_lag_refresh_interval_ms"] = lag_ms.into();
        }
        let config: PipelineConfig = serde_json::from_value(json.clone()).unwrap();
        let without_secrets: PipelineConfigWithoutSecrets = serde_json::from_value(json).unwrap();
        let converted = PipelineConfigWithoutSecrets::from(config.clone());

        assert_eq!(config.memory_refresh_interval_ms.get(), 100);
        assert_eq!(config.table_sync_monitor_refresh_interval_ms.get(), copy_ms.unwrap_or(10_000));
        assert_eq!(config.replication_lag_refresh_interval_ms.get(), lag_ms.unwrap_or(10_000));
        for without_secrets in [without_secrets, converted] {
            assert_eq!(
                without_secrets.memory_refresh_interval_ms,
                config.memory_refresh_interval_ms
            );
            assert_eq!(
                without_secrets.table_sync_monitor_refresh_interval_ms,
                config.table_sync_monitor_refresh_interval_ms
            );
            assert_eq!(
                without_secrets.replication_lag_refresh_interval_ms,
                config.replication_lag_refresh_interval_ms
            );
            without_secrets.validate().unwrap();
        }
        config.validate().unwrap();
    }
}

/// Omitting the durability interval leaves idle settlement immediate.
#[test]
fn pipeline_settle_durable_interval_defaults_to_none() {
    let config: PipelineConfig = serde_json::from_value(pipeline_config_json()).unwrap();
    assert_eq!(config.settle_durable_interval_ms, None);
    let without_secrets = PipelineConfigWithoutSecrets::from(config);
    assert_eq!(without_secrets.settle_durable_interval_ms, None);
    assert!(
        serde_json::to_value(without_secrets).unwrap().get("settle_durable_interval_ms").is_none()
    );
}

/// An explicit interval is preserved, including zero.
#[test]
fn pipeline_settle_durable_interval_accepts_explicit_value() {
    for interval_ms in [0, 1_000] {
        let mut json = pipeline_config_json();
        json["settle_durable_interval_ms"] = interval_ms.into();
        let config: PipelineConfig = serde_json::from_value(json).unwrap();
        assert_eq!(config.settle_durable_interval_ms, Some(interval_ms));
        config.validate().unwrap();
        let without_secrets = PipelineConfigWithoutSecrets::from(config);
        assert_eq!(without_secrets.settle_durable_interval_ms, Some(interval_ms));
        without_secrets.validate().unwrap();
    }
}

/// Omitting the retry delay retains the valid ten-second default.
#[test]
fn pipeline_retry_delay_default() {
    let config: PipelineConfig = serde_json::from_value(pipeline_config_json()).unwrap();
    assert_eq!(config.table_error_retry_delay_ms, 10_000);
    config.validate().unwrap();
    PipelineConfigWithoutSecrets::from(config).validate().unwrap();
}

#[test]
fn batch_config_deserializes_defaults_overrides_and_unknown_fields() {
    for (json, expected_max_bytes) in [
        (r#"{"max_fill_ms":5000,"memory_budget_ratio":0.2}"#, BatchConfig::DEFAULT_MAX_BYTES),
        (
            r#"{"max_fill_ms":5000,"memory_budget_ratio":0.2,"max_bytes":4194304}"#,
            NonZeroU64::new(4 * 1024 * 1024).unwrap(),
        ),
        (
            r#"{"max_fill_ms":5000,"memory_budget_ratio":0.2,"max_bytes":4194304,"future_field":true}"#,
            NonZeroU64::new(4 * 1024 * 1024).unwrap(),
        ),
    ] {
        let config: BatchConfig = serde_json::from_str(json).unwrap();

        assert_eq!(config.max_fill_ms, 5000);
        assert_eq!(config.memory_budget_ratio, 0.2);
        assert_eq!(config.max_bytes, expected_max_bytes);
        config.validate().unwrap();
    }
}

/// Existing slot configurations keep permanent persistence.
#[test]
fn replication_slot_config_defaults_to_permanent() {
    for json in [r#"{}"#, r#"{"failover":false}"#, r#"{"failover":true}"#] {
        let config: ReplicationSlotConfig = serde_json::from_str(json).unwrap();

        assert_eq!(config.persistence, ReplicationSlotPersistence::Permanent);
        config.validate().unwrap();
    }
}

/// Both persistence modes round-trip through the public configuration.
#[test]
fn replication_slot_config_roundtrips_persistence() {
    for (persistence, name) in [
        (ReplicationSlotPersistence::Permanent, "permanent"),
        (ReplicationSlotPersistence::Temporary, "temporary"),
    ] {
        let config = ReplicationSlotConfig { persistence, ..Default::default() };
        let json = serde_json::to_value(&config).unwrap();

        assert_eq!(json["persistence"], serde_json::json!({ "type": name }));
        assert_eq!(serde_json::from_value::<ReplicationSlotConfig>(json).unwrap(), config);
        config.validate().unwrap();
    }

    let config: ReplicationSlotConfig =
        serde_json::from_str(r#"{"persistence":{"type":"temporary"}}"#).unwrap();
    assert!(!config.failover);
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

/// Validation rejects temporary failover slots with or without secrets.
#[test]
fn pipeline_configs_reject_temporary_slot_failover() {
    let mut json = pipeline_config_json();
    json["replication_slot"] = serde_json::json!({
        "persistence": { "type": "temporary" },
        "failover": true,
    });
    let config: PipelineConfig = serde_json::from_value(json).unwrap();
    let expected = ValidationError::InvalidFieldValue {
        field: "replication_slot.failover".to_owned(),
        constraint: "requires permanent replication slots".to_owned(),
    };

    assert_eq!(config.validate().unwrap_err().to_string(), expected.to_string());
    let without_secrets = PipelineConfigWithoutSecrets::from(config);
    assert_eq!(without_secrets.replication_slot.persistence, ReplicationSlotPersistence::Temporary);
    assert_eq!(without_secrets.validate().unwrap_err().to_string(), expected.to_string());
}

#[test]
fn pipeline_config_deserializes_missing_run_source_migrations_as_true() {
    let json = pipeline_config_json();
    let config: PipelineConfig = serde_json::from_value(json).unwrap();

    assert!(config.run_source_migrations);
    assert_eq!(config.replication_slot, ReplicationSlotConfig::default());
}

#[test]
fn pipeline_config_deserializes_run_source_migrations_false() {
    let mut json = pipeline_config_json();
    json["replication_slot"] = serde_json::json!({ "failover": true });
    json["run_source_migrations"] = false.into();
    let config: PipelineConfig = serde_json::from_value(json).unwrap();

    assert!(!config.run_source_migrations);
    assert!(config.replication_slot.failover);

    let without_secrets = PipelineConfigWithoutSecrets::from(config);
    assert!(!without_secrets.run_source_migrations);
    assert!(without_secrets.replication_slot.failover);
}

#[test]
fn pipeline_config_deserializes_drain_on_shutdown() {
    // A configuration written before the field existed keeps draining.
    let json = pipeline_config_json();
    let config: PipelineConfig = serde_json::from_value(json).unwrap();
    assert!(config.drain_on_shutdown);
    assert_eq!(config.shutdown_drain_timeout_ms, 30_000);
    let public = PipelineConfigWithoutSecrets::from(config);
    assert!(public.drain_on_shutdown);
    assert_eq!(public.shutdown_drain_timeout_ms, 30_000);

    for timeout in [0, 250, 60_000] {
        let mut json = pipeline_config_json();
        json["shutdown_drain_timeout_ms"] = timeout.into();
        let config: PipelineConfig = serde_json::from_value(json).unwrap();
        assert_eq!(config.shutdown_drain_timeout_ms, timeout);
        let public = PipelineConfigWithoutSecrets::from(config);
        assert_eq!(public.shutdown_drain_timeout_ms, timeout);
        let roundtrip: PipelineConfigWithoutSecrets =
            serde_json::from_str(&serde_json::to_string(&public).unwrap()).unwrap();
        assert_eq!(roundtrip.shutdown_drain_timeout_ms, timeout);
    }

    let mut json = pipeline_config_json();
    json["drain_on_shutdown"] = false.into();
    let config: PipelineConfig = serde_json::from_value(json).unwrap();
    assert!(!config.drain_on_shutdown);
    assert!(!PipelineConfigWithoutSecrets::from(config).drain_on_shutdown);
}

#[test]
fn pipeline_config_deserializes_emit_egress_metrics() {
    // A configuration written before the field existed keeps emitting.
    let json = pipeline_config_json();
    let config: PipelineConfig = serde_json::from_value(json).unwrap();
    assert!(config.emit_egress_metrics);
    assert!(PipelineConfigWithoutSecrets::from(config).emit_egress_metrics);

    let mut json = pipeline_config_json();
    json["emit_egress_metrics"] = false.into();
    let config: PipelineConfig = serde_json::from_value(json).unwrap();
    assert!(!config.emit_egress_metrics);

    let public = PipelineConfigWithoutSecrets::from(config);
    assert!(!public.emit_egress_metrics);
    let roundtrip: PipelineConfigWithoutSecrets =
        serde_json::from_str(&serde_json::to_string(&public).unwrap()).unwrap();
    assert!(!roundtrip.emit_egress_metrics);
}

#[test]
fn table_sync_copy_serialization_roundtrips_variants() {
    for selection in [
        TableSyncCopyConfig::SkipAllTables,
        TableSyncCopyConfig::IncludeTables { table_ids: vec![1, 2, 3] },
        TableSyncCopyConfig::SkipTables { table_ids: vec![4, 5] },
    ] {
        let json = serde_json::to_string(&selection).unwrap();
        let decoded: TableSyncCopyConfig = serde_json::from_str(&json).unwrap();

        assert_eq!(selection, decoded);
    }
}

#[test]
fn table_sync_copy_validate_accepts_unique_table_ids() {
    TableSyncCopyConfig::IncludeAllTables.validate().unwrap();
    TableSyncCopyConfig::SkipAllTables.validate().unwrap();
    TableSyncCopyConfig::IncludeTables { table_ids: vec![1, 2, 3] }.validate().unwrap();
    TableSyncCopyConfig::SkipTables { table_ids: vec![4, 5] }.validate().unwrap();
}

#[test]
fn table_sync_copy_validate_rejects_duplicate_table_ids() {
    TableSyncCopyConfig::IncludeTables { table_ids: vec![1, 2, 1] }.validate().unwrap_err();
    TableSyncCopyConfig::SkipTables { table_ids: vec![4, 4] }.validate().unwrap_err();
}

#[test]
fn pipeline_config_store_pg_connection_defaults_to_pg_connection() {
    let mut config: PipelineConfig = serde_json::from_value(pipeline_config_json()).unwrap();
    config.pg_connection = pg_connection("replica.local", 5432);
    config.store_pg_connection = None;

    assert_eq!(config.store_pg_connection().host, "replica.local");
    assert_eq!(config.store_pg_connection().port, 5432);
}

#[test]
fn pipeline_config_store_pg_connection_uses_override() {
    let mut config: PipelineConfig = serde_json::from_value(pipeline_config_json()).unwrap();
    config.pg_connection = pg_connection("replica.local", 5432);
    config.store_pg_connection = Some(pg_connection("primary.local", 6432));

    assert_eq!(config.store_pg_connection().host, "primary.local");
    assert_eq!(config.store_pg_connection().port, 6432);
}
