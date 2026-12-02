use super::*;
use crate::shared::{
    BatchConfig, BigQueryTableOptions, BigQueryTableOptionsConfig, InvalidatedSlotBehavior,
    MemoryBackpressureConfig, PgConnectionConfig, TableSyncCopyConfig, TcpKeepaliveConfig,
    TlsConfig,
};

fn pipeline_config() -> PipelineConfig {
    PipelineConfig {
        id: "1".into(),
        publication_name: "example_publication".to_owned(),
        replication_slot: Default::default(),
        pg_connection: PgConnectionConfig {
            host: "example.com".to_owned(),
            hostaddr: None,
            port: 5432,
            name: "postgres".to_owned(),
            username: "postgres".to_owned(),
            password: None,
            tls: TlsConfig::disabled(),
            keepalive: TcpKeepaliveConfig::default(),
        },
        store_pg_connection: None,
        batch: BatchConfig::default(),
        table_error_retry_delay_ms: PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_DELAY_MS,
        table_error_retry_max_attempts: PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_MAX_ATTEMPTS,
        max_table_sync_workers: PipelineConfig::DEFAULT_MAX_TABLE_SYNC_WORKERS,
        max_copy_connections_per_table: PipelineConfig::DEFAULT_MAX_COPY_CONNECTIONS_PER_TABLE,
        memory_refresh_interval_ms: PipelineConfig::DEFAULT_MEMORY_REFRESH_INTERVAL_MS,
        table_sync_monitor_refresh_interval_ms:
            PipelineConfig::DEFAULT_TABLE_SYNC_MONITOR_REFRESH_INTERVAL_MS,
        replication_lag_refresh_interval_ms:
            PipelineConfig::DEFAULT_REPLICATION_LAG_REFRESH_INTERVAL_MS,
        settle_durable_interval_ms: None,
        memory_backpressure: Some(MemoryBackpressureConfig::default()),
        table_sync_copy: TableSyncCopyConfig::default(),
        invalidated_slot_behavior: InvalidatedSlotBehavior::default(),
        run_source_migrations: true,
        drain_on_shutdown: true,
        shutdown_drain_timeout_ms: PipelineConfig::DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS,
        emit_egress_metrics: PipelineConfig::DEFAULT_EMIT_EGRESS_METRICS,
    }
}

/// Replicator validation propagates source TLS errors through both
/// configuration representations.
#[test]
fn replicator_source_tls_validation() {
    let mut config = ReplicatorConfig {
        health: None,
        destination: DestinationConfig::BigQuery {
            project_id: "example-project".to_owned(),
            dataset_id: "example_dataset".to_owned(),
            service_account_key: "placeholder-key".to_owned().into(),
            max_staleness_mins: None,
            connection_pool_size: DestinationConfig::DEFAULT_CONNECTION_POOL_SIZE,
            table_options: BigQueryTableOptionsConfig::default(),
        },
        pipeline: pipeline_config(),
        sentry: None,
        supabase: None,
    };
    config.pipeline.id = "03dg2o5teb2eucxr9ggh3uie6".parse().unwrap();
    config.validate().unwrap();
    ReplicatorConfigWithoutSecrets::from(config.clone()).validate().unwrap();

    config.pipeline.pg_connection.tls.enabled = true;
    let without_secrets = ReplicatorConfigWithoutSecrets::from(config.clone());

    for result in [config.validate(), without_secrets.validate()] {
        let ValidationError::InvalidFieldValue { field, .. } = result.unwrap_err();
        assert_eq!(field, "pg_connection.tls.trusted_root_certs");
    }
}

#[test]
fn replicator_validation_recurses_with_and_without_secrets() {
    let config = ReplicatorConfig {
        health: None,
        destination: DestinationConfig::BigQuery {
            project_id: "example-project".to_owned(),
            dataset_id: "example_dataset".to_owned(),
            service_account_key: "fake-service-account-key".to_owned().into(),
            max_staleness_mins: None,
            connection_pool_size: DestinationConfig::DEFAULT_CONNECTION_POOL_SIZE,
            table_options: BigQueryTableOptionsConfig {
                tables: vec![BigQueryTableOptions {
                    table_id: 1,
                    partition_by: None,
                    cluster_by: Vec::new(),
                }],
            },
        },
        pipeline: pipeline_config(),
        sentry: None,
        supabase: None,
    };
    let without_secrets = ReplicatorConfigWithoutSecrets::from(config.clone());

    assert_eq!(
        config.validate().unwrap_err().to_string(),
        without_secrets.validate().unwrap_err().to_string()
    );
}
