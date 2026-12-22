use serde::{Deserialize, Serialize};

use crate::{
    Config,
    shared::{
        DestinationConfig, DestinationConfigWithoutSecrets, PipelineConfigWithoutSecrets,
        ReplicatorHealthConfig, SentryConfig, SupabaseConfig, SupabaseConfigWithoutSecrets,
        Validate, ValidationError, pipeline::PipelineConfig,
    },
};

/// Optional information identifying a running deployment.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeploymentConfig {
    /// Region in which the process runs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    /// Cluster within the region.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster: Option<String>,
    /// Version assigned by the deployment system.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
}

impl DeploymentConfig {
    fn is_empty(&self) -> bool {
        self.region.is_none() && self.cluster.is_none() && self.version.is_none()
    }
}

/// Complete configuration for the replicator service.
///
/// Aggregates all configuration required to run a replicator including pipeline
/// settings, destination configuration, and optional service integrations like
/// Sentry and Supabase. Typically loaded from configuration files at startup.
///
/// This intentionally does not implement [`Serialize`] to avoid accidentally
/// leaking secrets in the config into serialized forms.
#[derive(Debug, Clone, Deserialize)]
pub struct ReplicatorConfig {
    /// Optional deployment metadata.
    #[serde(default)]
    pub deployment: Box<DeploymentConfig>,
    /// Optional activity probe listener and timeout policy.
    pub health: Option<ReplicatorHealthConfig>,
    /// Configuration for the replication destination.
    pub destination: DestinationConfig,
    /// Configuration for the replication pipeline.
    pub pipeline: PipelineConfig,
    /// Optional Sentry configuration for error tracking.
    ///
    /// If provided, enables Sentry error reporting and performance monitoring.
    /// If `None`, the replicator operates without Sentry integration.
    pub sentry: Option<SentryConfig>,
    /// Optional Supabase-specific configuration.
    ///
    /// If provided, enables Supabase-specific features or reporting. If `None`,
    /// the replicator operates independently of Supabase.
    pub supabase: Option<SupabaseConfig>,
}

impl ReplicatorConfig {
    /// Returns a reference to the project ref of this configuration.
    pub fn project_ref(&self) -> Option<&str> {
        self.supabase.as_ref().map(|s| s.project_ref.as_ref())
    }
}

impl Validate for ReplicatorConfig {
    /// Validates the complete replicator configuration.
    fn validate(&self) -> Result<(), ValidationError> {
        self.destination.validate()?;
        self.pipeline.validate()?;

        if let Some(sentry) = &self.sentry {
            sentry.validate()?;
        }
        if let Some(supabase) = &self.supabase {
            supabase.validate()?;
        }

        Ok(())
    }
}

impl Config for ReplicatorConfig {
    const LIST_PARSE_KEYS: &'static [&'static str] = &[];
}

/// Same as [`ReplicatorConfig`] but without secrets.
///
/// This type implements [`Serialize`] because it does not contain secrets. so
/// is safe to serialize.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicatorConfigWithoutSecrets {
    /// Optional deployment metadata.
    #[serde(default, skip_serializing_if = "DeploymentConfig::is_empty")]
    pub deployment: DeploymentConfig,
    /// Optional activity probe listener and timeout policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub health: Option<ReplicatorHealthConfig>,
    /// Configuration for the replication destination.
    pub destination: DestinationConfigWithoutSecrets,
    /// Configuration for the replication pipeline.
    pub pipeline: PipelineConfigWithoutSecrets,
    /// Optional Supabase-specific configuration.
    ///
    /// If provided, enables Supabase-specific features or reporting. If `None`,
    /// the replicator operates independently of Supabase.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supabase: Option<SupabaseConfigWithoutSecrets>,
}

impl Validate for ReplicatorConfigWithoutSecrets {
    /// Validates the complete without-secret replicator configuration.
    fn validate(&self) -> Result<(), ValidationError> {
        self.destination.validate()?;
        self.pipeline.validate()?;

        if let Some(supabase) = &self.supabase {
            supabase.validate()?;
        }

        Ok(())
    }
}

impl From<ReplicatorConfig> for ReplicatorConfigWithoutSecrets {
    fn from(value: ReplicatorConfig) -> Self {
        ReplicatorConfigWithoutSecrets {
            deployment: *value.deployment,
            health: value.health,
            destination: value.destination.into(),
            pipeline: value.pipeline.into(),
            supabase: value.supabase.map(Into::into),
        }
    }
}

#[cfg(test)]
mod tests {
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

    #[test]
    fn deployment_config_accepts_partial_metadata_and_omits_missing_fields() {
        let config: DeploymentConfig = serde_json::from_str(r#"{"version":"rc.2"}"#).unwrap();

        assert_eq!(config.version.as_deref(), Some("rc.2"));
        assert_eq!(serde_json::to_value(config).unwrap(), serde_json::json!({"version":"rc.2"}));
        assert!(DeploymentConfig::default().is_empty());
    }

    /// Replicator validation propagates source TLS errors through both
    /// configuration representations.
    #[test]
    fn replicator_source_tls_validation() {
        let mut config = ReplicatorConfig {
            deployment: Box::default(),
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
            deployment: Box::default(),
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
}
