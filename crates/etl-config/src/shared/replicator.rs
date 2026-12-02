use serde::{Deserialize, Serialize};

use crate::{
    Config,
    shared::{
        DestinationConfig, DestinationConfigWithoutSecrets, PipelineConfigWithoutSecrets,
        ReplicatorHealthConfig, SentryConfig, SupabaseConfig, SupabaseConfigWithoutSecrets,
        Validate, ValidationError, pipeline::PipelineConfig,
    },
};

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
            health: value.health,
            destination: value.destination.into(),
            pipeline: value.pipeline.into(),
            supabase: value.supabase.map(Into::into),
        }
    }
}

#[cfg(test)]
#[path = "replicator_test.rs"]
mod tests;
