//! Tracing and telemetry utilities for ETL applications.
//!
//! Provides centralized logging and telemetry configuration with support for
//! structured logging, project identification, panic handling, and both
//! development and production logging modes.

use etl_config::shared::DeploymentConfig;

pub mod listener;
pub mod metrics;
pub mod tracing;

/// Nonblank deployment tags for error reports. The prefix keeps deployment
/// identifiers distinct from fields such as the application's own version.
pub fn deployment_tags(config: &DeploymentConfig) -> impl Iterator<Item = (String, String)> {
    [
        ("deployment_region", &config.region),
        ("deployment_cluster", &config.cluster),
        ("deployment_version", &config.version),
    ]
    .into_iter()
    .filter_map(|(key, value)| {
        value.as_ref().filter(|v| !v.trim().is_empty()).map(|v| (key.to_owned(), v.clone()))
    })
}
