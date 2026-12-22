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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    #[test]
    fn deployment_tags_use_only_nonblank_metadata() {
        let config = DeploymentConfig {
            region: Some("region-a".into()),
            cluster: Some("region-a-1".into()),
            version: Some("rc.2".into()),
        };
        let tags = deployment_tags(&config).collect::<BTreeMap<_, _>>();

        assert_eq!(tags["deployment_region"], "region-a");
        assert_eq!(tags["deployment_cluster"], "region-a-1");
        assert_eq!(tags["deployment_version"], "rc.2");
        assert_eq!(tags.len(), 3);

        let empty = DeploymentConfig { version: Some(" ".into()), ..Default::default() };
        assert_eq!(deployment_tags(&empty).count(), 0);
    }
}
