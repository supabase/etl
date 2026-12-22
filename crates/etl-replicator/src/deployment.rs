//! Runtime deployment metadata.

use etl_config::shared::DeploymentConfig;

/// Older deployments pass either a bare version or a full image reference.
/// Exclude registry ports and digests, which are not part of the tag.
fn legacy_version(value: &str) -> Option<&str> {
    if !value.contains(['/', ':', '@']) {
        return Some(value);
    }

    let image = value.split('@').next()?;
    let (_, tag) = image.rsplit('/').next()?.split_once(':')?;

    (!tag.is_empty()).then_some(tag)
}

/// Resolve the version once, before error reporting and destination startup.
pub(crate) fn resolve_version(config: &mut DeploymentConfig, legacy: Option<&str>) {
    if config.version.as_deref().is_none_or(|value| value.trim().is_empty()) {
        config.version = legacy
            .filter(|value| !value.trim().is_empty())
            .and_then(legacy_version)
            .map(str::to_owned);
    }
}

pub(crate) fn tags(config: &DeploymentConfig) -> impl Iterator<Item = (String, String)> {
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
    fn explicit_version_takes_precedence() {
        let mut config = DeploymentConfig {
            region: Some("region-a".into()),
            cluster: Some("region-a-1".into()),
            version: Some("rc.2".into()),
        };

        resolve_version(&mut config, Some("registry/worker:legacy"));
        let tags = tags(&config).collect::<BTreeMap<_, _>>();

        assert_eq!(tags["deployment_region"], "region-a");
        assert_eq!(tags["deployment_cluster"], "region-a-1");
        assert_eq!(tags["deployment_version"], "rc.2");
        assert!(!tags.contains_key("version"));
    }

    #[test]
    fn resolves_legacy_versions() {
        for (legacy, expected) in [
            ("v1.2.3", Some("v1.2.3")),
            ("etl-replicator:v1.2.3", Some("v1.2.3")),
            ("ghcr.io/supabase/etl-replicator:v1.2.3", Some("v1.2.3")),
            ("localhost:5000/etl-replicator:v1.2.3", Some("v1.2.3")),
            ("localhost:5000/etl-replicator", None),
            ("etl-replicator:v1.2.3@sha256:abc", Some("v1.2.3")),
            ("etl-replicator@sha256:abc", None),
            ("registry/worker:", None),
        ] {
            let mut config = DeploymentConfig::default();

            resolve_version(&mut config, Some(legacy));

            assert_eq!(config.version.as_deref(), expected, "{legacy}");
        }
    }
}
