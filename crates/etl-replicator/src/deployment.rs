//! Optional process metadata, independent of application configuration.

use std::{env, sync::LazyLock};

/// Both error reporting and destination clients use the same process metadata.
pub(crate) static DEPLOYMENT: LazyLock<DeploymentMetadata> =
    LazyLock::new(|| DeploymentMetadata::read(|key| env::var(key).ok()));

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

/// Identifies where this process runs and which build it is running.
pub(crate) struct DeploymentMetadata {
    region: Option<String>,
    cluster: Option<String>,
    version: Option<String>,
    legacy_image: Option<String>,
}

impl DeploymentMetadata {
    pub(crate) fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    /// Keep the original value for consumers of the existing Sentry tag.
    pub(crate) fn legacy_image(&self) -> Option<&str> {
        self.legacy_image.as_deref()
    }

    /// Namespace deployment tags to avoid collisions with existing event
    /// fields.
    pub(crate) fn tags(&self) -> impl Iterator<Item = (String, String)> {
        [
            ("deployment_region", self.region.as_deref()),
            ("deployment_cluster", self.cluster.as_deref()),
            ("deployment_version", self.version()),
        ]
        .into_iter()
        .filter_map(|(name, value)| value.map(|value| (name.to_owned(), value.to_owned())))
    }

    fn read(get: impl Fn(&str) -> Option<String>) -> Self {
        let optional = |key| get(key).filter(|value| !value.trim().is_empty());

        let legacy_image = optional("APP_VERSION");
        let version = optional("APP_DEPLOYMENT__VERSION")
            .or_else(|| legacy_image.as_deref().and_then(legacy_version).map(str::to_owned));

        Self {
            region: optional("APP_DEPLOYMENT__REGION"),
            cluster: optional("APP_DEPLOYMENT__CLUSTER"),
            version,
            legacy_image,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::DeploymentMetadata;

    #[test]
    fn deployment_tags_are_namespaced() {
        let deployment = DeploymentMetadata::read(|key| match key {
            "APP_VERSION" => Some("registry/worker:legacy".into()),
            "APP_DEPLOYMENT__REGION" => Some("region-a".into()),
            "APP_DEPLOYMENT__CLUSTER" => Some("region-a-1".into()),
            "APP_DEPLOYMENT__VERSION" => Some("v1.2.3".into()),
            _ => None,
        });

        let tags = deployment.tags().collect::<BTreeMap<_, _>>();

        assert_eq!(tags["deployment_region"], "region-a");
        assert_eq!(tags["deployment_cluster"], "region-a-1");
        assert_eq!(tags["deployment_version"], "v1.2.3");
        assert_eq!(deployment.version(), Some("v1.2.3"));
        assert_eq!(deployment.legacy_image(), Some("registry/worker:legacy"));
        assert!(!tags.contains_key("version"));
    }

    #[test]
    fn resolves_legacy_versions_only_when_the_deployment_version_is_absent() {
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
            let deployment =
                DeploymentMetadata::read(|key| (key == "APP_VERSION").then(|| legacy.to_owned()));

            assert_eq!(deployment.version(), expected, "{legacy}");
            let tags = deployment.tags().collect::<BTreeMap<_, _>>();
            assert_eq!(tags.get("deployment_version").map(String::as_str), expected);
        }
    }

    #[test]
    fn missing_and_blank_fields_are_omitted() {
        let deployment =
            DeploymentMetadata::read(|key| (key == "APP_DEPLOYMENT__VERSION").then(|| " ".into()));

        assert_eq!(deployment.tags().count(), 0);
    }
}
