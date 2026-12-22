//! Optional process metadata, independent of application configuration.

use std::env;

/// Identifies where this process runs and which build it is running.
pub(crate) struct DeploymentMetadata {
    region: Option<String>,
    cluster: Option<String>,
    version: Option<String>,
}

impl DeploymentMetadata {
    pub(crate) fn from_env() -> Self {
        Self::read(|key| env::var(key).ok())
    }

    /// Namespace deployment tags to avoid collisions with existing event
    /// fields.
    pub(crate) fn tags(&self) -> impl Iterator<Item = (String, String)> {
        [
            ("deployment_region", &self.region),
            ("deployment_cluster", &self.cluster),
            ("deployment_version", &self.version),
        ]
        .into_iter()
        .filter_map(|(name, value)| value.as_ref().map(|value| (name.to_owned(), value.clone())))
    }

    fn read(get: impl Fn(&str) -> Option<String>) -> Self {
        let optional = |key| get(key).filter(|value| !value.trim().is_empty());

        Self {
            region: optional("APP_DEPLOYMENT__REGION"),
            cluster: optional("APP_DEPLOYMENT__CLUSTER"),
            version: optional("APP_DEPLOYMENT__VERSION"),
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
            "APP_DEPLOYMENT__REGION" => Some("region-a".into()),
            "APP_DEPLOYMENT__CLUSTER" => Some("region-a-1".into()),
            "APP_DEPLOYMENT__VERSION" => Some("v1.2.3".into()),
            _ => None,
        });

        let mut tags = BTreeMap::from([("version".to_owned(), "legacy".to_owned())]);
        tags.extend(deployment.tags());

        assert_eq!(tags["deployment_region"], "region-a");
        assert_eq!(tags["deployment_cluster"], "region-a-1");
        assert_eq!(tags["deployment_version"], "v1.2.3");
        assert_eq!(tags["version"], "legacy");
    }

    #[test]
    fn missing_and_blank_fields_are_omitted() {
        let deployment =
            DeploymentMetadata::read(|key| (key == "APP_DEPLOYMENT__VERSION").then(|| " ".into()));

        assert_eq!(deployment.tags().count(), 0);
    }
}
