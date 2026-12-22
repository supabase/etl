//! Optional process metadata, independent of application configuration.

use std::env;

use ::sentry::protocol::Event;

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

    pub(crate) fn add_tags(&self, event: &mut Event<'_>) {
        for (key, value) in [
            ("region", &self.region),
            ("cluster", &self.cluster),
            ("deployment_version", &self.version),
        ] {
            if let Some(value) = value {
                event.tags.insert(key.to_owned(), value.clone());
            }
        }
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
    use ::sentry::protocol::Event;

    use super::DeploymentMetadata;

    #[test]
    fn deployment_tags_are_optional_and_preserve_existing_tags() {
        let mut event = Event::default();
        event.tags.insert("version".into(), "existing".into());
        let deployment = DeploymentMetadata::read(|key| match key {
            "APP_DEPLOYMENT__REGION" => Some("region-a".into()),
            "APP_DEPLOYMENT__CLUSTER" => Some("region-a-1".into()),
            "APP_DEPLOYMENT__VERSION" => Some("v1.2.3".into()),
            _ => None,
        });

        deployment.add_tags(&mut event);

        assert_eq!(event.tags["region"], "region-a");
        assert_eq!(event.tags["cluster"], "region-a-1");
        assert_eq!(event.tags["deployment_version"], "v1.2.3");
        assert_eq!(event.tags["version"], "existing");
    }

    #[test]
    fn missing_and_blank_fields_are_omitted() {
        let mut event = Event::default();
        let deployment =
            DeploymentMetadata::read(|key| (key == "APP_DEPLOYMENT__VERSION").then(|| " ".into()));

        deployment.add_tags(&mut event);

        assert!(event.tags.is_empty());
    }
}
