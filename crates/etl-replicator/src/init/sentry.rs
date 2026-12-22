use std::sync::Arc;

use ::sentry::{ClientInitGuard, ClientOptions, integrations::panic::PanicIntegration};
use etl_config::{Environment, shared::ReplicatorConfig};
use secrecy::ExposeSecret;
use tracing::debug;

use crate::{
    APP_VERSION_ENV_NAME,
    deployment::DeploymentMetadata,
    error::{ReplicatorError, ReplicatorResult},
    sentry::set_destination_tag,
};

/// Initializes Sentry error tracking for the replicator service.
pub(crate) fn init(config: &ReplicatorConfig) -> ReplicatorResult<Option<ClientInitGuard>> {
    let Some(sentry_config) = &config.sentry else {
        debug!("sentry not configured for replicator, skipping initialization");

        return Ok(None);
    };

    debug!("initializing sentry with supplied dsn");

    let environment = Environment::load().map_err(ReplicatorError::config)?;
    let dsn = sentry_config.dsn.expose_secret().parse().map_err(ReplicatorError::config)?;

    let deployment = DeploymentMetadata::from_env();
    let mut options = ClientOptions::new().before_send(move |mut event| {
        event.tags.extend(deployment.tags());
        Some(event)
    });
    options.dsn = Some(dsn);
    options.environment = Some(environment.to_string().into());
    options.integrations = vec![Arc::new(PanicIntegration::new())];
    options.attach_stacktrace = true;

    let guard = ::sentry::init(options);

    sentry::configure_scope(|scope| {
        scope.set_tag("pipeline_id", &config.pipeline.id);

        // Not `project`, which clashes with Sentry's `project` search key.
        if let Some(project_ref) = config.project_ref() {
            scope.set_tag("project_ref", project_ref);
        }

        // Preserve the existing image reference separately from
        // deployment_version.
        if let Ok(version) = std::env::var(APP_VERSION_ENV_NAME) {
            scope.set_tag("version", version);
        }
    });
    set_destination_tag(config.destination.kind().as_str());

    Ok(Some(guard))
}
