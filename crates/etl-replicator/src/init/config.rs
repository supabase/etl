use etl::pipeline::validate_pipeline_id;
use etl_config::shared::{ReplicatorConfig, Validate};
use etl_replicator_config::load_config;

use crate::error::{ReplicatorError, ReplicatorResult};

/// Loads and validates the replicator configuration.
pub(crate) fn init() -> ReplicatorResult<ReplicatorConfig> {
    let config = load_config::<ReplicatorConfig>().map_err(ReplicatorError::config)?;
    config.validate().map_err(ReplicatorError::config)?;
    validate_pipeline_id(&config.pipeline.id).map_err(ReplicatorError::config)?;

    Ok(config)
}
