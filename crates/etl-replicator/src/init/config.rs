use etl::pipeline::validate_pipeline_id;
use etl_config::{
    ConfigLoader,
    shared::{ReplicatorConfig, Validate},
};

use crate::error::{ReplicatorError, ReplicatorResult};

/// Loads and validates the replicator configuration.
pub(crate) fn init() -> ReplicatorResult<ReplicatorConfig> {
    let config = ConfigLoader::yaml_and_json()
        .load::<ReplicatorConfig>()
        .map_err(ReplicatorError::config)?;
    config.validate().map_err(ReplicatorError::config)?;
    validate_pipeline_id(&config.pipeline.id).map_err(ReplicatorError::config)?;

    Ok(config)
}
