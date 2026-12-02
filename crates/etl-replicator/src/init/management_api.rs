use etl_config::shared::{ReplicatorConfig, ValidationError};
use secrecy::ExposeSecret;

use crate::{
    error::{ReplicatorError, ReplicatorResult},
    management_api::ManagementApiClient,
};

/// Initializes the optional managed API client, rejecting incomplete
/// configuration.
pub(crate) fn init(
    replicator_config: &ReplicatorConfig,
) -> ReplicatorResult<Option<ManagementApiClient>> {
    let Some(supabase_config) = &replicator_config.supabase else {
        return Ok(None);
    };
    let Some(api_url) = &supabase_config.api_url else {
        return Ok(None);
    };
    if api_url.trim().is_empty() {
        return Err(ReplicatorError::config(ValidationError::InvalidFieldValue {
            field: "supabase.api_url".to_owned(),
            constraint: "must not be blank".to_owned(),
        }));
    }
    let api_key = supabase_config
        .api_key
        .as_ref()
        .filter(|key| !key.expose_secret().trim().is_empty())
        .ok_or_else(|| {
            ReplicatorError::config(ValidationError::InvalidFieldValue {
                field: "supabase.api_key".to_owned(),
                constraint: "must not be blank when supabase.api_url is configured".to_owned(),
            })
        })?;

    let client = ManagementApiClient::new(
        api_url.clone(),
        api_key.clone(),
        supabase_config.project_ref.clone(),
        replicator_config.pipeline.id.clone(),
    )
    .map_err(ReplicatorError::config)?;

    Ok(Some(client))
}

#[cfg(test)]
#[path = "management_api_test.rs"]
mod tests;
