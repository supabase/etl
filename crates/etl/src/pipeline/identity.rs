//! Opaque string pipeline identity.

use std::{convert::Infallible, fmt, str::FromStr, sync::Arc};

use serde::{Deserialize, Serialize};

/// Opaque string identity used by the ETL runtime.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PipelineId(Arc<str>);

impl PipelineId {
    /// Returns the exact pipeline identity as text.
    pub fn as_str(&self) -> &str {
        self.0.as_ref()
    }
}

impl From<&PipelineId> for PipelineId {
    fn from(value: &PipelineId) -> Self {
        value.clone()
    }
}

impl From<String> for PipelineId {
    fn from(value: String) -> Self {
        Self(Arc::from(value))
    }
}

impl From<&str> for PipelineId {
    fn from(value: &str) -> Self {
        Self(Arc::from(value))
    }
}

impl FromStr for PipelineId {
    type Err = Infallible;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Ok(value.into())
    }
}

impl fmt::Display for PipelineId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl From<&String> for PipelineId {
    fn from(value: &String) -> Self {
        value.as_str().into()
    }
}

impl From<PipelineId> for String {
    fn from(value: PipelineId) -> Self {
        value.to_string()
    }
}

#[cfg(test)]
#[path = "identity_test.rs"]
mod tests;
