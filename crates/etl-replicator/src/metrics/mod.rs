//! Metrics collection tasks for the replicator.

#[cfg(not(target_env = "msvc"))]
mod jemalloc;
mod tokio;

use etl::{error::EtlResult, task::abort_and_join};
use tokio_util::task::AbortOnDropHandle;

/// Label key for application type.
const APP_TYPE_LABEL: &str = "app_type";

/// Application type value for the replicator.
const APP_TYPE_VALUE: &str = "etl-replicator";

/// Handles for replicator-owned metrics collection tasks.
#[derive(Debug)]
pub(crate) struct MetricsTaskHandles {
    /// Spawned metrics collection tasks.
    handles: Vec<AbortOnDropHandle<()>>,
}

impl MetricsTaskHandles {
    /// Aborts all metrics tasks and joins them until the first failure.
    pub(crate) async fn abort_and_wait(self) -> EtlResult<()> {
        for handle in &self.handles {
            handle.abort();
        }

        for handle in self.handles {
            abort_and_join(handle).await?;
        }

        Ok(())
    }
}

/// Starts background metrics collection tasks for the replicator runtime.
pub(crate) fn spawn_metrics_tasks() -> MetricsTaskHandles {
    let mut handles = vec![tokio::spawn_tokio_metrics_task()];

    #[cfg(not(target_env = "msvc"))]
    handles.push(jemalloc::spawn_jemalloc_metrics_task());

    MetricsTaskHandles { handles }
}

#[cfg(test)]
#[path = "metrics_test.rs"]
mod tests;
