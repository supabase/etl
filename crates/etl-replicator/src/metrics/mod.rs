//! Metrics collection tasks for the replicator.

#[cfg(not(target_env = "msvc"))]
mod jemalloc;
mod tokio;

use etl::task::TaskGroup;

/// Label key for application type.
const APP_TYPE_LABEL: &str = "app_type";

/// Application type value for the replicator.
const APP_TYPE_VALUE: &str = "etl-replicator";

/// Starts background metrics collection tasks for the replicator runtime.
pub(crate) fn spawn_metrics_tasks() -> TaskGroup<()> {
    let mut tasks = TaskGroup::new();
    tokio::spawn_tokio_metrics_task(&mut tasks);

    #[cfg(not(target_env = "msvc"))]
    jemalloc::spawn_jemalloc_metrics_task(&mut tasks);

    tasks
}

#[cfg(test)]
mod tests {
    use etl::error::ErrorKind;
    use tokio::sync::oneshot;

    use super::spawn_metrics_tasks;

    /// Metrics shutdown reports a collector panic and cancels its siblings.
    #[tokio::test]
    async fn metrics_shutdown_failure_drops_siblings() {
        let mut tasks = spawn_metrics_tasks();
        assert!(!tasks.is_empty());

        let (panic_tx, panic_rx) = oneshot::channel::<()>();
        tasks.spawn(async move {
            let _lifetime = panic_tx;
            panic!("Test metrics task panic");
        });
        let (lifetime_tx, lifetime_rx) = oneshot::channel::<()>();
        tasks.spawn(async move {
            let _lifetime = lifetime_tx;
            std::future::pending().await
        });

        assert!(panic_rx.await.is_err());
        assert_eq!(tasks.shutdown().await.unwrap_err().kind(), ErrorKind::TaskPanic);
        assert!(lifetime_rx.await.is_err());
    }
}
