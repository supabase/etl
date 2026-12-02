use tokio::sync::oneshot;
use tokio_util::task::AbortOnDropHandle;

use crate::metrics::MetricsTaskHandles;

/// A panic drops the remaining metrics handles without awaiting them.
#[tokio::test]
async fn metrics_shutdown_failure_drops_siblings() {
    let (panic_tx, panic_rx) = oneshot::channel::<()>();
    let panicking = tokio::spawn(async move {
        let _lifetime = panic_tx;
        panic!("Test metrics task panic");
    });
    assert!(panic_rx.await.is_err());
    let (lifetime_tx, lifetime_rx) = oneshot::channel::<()>();
    let pending = tokio::spawn(async move {
        let _lifetime = lifetime_tx;
        std::future::pending::<()>().await;
    });
    let tasks = MetricsTaskHandles {
        handles: vec![AbortOnDropHandle::new(panicking), AbortOnDropHandle::new(pending)],
    };

    assert!(tasks.abort_and_wait().await.is_err());
    assert!(lifetime_rx.await.is_err());
}
