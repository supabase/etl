use tokio::sync::oneshot;

use super::*;

/// The escalation path joins every cancelled worker and preserves genuine
/// failures instead of treating them as successful cancellation.
#[tokio::test]
async fn shutdown_deadline_joins_workers_and_preserves_errors() {
    let pool = TableSyncWorkerPool::new();
    let (lifetime, dropped) = oneshot::channel::<()>();
    pool.workers_join_set.lock().await.spawn(async move {
        let _lifetime = lifetime;
        std::future::pending().await
    });
    let force_stop = CancellationToken::new();
    force_stop.cancel();
    pool.wait_all(&force_stop).await.unwrap();
    assert!(dropped.await.is_err());
    assert!(pool.workers_join_set.lock().await.is_empty());

    let task = pool.workers_join_set.lock().await.spawn(async {
        (
            TableSyncWorkerId { table_id: TableId::new(1), run_id: 1 },
            Err(etl_error!(ErrorKind::DestinationError, "Test worker failure")),
        )
    });
    while !task.is_finished() {
        tokio::task::yield_now().await;
    }
    assert_eq!(pool.wait_all(&force_stop).await.unwrap_err().kind(), ErrorKind::DestinationError);
}
