use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::runtime::concurrency::ShutdownResult;

/// Fallible output is preserved without conflating errors with shutdown.
#[tokio::test]
async fn completion_preserves_success_and_failure() {
    let token = CancellationToken::new();
    for output in [Ok(7), Err("Test failure")] {
        let ShutdownResult::Ok(actual) = with_shutdown!(async { output }, token) else {
            panic!("Unexpected shutdown");
        };
        assert_eq!(actual, output);
    }
}

/// A retained request wins even when the supplied future is already ready.
#[tokio::test]
async fn cancellation_takes_priority_without_polling_ready_work() {
    let token = CancellationToken::new();
    token.cancel();
    for _ in 0..2 {
        let result = with_shutdown!(async { panic!("Cancelled work must not be polled") }, token);
        assert!(matches!(result, ShutdownResult::Shutdown(())));
    }
}

/// Cancelling an active wait drops its future before reporting shutdown.
#[tokio::test]
async fn cancellation_drops_pending_work() {
    let token = CancellationToken::new();
    let (started_tx, started_rx) = oneshot::channel();
    let (lifetime_tx, mut lifetime_rx) = oneshot::channel::<()>();
    let future = async move {
        let _lifetime = lifetime_tx;
        started_tx.send(()).unwrap();
        std::future::pending::<()>().await;
    };
    let waiting = async { with_shutdown!(future, token) };
    tokio::pin!(waiting);
    tokio::select! {
        _ = &mut waiting => panic!("Wait completed before cancellation"),

        result = started_rx => result.unwrap(),
    }
    token.cancel();
    assert!(matches!(waiting.await, ShutdownResult::Shutdown(())));
    assert_eq!(lifetime_rx.try_recv(), Err(oneshot::error::TryRecvError::Closed));
}
