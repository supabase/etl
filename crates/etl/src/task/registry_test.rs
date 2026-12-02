use std::{
    future::Future,
    pin::Pin,
    task::{Context, Waker},
};

use tokio::sync::oneshot;

use crate::{
    error::ErrorKind,
    task::{TaskRegistry, registry::TASK_REAP_THRESHOLD},
};

/// Polls once to verify that the operation cannot complete before release.
fn assert_pending(future: Pin<&mut impl Future>) {
    let mut context = Context::from_waker(Waker::noop());
    assert!(future.poll(&mut context).is_pending());
}

/// Registers a task and waits until its panic has dropped its captures.
async fn spawn_panicked_task(tasks: &TaskRegistry) {
    let (lifetime_tx, lifetime_rx) = oneshot::channel::<()>();
    tasks
        .spawn(async move {
            let _lifetime = lifetime_tx;
            panic!("Test background task panic");
        })
        .await;
    assert!(lifetime_rx.await.is_err());
}

/// Registers a task that stays pending until released or aborted.
async fn spawn_parked_task(tasks: &TaskRegistry) -> oneshot::Sender<()> {
    let (started_tx, started_rx) = oneshot::channel();
    let (release_tx, release_rx) = oneshot::channel::<()>();
    tasks
        .spawn(async move {
            started_tx.send(()).unwrap();
            let _ = release_rx.await;
        })
        .await;
    started_rx.await.unwrap();
    release_tx
}

/// Operational reaping reports a completed panic once the threshold is
/// exceeded.
#[tokio::test]
async fn try_reap_reports_task_panic_past_the_reap_threshold() {
    let tasks = TaskRegistry::new();
    spawn_panicked_task(&tasks).await;
    let mut release_senders = Vec::new();
    for _ in 0..TASK_REAP_THRESHOLD {
        release_senders.push(spawn_parked_task(&tasks).await);
    }

    let error = tasks.try_reap().await.unwrap_err();

    assert_eq!(error.kind(), ErrorKind::TaskPanic);
    assert!(tasks.inner.lock().await.is_empty());
    for sender in &mut release_senders {
        sender.closed().await;
    }
}

/// A below-threshold panic is reported by drain once without poisoning the
/// registry.
#[tokio::test]
async fn drain_reports_panic_deferred_by_try_reap() {
    let tasks = TaskRegistry::new();
    spawn_panicked_task(&tasks).await;

    tasks.try_reap().await.unwrap();
    let error = tasks.drain().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::TaskPanic);

    let _guard = tasks.drain().await.unwrap();
}

/// Drain waits for admitted work before returning exclusive access.
#[tokio::test]
async fn drain_joins_admitted_tasks_before_returning_the_guard() {
    let tasks = TaskRegistry::new();
    let release = spawn_parked_task(&tasks).await;
    let drain = tasks.drain();
    tokio::pin!(drain);

    assert_pending(drain.as_mut());
    release.send(()).unwrap();
    let _guard = drain.await.unwrap();
}

/// The drain guard blocks registration and factory execution until dropped.
#[tokio::test]
async fn drain_guard_blocks_registration_until_dropped() {
    for use_factory in [false, true] {
        let tasks = TaskRegistry::new();
        let guard = tasks.drain().await.unwrap();
        let (factory_tx, mut factory_rx) = oneshot::channel();
        let register = async {
            if use_factory {
                tasks
                    .spawn_with(|| {
                        factory_tx.send(()).unwrap();
                        async {}
                    })
                    .await;
            } else {
                tasks.spawn(async {}).await;
            }
        };
        tokio::pin!(register);

        assert_pending(register.as_mut());
        if use_factory {
            assert_eq!(factory_rx.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        }

        drop(guard);
        register.await;
        if use_factory {
            factory_rx.await.unwrap();
        }
        let _guard = tasks.drain().await.unwrap();
    }
}

/// Owner-requested cancellation joins running tasks without returning an
/// error.
#[tokio::test]
async fn shutdown_aborts_running_tasks_and_swallows_cancellation() {
    let tasks = TaskRegistry::new();
    let release = spawn_parked_task(&tasks).await;

    tasks.shutdown().await.unwrap();

    assert!(release.is_closed());
    assert!(tasks.inner.lock().await.is_empty());
}

/// An earlier panic drops remaining tasks even while the registry is
/// retained.
#[tokio::test]
async fn teardown_failure_drops_remaining_tasks() {
    for drain in [false, true] {
        let tasks = TaskRegistry::new();
        spawn_panicked_task(&tasks).await;

        let (lifetime_tx, lifetime_rx) = oneshot::channel::<()>();
        tasks
            .spawn(async move {
                let _lifetime = lifetime_tx;
                std::future::pending::<()>().await;
            })
            .await;

        let error = if drain {
            tasks.drain().await.unwrap_err()
        } else {
            tasks.shutdown().await.unwrap_err()
        };
        assert_eq!(error.kind(), ErrorKind::TaskPanic);
        assert!(tasks.inner.lock().await.is_empty());
        assert!(lifetime_rx.await.is_err());
    }
}
