use std::time::Duration;

use bytes::Bytes;
use futures::FutureExt;
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_util::task::AbortOnDropHandle;

use crate::{
    error::{ErrorKind, EtlResult},
    etl_error,
    postgres::FeedbackHandle,
    replication::apply::tasks::ApplyLoopTasks,
    schema::{SnapshotId, TableId},
};

/// Supplies an unused feedback handle for tests of task cancellation.
fn closed_feedback_handle() -> FeedbackHandle {
    let sink =
        Box::pin(futures::sink::unfold((), |(), _: Bytes| std::future::pending::<EtlResult<()>>()));
    let (handle, _) = FeedbackHandle::create(sink, Duration::from_secs(10));
    handle
}

/// Creates background tasks for testing apply-loop ownership and teardown.
fn test_apply_loop_tasks(
    feedback_handle: FeedbackHandle,
    feedback_sender_task: JoinHandle<EtlResult<()>>,
) -> ApplyLoopTasks {
    let (cleanup_tx, mut cleanup_rx) = mpsc::channel(1);
    ApplyLoopTasks {
        feedback_handle,
        schema_cleanup_tx: cleanup_tx,
        schema_cleanup_task: AbortOnDropHandle::new(tokio::spawn(async move {
            while cleanup_rx.recv().await.is_some() {}
        })),
        feedback_sender_task: AbortOnDropHandle::new(feedback_sender_task),
    }
}

/// Spawns a task whose cancellation is observable without timing
/// assumptions.
fn pending_background_task<T: Send + 'static>() -> (JoinHandle<T>, oneshot::Receiver<()>) {
    let (lifetime_tx, lifetime_rx) = oneshot::channel();
    let task = tokio::spawn(async move {
        let _lifetime = lifetime_tx;
        std::future::pending::<T>().await
    });
    (task, lifetime_rx)
}

/// Teardown joins cancelled feedback and drains accepted cleanup.
#[tokio::test]
async fn apply_loop_teardown_joins_background_tasks() {
    let (feedback_sender_task, feedback_lifetime_rx) = pending_background_task();
    let (cleanup_tx, mut cleanup_rx) = mpsc::channel(1);
    let (release_tx, release_rx) = oneshot::channel();
    let schema_cleanup_task = tokio::spawn(async move {
        // Accepted cleanup must finish even when teardown closes the queue.
        cleanup_rx.recv().await.unwrap();
        release_rx.await.unwrap();
        assert!(cleanup_rx.recv().await.is_none());
    });
    let tasks = ApplyLoopTasks {
        feedback_handle: closed_feedback_handle(),
        schema_cleanup_tx: cleanup_tx,
        schema_cleanup_task: AbortOnDropHandle::new(schema_cleanup_task),
        feedback_sender_task: AbortOnDropHandle::new(feedback_sender_task),
    };
    assert!(
        tasks.try_queue_schema_cleanup(TableId::new(1), SnapshotId::new(100.into(), 90.into()),)
    );
    let task_handles =
        [tasks.feedback_sender_task.abort_handle(), tasks.schema_cleanup_task.abort_handle()];
    let mut teardown = Box::pin(tasks.teardown());
    assert!(teardown.as_mut().now_or_never().is_none());
    assert!(feedback_lifetime_rx.await.is_err());
    assert!(teardown.as_mut().now_or_never().is_none());
    release_tx.send(()).unwrap();
    teardown.await.unwrap();
    assert!(task_handles.iter().all(tokio::task::AbortHandle::is_finished));
}

/// Cancellation during graceful teardown must still abort unfinished
/// cleanup.
#[tokio::test]
async fn dropping_apply_loop_tasks_during_teardown_aborts_cleanup() {
    let (feedback_sender_task, feedback_lifetime_rx) = pending_background_task();
    let (schema_cleanup_task, cleanup_lifetime_rx) = pending_background_task();
    let tasks = ApplyLoopTasks {
        feedback_handle: closed_feedback_handle(),
        schema_cleanup_tx: mpsc::channel(1).0,
        schema_cleanup_task: AbortOnDropHandle::new(schema_cleanup_task),
        feedback_sender_task: AbortOnDropHandle::new(feedback_sender_task),
    };

    let mut teardown = Box::pin(tasks.teardown());
    assert!(teardown.as_mut().now_or_never().is_none());
    assert!(feedback_lifetime_rx.await.is_err());
    assert!(teardown.as_mut().now_or_never().is_none());
    drop(teardown);
    assert!(cleanup_lifetime_rx.await.is_err());
}

/// Feedback failure propagates while remaining background tasks are
/// dropped.
#[tokio::test]
async fn apply_loop_teardown_propagates_feedback_failures() {
    let (closed_tx, closed_rx) = mpsc::channel::<()>(1);
    let sink = Box::pin(futures::sink::unfold(closed_rx, |receiver, _: Bytes| async move {
        let _receiver = receiver;
        Err(etl_error!(ErrorKind::SourceConnectionFailed, "Test feedback failure"))
    }));
    let (handle, sender) = FeedbackHandle::create(sink, Duration::from_secs(10));
    let tasks = test_apply_loop_tasks(handle, tokio::spawn(sender));
    tasks.enqueue_status_update(100.into(), 80.into(), true).await.unwrap();
    closed_tx.closed().await;
    assert_eq!(
        tasks.enqueue_status_update(100.into(), 80.into(), true).await.unwrap_err().kind(),
        ErrorKind::ReplicationFeedbackUnavailable,
    );
    let task_handles =
        [tasks.feedback_sender_task.abort_handle(), tasks.schema_cleanup_task.abort_handle()];
    assert!(tasks.teardown().await.is_err());
    tokio::time::timeout(Duration::from_secs(5), async {
        while !task_handles.iter().all(tokio::task::AbortHandle::is_finished) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

/// Feedback errors, panics, and unexpected cancellation wake the owner
/// without another enqueue and retain their failure classifications.
#[tokio::test]
async fn feedback_failure_wakes_idle_owner() {
    for expected_kind in
        [ErrorKind::SourceConnectionFailed, ErrorKind::TaskPanic, ErrorKind::TaskCancelled]
    {
        let sink = Box::pin(futures::sink::unfold((), move |(), _: Bytes| {
            if expected_kind == ErrorKind::TaskPanic {
                panic!("Test feedback task panic");
            }
            std::future::ready::<EtlResult<()>>(Err(etl_error!(
                ErrorKind::SourceConnectionFailed,
                "Test feedback failure"
            )))
        }));
        let (handle, sender) = FeedbackHandle::create(sink, Duration::from_secs(10));
        let mut tasks = test_apply_loop_tasks(handle, tokio::spawn(sender));
        if expected_kind == ErrorKind::TaskCancelled {
            tasks.feedback_sender_task.abort();
        } else {
            tasks.enqueue_status_update(100.into(), 80.into(), true).await.unwrap();
        }

        let error = tasks.wait_for_feedback_failure().await.unwrap_err();

        assert_eq!(error.kind(), expected_kind);
    }
}

/// Optional cleanup failure must not turn successful apply teardown into
/// a replication error.
#[tokio::test]
async fn apply_loop_teardown_accepts_cleanup_panic() {
    let (feedback_sender_task, _) = pending_background_task();
    let mut tasks = test_apply_loop_tasks(closed_feedback_handle(), feedback_sender_task);
    tasks.schema_cleanup_task = crate::task::spawn_best_effort_task("schema cleanup", async {
        panic!("Test schema cleanup panic")
    });

    tasks.teardown().await.unwrap();
}

/// A feedback task panic drops the remaining background tasks.
#[tokio::test]
async fn apply_loop_teardown_propagates_feedback_panic() {
    let (closed_tx, closed_rx) = mpsc::channel::<()>(1);
    let task = tokio::spawn(async move {
        let _receiver = closed_rx;
        panic!("Test feedback task panic");
    });
    let tasks = test_apply_loop_tasks(closed_feedback_handle(), task);
    closed_tx.closed().await;
    let task_handles =
        [tasks.feedback_sender_task.abort_handle(), tasks.schema_cleanup_task.abort_handle()];
    assert!(tasks.teardown().await.is_err());
    tokio::time::timeout(Duration::from_secs(5), async {
        while !task_handles.iter().all(tokio::task::AbortHandle::is_finished) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}
