use bytes::{Buf, Bytes};
use tokio::{
    sync::mpsc::UnboundedReceiver,
    task::JoinHandle,
    time::{Duration, advance},
};

use crate::{
    error::{ErrorKind, EtlResult},
    etl_error,
    postgres::stream::feedback::FeedbackHandle,
};

/// Spawns the feedback sender with an observable in-memory sink.
fn spawn_feedback_sender() -> (FeedbackHandle, UnboundedReceiver<Bytes>, JoinHandle<EtlResult<()>>)
{
    let (tx, messages) = tokio::sync::mpsc::unbounded_channel();
    let sink = Box::pin(futures::sink::unfold(tx, |tx, message| async move {
        tx.send(message).map_err(|error| {
            etl_error!(
                ErrorKind::SourceConnectionFailed,
                "Test feedback sink closed",
                source: error
            )
        })?;
        Ok::<_, crate::error::EtlError>(tx)
    }));
    let (feedback_handle, feedback_sender_future) =
        FeedbackHandle::create(sink, Duration::from_secs(10));
    (feedback_handle, messages, tokio::spawn(feedback_sender_future))
}

/// Checks the actual standby-status payload, including its reply-request
/// byte.
fn assert_feedback(mut message: Bytes, write: u64, flush: u64, reply_requested: bool) {
    assert_eq!(message.len(), 34);
    assert_eq!(message.get_u8(), b'r');
    assert_eq!(message.get_u64(), write);
    assert_eq!(message.get_u64(), flush);
    assert_eq!(message.get_u64(), flush);
    assert!(message.get_i64() > 0);
    assert_eq!(message.get_u8(), u8::from(reply_requested));
    assert!(!message.has_remaining());
}

/// Advances only the virtual clock and lets the feedback sender task handle
/// its timer.
async fn advance_feedback_sender(duration: Duration) {
    advance(duration).await;
    tokio::task::yield_now().await;
}

/// Successful normal feedback postpones fallback heartbeats, which repeat
/// it.
#[tokio::test(start_paused = true)]
async fn normal_feedback_resets_deadline_and_periodic_feedback_repeats_positions() {
    let (feedback_handle, mut messages, feedback_sender_task) = spawn_feedback_sender();
    feedback_handle.enqueue_status_update(100.into(), 80.into(), false).await.unwrap();
    tokio::task::yield_now().await;
    assert_feedback(messages.try_recv().unwrap(), 100, 80, false);

    advance_feedback_sender(Duration::from_secs(9)).await;
    assert!(messages.try_recv().is_err());
    feedback_handle.enqueue_status_update(200.into(), 90.into(), false).await.unwrap();
    tokio::task::yield_now().await;
    assert_feedback(messages.try_recv().unwrap(), 200, 90, false);

    advance_feedback_sender(Duration::from_secs(1)).await;
    assert!(messages.try_recv().is_err());
    advance_feedback_sender(Duration::from_secs(9)).await;
    assert_feedback(messages.try_recv().unwrap(), 200, 90, true);
    assert!(messages.try_recv().is_err());
    advance_feedback_sender(Duration::from_secs(10)).await;
    assert_feedback(messages.try_recv().unwrap(), 200, 90, true);

    // A delayed wakeup emits one heartbeat, without replaying missed ticks.
    advance_feedback_sender(Duration::from_secs(100)).await;
    assert_feedback(messages.try_recv().unwrap(), 200, 90, true);
    assert!(messages.try_recv().is_err());

    drop(feedback_handle);
    feedback_sender_task.await.unwrap().unwrap();
}

/// Debounced received progress is retained without delaying a heartbeat.
#[tokio::test(start_paused = true)]
async fn debounced_feedback_preserves_state_without_postponing_deadline() {
    let (feedback_handle, mut messages, feedback_sender_task) = spawn_feedback_sender();
    feedback_handle.enqueue_status_update(100.into(), 80.into(), false).await.unwrap();
    tokio::task::yield_now().await;
    assert_feedback(messages.try_recv().unwrap(), 100, 80, false);
    advance_feedback_sender(Duration::from_millis(50)).await;
    feedback_handle.enqueue_status_update(200.into(), 80.into(), false).await.unwrap();
    tokio::task::yield_now().await;
    assert!(messages.try_recv().is_err());

    advance_feedback_sender(Duration::from_millis(9950)).await;
    assert_feedback(messages.try_recv().unwrap(), 200, 80, true);
    drop(feedback_handle);
    feedback_sender_task.await.unwrap().unwrap();
}

/// Flush advancement and requested replies bypass optional debouncing.
#[tokio::test(start_paused = true)]
async fn requested_feedback_is_immediate_and_positions_remain_monotonic() {
    let (feedback_handle, mut messages, feedback_sender_task) = spawn_feedback_sender();
    feedback_handle.enqueue_status_update(100.into(), 80.into(), false).await.unwrap();
    tokio::task::yield_now().await;
    assert_feedback(messages.try_recv().unwrap(), 100, 80, false);
    feedback_handle.enqueue_status_update(200.into(), 90.into(), false).await.unwrap();
    tokio::task::yield_now().await;
    assert_feedback(messages.try_recv().unwrap(), 200, 90, false);

    // An incoming request forces a response but does not request another
    // reply.
    feedback_handle.enqueue_status_update(50.into(), 40.into(), true).await.unwrap();
    tokio::task::yield_now().await;
    assert_feedback(messages.try_recv().unwrap(), 200, 90, false);
    assert!(messages.try_recv().is_err());
    drop(feedback_handle);
    feedback_sender_task.await.unwrap().unwrap();
}

/// Before any explicit progress, fallback feedback keeps the connection
/// alive with zeros.
#[tokio::test(start_paused = true)]
async fn initial_heartbeat_reports_no_progress() {
    let (feedback_handle, mut messages, feedback_sender_task) = spawn_feedback_sender();
    tokio::task::yield_now().await;
    assert!(messages.try_recv().is_err());
    advance_feedback_sender(Duration::from_secs(10)).await;
    assert_feedback(messages.try_recv().unwrap(), 0, 0, true);
    drop(feedback_handle);
    feedback_sender_task.await.unwrap().unwrap();
}

/// An explicit send failure closes the channel for subsequent requests.
#[tokio::test(start_paused = true)]
async fn requested_feedback_failure_rejects_next_request() {
    let (feedback_handle, messages, feedback_sender_task) = spawn_feedback_sender();
    drop(messages);
    feedback_handle.enqueue_status_update(100.into(), 80.into(), true).await.unwrap();
    assert_eq!(
        feedback_sender_task.await.unwrap().unwrap_err().kind(),
        ErrorKind::SourceConnectionFailed
    );
    assert_eq!(
        feedback_handle
            .enqueue_status_update(100.into(), 80.into(), true)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::ReplicationFeedbackUnavailable
    );
}

/// A heartbeat failure closes the channel, failing the next apply request.
#[tokio::test(start_paused = true)]
async fn periodic_feedback_failure_rejects_next_request() {
    let (feedback_handle, messages, feedback_sender_task) = spawn_feedback_sender();
    drop(messages);
    tokio::task::yield_now().await;
    advance_feedback_sender(Duration::from_secs(10)).await;
    assert!(feedback_sender_task.is_finished());
    assert_eq!(
        feedback_sender_task.await.unwrap().unwrap_err().kind(),
        ErrorKind::SourceConnectionFailed
    );
    assert_eq!(
        feedback_handle
            .enqueue_status_update(100.into(), 80.into(), true)
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::ReplicationFeedbackUnavailable
    );
    drop(feedback_handle);
}
