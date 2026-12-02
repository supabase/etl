use core::task::Poll;
use std::num::NonZeroUsize;

use futures::{StreamExt, future::poll_fn};
use pin_project_lite::pin_project;
use tokio_stream::wrappers::ReceiverStream;

use super::*;
use crate::{
    data::SizeHint,
    runtime::{BatchMemoryGovernor, MemoryMonitor},
    schema::TableId,
};

pin_project! {
    struct TwoThenPending {
        emitted: usize,
    }
}

impl TwoThenPending {
    fn new() -> Self {
        Self { emitted: 0 }
    }
}

impl Stream for TwoThenPending {
    type Item = Result<i32, &'static str>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.emitted {
            0 => {
                self.emitted = 1;
                Poll::Ready(Some(Ok(1)))
            }
            1 => {
                self.emitted = 2;
                Poll::Ready(Some(Ok(2)))
            }
            _ => Poll::Pending,
        }
    }
}

pin_project! {
    struct ActivatesBackpressureAfterFirst {
        emitted: usize,
        memory: MemoryMonitor,
    }
}

impl ActivatesBackpressureAfterFirst {
    fn new(memory: MemoryMonitor) -> Self {
        Self { emitted: 0, memory }
    }
}

impl Stream for ActivatesBackpressureAfterFirst {
    type Item = Result<i32, &'static str>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.emitted {
            0 => {
                self.emitted = 1;
                self.memory.set_backpressure_active_for_test(true);
                Poll::Ready(Some(Ok(1)))
            }
            1 => {
                self.emitted = 2;
                Poll::Ready(Some(Ok(2)))
            }
            _ => Poll::Pending,
        }
    }
}

pin_project! {
    struct ShrinksMemoryBetweenReadyItems {
        emitted: usize,
        memory: MemoryMonitor,
    }
}

impl ShrinksMemoryBetweenReadyItems {
    fn new(memory: MemoryMonitor) -> Self {
        Self { emitted: 0, memory }
    }
}

impl Stream for ShrinksMemoryBetweenReadyItems {
    type Item = Result<SizedToken, &'static str>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let item = match self.emitted {
            0 => SizedToken { value: 1, bytes: 400 },
            1 => {
                self.memory.set_total_memory_bytes_for_test(500);
                // Publishing a new coherent memory snapshot must refresh
                // the shared target while the outer poll continues draining
                // ready rows.
                SizedToken { value: 2, bytes: 100 }
            }
            2 => SizedToken { value: 3, bytes: 100 },
            3 => SizedToken { value: 4, bytes: 100 },
            _ => return Poll::Ready(None),
        };
        self.emitted += 1;

        Poll::Ready(Some(Ok(item)))
    }
}

#[derive(Debug, Clone, PartialEq)]
struct SizedToken {
    value: i32,
    bytes: usize,
}

impl SizeHint for SizedToken {
    fn size_hint(&self) -> usize {
        self.bytes
    }
}

impl SizeHint for i32 {
    fn size_hint(&self) -> usize {
        size_of::<Self>()
    }
}

/// Returns a governor with a very high target so byte-based flushes do not
/// interfere.
fn test_batch_memory_governor(memory_monitor: &MemoryMonitor) -> BatchMemoryGovernor {
    memory_monitor.set_total_memory_bytes_for_test(10_000_000_000);

    BatchMemoryGovernor::new(
        "1".into(),
        memory_monitor.clone(),
        0.2,
        NonZeroUsize::new(8 * 1024 * 1024).unwrap(),
    )
}

/// Returns a governor derived from a small synthetic memory capacity.
fn test_small_batch_memory_governor(memory_monitor: &MemoryMonitor) -> BatchMemoryGovernor {
    memory_monitor.set_total_memory_bytes_for_test(10_000);
    BatchMemoryGovernor::new(
        "1".into(),
        memory_monitor.clone(),
        0.2,
        NonZeroUsize::new(32 * 1024 * 1024).unwrap(),
    )
}

/// Returns a test batch config with the supplied fill timeout.
fn test_batch_config(max_fill_ms: u64) -> BatchConfig {
    BatchConfig {
        max_fill_ms,
        memory_budget_ratio: BatchConfig::DEFAULT_MEMORY_BUDGET_RATIO,
        max_bytes: BatchConfig::DEFAULT_MAX_BYTES,
    }
}

#[test]
fn builds_worker_stream_ids() {
    assert_eq!(
        table_sync_worker_copy_stream_id(TableId::new(123)),
        "table_sync_worker_copy_123_stream"
    );
    assert_eq!(
        table_sync_worker_apply_stream_id(TableId::new(456)),
        "table_sync_worker_apply_456_stream"
    );
    assert_eq!(apply_worker_apply_stream_id(), "apply_worker_apply_stream");
}

#[tokio::test]
async fn backpressure_stream_pauses_while_blocked_then_resumes() {
    let memory = MemoryMonitor::new_for_test();
    memory.set_backpressure_active_for_test(true);
    let memory_sub = memory.subscribe();

    // When backpressure is active, wrapped stream stays pending even if it
    // has data.
    let mut stream = Box::pin(MemoryBackpressureStream::wrap(
        futures::stream::iter(vec![10]),
        "test_stream",
        memory_sub,
    ));

    poll_fn(|cx| match stream.as_mut().poll_next(cx) {
        Poll::Pending => Poll::Ready(()),
        _ => panic!("expected pending while backpressure is active"),
    })
    .await;

    memory.set_backpressure_active_for_test(false);

    // Once unblocked, wrapper yields underlying item.
    let item = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
    assert_eq!(item, Some(10));
}

#[tokio::test]
async fn backpressure_stream_uses_current_state_when_no_new_update() {
    let memory = MemoryMonitor::new_for_test();
    let memory_sub = memory.subscribe();
    let mut stream = Box::pin(MemoryBackpressureStream::wrap(
        futures::stream::iter(vec![11]),
        "test_stream",
        memory_sub,
    ));

    // Activate backpressure after subscribe and before next poll.
    memory.set_backpressure_active_for_test(true);

    // Even if the updates stream is pending, wrapper falls back to current
    // state.
    poll_fn(|cx| match stream.as_mut().poll_next(cx) {
        Poll::Pending => Poll::Ready(()),
        _ => panic!("expected pending based on current backpressure state"),
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn backpressure_stream_first_poll_blocked_update_waits_until_unblock() {
    let memory = MemoryMonitor::new_for_test();
    let memory_sub = memory.subscribe();
    let stream =
        MemoryBackpressureStream::wrap(futures::stream::iter(vec![14]), "test_stream", memory_sub);

    // Set blocked before first poll so the first poll observes an immediate
    // update.
    memory.set_backpressure_active_for_test(true);

    let unblocker = {
        let memory = memory.clone();
        tokio::spawn(async move {
            // Delay release so the waiter observes the blocked state first.
            tokio::time::sleep(Duration::from_secs(1)).await;
            memory.set_backpressure_active_for_test(false);
        })
    };

    let waiter = tokio::spawn(async move {
        futures::pin_mut!(stream);
        stream.next().await
    });

    // Give the spawned waiter a chance to poll before advancing virtual
    // time.
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(1)).await;

    let result = waiter.await.unwrap();

    assert_eq!(result, Some(14));
    unblocker.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn pressure_flushes_the_batch_and_resumes() {
    let memory = MemoryMonitor::new_for_test();
    memory.set_memory_snapshot_for_test(7_500, 10_000);
    let governor = BatchMemoryGovernor::new(
        "1".into(),
        memory.clone(),
        1.0,
        NonZeroUsize::new(10_000).unwrap(),
    );
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    let mut stream = Box::pin(MemoryBatchStream::wrap(
        ReceiverStream::new(rx),
        "test_stream",
        test_batch_config(100),
        memory.subscribe(),
        governor.clone(),
    ));

    tx.send(Ok::<_, &'static str>(SizedToken { value: 1, bytes: 100 })).await.unwrap();
    poll_fn(|cx| match stream.as_mut().poll_next(cx) {
        Poll::Pending => Poll::Ready(()),
        _ => panic!("expected the partial batch to remain buffered"),
    })
    .await;

    memory.set_backpressure_active_for_test(true);
    let batch = stream.next().await.unwrap().unwrap();
    assert_eq!(batch, vec![SizedToken { value: 1, bytes: 100 }]);

    // The stream remains paused until the memory monitor releases it.
    poll_fn(|cx| match stream.as_mut().poll_next(cx) {
        Poll::Pending => Poll::Ready(()),
        _ => panic!("expected source intake to remain paused"),
    })
    .await;
    memory.set_backpressure_active_for_test(false);
    tx.send(Ok(SizedToken { value: 2, bytes: 100 })).await.unwrap();
    poll_fn(|cx| match stream.as_mut().poll_next(cx) {
        Poll::Pending => Poll::Ready(()),
        _ => panic!("expected the resumed batch to wait for its fill deadline"),
    })
    .await;
    tokio::time::advance(Duration::from_millis(120)).await;

    let batch = stream.next().await.unwrap().unwrap();
    assert_eq!(batch, vec![SizedToken { value: 2, bytes: 100 }]);
}

#[tokio::test]
async fn flushes_current_batch_when_memory_blocks_during_ready_drain() {
    let memory = MemoryMonitor::new_for_test();
    let memory_sub = memory.subscribe();

    // This covers the ready-drain path specifically: the inner stream does
    // not return `Pending` between items, so memory pressure must be
    // observed from the current watch value inside the drain loop.
    let batch_config = test_batch_config(10_000);
    let mut stream = Box::pin(MemoryBatchStream::wrap(
        ActivatesBackpressureAfterFirst::new(memory.clone()),
        "test_stream",
        batch_config,
        memory_sub,
        test_batch_memory_governor(&memory),
    ));

    let batch = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
    assert_eq!(batch, Some(Ok(vec![1])));

    poll_fn(|cx| match stream.as_mut().poll_next(cx) {
        Poll::Pending => Poll::Ready(()),
        _ => panic!("expected pending while backpressure is active"),
    })
    .await;
}

#[tokio::test]
async fn returns_pending_while_blocked_then_resumes_after_unblock() {
    let memory = MemoryMonitor::new_for_test();
    memory.set_backpressure_active_for_test(true);
    let memory_sub = memory.subscribe();

    let batch_config = test_batch_config(10_000);
    let mut stream = Box::pin(MemoryBatchStream::wrap(
        futures::stream::iter(vec![Ok::<i32, &'static str>(1)]),
        "test_stream",
        batch_config,
        memory_sub,
        test_batch_memory_governor(&memory),
    ));

    // Active pressure prevents source polling.
    poll_fn(|cx| match stream.as_mut().poll_next(cx) {
        Poll::Pending => Poll::Ready(()),
        _ => panic!("expected pending while backpressure is active"),
    })
    .await;

    memory.set_backpressure_active_for_test(false);

    // Releasing pressure lets the final one-item batch through.
    let batch = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
    assert_eq!(batch, Some(Ok(vec![1])));
}

#[tokio::test(start_paused = true)]
async fn batch_stream_first_poll_blocked_update_waits_until_unblock() {
    let memory = MemoryMonitor::new_for_test();
    let memory_sub = memory.subscribe();

    let batch_config = test_batch_config(10_000);
    let stream = MemoryBatchStream::wrap(
        futures::stream::iter(vec![Ok::<i32, &'static str>(2)]),
        "test_stream",
        batch_config,
        memory_sub,
        test_batch_memory_governor(&memory),
    );

    // Set blocked before first poll so the first poll observes an immediate
    // update.
    memory.set_backpressure_active_for_test(true);

    let unblocker = {
        let memory = memory.clone();
        tokio::spawn(async move {
            // Delay release so the waiter observes the blocked state first.
            tokio::time::sleep(Duration::from_secs(1)).await;
            memory.set_backpressure_active_for_test(false);
        })
    };

    let waiter = tokio::spawn(async move {
        futures::pin_mut!(stream);
        stream.next().await
    });

    // Give the spawned waiter a chance to poll before advancing virtual
    // time.
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(1)).await;

    let result = waiter.await.unwrap();

    assert_eq!(result, Some(Ok(vec![2])));
    unblocker.await.unwrap();
}

#[tokio::test]
async fn flushes_at_cumulative_size_target_and_starts_the_next_batch() {
    let memory = MemoryMonitor::new_for_test();
    let memory_sub = memory.subscribe();

    let batch_config = test_batch_config(10_000);
    let governor = test_small_batch_memory_governor(&memory);
    let byte_target = governor.batch_size_target_bytes();
    let byte_size = (byte_target / 2).max(1);
    let items = vec![
        SizedToken { value: 1, bytes: byte_size },
        SizedToken { value: 2, bytes: byte_size },
        SizedToken { value: 3, bytes: byte_size },
    ];
    let mut stream = Box::pin(MemoryBatchStream::wrap(
        futures::stream::iter(items.clone().into_iter().map(Ok::<SizedToken, &'static str>)),
        "test_stream",
        batch_config,
        memory_sub,
        governor,
    ));

    let first = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
    assert_eq!(first, Some(Ok(items[..2].to_vec())));

    let second = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
    assert_eq!(second, Some(Ok(items[2..].to_vec())));
}

#[tokio::test]
async fn refreshes_shared_target_between_ready_items() {
    let memory = MemoryMonitor::new_for_test();
    memory.set_total_memory_bytes_for_test(5_000);
    let governor = BatchMemoryGovernor::new(
        "1".into(),
        memory.clone(),
        0.2,
        NonZeroUsize::new(10_000).unwrap(),
    );
    let batch_config = test_batch_config(10_000);
    let mut stream = Box::pin(MemoryBatchStream::wrap(
        ShrinksMemoryBetweenReadyItems::new(memory),
        "test_stream",
        batch_config,
        None,
        governor,
    ));

    // The initial global target is 1,000 bytes. While the same outer poll
    // drains ready rows, total memory shrinks to 500 bytes. The refreshed
    // global target is 100 bytes, so the second row immediately flushes the
    // already oversized batch and the third row remains unread.
    let first = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
    assert_eq!(
        first,
        Some(Ok(vec![SizedToken { value: 1, bytes: 400 }, SizedToken { value: 2, bytes: 100 },]))
    );
}

#[tokio::test]
async fn source_error_discards_buffered_items() {
    let memory = MemoryMonitor::new_for_test();
    let governor = test_batch_memory_governor(&memory);
    let input =
        futures::stream::iter([Ok(SizedToken { value: 1, bytes: 100 }), Err("source error")]);
    let mut stream = Box::pin(MemoryBatchStream::wrap(
        input,
        "test_stream",
        test_batch_config(10_000),
        None,
        governor,
    ));

    assert_eq!(stream.next().await, Some(Err("source error")));
    assert!(stream.next().await.is_none());
}

#[tokio::test(start_paused = true)]
async fn flushes_buffered_items_when_timeout_elapses() {
    let memory = MemoryMonitor::new_for_test();
    let memory_sub = memory.subscribe();

    let batch_config = test_batch_config(100);
    let mut stream = Box::pin(MemoryBatchStream::wrap(
        TwoThenPending::new(),
        "test_stream",
        batch_config,
        memory_sub,
        test_batch_memory_governor(&memory),
    ));

    // The stream has buffered items but not enough to reach its byte
    // target, so it should wait.
    poll_fn(|cx| match stream.as_mut().poll_next(cx) {
        Poll::Pending => Poll::Ready(()),
        _ => panic!("expected pending before timeout"),
    })
    .await;

    // Advancing past the deadline should trigger timeout-based flush to
    // bound latency.
    tokio::time::advance(Duration::from_millis(120)).await;

    let flushed = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
    assert_eq!(flushed, Some(Ok(vec![1, 2])));
}

#[tokio::test(start_paused = true)]
async fn timeout_starts_when_first_item_arrives_after_idle() {
    let memory = MemoryMonitor::new_for_test();
    let memory_sub = memory.subscribe();

    // This guards against arming the fill timer while the stream is idle.
    let (tx, rx) = tokio::sync::mpsc::channel(1);
    let batch_config = test_batch_config(100);
    let mut stream = Box::pin(MemoryBatchStream::wrap(
        ReceiverStream::new(rx),
        "test_stream",
        batch_config,
        memory_sub,
        test_batch_memory_governor(&memory),
    ));

    poll_fn(|cx| match stream.as_mut().poll_next(cx) {
        Poll::Pending => Poll::Ready(()),
        _ => panic!("expected pending while idle"),
    })
    .await;

    tokio::time::advance(Duration::from_millis(120)).await;
    tx.send(Ok::<i32, &'static str>(1)).await.unwrap();

    poll_fn(|cx| match stream.as_mut().poll_next(cx) {
        Poll::Pending => Poll::Ready(()),
        _ => panic!("expected pending before first item's timeout elapses"),
    })
    .await;

    tokio::time::advance(Duration::from_millis(120)).await;
    let flushed = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
    assert_eq!(flushed, Some(Ok(vec![1])));
}

#[tokio::test]
async fn emits_final_partial_batch_then_returns_none() {
    let memory = MemoryMonitor::new_for_test();
    let memory_sub = memory.subscribe();

    let batch_config = test_batch_config(10_000);
    let mut stream = Box::pin(MemoryBatchStream::wrap(
        futures::stream::iter(vec![Ok::<i32, &'static str>(7), Ok(8)]),
        "test_stream",
        batch_config,
        memory_sub,
        test_batch_memory_governor(&memory),
    ));

    // End-of-stream with buffered items must emit one final batch before
    // completion.
    let last = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
    assert_eq!(last, Some(Ok(vec![7, 8])));

    // A subsequent poll must return None, proving the stream transitions to
    // ended state.
    let done = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
    assert!(done.is_none());
}

#[tokio::test]
async fn returns_none_immediately_for_empty_inner_stream() {
    let memory = MemoryMonitor::new_for_test();
    let memory_sub = memory.subscribe();

    let batch_config = test_batch_config(10_000);
    let mut stream = Box::pin(MemoryBatchStream::wrap(
        futures::stream::empty::<Result<i32, &'static str>>(),
        "test_stream",
        batch_config,
        memory_sub,
        test_batch_memory_governor(&memory),
    ));

    // Empty streams should complete immediately without emitting empty
    // batches.
    let result = poll_fn(|cx| stream.as_mut().poll_next(cx)).await;
    assert!(result.is_none());
}
