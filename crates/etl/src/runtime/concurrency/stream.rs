use core::{
    pin::Pin,
    task::{Context, Poll},
};
use std::time::Duration;

use etl_config::shared::BatchConfig;
use futures::{Stream, ready};
use pin_project_lite::pin_project;
use tracing::info;

use crate::{
    data::SizeHint,
    runtime::{BatchMemoryGovernor, MemoryMonitorSubscription},
    schema::TableId,
};

/// Builds the stream id for a table sync worker's initial table-copy stream.
pub(crate) fn table_sync_worker_copy_stream_id(table_id: TableId) -> String {
    format!("table_sync_worker_copy_{}_stream", table_id.0)
}

/// Builds the stream id for a table sync worker's apply stream.
pub(crate) fn table_sync_worker_apply_stream_id(table_id: TableId) -> String {
    format!("table_sync_worker_apply_{}_stream", table_id.0)
}

/// Builds the stream id for the apply worker's apply stream.
pub(crate) fn apply_worker_apply_stream_id() -> String {
    "apply_worker_apply_stream".to_owned()
}

/// Takes the current batch, resets its decoded-size estimate, and leaves an
/// unallocated outer buffer instead of retaining its capacity.
fn take_batch<T>(items: &mut Vec<T>, size_hint_bytes: &mut usize) -> Vec<T> {
    *size_hint_bytes = 0;
    std::mem::take(items)
}

/// Refreshes a stream's memory-pause state and registers its waker for the next
/// transition.
fn poll_memory_backpressure(
    memory_subscription: &mut Option<MemoryMonitorSubscription>,
    paused_for_memory: &mut bool,
    cx: &mut Context<'_>,
) {
    let Some(subscription) = memory_subscription.as_mut() else {
        *paused_for_memory = false;
        return;
    };

    let channel_closed = loop {
        match Pin::new(&mut *subscription).poll_next(cx) {
            Poll::Ready(Some(backpressure_active)) => {
                *paused_for_memory = backpressure_active;
            }
            Poll::Ready(None) => break true,
            Poll::Pending => {
                // `Pending` registers this task's waker. Read the current value
                // as well because the subscription does not yield the state
                // that predates its creation.
                *paused_for_memory = subscription.current_backpressure_active();

                break false;
            }
        }
    };

    if channel_closed {
        // A closed monitor can no longer report pressure, so polling the source
        // remains the resilient fallback.
        *memory_subscription = None;
        *paused_for_memory = false;
    }
}

pin_project! {
    /// A stream adapter that pauses polling when memory monitor reports pressure.
    #[must_use = "streams do nothing unless polled"]
    #[derive(Debug)]
    pub(crate) struct MemoryBackpressureStream<S: Stream> {
        // Source stream whose polling is controlled.
        #[pin]
        stream: S,
        // Stable identifier included in state-transition logs.
        stream_id: String,
        // Optional emergency backpressure subscription.
        memory_subscription: Option<MemoryMonitorSubscription>,
        // Last observed emergency backpressure state.
        paused_for_memory: bool,
    }
}

impl<S: Stream> MemoryBackpressureStream<S> {
    /// Creates a new [`MemoryBackpressureStream`] wrapping `stream`.
    pub(crate) fn wrap(
        stream: S,
        stream_id: impl Into<String>,
        memory_subscription: Option<MemoryMonitorSubscription>,
    ) -> Self {
        Self { stream, stream_id: stream_id.into(), memory_subscription, paused_for_memory: false }
    }
}

impl<S: Stream> Stream for MemoryBackpressureStream<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();

        let was_paused = *this.paused_for_memory;
        poll_memory_backpressure(this.memory_subscription, this.paused_for_memory, cx);

        if !was_paused && *this.paused_for_memory {
            info!(stream_id = %this.stream_id, "backpressure active, stream paused");
        } else if was_paused && !*this.paused_for_memory {
            info!(stream_id = %this.stream_id, "backpressure released, stream resumed");
        }

        if *this.paused_for_memory {
            return Poll::Pending;
        }

        this.stream.as_mut().poll_next(cx)
    }
}

pin_project! {
    /// A stream adapter that batches fallible items based on a size target and timeout.
    ///
    /// This stream buffers successful values and yields their decoded values.
    /// It avoids buffering `Result<B, E>` values and then allocating a second
    /// vector to extract successful entries.
    #[must_use = "streams do nothing unless polled"]
    #[derive(Debug)]
    pub(crate) struct MemoryBatchStream<B, E, S: Stream<Item = Result<B, E>>> {
        // Fallible source stream being batched.
        #[pin]
        stream: S,
        // Stable identifier included in state-transition logs.
        stream_id: String,
        // Deadline for the currently accumulating non-empty batch.
        #[pin]
        deadline: Option<tokio::time::Sleep>,
        // Successfully decoded items in the current batch.
        items: Vec<B>,
        // Decoded in-memory size estimate for the accumulating batch.
        batch_size_hint_bytes: usize,
        // Governor supplying the shared advisory batch-size target.
        batch_memory_governor: BatchMemoryGovernor,
        // Batch configuration supplying the fill timeout.
        batch_config: BatchConfig,
        // Whether the source stream has permanently ended.
        inner_stream_ended: bool,
        // Optional emergency backpressure subscription.
        memory_subscription: Option<MemoryMonitorSubscription>,
        // Last observed emergency backpressure state.
        paused_for_memory: bool,
    }
}

impl<B, E, S: Stream<Item = Result<B, E>>> MemoryBatchStream<B, E, S>
where
    B: SizeHint,
{
    /// Creates a new [`MemoryBatchStream`].
    pub(crate) fn wrap(
        stream: S,
        stream_id: impl Into<String>,
        batch_config: BatchConfig,
        memory_subscription: Option<MemoryMonitorSubscription>,
        batch_memory_governor: BatchMemoryGovernor,
    ) -> Self {
        Self {
            stream,
            stream_id: stream_id.into(),
            deadline: None,
            items: Vec::new(),
            batch_size_hint_bytes: 0,
            batch_memory_governor,
            batch_config,
            inner_stream_ended: false,
            memory_subscription,
            paused_for_memory: false,
        }
    }
}

impl<B, E, S: Stream<Item = Result<B, E>>> Stream for MemoryBatchStream<B, E, S>
where
    B: SizeHint,
{
    type Item = Result<Vec<B>, E>;

    /// Polls the stream for the next batch of successful values while
    /// preserving backpressure, timeout behavior, byte-target checks, and
    /// immediate error propagation.
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();

        // Fast path: if the inner stream has already ended, we're done.
        if *this.inner_stream_ended {
            return Poll::Ready(None);
        }

        // PRIORITY 1: Memory backpressure. If memory backpressure is active and
        // there are buffered items, flush immediately to avoid accumulating
        // more memory in this stream.
        //
        // The subscription stream is polled once per outer poll rather than
        // once per item. The hot loop below still reads the current watch value
        // after each item so a memory transition during a ready-drain can flush
        // the partial batch without paying watch-stream polling overhead for
        // every row.
        let was_paused = *this.paused_for_memory;
        poll_memory_backpressure(this.memory_subscription, this.paused_for_memory, cx);

        if !was_paused && *this.paused_for_memory {
            info!(
                stream_id = %this.stream_id,
                "backpressure active, batch stream paused"
            );
        } else if was_paused && !*this.paused_for_memory {
            info!(
                stream_id = %this.stream_id,
                "backpressure released, batch stream resumed"
            );
        }

        // Flush owned data before pausing source intake.
        if *this.paused_for_memory {
            if !this.items.is_empty() {
                info!(
                    stream_id = %this.stream_id,
                    buffered_items = this.items.len(),
                    buffered_size_hint_bytes = *this.batch_size_hint_bytes,
                    "backpressure active, flushing buffered batch"
                );
                this.deadline.set(None);

                let batch = take_batch(this.items, this.batch_size_hint_bytes);

                return Poll::Ready(Some(Ok(batch)));
            }

            return Poll::Pending;
        }

        // PRIORITY 2: Poll underlying stream for new items.
        loop {
            match this.stream.as_mut().poll_next(cx) {
                Poll::Ready(Some(Ok(item))) => {
                    // Start the fill timer only when a batch becomes non-empty.
                    // Otherwise, an idle stream could expire the timer before
                    // the first item arrives and flush that item immediately.
                    if this.items.is_empty() {
                        debug_assert!(this.deadline.is_none());
                        this.deadline.set(Some(tokio::time::sleep(Duration::from_millis(
                            this.batch_config.max_fill_ms,
                        ))));
                    }

                    // Add the new item to the batch and track its size.
                    let item_size_hint_bytes = item.size_hint();
                    *this.batch_size_hint_bytes =
                        this.batch_size_hint_bytes.saturating_add(item_size_hint_bytes);
                    this.items.push(item);

                    // If backpressure activated while the source was ready,
                    // flush the accumulated data before pausing source intake.
                    if let Some(memory_subscription) = this.memory_subscription.as_mut()
                        && memory_subscription.current_backpressure_active()
                    {
                        *this.paused_for_memory = true;
                        this.deadline.set(None);

                        let batch = take_batch(this.items, this.batch_size_hint_bytes);

                        return Poll::Ready(Some(Ok(batch)));
                    }

                    // Consult the shared target after every decoded item. A
                    // PostgreSQL COPY stream can yield many ready rows during
                    // one outer poll, so checking only once per poll would
                    // delay adaptation to a changed cgroup limit or active
                    // batch-slot count.
                    if *this.batch_size_hint_bytes
                        >= this.batch_memory_governor.batch_size_target_bytes()
                    {
                        this.deadline.set(None);

                        let batch = take_batch(this.items, this.batch_size_hint_bytes);

                        return Poll::Ready(Some(Ok(batch)));
                    }
                }
                Poll::Ready(Some(Err(err))) => {
                    *this.inner_stream_ended = true;
                    this.deadline.set(None);

                    // Successful values buffered before the error will never be
                    // emitted, so release them immediately.
                    drop(take_batch(this.items, this.batch_size_hint_bytes));

                    return Poll::Ready(Some(Err(err)));
                }
                Poll::Ready(None) => {
                    *this.inner_stream_ended = true;
                    this.deadline.set(None);

                    let last = if this.items.is_empty() {
                        None
                    } else {
                        let batch = take_batch(this.items, this.batch_size_hint_bytes);

                        Some(Ok(batch))
                    };

                    return Poll::Ready(last);
                }
                Poll::Pending => {
                    // No more items available right now, check if we should
                    // emit due to timeout.
                    break;
                }
            }
        }

        // PRIORITY 3: Time-based emission check.
        if !this.items.is_empty()
            && let Some(deadline) = this.deadline.as_mut().as_pin_mut()
        {
            ready!(deadline.poll(cx));
            this.deadline.set(None);

            let batch = take_batch(this.items, this.batch_size_hint_bytes);

            return Poll::Ready(Some(Ok(batch)));
        }

        Poll::Pending
    }
}

#[cfg(test)]
#[path = "stream_test.rs"]
mod tests;
