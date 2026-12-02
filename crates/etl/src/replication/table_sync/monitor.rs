//! Slot-invalidation monitoring for an in-flight initial copy.
//!
//! Query failures are logged and retried. An unusable slot or unexpected task
//! termination interrupts the copy attempt through its owner's error policy.

use std::time::Duration;

use metrics::counter;
use tokio::{sync::oneshot, time::MissedTickBehavior};
use tokio_util::task::AbortOnDropHandle;
use tracing::warn;

use crate::{
    bail,
    error::{ErrorKind, EtlResult},
    observability::ETL_SLOT_INVALIDATIONS_TOTAL,
    postgres::client::SlotState,
    replication::ReplicationLagMonitor,
    schema::TableId,
    task::abort_and_join,
};

/// Background monitor for a table sync worker's in-flight table copy.
///
/// Periodically checks the worker's replication slot for invalidation, so the
/// caller can abort the copy instead of continuing against an unusable slot.
#[derive(Debug)]
pub(crate) struct TableSyncMonitor {
    /// Owned monitor task whose failures must reach the copy owner.
    handle: AbortOnDropHandle<()>,
    /// Invalidation notification; closure also signals task termination.
    slot_invalidated_rx: oneshot::Receiver<()>,
}

impl TableSyncMonitor {
    /// Spawns a monitor that ticks until its copy owner stops or drops it.
    pub(crate) fn spawn(
        table_id: TableId,
        slot_name: String,
        replication_lag_monitor: ReplicationLagMonitor,
        refresh_interval: Duration,
    ) -> Self {
        let (slot_invalidated_tx, slot_invalidated_rx) = oneshot::channel();

        let handle = AbortOnDropHandle::new(tokio::spawn(async move {
            // The copy owner aborts disposable sampling, including in-flight
            // queries.
            let mut ticker = tokio::time::interval(refresh_interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

            loop {
                ticker.tick().await;

                match replication_lag_monitor.get_slot_state(&slot_name).await {
                    Ok(slot_state) => {
                        if slot_state != SlotState::Invalidated {
                            continue;
                        }

                        counter!(ETL_SLOT_INVALIDATIONS_TOTAL).increment(1);
                        warn!(
                            table_id = table_id.0,
                            slot_name, "replication slot was invalidated during table copy"
                        );

                        // Ignore send errors: if the receiver was already
                        // dropped, the copy has already finished on its own.
                        let _ = slot_invalidated_tx.send(());

                        break;
                    }
                    Err(error) if error.kind() == ErrorKind::ReplicationSlotNotFound => {
                        counter!(ETL_SLOT_INVALIDATIONS_TOTAL).increment(1);
                        warn!(
                            table_id = table_id.0,
                            slot_name, "replication slot disappeared during table copy"
                        );

                        // A missing slot is just as unusable as an invalidated
                        // slot.
                        let _ = slot_invalidated_tx.send(());

                        break;
                    }
                    Err(error) => {
                        warn!(
                            table_id = table_id.0,
                            error = %error,
                            "table sync monitor failed to poll source database"
                        );
                    }
                }
            }
        }));

        Self { handle, slot_invalidated_rx }
    }

    /// Resolves once the monitored replication slot is observed invalidated.
    ///
    /// Reports unexpected monitor termination with its original task error.
    /// An error consumes the task result and must terminate the copy attempt;
    /// the caller must not subsequently call [`Self::stop`]. Controlled
    /// shutdown calls [`Self::stop`] instead of waiting for invalidation.
    /// Pending waits may be cancelled, but completion consumes the notification
    /// and the caller must not wait again.
    pub(crate) async fn wait_for_slot_invalidated(&mut self) -> EtlResult<()> {
        if (&mut self.slot_invalidated_rx).await.is_err() {
            (&mut self.handle).await?;

            bail!(ErrorKind::InvalidState, "Table copy slot monitor stopped unexpectedly");
        }

        Ok(())
    }

    /// Stops the monitor task, waiting for it to finish.
    pub(crate) async fn stop(self) -> EtlResult<()> {
        abort_and_join(self.handle).await.map(|_| ())
    }
}

#[cfg(test)]
#[path = "monitor_test.rs"]
mod tests;
