//! Live main apply-worker durability observations, independent of write waits.
//!
//! The apply worker's retry loop also reads the persisted replication
//! checkpoint from here to tell whether a failed attempt made progress.

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use metrics::{Gauge, gauge};
use tokio::time::{Instant, MissedTickBehavior};
use tokio_postgres::types::PgLsn;
use tokio_util::task::AbortOnDropHandle;

use crate::{
    observability::{
        CDC_REPLICATION_PATH, ETL_DESTINATION_DURABILITY_AGE_SECONDS, PIPELINE_ID_LABEL,
        REPLICATION_PATH_LABEL, WORKER_TYPE_LABEL,
    },
    pipeline::PipelineId,
    task::spawn_best_effort_task,
};

/// Sampling must continue even when the destination's write future is pending.
const REFRESH_INTERVAL: Duration = Duration::from_secs(1);
/// Unavailable observations must never look like durable completion.
const UNAVAILABLE_AGE: f64 = -1.0;

/// Constant-space summary of an outstanding ordered-stream interval.
#[derive(Debug)]
struct OutstandingDurability {
    /// First dispatch that has not been covered by observed durability.
    since: Instant,
    /// Highest transaction frontier dispatched in this interval, including
    /// retries.
    dispatched_lsn: PgLsn,
    /// A retry must durably replay through the previous attempt's frontier.
    replay_until: Option<PgLsn>,
}

/// Coherent state shared by the main apply worker, its retry loop, and its
/// independent sampler.
#[derive(Debug, Default)]
struct DurabilityState {
    /// Whether the main apply loop has completed its replication handshake.
    observing: bool,
    /// Work remains pending through errors, retries, and shutdown draining.
    outstanding: Option<OutstandingDurability>,
    /// Highest replication checkpoint any main apply attempt has persisted.
    persisted_checkpoint: Option<PgLsn>,
}

impl DurabilityState {
    /// Returns a monotonic age, idle zero, or the unavailable sentinel.
    fn age(&self) -> f64 {
        if !self.observing {
            UNAVAILABLE_AGE
        } else {
            self.outstanding.as_ref().map_or(0.0, |pending| pending.since.elapsed().as_secs_f64())
        }
    }
}

/// Pipeline-owned observation shared across main apply-worker attempts.
///
/// Normal durable results cover all earlier accepted writes in their ordered
/// stream. After a retry, earlier replay results cannot close the interval
/// until a durable commit covers the previous dispatch frontier. This
/// conservatively retains the original age while part of that interval may
/// already be replayed. No per-batch history or table labels accumulate during
/// an indefinite stall. The highest persisted replication checkpoint is kept
/// too, so the retry loop can tell progress from repeated failure without a
/// store read.
#[derive(Clone, Debug)]
pub(crate) struct DurabilityMonitor {
    /// Age series registered once for this pipeline. Set only while holding
    /// [`Self::state`], so a late update cannot overwrite a newer age or the
    /// unavailable sentinel.
    gauge: Gauge,
    /// Locks cover only local state and gauge updates, never asynchronous work.
    state: Arc<Mutex<DurabilityState>>,
}

impl DurabilityMonitor {
    /// Creates an unavailable observation until the main apply loop starts.
    pub(crate) fn new(pipeline_id: PipelineId) -> Self {
        let labels = [
            (PIPELINE_ID_LABEL, pipeline_id.to_string()),
            (WORKER_TYPE_LABEL, "apply".to_owned()),
            (REPLICATION_PATH_LABEL, CDC_REPLICATION_PATH.to_owned()),
        ];
        let gauge = gauge!(ETL_DESTINATION_DURABILITY_AGE_SECONDS, &labels);

        Self { gauge, state: Arc::default() }
    }

    /// Starts an attempt without declaring abandoned work durable.
    pub(crate) fn begin_attempt(&self) {
        let mut state = self.lock_state();
        state.observing = true;
        if let Some(pending) = &mut state.outstanding {
            pending.replay_until = Some(pending.dispatched_lsn);
        }
        self.gauge.set(state.age());
    }

    /// Opens or extends an interval before a nonempty destination call.
    pub(crate) fn dispatched(&self, replay_frontier: PgLsn) {
        let mut state = self.lock_state();
        let pending = state.outstanding.get_or_insert_with(|| OutstandingDurability {
            since: Instant::now(),
            dispatched_lsn: replay_frontier,
            replay_until: None,
        });
        pending.dispatched_lsn = pending.dispatched_lsn.max(replay_frontier);
        self.gauge.set(state.age());
    }

    /// Closes only intervals covered by a successfully handled durable result.
    pub(crate) fn confirmed(&self, commit_end_lsn: Option<PgLsn>) {
        let mut state = self.lock_state();
        if state.outstanding.as_ref().is_some_and(|pending| {
            pending.replay_until.is_none_or(|frontier| commit_end_lsn >= Some(frontier))
        }) {
            state.outstanding = None;
        }
        self.gauge.set(state.age());
    }

    /// Records a replication checkpoint that the store confirmed as persisted.
    pub(crate) fn checkpoint_persisted(&self, checkpoint_lsn: PgLsn) {
        let mut state = self.lock_state();
        state.persisted_checkpoint = state.persisted_checkpoint.max(Some(checkpoint_lsn));
    }

    /// Returns the highest replication checkpoint any attempt has persisted.
    pub(crate) fn persisted_checkpoint(&self) -> Option<PgLsn> {
        self.lock_state().persisted_checkpoint
    }

    /// Starts the sampler whose owner must abort and join it during teardown.
    pub(crate) fn spawn_durability_metrics_task(&self) -> AbortOnDropHandle<()> {
        let lifetime = DurabilitySamplerLifetime(self.clone());
        spawn_best_effort_task("durability monitor", async move {
            let mut interval = tokio::time::interval(REFRESH_INTERVAL);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let state = lifetime.0.lock_state();
                lifetime.0.gauge.set(state.age());
            }
        })
    }

    /// Locks the state; every update leaves it valid, so poisoning is ignored.
    fn lock_state(&self) -> MutexGuard<'_, DurabilityState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Replaces cached values with unavailable when observation stops, even on
/// abort.
struct DurabilitySamplerLifetime(DurabilityMonitor);

impl Drop for DurabilitySamplerLifetime {
    fn drop(&mut self) {
        let mut state = self.0.lock_state();
        state.observing = false;
        self.0.gauge.set(UNAVAILABLE_AGE);
    }
}

#[cfg(test)]
#[path = "durability_test.rs"]
mod tests;
