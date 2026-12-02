//! Client-observed slot creation attempts and their live oldest age.
//!
//! One pipeline-owned sampler observes both worker types. Registrations exist
//! only while a command future is alive; cancellation does not prove that the
//! server has stopped executing the command.

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use metrics::{gauge, histogram};
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::task::AbortOnDropHandle;

use crate::{
    observability::{
        ETL_REPLICATION_SLOT_CREATION_AGE_SECONDS, ETL_REPLICATION_SLOT_CREATION_DURATION_SECONDS,
        OUTCOME_LABEL, PIPELINE_ID_LABEL, WORKER_TYPE_LABEL,
    },
    pipeline::PipelineId,
    replication::WorkerType,
    task::spawn_best_effort_task,
};

/// Sampling is independent of pending PostgreSQL command responses.
const REFRESH_INTERVAL: Duration = Duration::from_secs(1);
/// Stopped observation must not look like an idle worker.
const UNAVAILABLE_AGE: f64 = -1.0;
/// Bounded worker labels, including idle workers.
const WORKER_TYPES: [&str; 2] = ["apply", "table_sync"];

/// Identity and monotonic start time of one live command attempt.
#[derive(Debug)]
struct CreationStart {
    /// Worker category without table or slot identity.
    worker_type: &'static str,
    /// Time immediately before polling the creation command.
    started_at: Instant,
}

/// Coherent registrations and sampler availability for one pipeline.
#[derive(Debug, Default)]
struct CreationState {
    /// Whether the pipeline's independent sampler is running.
    observing: bool,
    /// Only active commands are retained, bounded by worker concurrency.
    attempts: Vec<Arc<CreationStart>>,
}

impl CreationState {
    /// Returns the oldest active age, idle zero, or unavailable sentinel.
    fn age(&self, worker_type: &str) -> f64 {
        if !self.observing {
            return UNAVAILABLE_AGE;
        }

        self.attempts
            .iter()
            .filter(|attempt| attempt.worker_type == worker_type)
            .map(|attempt| attempt.started_at)
            .min()
            .map_or(0.0, |started_at| started_at.elapsed().as_secs_f64())
    }
}

/// Pipeline-owned slot creation observations shared by every worker retry.
#[derive(Clone, Debug)]
pub(crate) struct SlotCreationMonitor {
    /// Explicit identity supports multiple library-hosted pipelines.
    pipeline_id: PipelineId,
    /// Short synchronous locks cover registrations and gauge publication only.
    state: Arc<Mutex<CreationState>>,
}

impl SlotCreationMonitor {
    /// Creates a monitor without starting background work.
    pub(crate) fn new(pipeline_id: PipelineId) -> Self {
        Self { pipeline_id, state: Arc::default() }
    }

    /// Registers a command; dropping its guard records a canceled attempt.
    pub(super) fn start(&self, worker: WorkerType) -> SlotCreationAttempt {
        let start =
            Arc::new(CreationStart { worker_type: worker.as_str(), started_at: Instant::now() });
        let mut state = self.lock_state();
        state.attempts.push(Arc::clone(&start));
        self.emit(&state);

        SlotCreationAttempt { monitor: self.clone(), start, outcome: "cancelled" }
    }

    /// Starts the single sampler, which the pipeline must abort and join.
    pub(crate) fn spawn_slot_creation_metrics_task(&self) -> AbortOnDropHandle<()> {
        let lifetime = SlotCreationSamplerLifetime(self.clone());
        {
            let mut state = self.lock_state();
            state.observing = true;
            self.emit(&state);
        }

        spawn_best_effort_task("slot creation monitor", async move {
            let mut interval = tokio::time::interval(REFRESH_INTERVAL);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let state = lifetime.0.lock_state();
                lifetime.0.emit(&state);
            }
        })
    }

    /// Locks the state; every update leaves it valid, so poisoning is ignored.
    fn lock_state(&self) -> MutexGuard<'_, CreationState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Publishes both worker categories while holding the registration lock.
    fn emit(&self, state: &CreationState) {
        for worker_type in WORKER_TYPES {
            gauge!(
                ETL_REPLICATION_SLOT_CREATION_AGE_SECONDS,
                PIPELINE_ID_LABEL => self.pipeline_id.to_string(),
                WORKER_TYPE_LABEL => worker_type,
            )
            .set(state.age(worker_type));
        }
    }
}

/// Owns an attempt until a response, error, or cancellation ends observation.
pub(super) struct SlotCreationAttempt {
    /// Pipeline monitor receiving completion and registration removal.
    monitor: SlotCreationMonitor,
    /// Unique allocation distinguishes attempts even with identical starts.
    start: Arc<CreationStart>,
    /// Defaults to cancellation until the command returns a response.
    outcome: &'static str,
}

impl SlotCreationAttempt {
    /// Records the command response outcome and ends this attempt.
    pub(super) fn finish(mut self, succeeded: bool) {
        self.outcome = if succeeded { "success" } else { "error" };
    }
}

impl Drop for SlotCreationAttempt {
    fn drop(&mut self) {
        let elapsed = self.start.started_at.elapsed().as_secs_f64();
        let mut state = self.monitor.lock_state();
        state.attempts.retain(|attempt| !Arc::ptr_eq(attempt, &self.start));
        self.monitor.emit(&state);

        histogram!(
            ETL_REPLICATION_SLOT_CREATION_DURATION_SECONDS,
            PIPELINE_ID_LABEL => self.monitor.pipeline_id.to_string(),
            WORKER_TYPE_LABEL => self.start.worker_type,
            OUTCOME_LABEL => self.outcome,
        )
        .record(elapsed);
    }
}

/// Marks cached ages unavailable even if the sampler is aborted before polling.
struct SlotCreationSamplerLifetime(SlotCreationMonitor);

impl Drop for SlotCreationSamplerLifetime {
    fn drop(&mut self) {
        let mut state = self.0.lock_state();
        state.observing = false;
        self.0.emit(&state);
    }
}

#[cfg(test)]
#[path = "slot_creation_test.rs"]
mod tests;
