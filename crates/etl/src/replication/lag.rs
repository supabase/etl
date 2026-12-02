//! Pipeline-owned WAL lag sampling shared by initial copy and CDC workers.
//!
//! Worker progress is captured coherently before querying PostgreSQL. All
//! workers use the same source sample. Dead registrations are removed on each
//! snapshot; a worker that stops during the query can contribute one final
//! sample. Concurrent table-sync workers aggregate by maximum distance within
//! each copy or CDC path, never sum.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, PoisonError, Weak},
    time::Duration,
};

use etl_postgres::lag::{PipelineLagMetrics, SlotLagMetrics, SlotWalStatus};
use metrics::gauge;
use tokio::time::MissedTickBehavior;
use tokio_postgres::types::PgLsn;
use tokio_util::task::AbortOnDropHandle;
use tracing::warn;

use crate::{
    config::PgConnectionConfig,
    error::EtlResult,
    observability::{
        CDC_REPLICATION_PATH, COPY_REPLICATION_PATH, ETL_REPLICATION_RECEIVE_WAL_LAG_BYTES,
        ETL_REPLICATION_WAL_LAG_BYTES, PIPELINE_ID_LABEL, REPLICATION_PATH_LABEL,
        WORKER_TYPE_LABEL,
    },
    pipeline::PipelineId,
    postgres::{OutOfBandSourcePool, client::SlotState},
    replication::WorkerType,
    schema::TableId,
    task::spawn_best_effort_task,
};

/// Worker paths refreshed even when their last registration has stopped.
const WORKER_PATHS: [(&str, &str); 3] = [
    ("apply", CDC_REPLICATION_PATH),
    ("table_sync", COPY_REPLICATION_PATH),
    ("table_sync", CDC_REPLICATION_PATH),
];
/// Sentinel for unavailable distances; dashboards must filter negative values.
const UNAVAILABLE_LAG: f64 = -1.0;

/// Returns whether PostgreSQL reports the slot's required WAL as usable.
fn slot_is_usable(slot: &SlotLagMetrics) -> bool {
    matches!(
        slot.wal_status,
        Some(SlotWalStatus::Reserved | SlotWalStatus::Extended | SlotWalStatus::Unreserved)
    )
}

/// Returns the maximum only when every participating value is known.
fn known_max(values: &[Option<u64>]) -> f64 {
    if values.is_empty() || values.iter().any(Option::is_none) {
        UNAVAILABLE_LAG
    } else {
        values.iter().flatten().copied().max().map_or(UNAVAILABLE_LAG, |value| value as f64)
    }
}

/// Exports a WAL distance or the negative unavailable sentinel.
fn emit_lag_measurement(
    metric: &'static str,
    pipeline_id: &str,
    worker_type: &'static str,
    replication_path: &'static str,
    value: f64,
) {
    gauge!(
        metric,
        PIPELINE_ID_LABEL => pipeline_id.to_owned(),
        WORKER_TYPE_LABEL => worker_type,
        REPLICATION_PATH_LABEL => replication_path
    )
    .set(value);
}

/// Coherent received and safe frontiers and the worker's initial-copy phase.
#[derive(Debug, Clone, Copy)]
struct WorkerProgress {
    /// Highest consumed logical-stream position.
    received: u64,
    /// Monotonic safe consumer frontier, including quiescent progress.
    safe: u64,
    /// Whether this worker still holds its fixed initial-copy boundary.
    copying: bool,
}

impl WorkerProgress {
    /// Computes source-dependent distances only for a consistent reference.
    ///
    /// Local progress was captured before the query. A source head behind it
    /// indicates a mismatched or changed source frontier, not zero backlog.
    fn source_distances(self, head: u64) -> Option<(u64, u64)> {
        Some((head.checked_sub(self.safe)?, head.checked_sub(self.received)?))
    }
}

/// Worker-owned progress; the sampler retains only weak registrations.
#[derive(Debug, Clone)]
pub(crate) struct ReplicationLagMetrics {
    /// One short lock makes the related positions an atomic snapshot.
    inner: Arc<Mutex<WorkerProgress>>,
}

impl ReplicationLagMetrics {
    /// Creates progress without registering it with a source sampler.
    pub(crate) fn create(initial_lsn: PgLsn, copying: bool) -> Self {
        let lsn = u64::from(initial_lsn);

        Self { inner: Arc::new(Mutex::new(WorkerProgress { received: lsn, safe: lsn, copying })) }
    }

    /// Publishes related frontiers coherently and without moving backward.
    ///
    /// The safe frontier is the quiescent-or-flushed candidate selected by the
    /// apply loop. Its high-water mark matches monotonic PostgreSQL feedback,
    /// rather than dropping back to an older flush when new work starts.
    pub(crate) fn update_progress(&self, received: PgLsn, safe: PgLsn) {
        let mut progress = self.inner.lock().unwrap_or_else(PoisonError::into_inner);

        progress.received = progress.received.max(u64::from(received));
        progress.safe = progress.safe.max(u64::from(safe));

        debug_assert!(progress.safe <= progress.received);
    }
}

/// A pre-query snapshot that does not extend a worker's lifetime.
#[derive(Debug)]
struct WorkerSample {
    /// Worker identity used to find its slot and aggregate its metrics.
    worker: WorkerType,
    /// Coherent frontiers captured before the source query.
    progress: WorkerProgress,
}

/// Marks lag unavailable when the owned sampler exits or is aborted.
#[derive(Debug)]
struct ReplicationLagSamplerLifetime {
    /// Pipeline whose series must no longer claim live measurements.
    pipeline_id: PipelineId,
}

impl Drop for ReplicationLagSamplerLifetime {
    fn drop(&mut self) {
        let pipeline_id = self.pipeline_id.to_string();

        for (worker_type, replication_path) in WORKER_PATHS {
            for metric in [ETL_REPLICATION_WAL_LAG_BYTES, ETL_REPLICATION_RECEIVE_WAL_LAG_BYTES] {
                if replication_path == COPY_REPLICATION_PATH
                    && metric == ETL_REPLICATION_RECEIVE_WAL_LAG_BYTES
                {
                    continue;
                }

                emit_lag_measurement(
                    metric,
                    &pipeline_id,
                    worker_type,
                    replication_path,
                    UNAVAILABLE_LAG,
                );
            }
        }
    }
}

/// Shared source access and weak progress registrations for one pipeline.
#[derive(Debug, Clone)]
pub(crate) struct ReplicationLagMonitor {
    /// Pipeline identity scopes both slot selection and exported series.
    pipeline_id: PipelineId,
    /// Bounded source SQL pool shared with copy-slot validity checks.
    source_pool: OutOfBandSourcePool,
    /// Weak entries cannot keep completed workers alive.
    workers: Arc<Mutex<HashMap<WorkerType, Weak<Mutex<WorkerProgress>>>>>,
    /// Sampling cadence configured by the pipeline.
    refresh_interval: Duration,
}

impl ReplicationLagMonitor {
    /// Creates a lazy monitor; its owner starts and joins the sampling task.
    pub(crate) fn new(
        pipeline_id: PipelineId,
        connection: &PgConnectionConfig,
        refresh_interval: Duration,
    ) -> Self {
        Self {
            pipeline_id,
            source_pool: OutOfBandSourcePool::new(connection, refresh_interval),
            workers: Arc::new(Mutex::new(HashMap::new())),
            refresh_interval,
        }
    }

    /// Registers CDC progress for an apply or table-sync worker attempt.
    pub(crate) fn register_cdc(
        &self,
        worker: WorkerType,
        initial_lsn: PgLsn,
    ) -> ReplicationLagMetrics {
        self.register(worker, ReplicationLagMetrics::create(initial_lsn, false))
    }

    /// Holds the snapshot boundary through copy, durability, and catchup wait.
    ///
    /// Copying rows does not consume WAL. Receive lag is therefore unavailable
    /// until this worker starts CDC.
    pub(crate) fn register_copy(
        &self,
        table_id: TableId,
        consistent_point: PgLsn,
    ) -> ReplicationLagMetrics {
        self.register(
            WorkerType::TableSync { table_id },
            ReplicationLagMetrics::create(consistent_point, true),
        )
    }

    /// Checks copy-slot validity without using the replication connection.
    pub(crate) async fn get_slot_state(&self, slot_name: &str) -> EtlResult<SlotState> {
        self.source_pool.get_slot_state(slot_name).await
    }

    /// Starts the single best-effort sampler owned by the pipeline.
    pub(crate) fn spawn_replication_lag_metrics_task(&self) -> AbortOnDropHandle<()> {
        let monitor = self.clone();
        let lifetime = ReplicationLagSamplerLifetime { pipeline_id: self.pipeline_id.clone() };

        spawn_best_effort_task("replication lag sampler", async move {
            let _lifetime_guard = lifetime;
            let mut interval = tokio::time::interval(monitor.refresh_interval);
            interval.set_missed_tick_behavior(MissedTickBehavior::Skip);

            loop {
                interval.tick().await;

                let (workers, sample) = monitor
                    .source_pool
                    .sample_pipeline_lag(&monitor.pipeline_id, || monitor.snapshot())
                    .await;

                match sample {
                    Ok(source) => monitor.emit(&workers, Some(&source)),
                    Err(error) => {
                        warn!(
                            error = %error,
                            "replication lag sampler failed to poll source database"
                        );

                        monitor.emit(&workers, None);
                    }
                }
            }
        })
    }

    /// Installs a new attempt, superseding any previous registration.
    fn register(
        &self,
        worker: WorkerType,
        progress: ReplicationLagMetrics,
    ) -> ReplicationLagMetrics {
        self.workers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(worker, Arc::downgrade(&progress.inner));

        progress
    }

    /// Captures progress before the source query to avoid mixing future local
    /// frontiers with an earlier source head.
    fn snapshot(&self) -> Vec<WorkerSample> {
        let mut workers = self.workers.lock().unwrap_or_else(PoisonError::into_inner);
        workers.retain(|_, registration| registration.strong_count() > 0);

        workers
            .iter()
            .filter_map(|(&worker, registration)| {
                let progress =
                    *registration.upgrade()?.lock().unwrap_or_else(PoisonError::into_inner);
                Some(WorkerSample { worker, progress })
            })
            .collect()
    }

    /// Exports conservative lag maxima separately for each worker path.
    fn emit(&self, workers: &[WorkerSample], source: Option<&PipelineLagMetrics>) {
        let pipeline_id = self.pipeline_id.to_string();

        for (worker_type, replication_path) in WORKER_PATHS {
            let mut total = Vec::new();
            let mut received = Vec::new();

            for sample in workers.iter().filter(|sample| {
                sample.worker.as_str() == worker_type
                    && sample.progress.copying == (replication_path == COPY_REPLICATION_PATH)
            }) {
                let progress = sample.progress;

                let slot = source.and_then(|source| match sample.worker {
                    WorkerType::Apply => source.apply.as_ref(),
                    WorkerType::TableSync { table_id } => source.table_sync.get(&table_id),
                });

                let head = source
                    .and_then(|source| source.source_wal.decoding_lsn())
                    .filter(|_| slot.is_some_and(slot_is_usable));

                let distances = head.and_then(|head| progress.source_distances(head));
                total.push(distances.map(|(total, _)| total));

                if !progress.copying {
                    received.push(distances.map(|(_, received)| received));
                }
            }

            for (metric, values) in [
                (ETL_REPLICATION_WAL_LAG_BYTES, total),
                (ETL_REPLICATION_RECEIVE_WAL_LAG_BYTES, received),
            ] {
                if replication_path == COPY_REPLICATION_PATH
                    && metric == ETL_REPLICATION_RECEIVE_WAL_LAG_BYTES
                {
                    continue;
                }

                emit_lag_measurement(
                    metric,
                    &pipeline_id,
                    worker_type,
                    replication_path,
                    known_max(&values),
                );
            }
        }
    }
}

#[cfg(test)]
#[path = "lag_test.rs"]
mod tests;
