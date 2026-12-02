use std::{
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

use metrics::{
    Counter, Gauge, GaugeFn, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit,
    with_local_recorder,
};

use super::*;
use crate::runtime::BatchMemoryGovernor;

/// Joining the sampler releases its state even when shared readers remain.
#[tokio::test(start_paused = true)]
async fn stopping_sampler_preserves_readings_without_refreshing() {
    let (monitor, task) = MemoryMonitor::spawn(None, NonZeroU64::new(100).unwrap());
    let reader = monitor.clone();
    drop(monitor);
    // Force a capacity change so a real sample is observable before
    // exercising owner-driven teardown.
    reader.set_total_memory_bytes_for_test(0);
    let initial_revision = reader.capacity_revision();
    while reader.capacity_revision() == initial_revision {
        tokio::task::yield_now().await;
    }

    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let revision = reader.capacity_revision();
    tokio::time::advance(Duration::from_secs(1)).await;
    assert_eq!(reader.capacity_revision(), revision);
    assert_eq!(Arc::strong_count(&reader.inner), 1);
}

/// An early sampler abort releases paused readers and clears gauges while
/// preserving the last capacity for batch sizing.
#[tokio::test]
async fn sampler_exit_releases_backpressure_and_invalidates_metrics() {
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();

    let (monitor, task) = MemoryMonitor::spawn(
        Some(MemoryBackpressureConfig::default()),
        NonZeroU64::new(100).unwrap(),
    );
    let capacity = monitor.capacity_snapshot();
    monitor.set_backpressure_active(true);
    let mut subscription = monitor.subscribe().unwrap();

    // Aborting before the task is first polled drops its lifetime guard.
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    assert!(!monitor.is_backpressure_active());
    assert!(!subscription.current_backpressure_active());
    assert_eq!(futures::StreamExt::next(&mut subscription).await, Some(false));
    assert_eq!(monitor.capacity_snapshot().total_memory_bytes, capacity.total_memory_bytes);
    assert_eq!(monitor.capacity_revision(), capacity.revision);

    let rendered = metrics.render();
    for metric in [ETL_MEMORY_USED_BYTES, ETL_MEMORY_TOTAL_BYTES] {
        assert!(
            rendered
                .lines()
                .any(|line| { line.starts_with(&format!("{metric}{{")) && line.ends_with(" -1") })
        );
    }
}

/// One captured gauge assignment.
#[derive(Debug, PartialEq)]
struct GaugeAssignment {
    /// Metric name.
    metric: String,
    /// Memory source label.
    source: String,
    /// Assigned gauge value.
    value: f64,
}

impl GaugeAssignment {
    /// Creates an expected gauge assignment.
    fn new(metric: &str, source: &str, value: f64) -> Self {
        Self { metric: metric.to_owned(), source: source.to_owned(), value }
    }
}

/// Gauge handle that captures assignments for assertions.
struct CapturingGauge {
    /// Metric name.
    metric: String,
    /// Memory source label.
    source: String,
    /// Shared captured assignments.
    assignments: Arc<Mutex<Vec<GaugeAssignment>>>,
}

impl GaugeFn for CapturingGauge {
    fn increment(&self, _value: f64) {}

    fn decrement(&self, _value: f64) {}

    fn set(&self, value: f64) {
        self.assignments.lock().unwrap().push(GaugeAssignment {
            metric: self.metric.clone(),
            source: self.source.clone(),
            value,
        });
    }
}

/// Recorder that captures gauge assignments.
#[derive(Default)]
struct CapturingRecorder {
    /// Shared captured assignments.
    assignments: Arc<Mutex<Vec<GaugeAssignment>>>,
}

impl Recorder for CapturingRecorder {
    fn describe_counter(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_gauge(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn describe_histogram(&self, _key: KeyName, _unit: Option<Unit>, _description: SharedString) {}

    fn register_counter(&self, _key: &Key, _metadata: &Metadata<'_>) -> Counter {
        Counter::noop()
    }

    fn register_gauge(&self, key: &Key, _metadata: &Metadata<'_>) -> Gauge {
        let source = key
            .labels()
            .find(|label| label.key() == MEMORY_SOURCE_LABEL)
            .map(|label| label.value().to_owned())
            .unwrap_or_default();
        Gauge::from_arc(Arc::new(CapturingGauge {
            metric: key.name().to_owned(),
            source,
            assignments: Arc::clone(&self.assignments),
        }))
    }

    fn register_histogram(&self, _key: &Key, _metadata: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

#[test]
fn memory_metrics_label_coherent_readings_and_clear_the_previous_source() {
    let recorder = CapturingRecorder::default();

    with_local_recorder(&recorder, || {
        emit_memory_snapshot_metrics(
            MemorySnapshot { used: 600, total: 1_000, source: MemorySnapshotSource::System },
            None,
        );
        emit_memory_snapshot_metrics(
            MemorySnapshot { used: 300, total: 500, source: MemorySnapshotSource::ProcessCgroup },
            Some(MemorySnapshotSource::System),
        );
        emit_memory_snapshot_metrics(
            MemorySnapshot { used: 350, total: 500, source: MemorySnapshotSource::ProcessCgroup },
            Some(MemorySnapshotSource::ProcessCgroup),
        );
    });

    assert_eq!(
        *recorder.assignments.lock().unwrap(),
        [
            GaugeAssignment::new(ETL_MEMORY_USED_BYTES, "system", 600.0),
            GaugeAssignment::new(ETL_MEMORY_TOTAL_BYTES, "system", 1_000.0),
            GaugeAssignment::new(ETL_MEMORY_USED_BYTES, "system", 0.0),
            GaugeAssignment::new(ETL_MEMORY_TOTAL_BYTES, "system", 0.0),
            GaugeAssignment::new(ETL_MEMORY_USED_BYTES, "process_cgroup", 300.0),
            GaugeAssignment::new(ETL_MEMORY_TOTAL_BYTES, "process_cgroup", 500.0),
            GaugeAssignment::new(ETL_MEMORY_USED_BYTES, "process_cgroup", 350.0),
            GaugeAssignment::new(ETL_MEMORY_TOTAL_BYTES, "process_cgroup", 500.0),
        ]
    );
}

#[test]
fn live_memory_snapshot_is_nonzero_and_bounded() {
    let mut system = sysinfo::System::new();
    let current_pid = sysinfo::get_current_pid().unwrap();
    system.refresh_processes_specifics(
        sysinfo::ProcessesToUpdate::Some(&[current_pid]),
        false,
        sysinfo::ProcessRefreshKind::nothing(),
    );

    let snapshot = MemorySnapshot::refresh(&mut system, Some(current_pid), None).snapshot;

    assert!(snapshot.total > 0);
    assert!(snapshot.used <= snapshot.total);

    #[cfg(not(target_os = "linux"))]
    assert_eq!(snapshot.source, MemorySnapshotSource::System);
}

#[test]
fn memory_used_percent_handles_regular_and_zero_totals() {
    assert_eq!(
        MemorySnapshot { used: 50, total: 100, source: MemorySnapshotSource::System }
            .used_percent(),
        0.5
    );
    assert_eq!(
        MemorySnapshot { used: 100, total: 0, source: MemorySnapshotSource::System }.used_percent(),
        1.0
    );
}

#[test]
fn cgroup_snapshot_uses_the_full_memory_charge_instead_of_rss() {
    let cgroup =
        sysinfo::CGroupLimits { total_memory: 100, free_memory: 25, free_swap: 0, rss: 10 };

    let snapshot = MemorySnapshot::from_cgroup_limits(&cgroup, MemorySnapshotSource::ProcessCgroup);

    assert_eq!(snapshot.used, 75);
    assert_eq!(snapshot.total, 100);

    let inconsistent_cgroup = sysinfo::CGroupLimits { free_memory: 125, ..cgroup };
    assert_eq!(
        MemorySnapshot::from_cgroup_limits(
            &inconsistent_cgroup,
            MemorySnapshotSource::ProcessCgroup,
        )
        .used,
        0
    );
}

#[test]
fn cgroup_snapshot_is_selected_only_for_a_tighter_capacity() {
    let system_snapshot =
        MemorySnapshot { used: 500, total: 1_000, source: MemorySnapshotSource::System };
    let constrained =
        sysinfo::CGroupLimits { total_memory: 600, free_memory: 200, free_swap: 0, rss: 100 };
    let unconstrained =
        sysinfo::CGroupLimits { total_memory: 1_000, free_memory: 900, ..constrained };

    assert_eq!(
        MemorySnapshot::constrained_cgroup_snapshot(
            &constrained,
            MemorySnapshotSource::ProcessCgroup,
            system_snapshot,
        ),
        Some(MemorySnapshot { used: 400, total: 600, source: MemorySnapshotSource::ProcessCgroup })
    );
    assert_eq!(
        MemorySnapshot::constrained_cgroup_snapshot(
            &unconstrained,
            MemorySnapshotSource::ProcessCgroup,
            system_snapshot,
        ),
        None
    );
}

#[test]
fn threshold_hysteresis_uses_inclusive_activation_and_exclusive_resume() {
    let activate_threshold = 0.85;
    let resume_threshold = 0.75;
    assert!(!compute_next_backpressure_active(
        false,
        activate_threshold - 0.01,
        activate_threshold,
        resume_threshold
    ));
    assert!(compute_next_backpressure_active(
        false,
        activate_threshold,
        activate_threshold,
        resume_threshold
    ));
    assert!(compute_next_backpressure_active(
        true,
        resume_threshold,
        activate_threshold,
        resume_threshold
    ));
    assert!(!compute_next_backpressure_active(
        true,
        resume_threshold - 0.01,
        activate_threshold,
        resume_threshold
    ));
}

#[test]
fn capacity_snapshot_reflects_vertical_memory_limit_changes() {
    let memory_monitor = MemoryMonitor::new_for_test();
    memory_monitor.set_memory_snapshot_for_test(4_000, 6_000);

    let snapshot = memory_monitor.capacity_snapshot();

    assert_eq!(snapshot.revision, memory_monitor.capacity_revision());
    assert_eq!(snapshot.total_memory_bytes, 6_000);
}

#[test]
fn retained_snapshot_does_not_advance_the_batch_target_revision() {
    let memory_monitor = MemoryMonitor::new_for_test();
    memory_monitor.set_memory_snapshot_for_test(790, 1_000);
    let governor = BatchMemoryGovernor::new(
        "1".into(),
        memory_monitor.clone(),
        1.0,
        NonZeroUsize::new(1_000).unwrap(),
    );
    let revision = memory_monitor.capacity_revision();
    let snapshot = memory_monitor.current_snapshot();

    memory_monitor.publish_refresh(MemoryRefresh::retained(snapshot));

    assert_eq!(memory_monitor.capacity_revision(), revision);
    assert_eq!(governor.batch_size_target_bytes(), 1_000);

    // A fresh reading of the same capacity also leaves the target valid.
    memory_monitor.publish_refresh(MemoryRefresh::fresh(snapshot));

    assert_eq!(memory_monitor.capacity_revision(), revision);
    assert_eq!(governor.batch_size_target_bytes(), 1_000);
}

#[test]
fn usage_refresh_publishes_without_invalidating_the_capacity() {
    let memory_monitor = MemoryMonitor::new_for_test();
    memory_monitor.set_memory_snapshot_for_test(200, 1_000);
    let revision = memory_monitor.capacity_revision();

    memory_monitor.publish_refresh(MemoryRefresh::fresh(MemorySnapshot {
        used: 900,
        total: 1_000,
        source: MemorySnapshotSource::ProcessCgroup,
    }));

    let snapshot = memory_monitor.current_snapshot();
    assert_eq!(snapshot.used, 900);
    assert_eq!(snapshot.source, MemorySnapshotSource::ProcessCgroup);
    assert_eq!(memory_monitor.capacity_revision(), revision);
    assert_eq!(memory_monitor.capacity_snapshot().total_memory_bytes, 1_000);
}

#[test]
fn capacity_revision_wraps_without_losing_the_update() {
    let memory_monitor = MemoryMonitor::new_for_test();
    memory_monitor.set_capacity_revision_for_test(u64::MAX);

    memory_monitor.set_memory_snapshot_for_test(4_000, 6_000);

    let snapshot = memory_monitor.capacity_snapshot();

    assert_eq!(snapshot.revision, 0);
    assert_eq!(snapshot.total_memory_bytes, 6_000);
}

#[tokio::test]
async fn subscription_receives_backpressure_transitions() {
    let signal = MemoryMonitor::new_for_test();
    let mut sub = signal.subscribe().unwrap();

    signal.set_backpressure_active_for_test(true);
    let backpressure_active =
        futures::future::poll_fn(|cx| std::pin::Pin::new(&mut sub).poll_next(cx)).await;
    assert_eq!(backpressure_active, Some(true));

    signal.set_backpressure_active_for_test(false);
    let backpressure_active =
        futures::future::poll_fn(|cx| std::pin::Pin::new(&mut sub).poll_next(cx)).await;
    assert_eq!(backpressure_active, Some(false));
}
