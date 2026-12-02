use std::{sync::Arc, time::Duration};

use crate::{
    config::{PgConnectionConfig, TcpKeepaliveConfig, TlsConfig},
    replication::{ReplicationLagMetrics, ReplicationLagMonitor, WorkerType, lag::known_max},
    schema::TableId,
};

/// Builds a lazy monitor without opening a database connection.
fn test_monitor() -> ReplicationLagMonitor {
    ReplicationLagMonitor::new(
        "1".into(),
        &PgConnectionConfig {
            host: "127.0.0.1".into(),
            hostaddr: None,
            port: 1,
            name: "unused".into(),
            username: "unused".into(),
            password: None,
            tls: TlsConfig::disabled(),
            keepalive: TcpKeepaliveConfig::default(),
        },
        Duration::from_secs(60),
    )
}

/// Irrelevant idle WAL advances safe progress without inventing a flush.
#[test]
fn safe_progress_remains_monotonic_when_new_work_starts() {
    let progress = ReplicationLagMetrics::create(100.into(), false);
    progress.update_progress(200.into(), 200.into());
    progress.update_progress(300.into(), 100.into());
    let snapshot = *progress.inner.lock().unwrap();
    assert_eq!(snapshot.received, 300);
    assert_eq!(snapshot.safe, 200);

    progress.update_progress(300.into(), 300.into());
    let snapshot = *progress.inner.lock().unwrap();
    assert_eq!(snapshot.received - snapshot.safe, 0);
}

/// Snapshots do not keep workers alive; later snapshots remove stopped
/// workers and use the latest registration.
#[test]
fn snapshots_recycle_stopped_workers_and_use_latest_registrations() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _entered = runtime.enter();
    let monitor = test_monitor();
    let worker = WorkerType::TableSync { table_id: TableId::new(1) };
    let copying = monitor.register_copy(TableId::new(1), 100.into());
    let old_sample = monitor.snapshot();
    assert!(old_sample[0].progress.copying);

    drop(copying);
    assert!(monitor.snapshot().is_empty());

    let first = monitor.register_cdc(worker, 200.into());
    let old_sample = monitor.snapshot();
    let second = monitor.register_cdc(worker, 300.into());

    assert_eq!(old_sample[0].progress.safe, 200);
    assert_eq!(monitor.snapshot()[0].progress.safe, 300);

    drop(first);
    assert_eq!(monitor.snapshot()[0].progress.safe, 300);

    drop(second);
    assert!(monitor.snapshot().is_empty());
}

/// Overlapping WAL distances aggregate by maximum; unknown never means
/// zero.
#[test]
fn maxima_preserve_unknown_and_do_not_sum_overlapping_slots() {
    assert_eq!(known_max(&[Some(100), Some(900), Some(200)]), 900.0);
    assert_eq!(known_max(&[Some(0)]), 0.0);
    assert_eq!(known_max(&[]), -1.0);
    assert_eq!(known_max(&[Some(100), None]), -1.0);
}

/// Owner teardown interrupts a pending handshake without retaining a
/// worker.
#[tokio::test]
async fn sampler_shutdown_interrupts_a_blocked_source_query() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut monitor = test_monitor();
    monitor.source_pool = crate::postgres::OutOfBandSourcePool::new(
        &PgConnectionConfig {
            host: "127.0.0.1".into(),
            hostaddr: None,
            port: listener.local_addr().unwrap().port(),
            name: "unused".into(),
            username: "unused".into(),
            password: None,
            tls: TlsConfig::disabled(),
            keepalive: TcpKeepaliveConfig::default(),
        },
        Duration::from_secs(60),
    );
    let registration = monitor.register_cdc(WorkerType::Apply, 100.into());

    let task = monitor.spawn_replication_lag_metrics_task();
    let (_connection, _) =
        tokio::time::timeout(Duration::from_secs(1), listener.accept()).await.unwrap().unwrap();

    task.abort();

    assert!(
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .unwrap()
            .unwrap_err()
            .is_cancelled()
    );
    assert_eq!(Arc::strong_count(&registration.inner), 1);
}

/// A failed source poll replaces previous distances with unavailable
/// values.
#[test]
fn failed_samples_clear_source_distances() {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let _entered = runtime.enter();
    let handle = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let monitor = test_monitor();
    monitor.emit(&[], Some(&etl_postgres::lag::PipelineLagMetrics::default()));

    let read = |name: &str| {
        handle
            .render()
            .lines()
            .find_map(|line| {
                let (series, value) = line.split_once(' ')?;
                if series.contains("worker_type=") && !series.contains("worker_type=\"apply\"") {
                    return None;
                }
                (series.starts_with(&format!("{name}{{"))).then(|| value.parse::<f64>().unwrap())
            })
            .unwrap()
    };

    for metric in [
        crate::observability::ETL_REPLICATION_WAL_LAG_BYTES,
        crate::observability::ETL_REPLICATION_RECEIVE_WAL_LAG_BYTES,
    ] {
        metrics::gauge!(metric,
            crate::observability::PIPELINE_ID_LABEL => "1",
            crate::observability::WORKER_TYPE_LABEL => "apply",
            crate::observability::REPLICATION_PATH_LABEL => "cdc")
        .set(123.0);
        assert_eq!(read(metric), 123.0);
    }

    let _progress = monitor.register_cdc(WorkerType::Apply, 100.into());
    monitor.emit(&monitor.snapshot(), None);

    assert_eq!(read(crate::observability::ETL_REPLICATION_RECEIVE_WAL_LAG_BYTES), -1.0);
    assert_eq!(read(crate::observability::ETL_REPLICATION_WAL_LAG_BYTES), -1.0);
}

/// A sampler panic completes without failing its owner and invalidates all
/// lag series instead of leaving the previous values frozen.
#[tokio::test]
async fn sampler_panic_invalidates_metrics_without_failing_owner() {
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let mut monitor = test_monitor();
    // Fail before sampling PostgreSQL, independently of source
    // availability.
    monitor.refresh_interval = Duration::ZERO;
    let names = [
        crate::observability::ETL_REPLICATION_WAL_LAG_BYTES,
        crate::observability::ETL_REPLICATION_RECEIVE_WAL_LAG_BYTES,
    ];
    for name in names {
        metrics::gauge!(name,
            crate::observability::PIPELINE_ID_LABEL => "1",
            crate::observability::WORKER_TYPE_LABEL => "apply",
            crate::observability::REPLICATION_PATH_LABEL => "cdc")
        .set(123.0);
    }

    monitor.spawn_replication_lag_metrics_task().await.unwrap();

    let rendered = metrics.render();
    for name in names {
        let series: Vec<_> =
            rendered.lines().filter(|line| line.starts_with(&format!("{name}{{"))).collect();
        assert!(!series.is_empty());
        assert!(series.iter().all(|line| line.ends_with(" -1")));
    }
}

/// Copy and CDC paths retain separate maxima and recycle the old copy
/// series.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_copy_and_cdc_lag_have_distinct_series() {
    let database = crate::test_utils::database::spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let handle = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let pipeline_id: crate::pipeline::PipelineId =
        crate::test_utils::pipeline::random_pipeline_id().into();
    let monitor =
        ReplicationLagMonitor::new(pipeline_id.clone(), &database.config, Duration::from_secs(60));
    let mut slots = Vec::new();
    let mut points = Vec::new();

    for table_id in [TableId::new(1), TableId::new(2)] {
        let name = String::try_from(
            etl_postgres::slots::EtlReplicationSlot::for_table_sync_worker(&pipeline_id, table_id),
        )
        .unwrap();
        let point: tokio_postgres::types::PgLsn = client
            .query_one(
                "select lsn from pg_create_logical_replication_slot($1, 'pgoutput')",
                &[&name],
            )
            .await
            .unwrap()
            .get(0);
        slots.push(name);
        points.push(point);

        client
            .query_one(
                "select pg_logical_emit_message(false, 'path_probe', repeat('x', 1024))",
                &[],
            )
            .await
            .unwrap();
    }

    let copy = monitor.register_copy(TableId::new(1), points[0]);
    let cdc = monitor.register_cdc(WorkerType::TableSync { table_id: TableId::new(2) }, points[1]);
    let (workers, source) =
        monitor.source_pool.sample_pipeline_lag(&pipeline_id, || monitor.snapshot()).await;
    let source = source.unwrap();
    let head = source.source_wal.decoding_lsn().unwrap();
    let read = |name: &str, path: &str| {
        handle.render().lines().find_map(|line| {
            let (series, value) = line.split_once(' ')?;
            (series.starts_with(&format!("{name}{{"))
                && series.contains("worker_type=\"table_sync\"")
                && series.contains(&format!("replication_path=\"{path}\"")))
            .then(|| value.parse::<f64>().unwrap())
        })
    };

    monitor.emit(&workers, Some(&source));

    assert!(points[1] > points[0]);
    assert_eq!(
        read("etl_replication_wal_lag_bytes", "copy"),
        Some((head - u64::from(points[0])) as f64)
    );
    assert_eq!(
        read("etl_replication_wal_lag_bytes", "cdc"),
        Some((head - u64::from(points[1])) as f64)
    );
    assert_eq!(
        read("etl_replication_receive_wal_lag_bytes", "cdc"),
        Some((head - u64::from(points[1])) as f64)
    );
    assert_eq!(read("etl_replication_receive_wal_lag_bytes", "copy"), None);

    let catching_up =
        monitor.register_cdc(WorkerType::TableSync { table_id: TableId::new(1) }, points[0]);
    drop(copy);
    monitor.emit(&monitor.snapshot(), Some(&source));

    assert_eq!(read("etl_replication_wal_lag_bytes", "copy"), Some(-1.0));
    assert_eq!(
        read("etl_replication_wal_lag_bytes", "cdc"),
        Some((head - u64::from(points[0])) as f64)
    );

    drop(catching_up);
    drop(cdc);
    monitor.emit(&monitor.snapshot(), Some(&source));

    assert_eq!(read("etl_replication_wal_lag_bytes", "cdc"), Some(-1.0));
    assert_eq!(read("etl_replication_receive_wal_lag_bytes", "cdc"), Some(-1.0));

    for name in slots {
        client.query_one("select pg_drop_replication_slot($1)", &[&name]).await.unwrap();
    }
}

/// A source connect slower than the query budget still produces known lag:
/// the sampler must not cancel a connect that is still in progress.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_sampler_reports_lag_after_slow_connect() {
    let database = crate::test_utils::database::spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    let handle = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let pipeline_id: crate::pipeline::PipelineId =
        crate::test_utils::pipeline::random_pipeline_id().into();
    let slot =
        String::try_from(etl_postgres::slots::EtlReplicationSlot::for_apply_worker(&pipeline_id))
            .unwrap();
    let point: tokio_postgres::types::PgLsn = client
        .query_one("select lsn from pg_create_logical_replication_slot($1, 'pgoutput')", &[&slot])
        .await
        .unwrap()
        .get(0);
    let connect_delay = crate::postgres::OUT_OF_BAND_QUERY_TIMEOUT + Duration::from_secs(2);
    let relay =
        crate::test_utils::source_relay::SourceRelay::start(&database.config, connect_delay).await;
    let monitor = ReplicationLagMonitor::new(
        pipeline_id.clone(),
        &relay.config(&database.config),
        Duration::from_secs(1),
    );
    let _registration = monitor.register_cdc(WorkerType::Apply, point);
    let known_lag = || {
        handle.render().lines().find_map(|line| {
            let (series, value) = line.split_once(' ')?;
            (series.starts_with("etl_replication_wal_lag_bytes{")
                && series.contains(&format!("pipeline_id=\"{pipeline_id}\""))
                && series.contains("worker_type=\"apply\"")
                && series.contains("replication_path=\"cdc\""))
            .then(|| value.parse::<f64>().unwrap())
            .filter(|value| *value >= 0.0)
        })
    };

    let sampler = monitor.spawn_replication_lag_metrics_task();

    let deadline = tokio::time::Instant::now() + connect_delay + Duration::from_secs(10);
    while known_lag().is_none() {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(sampler);
    client.query_one("select pg_drop_replication_slot($1)", &[&slot]).await.unwrap();
}

/// A changed source reference is unknown rather than a false zero.
#[test]
fn source_head_behind_captured_progress_is_unavailable() {
    let progress =
        crate::replication::lag::WorkerProgress { received: 200, safe: 150, copying: false };
    assert_eq!(progress.source_distances(300), Some((150, 100)));
    assert_eq!(progress.source_distances(200), Some((50, 0)));
    assert_eq!(progress.source_distances(199), None);
}
