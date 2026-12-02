use std::time::Duration;

use futures::FutureExt;

use crate::{
    observability::{
        ETL_REPLICATION_SLOT_CREATION_AGE_SECONDS, ETL_REPLICATION_SLOT_CREATION_DURATION_SECONDS,
    },
    postgres::client::SlotCreationMonitor,
    replication::WorkerType,
    schema::TableId,
    task::abort_and_join,
};

/// Reads one exported series without depending on label ordering.
fn sample(rendered: &str, metric: &str, labels: &[(&str, &str)]) -> Option<f64> {
    rendered.lines().find_map(|line| {
        (line.starts_with(&format!("{metric}{{"))
            && labels.iter().all(|(key, value)| line.contains(&format!("{key}=\"{value}\""))))
        .then(|| line.rsplit_once(' ').unwrap().1.parse().unwrap())
    })
}

/// Reads an age by pipeline and bounded worker category.
fn age(rendered: &str, pipeline: &str, worker: &str) -> f64 {
    sample(
        rendered,
        ETL_REPLICATION_SLOT_CREATION_AGE_SECONDS,
        &[("pipeline_id", pipeline), ("worker_type", worker)],
    )
    .unwrap()
}

/// Pending command age survives waits, resets on cancellation and retry,
/// and stays unavailable after the sampler stops.
#[tokio::test(start_paused = true)]
async fn pending_attempt_age_tracks_cancellation_retry_and_shutdown() {
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let monitor = SlotCreationMonitor::new("41".into());
    let sampler = monitor.spawn_slot_creation_metrics_task();
    let mut command = Box::pin(async {
        let _attempt = monitor.start(WorkerType::Apply);
        std::future::pending::<()>().await;
    });
    // Poll once so cancellation drops a registered, suspended attempt.
    assert!(command.as_mut().now_or_never().is_none());
    tokio::task::yield_now().await;

    for (seconds, age_seconds) in [(15, 15.0), (1905, 1920.0)] {
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::task::yield_now().await;
        assert_eq!(age(&metrics.render(), "41", "apply"), age_seconds);
    }
    let rendered = metrics.render();
    assert_eq!(age(&rendered, "41", "table_sync"), 0.0);
    assert!(
        !rendered.contains(&format!("{ETL_REPLICATION_SLOT_CREATION_DURATION_SECONDS}_count{{"))
    );

    drop(command);
    let rendered = metrics.render();
    assert_eq!(age(&rendered, "41", "apply"), 0.0);
    assert_eq!(
        sample(
            &rendered,
            &format!("{ETL_REPLICATION_SLOT_CREATION_DURATION_SECONDS}_count"),
            &[("pipeline_id", "41"), ("worker_type", "apply"), ("outcome", "cancelled")],
        ),
        Some(1.0),
    );

    let retry = monitor.start(WorkerType::Apply);
    tokio::time::advance(Duration::from_secs(7)).await;
    tokio::task::yield_now().await;
    assert_eq!(age(&metrics.render(), "41", "apply"), 7.0);
    abort_and_join(sampler).await.unwrap();
    assert_eq!(age(&metrics.render(), "41", "apply"), -1.0);
    retry.finish(false);
    assert_eq!(age(&metrics.render(), "41", "apply"), -1.0);
    assert!(monitor.state.lock().unwrap().attempts.is_empty());
}

/// Ending one concurrent copy must preserve the oldest remaining attempt.
#[tokio::test(start_paused = true)]
async fn concurrent_attempts_are_isolated_by_worker_and_pipeline() {
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let monitor = SlotCreationMonitor::new("42".into());
    let other = SlotCreationMonitor::new("43".into());
    let task = monitor.spawn_slot_creation_metrics_task();
    let other_task = other.spawn_slot_creation_metrics_task();
    let first = monitor.start(WorkerType::TableSync { table_id: TableId(100) });
    // Identical monotonic start times must still have independent
    // identities.
    let second = monitor.start(WorkerType::TableSync { table_id: TableId(101) });
    tokio::time::advance(Duration::from_secs(10)).await;
    let third = monitor.start(WorkerType::TableSync { table_id: TableId(102) });
    let main = monitor.start(WorkerType::Apply);
    let other_attempt = other.start(WorkerType::Apply);
    tokio::time::advance(Duration::from_secs(5)).await;

    second.finish(true);
    assert_eq!(age(&metrics.render(), "42", "table_sync"), 15.0);
    first.finish(true);
    assert_eq!(age(&metrics.render(), "42", "table_sync"), 5.0);
    third.finish(true);
    assert_eq!(age(&metrics.render(), "42", "table_sync"), 0.0);
    assert_eq!(age(&metrics.render(), "42", "apply"), 5.0);
    main.finish(true);
    other_attempt.finish(true);
    let rendered = metrics.render();
    assert_eq!(age(&rendered, "42", "apply"), 0.0);
    assert_eq!(age(&rendered, "43", "apply"), 0.0);
    assert!(!rendered.contains("table_id="));
    assert!(!rendered.contains("slot_name="));

    abort_and_join(task).await.unwrap();
    abort_and_join(other_task).await.unwrap();
}

/// The first scrape includes completed samples with separate outcomes.
#[tokio::test(start_paused = true)]
async fn completions_before_first_scrape_preserve_duration_and_outcome() {
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let monitor = SlotCreationMonitor::new("44".into());
    for (seconds, outcome) in [(2, Some(true)), (3, Some(false)), (5, None)] {
        let attempt = monitor.start(WorkerType::Apply);
        tokio::time::advance(Duration::from_secs(seconds)).await;
        if let Some(succeeded) = outcome {
            attempt.finish(succeeded);
        } else {
            drop(attempt);
        }
    }

    let rendered = metrics.render();
    for (outcome, seconds) in [("success", 2.0), ("error", 3.0), ("cancelled", 5.0)] {
        let labels = [("pipeline_id", "44"), ("worker_type", "apply"), ("outcome", outcome)];
        assert_eq!(
            sample(
                &rendered,
                &format!("{ETL_REPLICATION_SLOT_CREATION_DURATION_SECONDS}_count"),
                &labels
            ),
            Some(1.0)
        );
        assert_eq!(
            sample(
                &rendered,
                &format!("{ETL_REPLICATION_SLOT_CREATION_DURATION_SECONDS}_sum"),
                &labels
            ),
            Some(seconds)
        );
    }
    assert!(monitor.state.lock().unwrap().attempts.is_empty());
}

/// Aborting an unpolled sampler also invalidates its initially idle gauge.
#[tokio::test(start_paused = true)]
async fn stopping_unpolled_sampler_marks_observation_unavailable() {
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let monitor = SlotCreationMonitor::new("46".into());
    let task = monitor.spawn_slot_creation_metrics_task();
    abort_and_join(task).await.unwrap();
    assert_eq!(age(&metrics.render(), "46", "apply"), -1.0);
    assert_eq!(age(&metrics.render(), "46", "table_sync"), -1.0);
}

/// Both real command paths record once; lookups and later commit do not.
#[tokio::test]
async fn exclusive_postgres_commands_record_both_worker_types_and_errors() {
    use crate::{
        error::ErrorKind,
        postgres::client::PgReplicationClient,
        test_utils::{
            database::{spawn_source_database, test_table_name},
            pipeline::test_slot_name,
        },
    };

    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let database = spawn_source_database().await;
    let table_id = database
        .create_table(test_table_name("slot_metrics"), false, &[("id", "bigint primary key")])
        .await
        .unwrap();
    let monitor = SlotCreationMonitor::new("47".into());
    let task = monitor.spawn_slot_creation_metrics_task();
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    client.set_slot_creation_monitor(monitor.clone());
    let main_slot = test_slot_name("metrics_main");
    client.create_slot(&main_slot, &Default::default()).await.unwrap();
    client.get_slot(&main_slot).await.unwrap();
    let error = client.create_slot(&main_slot, &Default::default()).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ReplicationSlotAlreadyExists);

    let copy_slot = test_slot_name("metrics_copy");
    let (transaction, _) =
        client.create_table_copy_slot(&copy_slot, table_id, &Default::default()).await.unwrap();
    transaction.commit().await.unwrap();
    let rendered = metrics.render();
    for (worker, outcome) in [("apply", "success"), ("apply", "error"), ("table_sync", "success")] {
        assert_eq!(
            sample(
                &rendered,
                &format!("{ETL_REPLICATION_SLOT_CREATION_DURATION_SECONDS}_count"),
                &[("pipeline_id", "47"), ("worker_type", worker), ("outcome", outcome)],
            ),
            Some(1.0),
        );
        assert_eq!(age(&rendered, "47", worker), 0.0);
    }
    client.delete_slot_if_exists(&copy_slot).await.unwrap();
    client.delete_slot_if_exists(&main_slot).await.unwrap();
    abort_and_join(task).await.unwrap();
}
