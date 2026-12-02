use std::time::Duration;

use crate::{replication::DurabilityMonitor, task::abort_and_join};

/// Reads the age actually exported by the independent task.
fn exported_age(rendered: &str) -> f64 {
    rendered
        .lines()
        .find(|line| {
            line.starts_with("etl_destination_durability_age_seconds{")
                && line.contains("pipeline_id=\"42\"")
        })
        .unwrap()
        .split_whitespace()
        .last()
        .unwrap()
        .parse()
        .unwrap()
}

/// Withheld confirmation cannot freeze sampling, including past alert
/// thresholds.
#[tokio::test(start_paused = true)]
async fn pending_confirmation_exports_increasing_age() {
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let monitor = DurabilityMonitor::new("42".into());
    let task = monitor.spawn_durability_metrics_task();
    monitor.begin_attempt();
    tokio::task::yield_now().await;
    assert_eq!(exported_age(&metrics.render()), 0.0);
    monitor.dispatched(100.into());

    // Neither an Accepted response nor a source heartbeat touches this
    // state.
    for seconds in [301, 1201] {
        tokio::time::advance(Duration::from_secs(seconds)).await;
        tokio::task::yield_now().await;
        assert!(exported_age(&metrics.render()) >= seconds as f64);
    }
    monitor.confirmed(Some(100.into()));
    assert_eq!(exported_age(&metrics.render()), 0.0);
    tokio::time::advance(Duration::from_secs(1800)).await;
    tokio::task::yield_now().await;
    assert_eq!(exported_age(&metrics.render()), 0.0);
    abort_and_join(task).await.unwrap();
    assert_eq!(exported_age(&metrics.render()), -1.0);
}

/// Additional writes retain the first dispatch; replay must cover prior
/// work.
#[tokio::test(start_paused = true)]
async fn retry_preserves_age_until_durable_replay_covers_prior_dispatch() {
    let monitor = DurabilityMonitor::new("43".into());
    monitor.begin_attempt();
    monitor.dispatched(100.into());
    tokio::time::advance(Duration::from_secs(60)).await;
    monitor.dispatched(200.into());
    monitor.begin_attempt();
    monitor.dispatched(100.into());
    monitor.confirmed(Some(100.into()));
    monitor.confirmed(None);
    assert_eq!(monitor.state.lock().unwrap().age(), 60.0);
    tokio::time::advance(Duration::from_secs(60)).await;
    monitor.dispatched(200.into());
    monitor.confirmed(Some(200.into()));
    assert_eq!(monitor.state.lock().unwrap().age(), 0.0);
    monitor.dispatched(300.into());
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(monitor.state.lock().unwrap().age(), 5.0);
}
