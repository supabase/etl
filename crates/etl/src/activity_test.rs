use std::time::{Duration, Instant};

use crate::activity::{ActivityKind, ActivityRegistration, ActivityRegistry, snapshot};

/// Each operation starts fresh and only its own pings advance its
/// timestamp.
#[test]
fn observations_start_at_registration_and_track_each_worker_independently() {
    let now = Instant::now();
    let first_started_at = now - Duration::from_secs(10);
    let second_started_at = now - Duration::from_secs(5);
    let mut registry = ActivityRegistry::default();
    let (_, handle) = registry.register(ActivityKind::InitialTableCopy, first_started_at);
    registry.register(ActivityKind::InitialTableCopy, second_started_at);
    let entries = registry.snapshot();
    assert_eq!(entries[0].last_observed_at(), first_started_at);
    assert_eq!(entries[0].inactive_for(now), Duration::from_secs(10));
    assert_eq!(entries[1].inactive_for(now), Duration::from_secs(5));

    let before_ping = Instant::now();
    handle.ping();
    let after_ping = Instant::now();
    let entries = registry.snapshot();
    assert!(entries[0].last_observed_at() >= before_ping);
    assert!(entries[0].last_observed_at() <= after_ping);
    assert_eq!(entries[1].last_observed_at(), second_started_at);
}

/// Suspending one loop ignores cloned pings, preserves other observations,
/// and resets its window on resumption.
#[test]
fn catchup_wait_is_exempt_without_hiding_other_workers() {
    let now = Instant::now();
    let kind = ActivityKind::WalApply { wal_sender_timeout: Duration::from_secs(60) };
    let mut registry = ActivityRegistry::default();
    let (_, main) = registry.register(kind, now - Duration::from_secs(600));
    registry.register(kind, now - Duration::from_secs(600));
    let cloned_handle = main.clone();
    let waiting = main.suspend();
    cloned_handle.ping();
    let entries = registry.snapshot();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].inactive_for(now), Duration::from_secs(600));

    let before_resume = Instant::now();
    drop(waiting);
    let entries = registry.snapshot();
    assert_eq!(entries.len(), 2);
    assert!(entries[0].last_observed_at() >= before_resume);
    assert!(entries[0].last_observed_at() <= Instant::now());
    assert_eq!(entries[1].inactive_for(now), Duration::from_secs(600));
}

/// Handles can record observations but cannot retain completed
/// registrations.
#[test]
fn handles_do_not_keep_completed_work_registered() {
    let registration = ActivityRegistration::register(ActivityKind::InitialTableCopy);
    assert_eq!(snapshot().len(), 1);
    let handle = registration.handle();
    drop(registration);
    handle.ping();
    assert!(snapshot().is_empty());
}
