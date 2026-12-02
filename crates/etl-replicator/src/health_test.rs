use std::time::Duration;

use axum::http::StatusCode;
use etl::activity::ActivityKind;

use crate::{core::ReplicatorState, health::ActivityStatus};

/// A stalled operation fails health without masking other timeout policies.
#[test]
fn inactivity_boundaries_and_independent_workers() {
    let stall_timeout = Duration::from_secs(600);
    let copy = ActivityKind::InitialTableCopy;
    assert_eq!(ActivityStatus::evaluate([], stall_timeout), ActivityStatus::Unobserved);
    assert_eq!(
        ActivityStatus::evaluate([(Duration::from_secs(599), copy)], stall_timeout),
        ActivityStatus::Active
    );
    assert_eq!(
        ActivityStatus::evaluate([(Duration::ZERO, copy), (stall_timeout, copy)], stall_timeout),
        ActivityStatus::Inactive
    );
    let apply = ActivityKind::WalApply { wal_sender_timeout: Duration::from_secs(800) };
    assert_eq!(
        ActivityStatus::evaluate([(stall_timeout, apply)], stall_timeout),
        ActivityStatus::Active
    );
    assert_eq!(
        ActivityStatus::evaluate([(Duration::from_secs(800), apply)], stall_timeout),
        ActivityStatus::Inactive
    );
}

/// Lifecycle and activity jointly determine both probe responses.
#[test]
fn probes_follow_replicator_lifecycle_and_activity() {
    let ok = (StatusCode::OK, "ok");
    let initializing = (StatusCode::SERVICE_UNAVAILABLE, "initializing");
    let inactive = (StatusCode::SERVICE_UNAVAILABLE, "inactive");
    let stopping = (StatusCode::SERVICE_UNAVAILABLE, "stopping");

    for (replicator_state, activity_status, expected_live, expected_ready) in [
        (ReplicatorState::Initializing, ActivityStatus::Unobserved, ok, initializing),
        (ReplicatorState::Initializing, ActivityStatus::Active, ok, initializing),
        (ReplicatorState::Initializing, ActivityStatus::Inactive, inactive, inactive),
        (ReplicatorState::Running, ActivityStatus::Unobserved, ok, initializing),
        (ReplicatorState::Running, ActivityStatus::Active, ok, ok),
        (ReplicatorState::Running, ActivityStatus::Inactive, inactive, inactive),
        (ReplicatorState::Stopping, ActivityStatus::Unobserved, ok, stopping),
        (ReplicatorState::Stopping, ActivityStatus::Active, ok, stopping),
        (ReplicatorState::Stopping, ActivityStatus::Inactive, ok, stopping),
    ] {
        assert_eq!(activity_status.liveness(replicator_state), expected_live);
        assert_eq!(activity_status.readiness(replicator_state), expected_ready);
    }
}
