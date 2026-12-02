use chrono::TimeDelta;

use super::*;

#[test]
fn operation_coverage_requires_every_requested_operation() {
    let existing = ExternalMaintenanceOperations {
        inline_flush: true,
        rewrite_data_files: true,
        ..ExternalMaintenanceOperations::default()
    };

    assert!(existing.covers(ExternalMaintenanceOperations {
        inline_flush: true,
        ..ExternalMaintenanceOperations::default()
    }));
    assert!(!existing.covers(ExternalMaintenanceOperations {
        inline_flush: true,
        expire_snapshots: true,
        ..ExternalMaintenanceOperations::default()
    }));

    let inline_flush = ExternalMaintenanceOperations {
        inline_flush: true,
        ..ExternalMaintenanceOperations::default()
    };

    assert!(inline_flush.covers(inline_flush));
    assert!(!inline_flush.covers(ExternalMaintenanceOperations {
        rewrite_data_files: true,
        cleanup_old_files: true,
        ..ExternalMaintenanceOperations::default()
    }));
}

#[test]
fn operation_merge_is_idempotent_union() {
    let existing = ExternalMaintenanceOperations {
        inline_flush: true,
        ..ExternalMaintenanceOperations::default()
    };
    let requested = ExternalMaintenanceOperations {
        rewrite_data_files: true,
        cleanup_old_files: true,
        ..ExternalMaintenanceOperations::default()
    };

    let merged = existing.merge(requested);

    assert!(merged.inline_flush);
    assert!(merged.rewrite_data_files);
    assert!(merged.cleanup_old_files);
    assert!(!merged.expire_snapshots);
}

#[test]
fn replicator_state_round_trips_kubernetes_names() {
    assert_eq!(ExternalMaintenanceReplicatorState::Running.as_str(), "Running");
    assert_eq!(
        ExternalMaintenanceReplicatorState::from("Pausing"),
        ExternalMaintenanceReplicatorState::Pausing
    );
    assert_eq!(
        ExternalMaintenanceReplicatorState::from("Quiesced"),
        ExternalMaintenanceReplicatorState::Quiesced
    );
    assert_eq!(
        ExternalMaintenanceReplicatorState::from("unknown"),
        ExternalMaintenanceReplicatorState::Running
    );

    let status = ExternalMaintenanceReplicatorStatus {
        state: ExternalMaintenanceReplicatorState::Quiesced,
        observed_run_id: None,
        quiesced_at: None,
    };
    assert_eq!(status.state_name(), "Quiesced");

    let status = ExternalMaintenanceReplicatorStatus::from_state_name("Pausing", None, None);
    assert_eq!(status.state, ExternalMaintenanceReplicatorState::Pausing);
}

#[test]
fn completed_run_cooldown_uses_last_completed_at() {
    let state = ExternalMaintenanceState {
        last_completed_at: Some(Utc::now() - TimeDelta::seconds(30)),
        ..ExternalMaintenanceState::default()
    };

    assert!(completed_run_in_cooldown_for_tests(&state, Duration::from_secs(60)));
    assert!(!completed_run_in_cooldown_for_tests(&state, Duration::from_secs(10)));
}

fn completed_run_in_cooldown_for_tests(
    state: &ExternalMaintenanceState,
    cooldown: Duration,
) -> bool {
    let Some(completed_at) = state.last_completed_at else {
        return false;
    };

    Utc::now().signed_duration_since(completed_at).to_std().is_ok_and(|elapsed| elapsed < cooldown)
}
