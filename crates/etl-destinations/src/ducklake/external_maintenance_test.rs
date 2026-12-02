use chrono::{DateTime, TimeZone, Utc};
use etl_maintenance::ducklake::DataFileRewriteReason;
use etl_telemetry::metrics::init_metrics_handle;

use super::{
    ExpireSnapshotsRequestGate, ExternalMaintenanceOperationRequest,
    ExternalMaintenanceOperationRun, ExternalMaintenanceOperations, ExternalMaintenancePause,
    ExternalMaintenancePausePolicy, ExternalMaintenanceRun, ExternalMaintenanceState,
    OPERATION_EXPIRE_SNAPSHOTS, OPERATION_INLINE_FLUSH, OPERATION_REWRITE_DATA_FILES,
    OPERATION_UNKNOWN, active_pause_operations, bounded_active_pause_request,
    record_external_maintenance_pause_active, successful_maintenance_run,
};
use crate::ducklake::{
    external_maintenance::record_external_maintenance_triggers,
    metrics::{
        ETL_DUCKLAKE_EXTERNAL_MAINTENANCE_PAUSE_ACTIVE,
        ETL_DUCKLAKE_EXTERNAL_MAINTENANCE_TRIGGERED_TOTAL, register_metrics,
    },
};

fn state_with_expire_snapshots_completed_at(
    completed_at: DateTime<Utc>,
) -> ExternalMaintenanceState {
    let mut state = ExternalMaintenanceState::present();
    state.last_successful_operations.expire_snapshots =
        Some(ExternalMaintenanceOperationRun { run_id: Some("run-1".to_owned()), completed_at });
    state
}

fn operation_request(
    operations: ExternalMaintenanceOperations,
) -> ExternalMaintenanceOperationRequest {
    ExternalMaintenanceOperationRequest {
        operations,
        inline_flush_min_inlined_bytes: Some(10_000_000),
        rewrite_data_files_min_active_data_files: Some(40),
        requested_at: Utc::now(),
    }
}

fn pause_active_gauge_value(rendered: &str, operation: &str) -> Option<f64> {
    let label = format!("operation=\"{operation}\"");
    rendered.lines().find_map(|line| {
        if line.starts_with(ETL_DUCKLAKE_EXTERNAL_MAINTENANCE_PAUSE_ACTIVE) && line.contains(&label)
        {
            line.split_whitespace().last()?.parse::<f64>().ok()
        } else {
            None
        }
    })
}

#[test]
fn expire_snapshots_gate_initializes_from_state_once() {
    let now = Utc.with_ymd_and_hms(2026, 5, 12, 12, 0, 0).unwrap();
    let first = state_with_expire_snapshots_completed_at(now - chrono::Duration::hours(1));
    let second = state_with_expire_snapshots_completed_at(now - chrono::Duration::hours(25));
    let mut gate = ExpireSnapshotsRequestGate::default();

    gate.initialize_from_state_once(&first);
    gate.initialize_from_state_once(&second);

    assert!(gate.is_suppressed(now));
    assert!(gate.is_suppressed(now + chrono::Duration::hours(22)));
    assert!(!gate.is_suppressed(now + chrono::Duration::hours(23)));
}

#[test]
fn expire_snapshots_gate_records_local_request() {
    let now = Utc.with_ymd_and_hms(2026, 5, 12, 12, 0, 0).unwrap();
    let mut gate = ExpireSnapshotsRequestGate::default();

    gate.record_requested(now);

    assert!(gate.is_suppressed(now + chrono::Duration::hours(23)));
    assert!(!gate.is_suppressed(now + chrono::Duration::hours(24)));
}

#[tokio::test]
async fn recording_external_maintenance_pause_active_exports_gauge_value() {
    let handle = init_metrics_handle().expect("failed to initialize prometheus handle");
    register_metrics();

    let operations = ExternalMaintenanceOperations {
        inline_flush: true,
        expire_snapshots: true,
        ..ExternalMaintenanceOperations::default()
    };
    record_external_maintenance_pause_active(operations, true);
    let rendered = handle.render();
    assert_eq!(pause_active_gauge_value(&rendered, OPERATION_INLINE_FLUSH), Some(1.0));
    assert_eq!(pause_active_gauge_value(&rendered, OPERATION_EXPIRE_SNAPSHOTS), Some(1.0));
    assert_eq!(pause_active_gauge_value(&rendered, OPERATION_REWRITE_DATA_FILES), Some(0.0));
    assert_eq!(pause_active_gauge_value(&rendered, OPERATION_UNKNOWN), Some(0.0));

    record_external_maintenance_pause_active(operations, false);
    let rendered = handle.render();
    assert_eq!(pause_active_gauge_value(&rendered, OPERATION_INLINE_FLUSH), Some(0.0));
    assert_eq!(pause_active_gauge_value(&rendered, OPERATION_EXPIRE_SNAPSHOTS), Some(0.0));
}

/// Reports deletion pressure accurately without counting already pending
/// requests twice.
#[tokio::test]
async fn recording_rewrite_triggers_preserves_reason_and_deduplicates() {
    let handle = init_metrics_handle().unwrap();
    register_metrics();
    let requested = ExternalMaintenanceOperations {
        rewrite_data_files: true,
        ..ExternalMaintenanceOperations::default()
    };
    for reason in [DataFileRewriteReason::ActiveDataFiles, DataFileRewriteReason::DeletedRowRatio] {
        record_external_maintenance_triggers(
            requested,
            ExternalMaintenanceOperations::default(),
            Some(reason),
        );
        record_external_maintenance_triggers(requested, requested, Some(reason));

        let rendered = handle.render();
        let reason_label = format!("reason=\"{}\"", reason.as_str());
        let sample = rendered
            .lines()
            .find(|line| {
                line.starts_with(ETL_DUCKLAKE_EXTERNAL_MAINTENANCE_TRIGGERED_TOTAL)
                    && line.contains("operation=\"rewrite_data_files\"")
                    && line.contains(&reason_label)
            })
            .unwrap();
        assert_eq!(sample.split_whitespace().last(), Some("1"));
    }
}

#[test]
fn active_pause_operations_prefers_matching_active_run() {
    let active_operations = ExternalMaintenanceOperations {
        expire_snapshots: true,
        ..ExternalMaintenanceOperations::default()
    };
    let request_operations = ExternalMaintenanceOperations {
        inline_flush: true,
        ..ExternalMaintenanceOperations::default()
    };
    let pause = ExternalMaintenancePause {
        run_id: "run-1".to_owned(),
        requested_at: None,
        expires_at: Utc::now() + chrono::Duration::minutes(1),
    };
    let state = ExternalMaintenanceState {
        exists: true,
        active_run: Some(ExternalMaintenanceRun {
            run_id: "run-1".to_owned(),
            started_at: None,
            operations: active_operations,
        }),
        operation_request: Some(operation_request(request_operations)),
        ..ExternalMaintenanceState::default()
    };

    assert_eq!(active_pause_operations(&state, &pause), active_operations);
}

#[test]
fn active_pause_operations_uses_pending_request_when_active_run_has_no_operations() {
    let request_operations = ExternalMaintenanceOperations {
        inline_flush: true,
        rewrite_data_files: true,
        ..ExternalMaintenanceOperations::default()
    };
    let pause = ExternalMaintenancePause {
        run_id: "run-1".to_owned(),
        requested_at: None,
        expires_at: Utc::now() + chrono::Duration::minutes(1),
    };
    let state = ExternalMaintenanceState {
        exists: true,
        active_run: Some(ExternalMaintenanceRun {
            run_id: "run-1".to_owned(),
            started_at: None,
            operations: ExternalMaintenanceOperations::default(),
        }),
        operation_request: Some(operation_request(request_operations)),
        ..ExternalMaintenanceState::default()
    };

    assert_eq!(active_pause_operations(&state, &pause), request_operations);
}

#[test]
fn successful_maintenance_run_accepts_each_matching_selected_operation() {
    let quiesced_at = Utc.with_ymd_and_hms(2026, 5, 12, 12, 0, 0).unwrap();
    let successful_run = ExternalMaintenanceOperationRun {
        run_id: Some("run-1".to_owned()),
        completed_at: quiesced_at + chrono::Duration::minutes(1),
    };
    let mut state = ExternalMaintenanceState::present();
    state.last_successful_operations.inline_flush = Some(successful_run.clone());
    state.last_successful_operations.merge_adjacent_files = Some(successful_run.clone());
    state.last_successful_operations.rewrite_data_files = Some(successful_run.clone());
    state.last_successful_operations.expire_snapshots = Some(successful_run.clone());
    state.last_successful_operations.cleanup_old_files = Some(successful_run);

    let operation_cases = [
        ExternalMaintenanceOperations {
            inline_flush: true,
            ..ExternalMaintenanceOperations::default()
        },
        ExternalMaintenanceOperations {
            merge_adjacent_files: true,
            ..ExternalMaintenanceOperations::default()
        },
        ExternalMaintenanceOperations {
            rewrite_data_files: true,
            ..ExternalMaintenanceOperations::default()
        },
        ExternalMaintenanceOperations {
            expire_snapshots: true,
            ..ExternalMaintenanceOperations::default()
        },
        ExternalMaintenanceOperations {
            cleanup_old_files: true,
            ..ExternalMaintenanceOperations::default()
        },
    ];

    for operations in operation_cases {
        assert!(successful_maintenance_run(&state, "run-1", operations, quiesced_at));
        assert!(!successful_maintenance_run(&state, "run-2", operations, quiesced_at));
    }
    assert!(!successful_maintenance_run(
        &state,
        "run-1",
        ExternalMaintenanceOperations::default(),
        quiesced_at,
    ));
}

#[test]
fn successful_maintenance_run_ignores_unselected_operation_success() {
    let quiesced_at = Utc.with_ymd_and_hms(2026, 5, 12, 12, 0, 0).unwrap();
    let operations = ExternalMaintenanceOperations {
        rewrite_data_files: true,
        ..ExternalMaintenanceOperations::default()
    };
    let mut state = ExternalMaintenanceState::present();
    state.last_successful_operations.cleanup_old_files = Some(ExternalMaintenanceOperationRun {
        run_id: Some("run-1".to_owned()),
        completed_at: quiesced_at + chrono::Duration::minutes(1),
    });

    assert!(!successful_maintenance_run(&state, "run-1", operations, quiesced_at));
}

#[test]
fn bounded_active_pause_request_clamps_status_expiry_to_policy() {
    let requested_at = Utc.with_ymd_and_hms(2026, 5, 12, 12, 0, 0).unwrap();
    let now = requested_at + chrono::Duration::minutes(10);
    let state = ExternalMaintenanceState {
        pause_request: Some(ExternalMaintenancePause {
            run_id: "run-1".to_owned(),
            requested_at: Some(requested_at),
            expires_at: requested_at + chrono::Duration::hours(12),
        }),
        pause_policy: ExternalMaintenancePausePolicy { max_duration_seconds: 2700 },
        ..ExternalMaintenanceState::present()
    };

    let pause = bounded_active_pause_request(&state, now).expect("pause should be active");

    assert_eq!(pause.expires_at, requested_at + chrono::Duration::seconds(2700));
}

#[test]
fn bounded_active_pause_request_rejects_unbounded_status() {
    let requested_at = Utc.with_ymd_and_hms(2026, 5, 12, 12, 0, 0).unwrap();
    let now = requested_at + chrono::Duration::hours(1);
    let state = ExternalMaintenanceState {
        pause_request: Some(ExternalMaintenancePause {
            run_id: "run-1".to_owned(),
            requested_at: Some(requested_at),
            expires_at: requested_at + chrono::Duration::hours(12),
        }),
        pause_policy: ExternalMaintenancePausePolicy { max_duration_seconds: 2700 },
        ..ExternalMaintenanceState::present()
    };

    assert!(bounded_active_pause_request(&state, now).is_none());
}

#[test]
fn bounded_active_pause_request_rejects_missing_or_future_requested_at() {
    let now = Utc.with_ymd_and_hms(2026, 5, 12, 12, 0, 0).unwrap();
    let missing_requested_at = ExternalMaintenanceState {
        pause_request: Some(ExternalMaintenancePause {
            run_id: "run-1".to_owned(),
            requested_at: None,
            expires_at: now + chrono::Duration::hours(12),
        }),
        ..ExternalMaintenanceState::present()
    };
    let future_requested_at = ExternalMaintenanceState {
        pause_request: Some(ExternalMaintenancePause {
            run_id: "run-1".to_owned(),
            requested_at: Some(now + chrono::Duration::minutes(1)),
            expires_at: now + chrono::Duration::hours(12),
        }),
        ..ExternalMaintenanceState::present()
    };

    assert!(bounded_active_pause_request(&missing_requested_at, now).is_none());
    assert!(bounded_active_pause_request(&future_requested_at, now).is_none());
}
