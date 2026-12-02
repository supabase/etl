use axum::{
    Json, Router,
    http::StatusCode,
    routing::{get, patch},
};
use serde_json::json;

use super::*;

const RESOURCE: &str =
    "/apis/etl.supabase.com/v1alpha1/namespaces/default/ducklakemaintenances/test";

fn test_store(service: Router) -> KubernetesExternalMaintenanceStore {
    let api = ducklake_maintenance_api_resource();

    KubernetesExternalMaintenanceStore {
        api: Api::namespaced_with(Client::new(service, "default"), "default", &api),
        name: "test".into(),
        timeout: Duration::from_secs(5),
    }
}

fn flush_request() -> ExternalMaintenanceOperationRequest {
    ExternalMaintenanceOperationRequest {
        operations: ExternalMaintenanceOperations { inline_flush: true, ..Default::default() },
        inline_flush_min_inlined_bytes: Some(128),
        rewrite_data_files_min_active_data_files: Some(32),
        requested_at: Utc::now(),
    }
}

#[tokio::test]
async fn concurrent_admission_defers_the_merged_request_until_the_next_poll() {
    let service = Router::new()
        .route(
            RESOURCE,
            get(|| async {
                Json(json!({
                    "apiVersion": "etl.supabase.com/v1alpha1",
                    "kind": "DuckLakeMaintenance",
                    "metadata": {"name": "test", "resourceVersion": "41"},
                    "status": {"operationRequests": {
                        "rewriteDataFiles": true, "rewriteDataFilesMinActiveDataFiles": 9
                    }}
                }))
            }),
        )
        .route(
            &format!("{RESOURCE}/status"),
            patch(|Json(body): Json<Value>| async move {
                assert_eq!(body["metadata"]["resourceVersion"], "41");

                let operations = &body["status"]["operationRequests"];
                assert_eq!(operations["inlineFlush"], true);
                assert_eq!(operations["inlineFlushMinInlinedBytes"], 128);
                assert_eq!(operations["rewriteDataFiles"], true);
                assert!(operations.get("rewriteDataFilesMinActiveDataFiles").is_none());

                // Admission won the race with this write.
                (
                    StatusCode::CONFLICT,
                    Json(json!({
                        "kind": "Status", "apiVersion": "v1", "status": "Failure",
                        "message": "resource version changed", "reason": "Conflict", "code": 409
                    })),
                )
            }),
        );

    let outcome = test_store(service).request_operations(flush_request()).await.unwrap();

    assert_eq!(outcome, ExternalMaintenanceRequestOutcome::StateChanged);
}

#[tokio::test]
async fn retry_after_an_unconfirmed_write_respects_the_current_state() {
    use ExternalMaintenanceRequestOutcome::{AlreadyCovered, RejectedActiveRun};

    for (status, expected) in [
        (json!({"operationRequests": {"inlineFlush": true}}), AlreadyCovered),
        (json!({"activeRun": {"runId": "run-1"}}), RejectedActiveRun),
    ] {
        // The previous PATCH lost its response. Only a GET is allowed on
        // retry.
        let service = Router::new().route(
            RESOURCE,
            get(move || async move {
                Json(json!({
                    "metadata": {"name": "test", "resourceVersion": "42"},
                    "status": status,
                }))
            }),
        );

        let outcome = test_store(service).request_operations(flush_request()).await.unwrap();

        assert_eq!(outcome, expected);
    }
}

#[test]
fn operation_policy_defaults_expire_snapshots_enabled() {
    let resource: DynamicObject = serde_json::from_value(json!({
        "apiVersion": "etl.supabase.com/v1alpha1",
        "kind": "DuckLakeMaintenance",
        "metadata": {
            "name": "pipeline-maintenance"
        },
        "spec": {
            "operations": {
                "inlineFlush": {},
                "rewriteDataFiles": {}
            }
        }
    }))
    .unwrap();

    let policy = operation_policy(&resource);

    assert!(policy.inline_flush_enabled);
    assert!(policy.rewrite_data_files_enabled);
    assert!(policy.expire_snapshots_enabled);
}

#[test]
fn pause_policy_reads_spec_max_duration_seconds() {
    let resource: DynamicObject = serde_json::from_value(json!({
        "apiVersion": "etl.supabase.com/v1alpha1",
        "kind": "DuckLakeMaintenance",
        "metadata": {
            "name": "pipeline-maintenance"
        },
        "spec": {
            "pause": {
                "maxDurationSeconds": 900
            }
        }
    }))
    .unwrap();

    assert_eq!(pause_policy(&resource).max_duration_seconds, 900);
}

#[test]
fn active_run_reads_nested_operations() {
    let resource: DynamicObject = serde_json::from_value(json!({
        "apiVersion": "etl.supabase.com/v1alpha1",
        "kind": "DuckLakeMaintenance",
        "metadata": {
            "name": "pipeline-maintenance"
        },
        "status": {
            "activeRun": {
                "runId": "run-1",
                "startedAt": "2026-05-12T12:00:00Z",
                "operations": {
                    "inlineFlush": true,
                    "expireSnapshots": true
                }
            }
        }
    }))
    .unwrap();

    let run = active_run(&resource).expect("expected active run");

    assert_eq!(run.run_id, "run-1");
    assert!(run.operations.inline_flush);
    assert!(run.operations.expire_snapshots);
    assert!(!run.operations.rewrite_data_files);
}
