use super::*;

#[test]
fn postgres_policy_decodes_current_pause_and_operation_policy() {
    let policy = serde_json::json!({
        "pause": {
            "maxDurationSeconds": 900,
        },
        "operations": {
            "inlineFlushEnabled": false,
            "mergeAdjacentFilesEnabled": true,
            "rewriteDataFilesEnabled": false,
            "expireSnapshotsEnabled": true,
            "cleanupOldFilesEnabled": false,
        }
    });

    let (pause, operations) =
        serde_json::from_value::<StoredPostgresExternalMaintenancePolicy>(policy)
            .expect("current policy should decode")
            .into_parts();

    assert_eq!(pause.max_duration_seconds, 900);
    assert_eq!(
        operations,
        ExternalMaintenanceOperationPolicy {
            inline_flush_enabled: false,
            merge_adjacent_files_enabled: true,
            rewrite_data_files_enabled: false,
            expire_snapshots_enabled: true,
            cleanup_old_files_enabled: false,
        }
    );
}

#[test]
fn postgres_policy_decodes_legacy_operation_policy() {
    let policy = serde_json::json!({
        "inlineFlushEnabled": false,
        "mergeAdjacentFilesEnabled": true,
        "rewriteDataFilesEnabled": false,
        "expireSnapshotsEnabled": true,
        "cleanupOldFilesEnabled": false,
    });

    let (pause, operations) =
        serde_json::from_value::<StoredPostgresExternalMaintenancePolicy>(policy)
            .expect("legacy policy should decode")
            .into_parts();

    assert_eq!(pause, ExternalMaintenancePausePolicy::default());
    assert_eq!(
        operations,
        ExternalMaintenanceOperationPolicy {
            inline_flush_enabled: false,
            merge_adjacent_files_enabled: true,
            rewrite_data_files_enabled: false,
            expire_snapshots_enabled: true,
            cleanup_old_files_enabled: false,
        }
    );
}
