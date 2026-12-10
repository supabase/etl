//! Fault injection utilities for testing error scenarios.
//!
//! Provides configurable failpoints that can trigger specific error conditions
//! during testing. Failpoints support different retry policies to test error
//! handling and recovery behavior.

use fail::fail_point;

use crate::{
    bail,
    error::{ErrorKind, EtlResult},
    replication::state::TableStateType,
};

pub const START_TABLE_SYNC_BEFORE_DATA_SYNC_SLOT_CREATION_FP: &str =
    "start_table_sync.before_data_sync_slot_creation_fp";
pub const START_TABLE_SYNC_DURING_DATA_SYNC_FP: &str = "start_table_sync.during_data_sync_fp";
pub const START_TABLE_SYNC_AFTER_FINISHED_COPY_FP: &str = "start_table_sync.after_finished_copy_fp";
pub const TABLE_SYNC_WORKER_BEFORE_STREAMING_FP: &str = "table_sync_worker.before_streaming_fp";
/// Reports an error after storing `SyncDone` and before publishing it in
/// memory.
pub const TABLE_SYNC_WORKER_AFTER_STORING_SYNC_DONE_FP: &str =
    "table_sync_worker.after_storing_sync_done_fp";
pub const SEND_STATUS_UPDATE_FP: &str = "send_status_update_fp";
pub const STORE_REPLICATION_CHECKPOINT_FP: &str = "store_replication_checkpoint_fp";
pub const APPLY_LOOP_AFTER_EVENT_BATCH_DISPATCH_FP: &str =
    "apply_loop.after_event_batch_dispatch_fp";
/// Ages accepted debt to exercise durability expiry without sleeping.
pub const APPLY_LOOP_EXPIRE_DURABILITY_FP: &str = "apply_loop.expire_durability_fp";
/// Suspends source intake while leaving timers and destination results
/// pollable.
pub const APPLY_LOOP_PAUSE_INTAKE_FP: &str = "apply_loop.pause_intake_fp";

/// Reports an error after committing a table-sync checkpoint deletion, before
/// updating the cache.
pub const STORE_AFTER_TABLE_SYNC_CHECKPOINT_DELETE_COMMIT_FP: &str =
    "store.after_table_sync_checkpoint_delete_commit";

/// Names the hook for a table-state write after commit and before cache update.
/// Returning an error models a lost commit reply for the selected state.
pub fn table_state_commit_failpoint(state_type: TableStateType) -> String {
    format!("store.after_table_state_commit.{state_type}")
}

/// Executes a configurable failpoint for testing error scenarios.
///
/// When the failpoint is active, and it's set to return an error, this function
/// generates an [`crate::error::EtlError`] with the specified retry policy. The
/// retry behavior can be controlled through the failpoint parameter:
///
/// - `"no_retry"` - Creates an error that should not be retried
/// - `"manual_retry"` - Creates an error requiring manual intervention
/// - `"timed_retry"` - Creates an error that can be automatically retried
/// - Any other value defaults to `"no_retry"`
///
/// Returns `Ok(())` when the failpoint is inactive, allowing normal execution.
pub fn etl_fail_point(name: &str) -> EtlResult<()> {
    fail_point!(name, |parameter| {
        let mut error_kind = ErrorKind::WithNoRetry;
        if let Some(parameter) = parameter {
            error_kind = match parameter.as_str() {
                "manual_retry" => ErrorKind::WithManualRetry,
                "timed_retry" => ErrorKind::WithTimedRetry,
                _ => ErrorKind::WithNoRetry,
            }
        }

        bail!(
            error_kind,
            "Failpoint triggered an error",
            format!("Failpoint '{}' returned an error", name)
        );
    });

    Ok(())
}

/// Returns `true` if a specific failpoint is active, `false` otherwise.
///
/// A failpoint is considered active if it throws an error.
pub fn etl_fail_point_active(name: &str) -> bool {
    etl_fail_point(name).is_err()
}

/// Returns whether a failpoint applies to the supplied parameter.
///
/// A failpoint configured without a return value applies universally. A
/// failpoint configured with `return(value)` applies only when `value` matches
/// `parameter`.
pub fn etl_fail_point_active_for_parameter(name: &str, parameter: &str) -> bool {
    fail::eval(name, |configured| configured.as_deref().is_none_or(|value| value == parameter))
        .unwrap_or(false)
}
