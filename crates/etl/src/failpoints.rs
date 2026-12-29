//! Fault injection for ETL tests.
//!
//! Names use `component.effect` in snake case. Hooks named `before_*` or
//! `after_*` identify where the configured action runs. Apply-loop failpoints
//! that take a worker parameter accept `apply` or `table_sync` to target one
//! worker type.

use fail::fail_point;

use crate::{
    bail,
    error::{ErrorKind, EtlResult},
};

// Table sync.

/// Fails the initial copy after persisting `DataSync` and before creating its
/// slot.
pub const TABLE_SYNC_BEFORE_SLOT_CREATION_FP: &str = "table_sync.before_slot_creation";

/// Fails the initial copy after the destination acknowledges a copy batch.
pub const TABLE_SYNC_AFTER_COPY_BATCH_FP: &str = "table_sync.after_copy_batch";

/// Runs the configured action after persisting `FinishedCopy`, before catchup
/// begins.
pub const TABLE_SYNC_AFTER_FINISHED_COPY_FP: &str = "table_sync.after_finished_copy";

/// Fails table sync after Apply has entered `Catchup` and before streaming
/// starts.
pub const TABLE_SYNC_BEFORE_CATCHUP_STREAM_FP: &str = "table_sync.before_catchup_stream";

/// Runs after storing `SyncDone` and before publishing it to Apply.
pub const TABLE_SYNC_AFTER_SYNC_DONE_WRITE_FP: &str = "table_sync.after_sync_done_write";

/// Runs after the catchup apply loop completes and before the worker checks
/// the handoff and drops its slot.
pub const TABLE_SYNC_BEFORE_CLEANUP_FP: &str = "table_sync.before_cleanup";

// Apply loop.

/// Fails the selected worker with a timed retry after dispatching a destination
/// batch and before processing its result.
pub const APPLY_LOOP_FAIL_AFTER_BATCH_DISPATCH_FP: &str = "apply_loop.fail_after_batch_dispatch";

/// Ages the selected worker's accepted writes past the durability deadline.
pub const APPLY_LOOP_EXPIRE_DURABILITY_FP: &str = "apply_loop.expire_durability";

/// Suspends source intake while timers and destination results remain pollable.
pub const APPLY_LOOP_PAUSE_INTAKE_FP: &str = "apply_loop.pause_intake";

/// Returns the selected worker's candidate checkpoint without persisting it.
pub const APPLY_LOOP_SKIP_CHECKPOINT_FP: &str = "apply_loop.skip_checkpoint";

// PostgreSQL replication feedback.

/// Suppresses a status update before sending it to the source.
pub const FEEDBACK_SKIP_STATUS_UPDATE_FP: &str = "feedback.skip_status_update";

/// Runs the configured action and turns a `return` into an ETL error.
///
/// Use `return(manual_retry)` or `return(timed_retry)` to select the retry
/// policy. A bare `return` and other values produce a no-retry error.
pub fn etl_fail_point(name: &str) -> EtlResult<()> {
    fail_point!(name, |parameter| {
        let error_kind = match parameter.as_deref() {
            Some("manual_retry") => ErrorKind::WithManualRetry,
            Some("timed_retry") => ErrorKind::WithTimedRetry,
            _ => ErrorKind::WithNoRetry,
        };

        bail!(
            error_kind,
            "Failpoint triggered an error",
            format!("Failpoint '{}' returned an error", name)
        );
    });

    Ok(())
}

/// Runs the configured action and returns whether it requested an error.
pub fn etl_fail_point_active(name: &str) -> bool {
    etl_fail_point(name).is_err()
}

/// Runs the configured action and checks whether its return targets this
/// parameter.
///
/// A bare `return` matches all parameters. A `return(value)` matches the
/// supplied parameter, and evaluating it consumes a hit even if it differs.
pub fn etl_fail_point_active_for_parameter(name: &str, parameter: &str) -> bool {
    fail::eval(name, |configured| configured.as_deref().is_none_or(|value| value == parameter))
        .unwrap_or(false)
}
