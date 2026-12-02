//! Ownership and lifecycle of background work for one apply-loop invocation.

use std::future::Future;

use tokio::sync::mpsc;
use tokio_postgres::types::PgLsn;
use tokio_util::task::AbortOnDropHandle;
use tracing::warn;

use crate::{
    error::{ErrorKind, EtlResult},
    etl_error,
    postgres::FeedbackHandle,
    replication::{WorkerType, apply::tasks::schema_cleanup::SchemaCleanupRequest},
    schema::{SnapshotId, TableId},
    store::SchemaStore,
    task::abort_and_join_result,
};

mod schema_cleanup;

/// Background tasks owned by an apply loop invocation.
///
/// Feedback is required: returned errors, panics, and unexpected cancellation
/// terminate the invocation. Schema cleanup is optional: operation failures
/// and panics are logged, retaining obsolete schemas rather than stopping
/// replication. Both tasks remain owned and joined during graceful teardown.
#[derive(Debug)]
pub(super) struct ApplyLoopTasks {
    /// Independent channel handle for submitting safe replication progress.
    feedback_handle: FeedbackHandle,
    /// Sender for serialized background schema cleanup requests.
    schema_cleanup_tx: mpsc::Sender<SchemaCleanupRequest>,
    /// Optional worker that serially processes schema cleanup requests.
    schema_cleanup_task: AbortOnDropHandle<()>,
    /// Required feedback writer owned for the entire apply-loop invocation.
    feedback_sender_task: AbortOnDropHandle<EtlResult<()>>,
}

impl ApplyLoopTasks {
    /// Creates task ownership and starts background workers.
    pub(super) fn start<S, F>(
        schema_store: S,
        worker_type: WorkerType,
        feedback_handle: FeedbackHandle,
        feedback_sender_future: F,
    ) -> Self
    where
        S: SchemaStore + Send + 'static,
        F: Future<Output = EtlResult<()>> + Send + 'static,
    {
        let (schema_cleanup_tx, schema_cleanup_task) =
            schema_cleanup::spawn_schema_cleanup_task(schema_store, worker_type);

        let feedback_sender_task = AbortOnDropHandle::new(tokio::spawn(feedback_sender_future));

        Self { feedback_handle, schema_cleanup_tx, schema_cleanup_task, feedback_sender_task }
    }

    /// Queues safe feedback, failing with a retryable error if its sender
    /// stopped.
    pub(super) async fn enqueue_status_update(
        &self,
        write_lsn: PgLsn,
        flush_lsn: PgLsn,
        force: bool,
    ) -> EtlResult<()> {
        self.feedback_handle.enqueue_status_update(write_lsn, flush_lsn, force).await
    }

    /// Joins a failed feedback sender and preserves its original error.
    ///
    /// Always returns an error, terminating this apply-loop invocation. The
    /// caller must drop remaining tasks rather than entering graceful teardown
    /// after this method consumes the sender's result.
    pub(super) async fn wait_for_feedback_failure(&mut self) -> EtlResult<()> {
        self.feedback_handle.closed().await;
        (&mut self.feedback_sender_task).await??;

        Err(etl_error!(
            ErrorKind::ReplicationFeedbackUnavailable,
            "Replication feedback sender stopped unexpectedly"
        ))
    }

    /// Tries to queue a frozen cleanup boundary without blocking the apply
    /// loop.
    pub(super) fn try_queue_schema_cleanup(
        &self,
        table_id: TableId,
        retention_snapshot_id: SnapshotId,
    ) -> bool {
        schema_cleanup::try_queue(&self.schema_cleanup_tx, table_id, retention_snapshot_id)
    }

    /// Stops feedback and drains accepted best-effort schema cleanup.
    ///
    /// Feedback can stop immediately. Closing the cleanup queue
    /// lets the worker finish accepted requests before it exits. Feedback
    /// failures propagate immediately; cleanup failures are logged only.
    pub(super) async fn teardown(self) -> EtlResult<()> {
        drop(self.schema_cleanup_tx);

        // No final feedback is needed: persisted checkpoints govern replay.
        abort_and_join_result(self.feedback_sender_task).await?;
        if let Err(error) = self.schema_cleanup_task.await {
            warn!(error = %error, "failed to join optional schema cleanup task");
        }

        Ok(())
    }
}

#[cfg(test)]
#[path = "tasks_test.rs"]
mod tests;
