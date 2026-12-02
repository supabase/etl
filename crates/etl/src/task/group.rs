//! Fallible child tasks scoped to one operation.

use std::future::Future;

use tokio::task::{AbortHandle, JoinError, JoinSet};

use crate::error::{EtlError, EtlResult};

/// Owned group of fallible tasks belonging to one operation.
///
/// Task failures retain their original kinds. Unexpected cancellation and panic
/// use [`crate::error::ErrorKind::TaskCancelled`] and
/// [`crate::error::ErrorKind::TaskPanic`]. Failure drops the remaining tasks,
/// requesting cancellation without waiting. On success, [`Self::wait`] joins
/// every child; [`Self::shutdown`] also requests cancellation before joining.
#[derive(Debug)]
pub struct TaskGroup<T: 'static> {
    /// Tasks whose results have not yet been consumed.
    tasks: JoinSet<EtlResult<T>>,
}

impl<T: 'static> TaskGroup<T> {
    /// Creates a new task group.
    pub fn new() -> Self {
        Self { tasks: JoinSet::new() }
    }

    /// Spawns one child and returns a handle for explicitly cancelling it.
    ///
    /// # Panics
    ///
    /// Panics when called outside a Tokio runtime.
    pub fn spawn<F>(&mut self, future: F) -> AbortHandle
    where
        F: Future<Output = EtlResult<T>> + Send + 'static,
        T: Send,
    {
        self.tasks.spawn(future)
    }

    /// Joins the next child, returning its failure immediately and dropping
    /// remaining tasks to request cancellation without waiting.
    pub async fn join_next(&mut self) -> Option<EtlResult<T>> {
        let result = self.tasks.join_next().await?;

        Some(self.handle_result(result))
    }

    /// Aborts and joins remaining children until the first failure.
    ///
    /// Owner-requested cancellation is silently accepted as successful cleanup.
    /// A completed error or panic returns immediately and drops the remaining
    /// tasks. Cancelling this future leaves unfinished tasks tracked with
    /// cancellation requested.
    pub async fn shutdown(&mut self) -> EtlResult<()> {
        self.tasks.abort_all();

        while let Some(result) = self.tasks.join_next().await {
            if matches!(&result, Err(error) if error.is_cancelled()) {
                continue;
            }

            self.handle_result(result)?;
        }

        Ok(())
    }

    /// Returns whether no tasks remain tracked.
    ///
    /// After a failure, cancellation of dropped tasks may still be in progress.
    pub fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    /// Returns the number of tasks awaiting collection.
    pub(super) fn len(&self) -> usize {
        self.tasks.len()
    }

    /// Reaps ready children, returning the first failure without waiting for
    /// cancellation of remaining tasks.
    pub(super) fn try_reap(&mut self) -> EtlResult<()> {
        while let Some(result) = self.tasks.try_join_next() {
            self.handle_result(result)?;
        }

        Ok(())
    }

    /// Classifies one completion and drops remaining tasks on failure.
    fn handle_result(&mut self, result: Result<EtlResult<T>, JoinError>) -> EtlResult<T> {
        let result = result.map_err(EtlError::from).and_then(std::convert::identity);

        if result.is_err() {
            // The group may remain owned by a registry after this call returns.
            // Drop its tasks now rather than waiting for the owner to
            // disappear.
            self.tasks = JoinSet::new();
        }

        result
    }
}

impl TaskGroup<()> {
    /// Waits for all children, returning the first failure immediately.
    pub async fn wait(&mut self) -> EtlResult<()> {
        while let Some(result) = self.join_next().await {
            result?;
        }

        Ok(())
    }
}

impl<T: 'static> Default for TaskGroup<T> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "group_test.rs"]
mod tests;
