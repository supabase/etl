//! Shared registration and teardown for background tasks.

use std::{future::Future, sync::Arc};

use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::{error::EtlResult, task::TaskGroup};

/// Reap completed tasks once the tracked set grows past this threshold.
///
/// A value of 32 keeps memory bounded while avoiding a lock-and-reap pass for
/// every single spawn.
const TASK_REAP_THRESHOLD: usize = 32;

/// Shared handle used to manage spawned background tasks.
///
/// Dropping the last owner requests abort of registered tasks. Tasks capturing
/// the registry, including through destination clones, create ownership cycles
/// that require explicit shutdown. Some built-in destinations retain such
/// cycles.
///
/// A failed operation discards the tracked group and requests cancellation.
/// Reusing the registry does not wait for previously discarded tasks to stop;
/// resource reuse must account for cancellation and any native or remote work.
#[derive(Debug, Clone, Default)]
pub struct TaskRegistry {
    inner: Arc<Mutex<TaskGroup<()>>>,
}

/// Exclusive task-registration boundary retained after a [`TaskRegistry`]
/// drains.
///
/// While this guard is alive, calls that access the same task registry wait for
/// it to be dropped. Dropping the guard restores access without aborting any
/// task.
#[must_use = "dropping this guard allows new tasks to register"]
#[derive(Debug)]
pub struct TaskRegistryDrainGuard {
    /// Retained lock for the task registry.
    _guard: OwnedMutexGuard<TaskGroup<()>>,
}

impl TaskRegistry {
    /// Creates a new task set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Spawns a new tracked background task.
    ///
    /// # Panics
    ///
    /// Panics when polled outside a Tokio runtime.
    pub async fn spawn<Fut>(&self, task: Fut)
    where
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut inner = self.inner.lock().await;

        inner.spawn(async move {
            task.await;

            Ok(())
        });
    }

    /// Constructs and spawns a tracked background task after registration is
    /// admitted.
    ///
    /// Unlike [`Self::spawn`], this method does not retain the constructed task
    /// future while waiting for access to the registry. The factory runs
    /// synchronously while the registry is locked and should only construct the
    /// returned future. This keeps large task futures out of callers' async
    /// state while they wait for registration.
    ///
    /// Use [`Self::spawn`] when the future is already constructed. Capturing an
    /// existing future in the factory does not provide this size benefit.
    ///
    /// # Panics
    ///
    /// Panics when polled outside a Tokio runtime or if the factory panics.
    pub async fn spawn_with<F, Fut>(&self, task_factory: F)
    where
        F: FnOnce() -> Fut + Send,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut inner = self.inner.lock().await;
        let task = task_factory();

        inner.spawn(async move {
            task.await;

            Ok(())
        });
    }

    /// Reaps completed tasks once enough of them may have accumulated to
    /// justify the lock.
    pub async fn try_reap(&self) -> EtlResult<()> {
        let mut inner = self.inner.lock().await;
        if inner.len() <= TASK_REAP_THRESHOLD {
            return Ok(());
        }

        inner.try_reap()
    }

    /// Waits for tracked tasks and retains exclusive access to the registry.
    ///
    /// The returned guard blocks registration and other registry operations
    /// while the caller changes resources used by tasks. Both the tasks being
    /// drained and the guard holder must avoid awaiting registry access, which
    /// would deadlock.
    ///
    /// A panic or unexpected cancellation returns an error without a guard and
    /// drops remaining tasks to request abort without waiting. No timeout is
    /// imposed. Cancelling this method releases the lock but leaves unfinished
    /// tasks tracked, including any cancellation already requested.
    pub async fn drain(&self) -> EtlResult<TaskRegistryDrainGuard> {
        let mut inner = Arc::clone(&self.inner).lock_owned().await;

        inner.wait().await?;

        Ok(TaskRegistryDrainGuard { _guard: inner })
    }

    /// Aborts and reaps all remaining tasks during shutdown.
    ///
    /// The caller must stop producers first. The registry stays locked until
    /// every task is reaped or a failure is observed, then admits submissions
    /// again. Requested cancellations are silently accepted. A panic returns
    /// immediately and drops the remaining tasks without awaiting them.
    pub async fn shutdown(&self) -> EtlResult<()> {
        let mut inner = self.inner.lock().await;

        inner.shutdown().await
    }
}

#[cfg(test)]
#[path = "registry_test.rs"]
mod tests;
