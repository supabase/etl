//! Fault injection primitives for destination test wrappers.
//!
//! Destinations report through two channels: the method return value (dispatch)
//! and the async result handle (completion). Faults target either channel:
//! [`FaultAction::Reject`] refuses work before the inner destination runs,
//! while the response actions let the inner destination run and then fail,
//! hold, or delay what the apply loop observes. Faults are queued FIFO per
//! operation and consumed one per call; an empty queue means fully transparent
//! behavior.

use std::{
    collections::{HashMap, VecDeque},
    sync::Arc,
    time::Duration,
};

use tokio::{
    sync::{Mutex, oneshot, watch},
    time::{sleep, timeout},
};

use crate::{
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
    test_utils::notify::DEFAULT_NOTIFY_TIMEOUT,
};

/// Destination operation a fault applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FaultyOp {
    /// The `startup` hook during pipeline startup.
    Startup,
    /// The `drop_table_for_copy` call before a table copy restarts.
    DropTableForCopy,
    /// The `write_table_rows` calls of the initial table copy.
    WriteTableRows,
    /// The `write_events` calls of streaming replication.
    WriteEvents,
    /// The `shutdown` call at pipeline shutdown.
    Shutdown,
}

/// Error details injected by a fault, materialized at fire time.
#[derive(Debug, Clone)]
pub struct InjectedError {
    kind: ErrorKind,
    message: String,
}

impl InjectedError {
    /// Creates injected error details with the given kind and message.
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self { kind, message: message.into() }
    }

    /// Builds the [`EtlError`] this injection fires with.
    pub fn to_etl_error(&self) -> EtlError {
        etl_error!(self.kind, "Injected destination fault", self.message.clone())
    }
}

/// Scripted fault behavior, consumed FIFO per operation.
#[derive(Debug)]
pub enum FaultAction {
    /// The destination refuses the work; the method returns `Err` and the inner
    /// destination never runs.
    Reject(InjectedError),
    /// The inner destination does the work, then reports failure.
    ///
    /// This models the lost-response ambiguity: the destination applied the
    /// write but the apply loop observes a failure.
    FailAfterWrite(InjectedError),
    /// The inner destination does the work, then never answers until the paired
    /// [`HoldHandle`] releases the response.
    HoldResponse(HoldGate),
    /// The inner destination does the work; its response is delayed by the
    /// duration and then passes through unchanged.
    RespondSlowly(Duration),
}

impl FaultAction {
    /// Creates a rejection with the given error kind and message.
    pub fn reject(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self::Reject(InjectedError::new(kind, message))
    }

    /// Creates a failure reported after the work with the given error kind and
    /// message.
    pub fn fail_after_write(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self::FailAfterWrite(InjectedError::new(kind, message))
    }

    /// Creates a hold action and the handle that releases it.
    ///
    /// Unlike [`FaultAction::RespondSlowly`], a hold is indefinite and
    /// test-controlled: the handle observes when the operation is held and
    /// chooses the outcome on release.
    pub fn hold() -> (Self, HoldHandle) {
        let (reached_tx, reached_rx) = watch::channel(false);
        let (release_tx, release_rx) = oneshot::channel();

        let action = Self::HoldResponse(HoldGate { reached_tx, release_rx });
        let handle = HoldHandle { reached_rx: Mutex::new(reached_rx), release_tx };

        (action, handle)
    }
}

/// Release decision sent from a [`HoldHandle`] to its [`HoldGate`].
#[derive(Debug)]
enum Release {
    Ok,
    Err(InjectedError),
}

/// Wrapper-side half of a hold: blocks an async result until released.
#[derive(Debug)]
pub struct HoldGate {
    reached_tx: watch::Sender<bool>,
    release_rx: oneshot::Receiver<Release>,
}

impl HoldGate {
    /// Holds `inner_result` until the paired handle releases it.
    ///
    /// On [`HoldHandle::release_ok`] the inner destination's captured result
    /// passes through unchanged, preserving its genuine write status. On
    /// [`HoldHandle::release_err`] the injected error replaces it. A handle
    /// dropped without releasing fails loudly instead of unblocking silently.
    pub async fn apply<T>(self, inner_result: EtlResult<T>) -> EtlResult<T> {
        let _ = self.reached_tx.send(true);

        match self.release_rx.await {
            Ok(Release::Ok) => inner_result,
            Ok(Release::Err(injected)) => Err(injected.to_etl_error()),
            Err(_) => Err(etl_error!(
                ErrorKind::InvalidState,
                "Fault hold handle dropped without release",
                "A HoldHandle was dropped before release_ok or release_err was called"
            )),
        }
    }
}

/// Test-side half of a hold: observes and releases a held async result.
#[derive(Debug)]
pub struct HoldHandle {
    reached_rx: Mutex<watch::Receiver<bool>>,
    release_tx: oneshot::Sender<Release>,
}

impl HoldHandle {
    /// Waits until the held operation has completed on the inner destination
    /// and its result is being withheld.
    ///
    /// # Panics
    ///
    /// Panics after [`DEFAULT_NOTIFY_TIMEOUT`] if the hold point is never
    /// reached, mirroring [`crate::test_utils::notify::TimedNotify`].
    pub async fn wait_reached(&self) {
        let mut reached_rx = self.reached_rx.lock().await;

        timeout(DEFAULT_NOTIFY_TIMEOUT, reached_rx.wait_for(|reached| *reached))
            .await
            .expect("timed out waiting for a held destination operation to be reached")
            .expect("hold gate dropped before the hold point was reached");
    }

    /// Releases the held result, passing the inner destination's captured
    /// result through unchanged.
    pub fn release_ok(self) {
        let _ = self.release_tx.send(Release::Ok);
    }

    /// Releases the held result, replacing it with an injected error.
    pub fn release_err(self, kind: ErrorKind, message: impl Into<String>) {
        let _ = self.release_tx.send(Release::Err(InjectedError::new(kind, message)));
    }
}

/// Applies a consumed fault to an operation's response.
///
/// [`FaultAction::Reject`] is normally handled before the inner destination
/// runs; if it reaches the response phase it fails the response defensively.
pub async fn apply_response_fault<T>(
    fault: Option<FaultAction>,
    inner_result: EtlResult<T>,
) -> EtlResult<T> {
    match fault {
        None => inner_result,
        Some(FaultAction::Reject(injected) | FaultAction::FailAfterWrite(injected)) => {
            Err(injected.to_etl_error())
        }
        Some(FaultAction::HoldResponse(gate)) => gate.apply(inner_result).await,
        Some(FaultAction::RespondSlowly(duration)) => {
            sleep(duration).await;
            inner_result
        }
    }
}

/// Per-operation FIFO queues of scripted faults.
///
/// Cloning shares the underlying queues, so a clone held by a test scripts
/// faults for the wrapper that owns the original.
#[derive(Debug, Clone)]
pub struct FaultInjector {
    queues: Arc<Mutex<HashMap<FaultyOp, VecDeque<FaultAction>>>>,
}

impl FaultInjector {
    /// Creates an injector with no scripted faults.
    pub fn new() -> Self {
        Self { queues: Arc::new(Mutex::new(HashMap::new())) }
    }

    /// Queues a fault for the next unconsumed call of the operation.
    pub async fn inject(&self, op: FaultyOp, action: FaultAction) {
        let mut queues = self.queues.lock().await;
        queues.entry(op).or_default().push_back(action);
    }

    /// Consumes the next queued fault for the operation, if any.
    pub async fn next(&self, op: FaultyOp) -> Option<FaultAction> {
        let mut queues = self.queues.lock().await;
        queues.get_mut(&op)?.pop_front()
    }
}

impl Default for FaultInjector {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "faults_test.rs"]
mod tests;
