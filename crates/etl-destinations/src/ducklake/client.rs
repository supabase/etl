#[cfg(feature = "test-utils")]
use std::sync::atomic::AtomicUsize;
use std::{
    error,
    num::NonZeroU16,
    process,
    sync::{
        Arc, Mutex, PoisonError, Weak,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
    time::Duration,
};

use duckdb::Config;
use etl::{
    error::{ErrorKind, EtlError, EtlResult, Retryability},
    etl_error,
};
use etl_maintenance::ducklake::RedactedDuckDbError;
use metrics::histogram;
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, oneshot},
    time::Instant,
};
use tokio_util::task::AbortOnDropHandle;
use tracing::{info, trace, warn};

use crate::{
    ducklake::{
        config::{DuckLakeSetupPlan, DuckLakeSetupStep},
        metrics::{
            ETL_DUCKLAKE_BLOCKING_OPERATION_DURATION_SECONDS,
            ETL_DUCKLAKE_BLOCKING_SLOT_WAIT_SECONDS, ETL_DUCKLAKE_POOL_CHECKOUT_WAIT_SECONDS,
        },
    },
    retry::{ClassifiedError, classified_error},
};

/// Monotonic identifier assigned to each DuckLake connection setup attempt.
static NEXT_CONNECTION_INIT_ID: AtomicU64 = AtomicU64::new(1);
/// Monotonic identifier assigned to each timed DuckDB blocking operation.
static NEXT_DUCKDB_BLOCKING_OPERATION_ID: AtomicU64 = AtomicU64::new(1);
/// Timeout applied to foreground DuckLake work and shared-instance refresh.
pub(super) const FOREGROUND_QUERY_TIMEOUT: Duration = Duration::from_secs(3 * 60);
/// Stable log and error label for DuckDB blocking operations.
const DUCKDB_BLOCKING_OPERATION_KIND: &str = "foreground";
/// Extra time allowed for a timed-out DuckDB operation to return after
/// interrupt() has been called. If the operation is still stuck after this, the
/// process is no longer safe to keep running.
const BLOCKING_ABORT_GRACE: Duration = Duration::from_secs(30);
/// Description used when DuckLake rejects new blocking work during shutdown.
const DUCKLAKE_SHUTDOWN_REQUESTED: &str = "DuckLake shutdown requested";

/// Reason recorded for the first interrupt sent to a DuckLake connection.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DuckLakeInterruptReason {
    None = 0,
    QueryTimeout = 1,
    DestinationShutdown = 2,
    ExternalInterrupt = 4,
}

impl DuckLakeInterruptReason {
    /// Returns the stable label used in logs and error details.
    fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::QueryTimeout => "query_timeout",
            Self::DestinationShutdown => "destination_shutdown",
            Self::ExternalInterrupt => "external_interrupt",
        }
    }

    /// Converts one stored atomic value back into an interrupt reason.
    fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::QueryTimeout,
            2 => Self::DestinationShutdown,
            4 => Self::ExternalInterrupt,
            _ => Self::None,
        }
    }
}

/// Shared interrupt state for one managed DuckDB connection.
#[derive(Default)]
struct DuckLakeInterruptState {
    reason: AtomicU8,
}

impl DuckLakeInterruptState {
    /// Clears the previously recorded interrupt reason before a new query.
    fn clear(&self) {
        self.reason.store(DuckLakeInterruptReason::None as u8, Ordering::Relaxed);
    }

    /// Records the first reason that interrupted the current query.
    fn record(&self, reason: DuckLakeInterruptReason) {
        let _ = self.reason.compare_exchange(
            DuckLakeInterruptReason::None as u8,
            reason as u8,
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
    }

    /// Returns the currently recorded interrupt reason.
    fn reason(&self) -> DuckLakeInterruptReason {
        DuckLakeInterruptReason::from_u8(self.reason.load(Ordering::Relaxed))
    }
}

/// Context for one DuckDB blocking operation.
pub(super) struct DuckLakeBlockingOperationContext {
    operation_id: u64,
    operation_kind: &'static str,
    timeout: Duration,
    /// The original deadline includes admission and pool checkout waits.
    deadline: Instant,
    interrupt_state: Arc<DuckLakeInterruptState>,
}

impl DuckLakeBlockingOperationContext {
    /// Creates context for one blocking DuckDB operation.
    fn new(
        operation_id: u64,
        operation_kind: &'static str,
        timeout: Duration,
        deadline: Instant,
        interrupt_state: Arc<DuckLakeInterruptState>,
    ) -> Self {
        Self { operation_id, operation_kind, timeout, deadline, interrupt_state }
    }

    /// Returns the operation id assigned to the blocking DuckDB operation.
    pub(super) fn operation_id(&self) -> u64 {
        self.operation_id
    }

    /// Returns the stable operation-kind label.
    pub(super) fn operation_kind(&self) -> &'static str {
        self.operation_kind
    }

    /// Returns the operation timeout in milliseconds.
    pub(super) fn timeout_ms(&self) -> u64 {
        self.timeout.as_millis() as u64
    }

    /// Returns elapsed time including blocking-slot and connection waits.
    pub(super) fn elapsed_ms(&self) -> u64 {
        (Instant::now() - (self.deadline - self.timeout)).as_millis() as u64
    }

    /// Returns the unused operation budget, saturating at zero after expiry.
    pub(super) fn remaining_timeout_ms(&self) -> u64 {
        self.deadline.saturating_duration_since(Instant::now()).as_millis() as u64
    }

    /// Returns the currently recorded interrupt reason label.
    pub(super) fn interrupt_reason_label(&self) -> &'static str {
        self.interrupt_state.reason().as_str()
    }

    /// Creates a minimal context for unit tests that call batch helpers
    /// directly.
    #[cfg(test)]
    pub(super) fn for_tests() -> Self {
        Self::new(
            0,
            DUCKDB_BLOCKING_OPERATION_KIND,
            Duration::ZERO,
            Instant::now(),
            Arc::new(DuckLakeInterruptState::default()),
        )
    }
}

trait DuckDbQueryInterrupt: Send + Sync + 'static {
    fn interrupt(&self);
}

impl DuckDbQueryInterrupt for duckdb::InterruptHandle {
    fn interrupt(&self) {
        duckdb::InterruptHandle::interrupt(self);
    }
}

type DuckDbQueryInterruptHandle = Arc<dyn DuckDbQueryInterrupt>;

/// Interrupt handle registered for one managed DuckLake connection.
struct RegisteredDuckLakeInterrupt {
    handle: Arc<duckdb::InterruptHandle>,
    state: Arc<DuckLakeInterruptState>,
}

impl RegisteredDuckLakeInterrupt {
    /// Creates a registered interrupt handle for one DuckDB connection.
    fn new(handle: Arc<duckdb::InterruptHandle>) -> Self {
        Self { handle, state: Arc::new(DuckLakeInterruptState::default()) }
    }

    /// Clears the previously recorded interrupt reason before a new query.
    fn clear_reason(&self) {
        self.state.clear();
    }

    /// Returns the shared interrupt state for context passed to callers.
    fn interrupt_state(&self) -> Arc<DuckLakeInterruptState> {
        Arc::clone(&self.state)
    }

    /// Interrupts the connection and records why the interrupt was sent.
    fn interrupt_with_reason(&self, reason: DuckLakeInterruptReason) {
        self.state.record(reason);
        self.handle.interrupt();
    }
}

impl DuckDbQueryInterrupt for RegisteredDuckLakeInterrupt {
    fn interrupt(&self) {
        self.interrupt_with_reason(DuckLakeInterruptReason::QueryTimeout);
    }
}

/// Async watchdog that interrupts one timed DuckDB query when its deadline
/// expires.
pub(super) struct DuckDbQueryWatchdog {
    timed_out: Arc<AtomicBool>,
    interrupt_tx: Option<oneshot::Sender<DuckDbQueryInterruptHandle>>,
    done_tx: Option<oneshot::Sender<()>>,
    task: Option<AbortOnDropHandle<()>>,
}

impl DuckDbQueryWatchdog {
    fn spawn(deadline: Instant) -> Self {
        let timed_out = Arc::new(AtomicBool::new(false));
        let timeout_flag = Arc::clone(&timed_out);
        let (interrupt_tx, interrupt_rx) = oneshot::channel::<DuckDbQueryInterruptHandle>();
        let (done_tx, done_rx) = oneshot::channel();
        let task = AbortOnDropHandle::new(tokio::spawn(async move {
            let mut interrupt_rx = Box::pin(interrupt_rx);
            let mut done_rx = Box::pin(done_rx);
            let interrupt_handle = tokio::select! {
                biased;

                _ = &mut done_rx => return,

                result = &mut interrupt_rx => match result {
                    Ok(handle) => handle,
                    Err(_) => return,
                },

                _ = tokio::time::sleep_until(deadline) => {
                    timeout_flag.store(true, Ordering::Relaxed);
                    // If we didn't receive the interrupt_rx yet, make sure to get it to call interrupt() later
                    tokio::select! {
                        biased;

                        _ = &mut done_rx => return,

                        result = &mut interrupt_rx => match result {
                            Ok(handle) => handle,
                            Err(_) => return,
                        },
                    }
                },
            };

            if timeout_flag.load(Ordering::Relaxed) {
                interrupt_handle.interrupt();
                return;
            }

            tokio::select! {
                biased;

                _ = &mut done_rx => {}

                _ = tokio::time::sleep_until(deadline) => {
                    timeout_flag.store(true, Ordering::Relaxed);
                    interrupt_handle.interrupt();
                }
            }
        }));

        Self {
            timed_out,
            interrupt_tx: Some(interrupt_tx),
            done_tx: Some(done_tx),
            task: Some(task),
        }
    }

    fn publish_interrupt_handle(&mut self, handle: DuckDbQueryInterruptHandle) {
        self.publish_query_interrupt_handle(handle);
    }

    fn publish_query_interrupt_handle(&mut self, handle: DuckDbQueryInterruptHandle) {
        if let Some(interrupt_tx) = self.interrupt_tx.take() {
            let _ = interrupt_tx.send(handle);
        }
    }

    fn finish(&mut self) {
        if let Some(done_tx) = self.done_tx.take() {
            let _ = done_tx.send(());
        }
    }

    fn timed_out(&self) -> bool {
        self.timed_out.load(Ordering::Relaxed)
    }

    fn async_task_handle(&mut self) -> EtlResult<AbortOnDropHandle<()>> {
        self.task.take().ok_or_else(|| {
            etl_error!(
                ErrorKind::DestinationError,
                "Cannot get async task handle from watchdog: task is None"
            )
        })
    }
}

/// Shared registry of interrupt handles for live DuckLake connections.
#[derive(Default)]
pub(super) struct DuckLakeInterruptRegistry {
    handles: Mutex<Vec<Weak<RegisteredDuckLakeInterrupt>>>,
}

impl DuckLakeInterruptRegistry {
    /// Registers one live DuckLake connection interrupt handle.
    fn register(&self, handle: &Arc<RegisteredDuckLakeInterrupt>) {
        let mut handles = self.handles.lock().unwrap_or_else(PoisonError::into_inner);
        handles.retain(|registered| registered.strong_count() > 0);
        handles.push(Arc::downgrade(handle));
    }

    /// Interrupts all currently live registered DuckLake connections.
    #[cfg(test)]
    pub(super) fn interrupt_all(&self) -> usize {
        self.interrupt_all_with_reason(DuckLakeInterruptReason::ExternalInterrupt)
    }

    /// Interrupts all live connections and records one shared reason.
    fn interrupt_all_with_reason(&self, reason: DuckLakeInterruptReason) -> usize {
        let mut interrupted = 0;
        let mut handles = self.handles.lock().unwrap_or_else(PoisonError::into_inner);
        handles.retain(|handle| {
            let Some(handle) = handle.upgrade() else {
                return false;
            };
            handle.interrupt_with_reason(reason);
            interrupted += 1;
            true
        });
        interrupted
    }
}

/// Pauses native instance recreation at an acknowledged lifecycle boundary.
#[cfg(test)]
struct NativeRefreshPause {
    started: oneshot::Sender<(Arc<RegisteredDuckLakeInterrupt>, duckdb::Connection)>,
    resume: std::sync::mpsc::Receiver<()>,
}

/// Custom r2d2 connection manager for one DuckLake pool.
///
/// Every managed connection is cloned from one initialized database instance
/// shared by both destination pools. The anchor mutex only serializes
/// connection cloning and database-generation replacement; pooled connections
/// remain distinct and execute independently.
#[derive(Clone)]
pub(super) struct DuckLakeConnectionManager {
    /// Ordered setup phases executed immediately after a new connection opens.
    pub(super) setup_plan: Arc<DuckLakeSetupPlan>,
    /// Disables DuckDB extension autoload/autoinstall when vendored local
    /// extensions are required.
    pub(super) disable_extension_autoload: bool,
    /// Shared registry of interrupt handles for live connections.
    pub(super) interrupt_registry: Arc<DuckLakeInterruptRegistry>,
    /// Set once process or destination shutdown should stop new DuckDB work.
    pub(super) shutdown_requested: Arc<AtomicBool>,
    /// Anchor connection used to clone pooled connections from one database.
    shared_instance: Arc<Mutex<duckdb::Connection>>,
    /// Per-manager native refresh barrier for cancellation tests.
    #[cfg(test)]
    refresh_pause: Arc<Mutex<Option<NativeRefreshPause>>>,
    /// Counts successfully initialized DuckDB connections for tests.
    #[cfg(feature = "test-utils")]
    pub(super) open_count: Arc<AtomicUsize>,
}

/// DuckDB connection state tracked while a pooled connection is checked out.
pub(super) struct ManagedDuckLakeConnection {
    conn: duckdb::Connection,
    interrupt_handle: Arc<RegisteredDuckLakeInterrupt>,
    shutdown_requested: Arc<AtomicBool>,
    broken: bool,
}

/// One pooled DuckLake connection pinned across a multi-call copy session.
///
/// Ordinary operations check a connection out for one call and may use a
/// different pooled connection on the next call. Buffered copies instead store
/// rows in a DuckDB temporary table, which exists only on the connection that
/// created it. This handle lazily checks out one connection, shares that same
/// connection across append and flush calls, and never replaces it after an
/// operation fails. The owner must then restart the complete table-copy
/// attempt.
#[derive(Clone)]
pub(super) struct DuckLakeDedicatedConnection {
    pool: Arc<r2d2::Pool<DuckLakeConnectionManager>>,
    state: Arc<DuckLakeDedicatedConnectionState>,
}

/// Owns a dedicated checkout until the last user releases it.
#[derive(Default)]
struct DuckLakeDedicatedConnectionState {
    /// Serializes access to the session's transactions and temporary tables.
    connection: Mutex<Option<r2d2::PooledConnection<DuckLakeConnectionManager>>>,
    /// Whether the checkout must be destroyed with its temporary rows.
    discard: AtomicBool,
}

impl Drop for DuckLakeDedicatedConnectionState {
    fn drop(&mut self) {
        let discard = *self.discard.get_mut();
        let (connection, broken) = match self.connection.get_mut() {
            Ok(connection) => (connection, discard),
            Err(poisoned) => (poisoned.into_inner(), true),
        };

        if let Some(connection) = connection {
            // After this method returns, dropping self.connection drops the
            // PooledConnection. r2d2 checks broken when that checkout is
            // returned.
            connection.broken |= broken;
        }
    }
}

impl DuckLakeDedicatedConnection {
    /// Creates a lazy dedicated session backed by one DuckLake pool.
    pub(super) fn new(pool: Arc<r2d2::Pool<DuckLakeConnectionManager>>) -> Self {
        Self { pool, state: Arc::default() }
    }

    /// Evicts the checkout when its last native or async owner releases it.
    pub(super) fn discard(&self) {
        self.state.discard.store(true, Ordering::Relaxed);
    }
}

/// Supplies one managed connection to the shared blocking-operation runner.
///
/// Implementations differ only in connection lifetime: ordinary operations
/// check out a connection per call, while buffered-copy operations retain one
/// connection across calls.
trait DuckLakeConnectionProvider: Send + 'static {
    /// Runs `operation` with one managed connection before `deadline`.
    fn with_connection<R, F>(
        self,
        deadline: Instant,
        timeout: Duration,
        operation: F,
    ) -> EtlResult<R>
    where
        F: FnOnce(&mut ManagedDuckLakeConnection) -> EtlResult<R>;
}

impl DuckLakeConnectionProvider for Arc<r2d2::Pool<DuckLakeConnectionManager>> {
    fn with_connection<R, F>(
        self,
        deadline: Instant,
        timeout: Duration,
        operation: F,
    ) -> EtlResult<R>
    where
        F: FnOnce(&mut ManagedDuckLakeConnection) -> EtlResult<R>,
    {
        let checkout_timeout =
            deadline.checked_duration_since(Instant::now()).unwrap_or(Duration::ZERO);
        if checkout_timeout.is_zero() {
            return Err(duckdb_blocking_timeout_error(timeout, "pool_checkout"));
        }
        let checkout_started = Instant::now();
        let mut connection = self.get_timeout(checkout_timeout).map_err(|error| {
            if Instant::now() >= deadline {
                duckdb_blocking_timeout_error(timeout, "pool_checkout")
            } else {
                classified_error(
                    ErrorKind::DestinationConnectionFailed,
                    "Failed to check out DuckLake connection",
                    error,
                )
            }
        })?;
        histogram!(ETL_DUCKLAKE_POOL_CHECKOUT_WAIT_SECONDS)
            .record(checkout_started.elapsed().as_secs_f64());
        trace!(
            wait_ms = checkout_started.elapsed().as_millis() as u64,
            "wait for ducklake pool checkout"
        );

        operation(&mut connection)
    }
}

impl DuckLakeConnectionProvider for DuckLakeDedicatedConnection {
    fn with_connection<R, F>(
        self,
        deadline: Instant,
        timeout: Duration,
        operation: F,
    ) -> EtlResult<R>
    where
        F: FnOnce(&mut ManagedDuckLakeConnection) -> EtlResult<R>,
    {
        let mut connection = self.state.connection.lock().map_err(|_| {
            etl_error!(ErrorKind::InvalidState, "DuckLake dedicated connection mutex was poisoned")
        })?;

        if connection.is_none() {
            let checkout_timeout =
                deadline.checked_duration_since(Instant::now()).unwrap_or(Duration::ZERO);
            if checkout_timeout.is_zero() {
                return Err(duckdb_blocking_timeout_error(timeout, "pool_checkout"));
            }
            let checkout_started = Instant::now();
            let pooled_connection = self.pool.get_timeout(checkout_timeout).map_err(|error| {
                if Instant::now() >= deadline {
                    duckdb_blocking_timeout_error(timeout, "pool_checkout")
                } else {
                    classified_error(
                        ErrorKind::DestinationConnectionFailed,
                        "Failed to check out dedicated DuckLake connection",
                        error,
                    )
                }
            })?;
            histogram!(ETL_DUCKLAKE_POOL_CHECKOUT_WAIT_SECONDS)
                .record(checkout_started.elapsed().as_secs_f64());
            trace!(
                wait_ms = checkout_started.elapsed().as_millis() as u64,
                "wait for dedicated ducklake pool checkout"
            );
            *connection = Some(pooled_connection);
        }

        let connection = connection.as_mut().ok_or_else(|| {
            etl_error!(ErrorKind::InvalidState, "DuckLake dedicated connection is unavailable")
        })?;
        operation(connection)
    }
}

/// DuckDB connection and registered interrupt handle opened by the manager.
struct OpenDuckLakeConnection {
    conn: duckdb::Connection,
    interrupt_handle: Arc<RegisteredDuckLakeInterrupt>,
}

/// Error returned while opening or validating one DuckLake pooled connection.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub(super) struct DuckLakeConnectionError {
    message: String,
}

impl DuckLakeConnectionError {
    /// Creates one setup-phase error with credentials removed.
    fn setup_phase(step: &DuckLakeSetupStep, error: duckdb::Error) -> Self {
        let error = RedactedDuckDbError::from(error);
        Self {
            message: format!(
                "ducklake duckdb connection setup phase `{}` failed: {error}",
                step.label
            ),
        }
    }

    /// Creates one connection validation error with credentials removed.
    fn validation(error: duckdb::Error) -> Self {
        let error = RedactedDuckDbError::from(error);
        Self { message: format!("DuckLake DuckDB connection validation failed: {error}") }
    }

    /// Creates one shared-instance state error.
    fn shared_instance(message: &'static str) -> Self {
        Self { message: message.to_owned() }
    }
}

/// Opening a connection reaches the lake's catalog and data storage, which may
/// be temporarily unreachable. DuckLake cannot yet tell those failures from
/// configuration errors, so it retries them.
impl ClassifiedError for DuckLakeConnectionError {
    fn retryability(&self) -> Retryability {
        Retryability::Retryable
    }
}

/// The pool reports an error when it cannot open or check out a connection in
/// time, which may succeed later.
impl ClassifiedError for r2d2::Error {
    fn retryability(&self) -> Retryability {
        Retryability::Retryable
    }
}

/// DuckLake reads its Postgres catalog through sqlx and cannot yet tell
/// transient catalog errors from permanent ones, so it treats them as
/// permanent.
impl ClassifiedError for sqlx::Error {
    fn retryability(&self) -> Retryability {
        Retryability::Permanent
    }
}

/// A closed connection or an I/O failure follows the I/O error's
/// classification. Other errors, such as an invalid connection string or a
/// rejected statement, are permanent.
impl ClassifiedError for tokio_postgres::Error {
    fn retryability(&self) -> Retryability {
        if self.is_closed() {
            return Retryability::Retryable;
        }

        error::Error::source(self)
            .and_then(|source| source.downcast_ref::<std::io::Error>())
            .map_or(Retryability::Permanent, ClassifiedError::retryability)
    }
}

/// An invalid catalog URL fails the same way until the configuration changes.
impl ClassifiedError for etl_config::DuckLakeCatalogConnectOptionsError {
    fn retryability(&self) -> Retryability {
        Retryability::Permanent
    }
}

impl DuckLakeConnectionManager {
    /// Creates a manager anchored to one initialized in-memory DuckDB database.
    pub(super) async fn new(
        setup_plan: Arc<DuckLakeSetupPlan>,
        disable_extension_autoload: bool,
        interrupt_registry: Arc<DuckLakeInterruptRegistry>,
        shutdown_requested: Arc<AtomicBool>,
    ) -> EtlResult<Self> {
        let setup_plan_for_initialization = Arc::clone(&setup_plan);
        let instance = AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
            Self::open_initialized_duckdb_instance(
                setup_plan_for_initialization.as_ref(),
                disable_extension_autoload,
            )
            .map_err(|error| {
                classified_error(
                    ErrorKind::DestinationConnectionFailed,
                    "Failed to initialize shared DuckLake DuckDB instance",
                    error,
                )
            })
        }))
        .await
        .map_err(EtlError::from)??;

        Ok(Self {
            setup_plan,
            disable_extension_autoload,
            interrupt_registry,
            shutdown_requested,
            shared_instance: Arc::new(Mutex::new(instance)),
            #[cfg(test)]
            refresh_pause: Arc::default(),
            #[cfg(feature = "test-utils")]
            open_count: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// Creates another pool manager backed by the same database instance.
    pub(super) fn new_pool_manager(&self) -> Self {
        Self {
            setup_plan: Arc::clone(&self.setup_plan),
            disable_extension_autoload: self.disable_extension_autoload,
            interrupt_registry: Arc::clone(&self.interrupt_registry),
            shutdown_requested: Arc::clone(&self.shutdown_requested),
            shared_instance: Arc::clone(&self.shared_instance),
            #[cfg(test)]
            refresh_pause: Arc::clone(&self.refresh_pause),
            #[cfg(feature = "test-utils")]
            open_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Records DuckLake shutdown and interrupts all live managed connections.
    pub(super) fn interrupt_all_connections_for_shutdown(&self) -> usize {
        self.shutdown_requested.store(true, Ordering::Relaxed);
        self.interrupt_registry
            .interrupt_all_with_reason(DuckLakeInterruptReason::DestinationShutdown)
    }

    /// Interrupts all currently live managed DuckLake connections.
    #[cfg(test)]
    pub(super) fn interrupt_all_connections(&self) -> usize {
        self.interrupt_registry.interrupt_all()
    }

    /// Opens one new in-memory DuckDB database without executing setup SQL.
    fn open_duckdb_instance(
        disable_extension_autoload: bool,
    ) -> Result<duckdb::Connection, DuckLakeConnectionError> {
        if disable_extension_autoload {
            duckdb::Connection::open_in_memory_with_flags(
                Config::default()
                    .enable_autoload_extension(false)
                    .map_err(DuckLakeConnectionError::validation)?,
            )
            .map_err(DuckLakeConnectionError::validation)
        } else {
            duckdb::Connection::open_in_memory().map_err(DuckLakeConnectionError::validation)
        }
    }

    /// Opens and configures one new in-memory DuckDB database.
    fn open_initialized_duckdb_instance(
        setup_plan: &DuckLakeSetupPlan,
        disable_extension_autoload: bool,
    ) -> Result<duckdb::Connection, DuckLakeConnectionError> {
        let connection_init_id = NEXT_CONNECTION_INIT_ID.fetch_add(1, Ordering::Relaxed);
        let conn = Self::open_duckdb_instance(disable_extension_autoload)?;
        Self::run_setup_steps(connection_init_id, &conn, setup_plan.steps())?;
        Ok(conn)
    }

    /// Runs named setup phases on one DuckDB connection.
    fn run_setup_steps<'a>(
        connection_init_id: u64,
        conn: &duckdb::Connection,
        steps: impl IntoIterator<Item = &'a DuckLakeSetupStep>,
    ) -> Result<(), DuckLakeConnectionError> {
        for step in steps {
            let phase_started = Instant::now();
            info!(
                connection_init_id,
                phase = step.label,
                "starting ducklake duckdb connection setup phase"
            );
            if let Err(error) = conn.execute_batch(&step.sql) {
                return Err(DuckLakeConnectionError::setup_phase(step, error));
            }
            info!(
                connection_init_id,
                phase = step.label,
                elapsed_ms = phase_started.elapsed().as_millis() as u64,
                "ducklake duckdb connection setup phase finished"
            );
        }
        Ok(())
    }

    /// Opens one managed connection cloned from the shared database instance.
    fn open_duckdb_connection(&self) -> Result<OpenDuckLakeConnection, DuckLakeConnectionError> {
        let connection_init_id = NEXT_CONNECTION_INIT_ID.fetch_add(1, Ordering::Relaxed);
        let conn = self
            .shared_instance
            .lock()
            .map_err(|_| {
                DuckLakeConnectionError::shared_instance(
                    "DuckLake shared DuckDB instance mutex was poisoned",
                )
            })?
            .try_clone()
            .map_err(DuckLakeConnectionError::validation)?;
        let interrupt_handle = Arc::new(RegisteredDuckLakeInterrupt::new(conn.interrupt_handle()));
        self.interrupt_registry.register(&interrupt_handle);
        Self::run_setup_steps(connection_init_id, &conn, self.setup_plan.connection_steps())?;

        #[cfg(feature = "test-utils")]
        self.open_count.fetch_add(1, Ordering::Relaxed);
        Ok(OpenDuckLakeConnection { conn, interrupt_handle })
    }

    /// Replaces the shared database used by future pooled connections,
    /// retaining the caller's lifecycle guard until native initialization
    /// finishes. Setup uses the foreground query deadline and hard-abort grace.
    pub(super) async fn recreate_shared_instance(
        &self,
        guard: impl Send + 'static,
    ) -> EtlResult<()> {
        self.recreate_shared_instance_with_timeout(guard, FOREGROUND_QUERY_TIMEOUT).await
    }

    /// Recreates the shared database within one native-operation deadline.
    async fn recreate_shared_instance_with_timeout(
        &self,
        guard: impl Send + 'static,
        timeout: Duration,
    ) -> EtlResult<()> {
        #[cfg(test)]
        let refresh_pause = self.refresh_pause.lock().unwrap().take();
        let manager = self.clone();
        let instance =
            run_supervised_duckdb_blocking(Instant::now() + timeout, timeout, move |watchdog| {
                let _guard = guard;
                // Recheck between setup phases because a DuckDB interrupt only
                // stops the current query, not later queries on the connection.
                let check_admission = |watchdog: &DuckDbQueryWatchdog| {
                    if manager.shutdown_requested.load(Ordering::Relaxed) {
                        return Err(ducklake_shutdown_requested_error());
                    }
                    if watchdog.timed_out() {
                        return Err(duckdb_blocking_timeout_error(timeout, "instance_setup"));
                    }
                    Ok(())
                };
                let setup_error = |error| {
                    classified_error(
                        ErrorKind::DestinationConnectionFailed,
                        "Failed to recreate shared DuckLake DuckDB instance",
                        error,
                    )
                };
                check_admission(watchdog)?;
                let conn = Self::open_duckdb_instance(manager.disable_extension_autoload)
                    .map_err(setup_error)?;
                let interrupt_handle =
                    Arc::new(RegisteredDuckLakeInterrupt::new(conn.interrupt_handle()));
                manager.interrupt_registry.register(&interrupt_handle);
                #[cfg(test)]
                let refresh_interrupt_handle = Arc::clone(&interrupt_handle);
                watchdog.publish_interrupt_handle(interrupt_handle);
                #[cfg(test)]
                if let Some(pause) = refresh_pause {
                    let _ =
                        pause.started.send((refresh_interrupt_handle, conn.try_clone().unwrap()));
                    let _ = pause.resume.recv();
                }
                let connection_init_id = NEXT_CONNECTION_INIT_ID.fetch_add(1, Ordering::Relaxed);
                check_admission(watchdog)?;
                for step in manager.setup_plan.steps() {
                    let result =
                        Self::run_setup_steps(connection_init_id, &conn, std::iter::once(step));
                    check_admission(watchdog)?;
                    result.map_err(setup_error)?;
                }
                Ok(conn)
            })
            .await?;
        let mut current = self.shared_instance.lock().map_err(|_| {
            etl_error!(
                ErrorKind::InvalidState,
                "DuckLake shared DuckDB instance mutex was poisoned"
            )
        })?;
        *current = instance;
        Ok(())
    }

    /// Returns the number of successfully initialized DuckDB connections.
    #[cfg(feature = "test-utils")]
    pub(super) fn open_count_for_tests(&self) -> usize {
        self.open_count.load(Ordering::Relaxed)
    }
}

impl r2d2::ManageConnection for DuckLakeConnectionManager {
    type Connection = ManagedDuckLakeConnection;
    type Error = DuckLakeConnectionError;

    fn connect(&self) -> Result<ManagedDuckLakeConnection, DuckLakeConnectionError> {
        let OpenDuckLakeConnection { conn, interrupt_handle } = self.open_duckdb_connection()?;

        Ok(ManagedDuckLakeConnection {
            conn,
            interrupt_handle,
            shutdown_requested: Arc::clone(&self.shutdown_requested),
            broken: false,
        })
    }

    fn is_valid(
        &self,
        conn: &mut ManagedDuckLakeConnection,
    ) -> Result<(), DuckLakeConnectionError> {
        if conn.shutdown_requested.load(Ordering::Relaxed) {
            return Ok(());
        }

        conn.conn.execute_batch("SELECT 1").map_err(DuckLakeConnectionError::validation)?;
        Ok(())
    }

    fn has_broken(&self, conn: &mut ManagedDuckLakeConnection) -> bool {
        conn.broken
    }
}

/// Formats owned query context for a DuckDB query failure.
pub(super) fn format_query_error_detail(sql: &str) -> String {
    let compact_sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
    format!("sql: {compact_sql}")
}

/// Builds and warms an r2d2 pool of initialized DuckDB connections while
/// retaining the caller's lifecycle guard through native setup.
pub(super) async fn build_warm_ducklake_pool(
    manager: DuckLakeConnectionManager,
    pool_size: NonZeroU16,
    purpose: &'static str,
    guard: impl Send + 'static,
) -> EtlResult<r2d2::Pool<DuckLakeConnectionManager>> {
    AbortOnDropHandle::new(tokio::task::spawn_blocking(move || -> EtlResult<_> {
        let _guard = guard;
        if manager.shutdown_requested.load(Ordering::Relaxed) {
            return Err(ducklake_shutdown_requested_error());
        }
        let started = Instant::now();
        let pool = r2d2::Pool::builder()
            .max_size(u32::from(pool_size.get()))
            .min_idle(Some(0))
            .connection_timeout(Duration::from_mins(4))
            .test_on_check_out(true)
            // Callers log the returned pool initialization failure once, so suppress r2d2's
            // internal per-attempt logging here.
            .error_handler(Box::new(r2d2::NopErrorHandler))
            .build(manager)
            .map_err(|e| {
                classified_error(
                    ErrorKind::DestinationConnectionFailed,
                    "Failed to build DuckLake connection pool",
                    e,
                )
            })?;

        // Holding every connection at once forces the pool to open all of them.
        let warmed_connections = (0..pool_size.get())
            .map(|_| {
                pool.get().map_err(|e| {
                    classified_error(
                        ErrorKind::DestinationConnectionFailed,
                        "Failed to warm DuckLake connection pool",
                        e,
                    )
                })
            })
            .collect::<EtlResult<Vec<_>>>()?;
        drop(warmed_connections);

        trace!(
            purpose,
            pool_size,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "ducklake connection pool warmed"
        );

        Ok(pool)
    }))
    .await
    .map_err(EtlError::from)?
}

/// Retains native resources until completion, releasing admission last.
///
/// Fields drop in declaration order, including when queued work is cancelled.
/// A shutdown waiter acquiring the permit must observe completed cleanup.
pub(super) struct DuckLakeBlockingGuard<G> {
    /// Resources whose lifetime is included in the shutdown barrier.
    _resources: G,
    /// Released only after the retained resources have been dropped.
    _permit: OwnedSemaphorePermit,
}

impl<G> DuckLakeBlockingGuard<G> {
    /// Couples native resource cleanup to its existing admission permit.
    pub(super) fn new(resources: G, permit: OwnedSemaphorePermit) -> Self {
        Self { _resources: resources, _permit: permit }
    }

    /// Runs native work before releasing its admission permit, including
    /// unwind.
    fn run<R>(self, operation: impl FnOnce(G) -> R) -> R {
        let Self { _resources: resources, _permit: permit } = self;
        let result = operation(resources);
        drop(permit);
        result
    }
}

/// Waits for admitted native work to finish, then permanently closes admission.
///
/// The manager's shutdown flag must be set and async producers stopped first.
/// Holding every permit proves no blocking operation still owns native work.
/// A closed semaphore means an earlier or concurrent shutdown already drained
/// it. Native cleanup gets at most [`BLOCKING_ABORT_GRACE`] after interruption;
/// exceeding that deadline aborts the process so unacknowledged WAL can replay.
pub(super) async fn drain_duckdb_blocking_operations(
    blocking_slots: Arc<Semaphore>,
    pool_size: NonZeroU16,
) {
    match tokio::time::timeout(
        BLOCKING_ABORT_GRACE,
        Arc::clone(&blocking_slots).acquire_many_owned(u32::from(pool_size.get())),
    )
    .await
    {
        Ok(Ok(_permits)) => blocking_slots.close(),
        Ok(Err(_)) => {} // A previous shutdown already closed admission.
        Err(_) => {
            // Started spawn_blocking tasks cannot be aborted safely. Do not
            // return success or let runtime drop wait forever after interrupt.
            tracing::error!(
                cleanup_timeout_ms = BLOCKING_ABORT_GRACE.as_millis() as u64,
                "ducklake native work did not stop after shutdown interrupt; aborting process"
            );
            process::abort();
        }
    }
}

/// Builds a consistent timeout error for one blocking DuckDB stage.
#[inline]
pub(super) fn duckdb_blocking_timeout_error(timeout: Duration, stage: &'static str) -> EtlError {
    etl_error!(
        ErrorKind::DestinationTimeout,
        "DuckLake blocking operation timed out",
        format!(
            "Operation kind={}, stage={stage}, timeout_ms={}",
            DUCKDB_BLOCKING_OPERATION_KIND,
            timeout.as_millis()
        )
    )
}

/// Builds the error returned when shutdown has stopped new DuckDB work.
pub(super) fn ducklake_shutdown_requested_error() -> EtlError {
    etl_error!(ErrorKind::DestinationConnectionFailed, DUCKLAKE_SHUTDOWN_REQUESTED)
}

/// Returns whether an error was produced by DuckLake shutdown admission checks.
pub(super) fn is_ducklake_shutdown_requested_error(error: &EtlError) -> bool {
    error.kind() == ErrorKind::DestinationConnectionFailed
        && error.description() == Some(DUCKLAKE_SHUTDOWN_REQUESTED)
}

fn abort_stuck_duckdb_blocking_operation(timeout: Duration, abort_grace: Duration) -> ! {
    tracing::error!(
        operation_kind = DUCKDB_BLOCKING_OPERATION_KIND,
        timeout_ms = timeout.as_millis() as u64,
        abort_grace_ms = abort_grace.as_millis() as u64,
        "ducklake blocking operation did not return after timeout interrupt; aborting process"
    );
    process::abort();
}

/// Runs one DuckDB operation on Tokio's blocking pool after acquiring a permit
/// that matches the configured DuckDB concurrency limit and then checking out a
/// warm pooled DuckDB connection.
pub(super) async fn run_duckdb_blocking<R, F>(
    pool: Arc<r2d2::Pool<DuckLakeConnectionManager>>,
    blocking_slots: Arc<Semaphore>,
    operation: F,
) -> EtlResult<R>
where
    R: Send + 'static,
    F: FnOnce(&duckdb::Connection) -> EtlResult<R> + Send + 'static,
{
    run_duckdb_blocking_with_timeout(pool, blocking_slots, FOREGROUND_QUERY_TIMEOUT, operation)
        .await
}

/// Runs one atomic batch attempt with its own deadline and diagnostic context.
pub(super) async fn run_duckdb_blocking_with_timeout_and_context<R, F>(
    pool: Arc<r2d2::Pool<DuckLakeConnectionManager>>,
    blocking_slots: Arc<Semaphore>,
    timeout: Duration,
    operation: F,
) -> EtlResult<R>
where
    R: Send + 'static,
    F: FnOnce(&duckdb::Connection, &DuckLakeBlockingOperationContext) -> EtlResult<R>
        + Send
        + 'static,
{
    run_duckdb_blocking_with_provider_and_context(pool, blocking_slots, timeout, (), operation)
        .await
}

/// Runs one operation on a connection pinned to a multi-call DuckLake session.
///
/// This retains the same timeout, interrupt, and blocking-slot behavior as
/// [`run_duckdb_blocking_with_timeout_and_context`], but keeps the checked-out
/// connection until every clone of `session` is dropped. A failed operation
/// marks the connection broken and all later calls fail without checking out a
/// replacement connection.
pub(super) async fn run_duckdb_dedicated_blocking_with_context<R, F>(
    session: DuckLakeDedicatedConnection,
    blocking_slots: Arc<Semaphore>,
    lifetime_guard: impl Send + 'static,
    operation: F,
) -> EtlResult<R>
where
    R: Send + 'static,
    F: FnOnce(&duckdb::Connection, &DuckLakeBlockingOperationContext) -> EtlResult<R>
        + Send
        + 'static,
{
    run_duckdb_blocking_with_provider_and_context(
        session,
        blocking_slots,
        FOREGROUND_QUERY_TIMEOUT,
        lifetime_guard,
        operation,
    )
    .await
}

/// Runs one DuckDB operation with an explicit timeout budget.
pub(super) async fn run_duckdb_blocking_with_timeout<R, F>(
    pool: Arc<r2d2::Pool<DuckLakeConnectionManager>>,
    blocking_slots: Arc<Semaphore>,
    timeout: Duration,
    operation: F,
) -> EtlResult<R>
where
    R: Send + 'static,
    F: FnOnce(&duckdb::Connection) -> EtlResult<R> + Send + 'static,
{
    run_duckdb_blocking_with_provider_and_context(
        pool,
        blocking_slots,
        timeout,
        (),
        move |conn, _| operation(conn),
    )
    .await
}

/// Runs native work with interruption and a hard deadline that survive
/// cancellation of the async caller.
async fn run_supervised_duckdb_blocking<R, F>(
    deadline: Instant,
    timeout: Duration,
    operation: F,
) -> EtlResult<R>
where
    R: Send + 'static,
    F: FnOnce(&mut DuckDbQueryWatchdog) -> EtlResult<R> + Send + 'static,
{
    // This is needed to make sure we properly interrupt the blocking operation
    // if it exceeds the timeout, we don't just cancel the task and leave the
    // connection active.
    let mut watchdog = DuckDbQueryWatchdog::spawn(deadline);
    let watchdog_task = watchdog.async_task_handle()?;
    let abort_deadline = deadline + BLOCKING_ABORT_GRACE;

    // The blocking closure owns both guards: cancelling its async caller must
    // not disable native interruption or the hard deadline.
    let (blocking_done_tx, blocking_done_rx) = oneshot::channel::<()>();
    let abort_task = AbortOnDropHandle::new(tokio::spawn(async move {
        tokio::select! {
            biased;

            _ = blocking_done_rx => {}

            _ = tokio::time::sleep_until(abort_deadline) => {
                abort_stuck_duckdb_blocking_operation(timeout, BLOCKING_ABORT_GRACE);
            }
        }
    }));

    let blocking_task = AbortOnDropHandle::new(tokio::task::spawn_blocking(move || {
        let _blocking_done = blocking_done_tx;
        let result = operation(&mut watchdog);
        watchdog.finish();
        let result = if watchdog.timed_out() {
            Err(duckdb_blocking_timeout_error(timeout, "query_execution"))
        } else {
            result
        };
        (result, watchdog_task, abort_task)
    }));
    let (blocking_result, watchdog_task, abort_task) =
        blocking_task.await.map_err(EtlError::from)?;

    // Native work has returned, so failed operations can drop their monitors.
    let result = blocking_result?;
    watchdog_task.await.map_err(EtlError::from)?;
    abort_task.await.map_err(EtlError::from)?;
    Ok(result)
}

/// Runs one DuckDB operation with an explicit timeout and diagnostic context.
async fn run_duckdb_blocking_with_provider_and_context<P, R, F>(
    provider: P,
    blocking_slots: Arc<Semaphore>,
    timeout: Duration,
    lifetime_guard: impl Send + 'static,
    operation: F,
) -> EtlResult<R>
where
    P: DuckLakeConnectionProvider,
    R: Send + 'static,
    F: FnOnce(&duckdb::Connection, &DuckLakeBlockingOperationContext) -> EtlResult<R>
        + Send
        + 'static,
{
    let operation_kind = DUCKDB_BLOCKING_OPERATION_KIND;
    let operation_id = NEXT_DUCKDB_BLOCKING_OPERATION_ID.fetch_add(1, Ordering::Relaxed);
    let deadline = Instant::now() + timeout;
    let slot_wait_started = Instant::now();
    let permit = tokio::time::timeout_at(deadline, Arc::clone(&blocking_slots).acquire_owned())
        .await
        .map_err(|_| duckdb_blocking_timeout_error(timeout, "slot_wait"))?
        .map_err(|_| ducklake_shutdown_requested_error())?;
    histogram!(ETL_DUCKLAKE_BLOCKING_SLOT_WAIT_SECONDS)
        .record(slot_wait_started.elapsed().as_secs_f64());
    trace!(
        wait_ms = slot_wait_started.elapsed().as_millis() as u64,
        "wait for ducklake blocking slot"
    );

    // The lifetime guard outlives native work and release of the checkout.
    let work = DuckLakeBlockingGuard::new((provider, operation, lifetime_guard), permit);
    run_supervised_duckdb_blocking(deadline, timeout, move |watchdog| {
        work.run(|(provider, operation, _lifetime_guard)| {
            provider.with_connection(deadline, timeout, move |pooled_conn| {
                if pooled_conn.broken {
                    return Err(etl_error!(
                        ErrorKind::DestinationConnectionFailed,
                        "DuckLake connection was invalidated",
                        "Restart the operation that owned this connection"
                    ));
                }
                if pooled_conn.shutdown_requested.load(Ordering::Relaxed) {
                    warn!(
                        operation_id,
                        operation_kind = operation_kind,
                        "ducklake blocking operation skipped because shutdown was requested"
                    );
                    return Err(ducklake_shutdown_requested_error());
                }
                let operation_timeout =
                    deadline.checked_duration_since(Instant::now()).unwrap_or(Duration::ZERO);
                if operation_timeout.is_zero() {
                    return Err(duckdb_blocking_timeout_error(timeout, "query_execution"));
                }
                pooled_conn.interrupt_handle.clear_reason();
                let operation_context = DuckLakeBlockingOperationContext::new(
                    operation_id,
                    operation_kind,
                    timeout,
                    deadline,
                    pooled_conn.interrupt_handle.interrupt_state(),
                );
                let interrupt_handle: Arc<RegisteredDuckLakeInterrupt> =
                    Arc::clone(&pooled_conn.interrupt_handle);
                let interrupt_handle: DuckDbQueryInterruptHandle = interrupt_handle;
                watchdog.publish_interrupt_handle(interrupt_handle);
                if watchdog.timed_out() {
                    pooled_conn.broken = true;
                    return Err(duckdb_blocking_timeout_error(timeout, "query_execution"));
                }
                let operation_started = Instant::now();
                let result = operation(&pooled_conn.conn, &operation_context);
                watchdog.finish();
                histogram!(ETL_DUCKLAKE_BLOCKING_OPERATION_DURATION_SECONDS)
                    .record(operation_started.elapsed().as_secs_f64());
                trace!(
                    duration_ms = operation_started.elapsed().as_millis() as u64,
                    "ducklake blocking operation finished"
                );
                if watchdog.timed_out() {
                    warn!(
                        operation_id,
                        operation_kind,
                        operation_elapsed_ms = operation_context.elapsed_ms(),
                        wait_elapsed_ms =
                            timeout.saturating_sub(operation_timeout).as_millis() as u64,
                        execution_elapsed_ms = operation_started.elapsed().as_millis() as u64,
                        timeout_ms = operation_context.timeout_ms(),
                        "ducklake blocking operation timed out"
                    );
                    pooled_conn.broken = true;
                    return Err(duckdb_blocking_timeout_error(timeout, "query_execution"));
                }
                if result.is_err() {
                    pooled_conn.broken = true;
                }

                result
            })
        })
    })
    .await
}

#[cfg(test)]
#[path = "client_test.rs"]
mod tests;
