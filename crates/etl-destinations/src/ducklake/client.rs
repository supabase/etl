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
use etl_postgres::tls;
use metrics::histogram;
use sqlx::{PgPool, Postgres, pool::PoolConnection};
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

/// Observe failures at checkout so query I/O errors cannot be counted as TLS
/// failures.
pub(super) async fn acquire_catalog_connection(
    pool: &PgPool,
) -> EtlResult<PoolConnection<Postgres>> {
    pool.acquire().await.map_err(|error| {
        tls::sqlx_connect_error("catalog_direct", &error);
        classified_error(
            ErrorKind::DestinationQueryFailed,
            "Failed to acquire DuckLake catalog connection",
            error,
        )
    })
}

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
mod tests {
    use std::sync::Arc;

    use futures::FutureExt;
    use tokio::sync::{Barrier, Semaphore, oneshot};

    use super::*;

    /// A process with uninterruptible native work must fail at the cleanup
    /// deadline rather than report successful shutdown or hang in runtime drop.
    #[cfg(unix)]
    #[test]
    fn shutdown_native_cleanup_deadline_aborts_process() {
        use std::os::unix::process::ExitStatusExt;
        const CHILD: &str = "ETL_TEST_NATIVE_SHUTDOWN_DEADLINE";
        if std::env::var_os(CHILD).is_some() {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .start_paused(true)
                .build()
                .unwrap();
            runtime.block_on(drain_duckdb_blocking_operations(
                Arc::new(Semaphore::new(0)),
                NonZeroU16::MIN,
            ));
            panic!("native cleanup returned without owning every permit");
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "ducklake::client::tests::shutdown_native_cleanup_deadline_aborts_process",
                "--nocapture",
            ])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert_eq!(output.status.signal(), Some(6), "child must terminate with SIGABRT");
    }

    const WATCHDOG_DEADLINE: Duration = Duration::from_millis(20);
    const WATCHDOG_JOIN_TIMEOUT: Duration = Duration::from_secs(1);

    fn make_blocking_test_manager() -> DuckLakeConnectionManager {
        DuckLakeConnectionManager {
            setup_plan: Arc::new(DuckLakeSetupPlan::default()),
            disable_extension_autoload: cfg!(target_os = "linux"),
            interrupt_registry: Arc::new(DuckLakeInterruptRegistry::default()),
            shutdown_requested: Arc::new(AtomicBool::new(false)),
            shared_instance: Arc::new(Mutex::new(duckdb::Connection::open_in_memory().unwrap())),
            refresh_pause: Arc::default(),
            #[cfg(feature = "test-utils")]
            open_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Connection setup errors and blocking deadlines are retryable.
    #[test]
    fn ducklake_errors_classify_retryability() {
        let failed_setup = classified_error(
            ErrorKind::DestinationConnectionFailed,
            "Setup failed",
            DuckLakeConnectionError::shared_instance("Setup failed"),
        );
        assert_eq!(failed_setup.retryability(), Retryability::Retryable);

        let timeout = duckdb_blocking_timeout_error(Duration::from_secs(1), "query_execution");
        assert_eq!(timeout.retryability(), Retryability::Retryable);
    }

    #[tokio::test]
    async fn shared_connections_see_database_and_isolate_temporary_tables() {
        let manager = make_blocking_test_manager();
        let copy_manager = manager.new_pool_manager();

        let first = r2d2::ManageConnection::connect(&manager).unwrap();
        let second = r2d2::ManageConnection::connect(&copy_manager).unwrap();
        first
            .conn
            .execute_batch(
                "create table shared_table (id integer); insert into shared_table values (1); \
                 create temporary table local_table (id integer); insert into local_table values \
                 (2);",
            )
            .unwrap();

        let shared_value: i32 =
            second.conn.query_row("select id from shared_table", [], |row| row.get(0)).unwrap();
        assert_eq!(shared_value, 1);
        assert!(second.conn.execute_batch("select * from local_table").is_err());
        let local_value: i32 =
            first.conn.query_row("select id from local_table", [], |row| row.get(0)).unwrap();
        assert_eq!(local_value, 2);
    }

    #[tokio::test]
    async fn shared_connections_support_concurrent_appends() {
        let manager = make_blocking_test_manager();
        let copy_manager = manager.new_pool_manager();
        let setup = r2d2::ManageConnection::connect(&manager).unwrap();
        setup.conn.execute_batch("create table concurrent_rows (id integer)").unwrap();
        drop(setup);

        let connections =
            (0..4).map(|_| r2d2::ManageConnection::connect(&manager).unwrap()).collect::<Vec<_>>();
        let barrier = Arc::new(std::sync::Barrier::new(connections.len()));
        std::thread::scope(|scope| {
            for (worker, connection) in connections.into_iter().enumerate() {
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    barrier.wait();
                    connection
                        .conn
                        .execute(
                            "insert into concurrent_rows select ? * 1000 + range from range(1000)",
                            [i32::try_from(worker).unwrap()],
                        )
                        .unwrap();
                });
            }
        });

        let reader = r2d2::ManageConnection::connect(&copy_manager).unwrap();
        let count: i64 = reader
            .conn
            .query_row("select count(*) from concurrent_rows", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 4_000);
    }

    #[tokio::test]
    async fn recreated_shared_instance_is_a_new_database_generation() {
        let manager = make_blocking_test_manager();
        let copy_manager = manager.new_pool_manager();
        let old_connection = r2d2::ManageConnection::connect(&manager).unwrap();
        old_connection.conn.execute_batch("create table old_generation (id integer)").unwrap();

        manager.recreate_shared_instance(()).await.unwrap();
        let new_connection = r2d2::ManageConnection::connect(&copy_manager).unwrap();

        assert!(new_connection.conn.execute_batch("select * from old_generation").is_err());
        old_connection.conn.execute_batch("select * from old_generation").unwrap();
    }

    fn watchdog_interrupt_handle() -> (duckdb::Connection, DuckDbQueryInterruptHandle) {
        let conn =
            duckdb::Connection::open_in_memory().expect("failed to open watchdog test connection");
        let handle = conn.interrupt_handle();
        (conn, handle)
    }

    struct DelayedInterruptHandle {
        delay: Duration,
        calls: std::sync::atomic::AtomicUsize,
        started: AtomicBool,
        completed: AtomicBool,
    }

    impl DelayedInterruptHandle {
        fn new(delay: Duration) -> Self {
            Self {
                delay,
                calls: std::sync::atomic::AtomicUsize::new(0),
                started: AtomicBool::new(false),
                completed: AtomicBool::new(false),
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::Relaxed)
        }

        fn started(&self) -> bool {
            self.started.load(Ordering::Relaxed)
        }

        fn completed(&self) -> bool {
            self.completed.load(Ordering::Relaxed)
        }
    }

    impl DuckDbQueryInterrupt for DelayedInterruptHandle {
        fn interrupt(&self) {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.started.store(true, Ordering::Relaxed);
            std::thread::sleep(self.delay);
            self.completed.store(true, Ordering::Relaxed);
        }
    }

    fn delayed_interrupt_handle(
        delay: Duration,
    ) -> (Arc<DelayedInterruptHandle>, DuckDbQueryInterruptHandle) {
        let handle = Arc::new(DelayedInterruptHandle::new(delay));
        (Arc::clone(&handle), handle)
    }

    async fn wait_for_delayed_interrupt_to_start(handle: &DelayedInterruptHandle) {
        tokio::time::timeout(WATCHDOG_JOIN_TIMEOUT, async {
            while !handle.started() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("delayed interrupt should start");
    }

    #[derive(Clone, Copy, Debug)]
    enum WatchdogSignal {
        PublishInterrupt,
        Finish,
        DropInterruptSender,
        DropDoneSender,
    }

    type WatchdogSignalCase =
        (&'static str, &'static [WatchdogSignal], bool, &'static [WatchdogSignal], bool);

    fn apply_watchdog_signal(
        watchdog: &mut DuckDbQueryWatchdog,
        handle: &DuckDbQueryInterruptHandle,
        signal: WatchdogSignal,
    ) {
        match signal {
            WatchdogSignal::PublishInterrupt => {
                watchdog.publish_query_interrupt_handle(Arc::clone(handle));
            }
            WatchdogSignal::Finish => {
                watchdog.finish();
            }
            WatchdogSignal::DropInterruptSender => {
                drop(watchdog.interrupt_tx.take());
            }
            WatchdogSignal::DropDoneSender => {
                drop(watchdog.done_tx.take());
            }
        }
    }

    async fn assert_watchdog_sequence_completes(
        name: &str,
        before_deadline: &[WatchdogSignal],
        wait_past_deadline: bool,
        after_deadline: &[WatchdogSignal],
        expected_timed_out: bool,
    ) {
        let (_conn, interrupt_handle) = watchdog_interrupt_handle();
        let mut watchdog = DuckDbQueryWatchdog::spawn(Instant::now() + WATCHDOG_DEADLINE);
        let watchdog_task = watchdog.async_task_handle().expect("failed to extract watchdog task");

        for signal in before_deadline {
            apply_watchdog_signal(&mut watchdog, &interrupt_handle, *signal);
            tokio::task::yield_now().await;
        }

        if wait_past_deadline {
            tokio::time::sleep(WATCHDOG_DEADLINE * 2).await;
        }

        for signal in after_deadline {
            apply_watchdog_signal(&mut watchdog, &interrupt_handle, *signal);
            tokio::task::yield_now().await;
        }

        tokio::time::timeout(WATCHDOG_JOIN_TIMEOUT, watchdog_task)
            .await
            .unwrap_or_else(|_| panic!("watchdog sequence `{name}` deadlocked"))
            .unwrap_or_else(|error| panic!("watchdog sequence `{name}` panicked: {error}"));

        assert_eq!(
            watchdog.timed_out(),
            expected_timed_out,
            "unexpected timeout state for watchdog sequence `{name}`"
        );
    }

    #[tokio::test]
    async fn run_duckdb_blocking_timeout_releases_resources_for_follow_up_queries() {
        let pool = Arc::new(
            build_warm_ducklake_pool(make_blocking_test_manager(), NonZeroU16::MIN, "test", ())
                .await
                .expect("failed to build blocking test pool"),
        );
        let blocking_slots = Arc::new(Semaphore::new(1));

        let error = run_duckdb_blocking_with_timeout(
            Arc::clone(&pool),
            Arc::clone(&blocking_slots),
            Duration::from_millis(50),
            |_conn| -> EtlResult<()> {
                std::thread::sleep(Duration::from_millis(100));
                Ok(())
            },
        )
        .await
        .expect_err("expected blocking timeout");

        assert_eq!(error.kind(), ErrorKind::DestinationTimeout);
        assert_eq!(error.description(), Some("DuckLake blocking operation timed out"));
        // This timeout budget covers pool checkout and query execution. Under
        // full-suite load the deadline can expire before the blocking operation
        // starts, so either stage is acceptable as long as the pool remains
        // usable for the follow-up query below.
        assert!(
            error.detail().is_some_and(|detail| {
                detail.contains("stage=pool_checkout") || detail.contains("stage=query_execution")
            }),
            "unexpected error detail: {error:?}"
        );

        let value = run_duckdb_blocking_with_timeout(
            Arc::clone(&pool),
            Arc::clone(&blocking_slots),
            Duration::from_secs(1),
            |conn| -> EtlResult<i64> {
                conn.query_row("SELECT 1;", [], |row| row.get::<_, i64>(0)).map_err(|source| {
                    classified_error(
                        ErrorKind::DestinationQueryFailed,
                        "DuckLake timeout verification query failed",
                        RedactedDuckDbError::from(source),
                    )
                })
            },
        )
        .await
        .expect("expected follow-up query to succeed");

        assert_eq!(value, 1);
    }

    /// Cancelling the async owner must leave native interruption active and
    /// retain the blocking permit until the operation actually exits.
    #[tokio::test]
    async fn cancelled_blocking_caller_retains_watchdog_and_permit() {
        let pool = Arc::new(
            build_warm_ducklake_pool(make_blocking_test_manager(), NonZeroU16::MIN, "test", ())
                .await
                .unwrap(),
        );
        let slots = Arc::new(Semaphore::new(1));
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (interrupted_tx, interrupted_rx) = oneshot::channel();
        let task = tokio::spawn(run_duckdb_blocking_with_timeout_and_context(
            Arc::clone(&pool),
            Arc::clone(&slots),
            Duration::from_secs(1),
            move |_conn, context| {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                // The timeout runs on Tokio while this closure keeps the native
                // slot.
                while context.interrupt_state.reason() == DuckLakeInterruptReason::None {
                    std::thread::yield_now();
                }
                interrupted_tx.send(()).unwrap();
                Ok(())
            },
        ));
        started_rx.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(slots.available_permits(), 0);
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), interrupted_rx).await.unwrap().unwrap();
        let _permit =
            tokio::time::timeout(Duration::from_secs(5), slots.acquire()).await.unwrap().unwrap();
    }

    /// Observes the shutdown permit at the resource-release boundary.
    struct AdmissionProbe(Arc<Semaphore>);

    impl Drop for AdmissionProbe {
        fn drop(&mut self) {
            assert_eq!(self.0.available_permits(), 0);
        }
    }

    /// Both queued and completed work release resources before admission.
    #[test]
    fn blocking_guard_releases_resources_before_admission() {
        for execute in [false, true] {
            let slots = Arc::new(Semaphore::new(1));
            let permit = Arc::clone(&slots).try_acquire_owned().unwrap();
            let work = DuckLakeBlockingGuard::new(AdmissionProbe(Arc::clone(&slots)), permit);
            if execute {
                work.run(drop);
            } else {
                drop(work);
            }
            assert_eq!(slots.available_permits(), 1);
        }
    }

    /// Cancelling refresh preserves its deadline and cleanup barrier; a
    /// cancelled shutdown can be retried without publishing the abandoned
    /// database.
    #[tokio::test]
    async fn cancelled_refresh_retains_guards_until_native_cleanup() {
        let manager = make_blocking_test_manager();
        manager
            .shared_instance
            .lock()
            .unwrap()
            .execute_batch("create table original (id int)")
            .unwrap();
        let slots = Arc::new(Semaphore::new(2));
        let gate = Arc::new(tokio::sync::RwLock::new(()));
        let permit = Arc::clone(&slots).acquire_owned().await.unwrap();
        let guard = DuckLakeBlockingGuard::new(Arc::clone(&gate).write_owned().await, permit);
        let (started, reached) = oneshot::channel();
        let (resume, release) = std::sync::mpsc::channel();
        *manager.refresh_pause.lock().unwrap() =
            Some(NativeRefreshPause { started, resume: release });
        let task = tokio::spawn({
            let manager = manager.clone();
            async move {
                manager.recreate_shared_instance_with_timeout(guard, Duration::from_secs(1)).await
            }
        });
        let (interrupt, _observer) = reached.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        tokio::time::timeout(Duration::from_secs(5), async {
            while interrupt.state.reason() == DuckLakeInterruptReason::None {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(interrupt.state.reason(), DuckLakeInterruptReason::QueryTimeout);
        assert!(gate.try_read().is_err());
        assert_eq!(slots.available_permits(), 1);

        manager.interrupt_all_connections_for_shutdown();
        let mut drain = Box::pin(drain_duckdb_blocking_operations(
            Arc::clone(&slots),
            NonZeroU16::new(2).unwrap(),
        ));
        assert!(drain.as_mut().now_or_never().is_none());
        drop(drain);
        assert!(!slots.is_closed());
        resume.send(()).unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            drain_duckdb_blocking_operations(Arc::clone(&slots), NonZeroU16::new(2).unwrap()),
        )
        .await
        .unwrap();
        assert!(gate.try_read().is_ok());
        assert!(slots.is_closed());
        drain_duckdb_blocking_operations(Arc::clone(&slots), NonZeroU16::new(2).unwrap()).await;
        manager.shared_instance.lock().unwrap().execute_batch("select * from original").unwrap();
        assert!(is_ducklake_shutdown_requested_error(
            &manager.recreate_shared_instance(()).await.unwrap_err()
        ));
    }

    /// A shutdown after registration must interrupt the setup connection and
    /// prevent a later setup phase from starting.
    #[tokio::test]
    async fn pool_refresh_observes_shutdown_after_registration() {
        let mut manager = make_blocking_test_manager();
        manager.setup_plan = Arc::new(DuckLakeSetupPlan::from_steps(vec![DuckLakeSetupStep {
            label: "must_not_run",
            sql: "create table setup_marker (id int)".to_owned(),
        }]));
        let (started, reached) = oneshot::channel();
        let (resume, release) = std::sync::mpsc::channel();
        *manager.refresh_pause.lock().unwrap() =
            Some(NativeRefreshPause { started, resume: release });
        let task = tokio::spawn({
            let manager = manager.clone();
            async move { manager.recreate_shared_instance(()).await }
        });
        let (interrupt_handle, setup_observer) = reached.await.unwrap();

        assert_eq!(manager.interrupt_all_connections_for_shutdown(), 1);
        assert_eq!(interrupt_handle.state.reason(), DuckLakeInterruptReason::DestinationShutdown);
        resume.send(()).unwrap();
        let error =
            tokio::time::timeout(Duration::from_secs(5), task).await.unwrap().unwrap().unwrap_err();

        assert!(is_ducklake_shutdown_requested_error(&error));
        let count: i64 = setup_observer
            .query_row(
                "select count(*) from information_schema.tables where table_name = 'setup_marker'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
    }

    /// A timed-out native setup query must return without publishing the new
    /// database, leaving the previous instance available for recovery.
    #[tokio::test]
    async fn pool_refresh_timeout_interrupts_native_setup() {
        let mut manager = make_blocking_test_manager();
        manager.setup_plan = Arc::new(DuckLakeSetupPlan::from_steps(vec![DuckLakeSetupStep {
            label: "slow_setup",
            sql: "select sum(sin(i)) from range(100000000000) t(i)".to_owned(),
        }]));
        manager
            .shared_instance
            .lock()
            .unwrap()
            .execute_batch("create table original (id int)")
            .unwrap();

        let error = tokio::time::timeout(
            Duration::from_secs(5),
            manager.recreate_shared_instance_with_timeout((), Duration::from_secs(1)),
        )
        .await
        .unwrap()
        .unwrap_err();

        assert_eq!(error.description(), Some("DuckLake blocking operation timed out"));
        let count: i64 = manager
            .shared_instance
            .lock()
            .unwrap()
            .query_row("select count(*) from original", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 0);
    }

    #[test]
    fn format_query_error_detail_compacts_sql() {
        let sql = r#"CREATE TABLE lake."orders" ("id" INTEGER NOT NULL)"#;

        assert_eq!(
            format_query_error_detail(sql),
            "sql: CREATE TABLE lake.\"orders\" (\"id\" INTEGER NOT NULL)"
        );
    }

    #[test]
    fn ducklake_interrupt_state_records_first_reason() {
        let state = DuckLakeInterruptState::default();

        assert_eq!(state.reason(), DuckLakeInterruptReason::None);

        state.record(DuckLakeInterruptReason::DestinationShutdown);
        state.record(DuckLakeInterruptReason::QueryTimeout);

        assert_eq!(state.reason(), DuckLakeInterruptReason::DestinationShutdown);

        state.clear();

        assert_eq!(state.reason(), DuckLakeInterruptReason::None);
    }

    #[test]
    fn interrupt_registry_prunes_dropped_handles_during_registration() {
        let registry = DuckLakeInterruptRegistry::default();
        let first_conn =
            duckdb::Connection::open_in_memory().expect("failed to open first test connection");
        let first = Arc::new(RegisteredDuckLakeInterrupt::new(first_conn.interrupt_handle()));
        registry.register(&first);
        assert_eq!(registry.handles.lock().unwrap().len(), 1);

        drop(first);

        let second_conn =
            duckdb::Connection::open_in_memory().expect("failed to open second test connection");
        let second = Arc::new(RegisteredDuckLakeInterrupt::new(second_conn.interrupt_handle()));
        registry.register(&second);

        assert_eq!(registry.handles.lock().unwrap().len(), 1);
        assert_eq!(registry.interrupt_all(), 1);
    }

    /// Diagnostics share the watchdog deadline rather than restarting at
    /// checkout.
    #[tokio::test(start_paused = true)]
    async fn operation_timing_includes_waits_and_saturates_remaining_budget() {
        let timeout = Duration::from_secs(180);
        let deadline = Instant::now() + timeout;
        tokio::time::advance(Duration::from_secs(40)).await;
        let context = DuckLakeBlockingOperationContext::new(
            42,
            DUCKDB_BLOCKING_OPERATION_KIND,
            timeout,
            deadline,
            Arc::new(DuckLakeInterruptState::default()),
        );
        assert_eq!(context.elapsed_ms(), 40_000);
        assert_eq!(context.remaining_timeout_ms(), 140_000);
        tokio::time::advance(Duration::from_secs(145)).await;
        assert_eq!(context.elapsed_ms(), 185_000);
        assert_eq!(context.remaining_timeout_ms(), 0);
    }

    #[test]
    fn ducklake_blocking_operation_context_reports_interrupt_reason() {
        let state = Arc::new(DuckLakeInterruptState::default());
        let context = DuckLakeBlockingOperationContext::new(
            42,
            DUCKDB_BLOCKING_OPERATION_KIND,
            Duration::from_millis(250),
            Instant::now() + Duration::from_millis(250),
            Arc::clone(&state),
        );

        assert_eq!(context.operation_id(), 42);
        assert_eq!(context.operation_kind(), DUCKDB_BLOCKING_OPERATION_KIND);
        assert_eq!(context.timeout_ms(), 250);
        assert_eq!(context.interrupt_reason_label(), "none");

        state.record(DuckLakeInterruptReason::DestinationShutdown);

        assert_eq!(context.interrupt_reason_label(), "destination_shutdown");
    }

    #[test]
    fn ducklake_connection_error_redacts_postgres_catalog_password() {
        let step = DuckLakeSetupStep {
            label: "attach_catalog",
            sql: "ATTACH 'ducklake:postgres:host=''localhost'' user=''ducklake'' \
                  password=''secret''' AS lake;"
                .to_owned(),
        };
        let error = duckdb::Error::DuckDBFailure(
            duckdb::ffi::Error::new(1),
            Some(
                "attach failed: postgres:host='localhost' user='ducklake' password='secret'"
                    .to_owned(),
            ),
        );

        assert_eq!(
            DuckLakeConnectionError::setup_phase(&step, error).to_string(),
            "ducklake duckdb connection setup phase `attach_catalog` failed: attach failed: \
             postgres:host='localhost' user='ducklake' password='[redacted]'"
        );
    }

    #[test]
    fn open_duckdb_connection_registers_interrupt_before_setup_sql() {
        let manager = DuckLakeConnectionManager {
            setup_plan: Arc::new(DuckLakeSetupPlan::from_steps(vec![DuckLakeSetupStep {
                label: "configure_writer_session",
                sql: "SELECT * FROM missing_setup_table;".to_owned(),
            }])),
            ..make_blocking_test_manager()
        };

        let Err(error) = manager.open_duckdb_connection() else {
            panic!("setup should fail");
        };

        assert!(
            error.to_string().contains("configure_writer_session"),
            "unexpected setup error: {error}"
        );
        assert_eq!(
            manager
                .interrupt_registry
                .handles
                .lock()
                .expect("ducklake interrupt registry mutex should not be poisoned")
                .len(),
            1,
            "interrupt handle should be registered before setup SQL runs"
        );
    }

    /// Every signal order before and after the deadline must join the watchdog
    /// and report the expected timeout state.
    ///
    /// Time is paused so the watchdog deadline fires alone before the test
    /// wakes. With a real clock, a runner stall can expire both timers in one
    /// driver turn, and the test then signals before the watchdog observes its
    /// deadline.
    #[tokio::test(start_paused = true)]
    async fn query_watchdog_signal_order_matrix_does_not_deadlock() {
        use WatchdogSignal::{DropDoneSender, DropInterruptSender, Finish, PublishInterrupt};

        let cases: &[WatchdogSignalCase] = &[
            ("finish_before_interrupt_handle", &[Finish], false, &[], false),
            ("done_sender_dropped_before_interrupt_handle", &[DropDoneSender], false, &[], false),
            ("interrupt_sender_dropped_before_deadline", &[DropInterruptSender], false, &[], false),
            (
                "interrupt_handle_then_finish_before_deadline",
                &[PublishInterrupt, Finish],
                false,
                &[],
                false,
            ),
            (
                "interrupt_handle_then_done_sender_drop_before_deadline",
                &[PublishInterrupt, DropDoneSender],
                false,
                &[],
                false,
            ),
            (
                "finish_then_interrupt_handle_before_deadline",
                &[Finish, PublishInterrupt],
                false,
                &[],
                false,
            ),
            (
                "interrupt_handle_before_deadline_then_deadline",
                &[PublishInterrupt],
                true,
                &[],
                true,
            ),
            ("deadline_then_interrupt_handle", &[], true, &[PublishInterrupt], true),
            ("deadline_then_finish", &[], true, &[Finish], true),
            ("deadline_then_interrupt_sender_drop", &[], true, &[DropInterruptSender], true),
            ("deadline_then_done_sender_drop", &[], true, &[DropDoneSender], true),
            (
                "deadline_then_both_senders_drop",
                &[],
                true,
                &[DropDoneSender, DropInterruptSender],
                true,
            ),
            (
                "interrupt_handle_before_deadline_then_finish_after_deadline",
                &[PublishInterrupt],
                true,
                &[Finish],
                true,
            ),
        ];

        for (name, before_deadline, wait_past_deadline, after_deadline, expected_timed_out) in cases
        {
            assert_watchdog_sequence_completes(
                name,
                before_deadline,
                *wait_past_deadline,
                after_deadline,
                *expected_timed_out,
            )
            .await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_watchdog_concurrent_signal_races_do_not_deadlock() {
        for signal_after_deadline in [false, true] {
            for iteration in 0..50 {
                let (_conn, interrupt_handle) = watchdog_interrupt_handle();
                let deadline = if signal_after_deadline {
                    Instant::now() + WATCHDOG_DEADLINE
                } else {
                    Instant::now() + Duration::from_secs(1)
                };
                let mut watchdog = DuckDbQueryWatchdog::spawn(deadline);
                let interrupt_tx =
                    watchdog.interrupt_tx.take().expect("watchdog interrupt sender should exist");
                let done_tx = watchdog.done_tx.take().expect("watchdog done sender should exist");
                let watchdog_task =
                    watchdog.async_task_handle().expect("failed to extract watchdog task");
                let barrier = Arc::new(Barrier::new(3));

                let interrupt_sender = tokio::spawn({
                    let barrier = Arc::clone(&barrier);
                    let interrupt_handle = Arc::clone(&interrupt_handle);
                    async move {
                        barrier.wait().await;
                        let _ = interrupt_tx.send(interrupt_handle);
                    }
                });
                let done_sender = tokio::spawn({
                    let barrier = Arc::clone(&barrier);
                    async move {
                        barrier.wait().await;
                        let _ = done_tx.send(());
                    }
                });

                // Wait for the watchdog itself to observe the deadline. A fixed
                // sleep can expire in the same driver turn as the deadline, and
                // the watchdog then sees `done` first and correctly skips the
                // timeout.
                if signal_after_deadline {
                    tokio::time::timeout(WATCHDOG_JOIN_TIMEOUT, async {
                        while !watchdog.timed_out() {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("watchdog should observe its deadline");
                }

                barrier.wait().await;

                tokio::time::timeout(WATCHDOG_JOIN_TIMEOUT, watchdog_task)
                    .await
                    .unwrap_or_else(|_| {
                        panic!(
                            "watchdog concurrent signal race deadlocked: \
                             signal_after_deadline={signal_after_deadline}, iteration={iteration}"
                        )
                    })
                    .unwrap_or_else(|error| {
                        panic!(
                            "watchdog concurrent signal race panicked: \
                             signal_after_deadline={signal_after_deadline}, \
                             iteration={iteration}, error={error}"
                        )
                    });
                interrupt_sender.await.expect("interrupt sender task should not panic");
                done_sender.await.expect("done sender task should not panic");

                assert_eq!(
                    watchdog.timed_out(),
                    signal_after_deadline,
                    "unexpected timeout state for concurrent signal race: \
                     signal_after_deadline={signal_after_deadline}, iteration={iteration}"
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_watchdog_slow_interrupt_before_deadline_does_not_deadlock() {
        let (delayed_handle, interrupt_handle) =
            delayed_interrupt_handle(Duration::from_millis(100));
        let mut watchdog = DuckDbQueryWatchdog::spawn(Instant::now() + WATCHDOG_DEADLINE);
        let watchdog_task = watchdog.async_task_handle().expect("failed to extract watchdog task");

        watchdog.publish_query_interrupt_handle(interrupt_handle);

        tokio::time::timeout(WATCHDOG_JOIN_TIMEOUT, watchdog_task)
            .await
            .expect("watchdog with slow interrupt should not deadlock")
            .expect("watchdog task should not panic");

        assert!(watchdog.timed_out());
        assert_eq!(delayed_handle.calls(), 1);
        assert!(delayed_handle.completed());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_watchdog_slow_interrupt_after_deadline_does_not_deadlock() {
        let (delayed_handle, interrupt_handle) =
            delayed_interrupt_handle(Duration::from_millis(100));
        let mut watchdog = DuckDbQueryWatchdog::spawn(Instant::now() + WATCHDOG_DEADLINE);
        let watchdog_task = watchdog.async_task_handle().expect("failed to extract watchdog task");

        tokio::time::sleep(WATCHDOG_DEADLINE * 2).await;
        watchdog.publish_query_interrupt_handle(interrupt_handle);

        tokio::time::timeout(WATCHDOG_JOIN_TIMEOUT, watchdog_task)
            .await
            .expect("watchdog with slow late interrupt should not deadlock")
            .expect("watchdog task should not panic");

        assert!(watchdog.timed_out());
        assert_eq!(delayed_handle.calls(), 1);
        assert!(delayed_handle.completed());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn query_watchdog_finish_while_slow_interrupt_is_running_does_not_deadlock() {
        let (delayed_handle, interrupt_handle) =
            delayed_interrupt_handle(Duration::from_millis(100));
        let mut watchdog = DuckDbQueryWatchdog::spawn(Instant::now() + WATCHDOG_DEADLINE);
        let watchdog_task = watchdog.async_task_handle().expect("failed to extract watchdog task");

        watchdog.publish_query_interrupt_handle(interrupt_handle);
        wait_for_delayed_interrupt_to_start(&delayed_handle).await;
        watchdog.finish();

        tokio::time::timeout(WATCHDOG_JOIN_TIMEOUT, watchdog_task)
            .await
            .expect("watchdog should finish after slow interrupt returns")
            .expect("watchdog task should not panic");

        assert!(watchdog.timed_out());
        assert_eq!(delayed_handle.calls(), 1);
        assert!(delayed_handle.completed());
    }

    /// A blocking `interrupt()` holds the only worker, so no other task runs
    /// until it returns.
    ///
    /// The test body runs on the `block_on` thread, not on the worker. That
    /// lets it see the interrupt start and spawn the observer while the
    /// worker is still blocked. The check relies on ordering, not
    /// wall-clock timers, so a runner stall cannot let the observer run
    /// before the interrupt.
    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn query_watchdog_slow_interrupt_starves_single_worker_runtime_until_it_returns() {
        let (delayed_handle, interrupt_handle) =
            delayed_interrupt_handle(Duration::from_millis(100));
        let mut watchdog = DuckDbQueryWatchdog::spawn(Instant::now() + WATCHDOG_DEADLINE);
        let watchdog_task = watchdog.async_task_handle().expect("failed to extract watchdog task");

        watchdog.publish_query_interrupt_handle(interrupt_handle);
        wait_for_delayed_interrupt_to_start(&delayed_handle).await;
        let observer_task = tokio::spawn({
            let delayed_handle = Arc::clone(&delayed_handle);
            async move { delayed_handle.completed() }
        });

        tokio::time::timeout(WATCHDOG_JOIN_TIMEOUT, watchdog_task)
            .await
            .expect("watchdog should not deadlock on a single worker runtime")
            .expect("watchdog task should not panic");
        let interrupt_completed_before_observer =
            observer_task.await.expect("observer task should not panic");

        assert!(watchdog.timed_out());
        assert_eq!(delayed_handle.calls(), 1);
        assert!(delayed_handle.completed());
        assert!(
            interrupt_completed_before_observer,
            "single worker runtime should not poll other async tasks while interrupt() blocks"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn query_watchdog_slow_interrupts_serialize_on_single_worker_runtime() {
        let interrupt_delay = Duration::from_millis(100);
        let (first_delayed_handle, first_interrupt_handle) =
            delayed_interrupt_handle(interrupt_delay);
        let (second_delayed_handle, second_interrupt_handle) =
            delayed_interrupt_handle(interrupt_delay);
        let mut first_watchdog = DuckDbQueryWatchdog::spawn(Instant::now() + WATCHDOG_DEADLINE);
        let mut second_watchdog = DuckDbQueryWatchdog::spawn(Instant::now() + WATCHDOG_DEADLINE);
        let first_watchdog_task =
            first_watchdog.async_task_handle().expect("failed to extract first watchdog task");
        let second_watchdog_task =
            second_watchdog.async_task_handle().expect("failed to extract second watchdog task");
        let started_at = std::time::Instant::now();

        first_watchdog.publish_query_interrupt_handle(first_interrupt_handle);
        second_watchdog.publish_query_interrupt_handle(second_interrupt_handle);

        tokio::time::timeout(WATCHDOG_JOIN_TIMEOUT, async {
            let (first_result, second_result) =
                tokio::join!(first_watchdog_task, second_watchdog_task);
            first_result.expect("first watchdog task should not panic");
            second_result.expect("second watchdog task should not panic");
        })
        .await
        .expect("serialized slow interrupts should not deadlock on a single worker runtime");

        assert!(first_watchdog.timed_out());
        assert!(second_watchdog.timed_out());
        assert_eq!(first_delayed_handle.calls(), 1);
        assert_eq!(second_delayed_handle.calls(), 1);
        assert!(first_delayed_handle.completed());
        assert!(second_delayed_handle.completed());
        assert!(
            started_at.elapsed() >= interrupt_delay * 2,
            "single worker runtime should serialize blocking interrupt() calls"
        );
    }

    #[tokio::test]
    async fn query_watchdog_marks_timeout_when_handle_arrives_after_deadline() {
        let opened = make_blocking_test_manager()
            .open_duckdb_connection()
            .expect("failed to open blocking test connection");
        let mut watchdog = DuckDbQueryWatchdog::spawn(Instant::now() + Duration::from_millis(10));
        let watchdog_task = watchdog.async_task_handle().expect("failed to extract watchdog task");

        tokio::time::sleep(Duration::from_millis(20)).await;
        watchdog.publish_interrupt_handle(opened.conn.interrupt_handle());

        watchdog_task.await.expect("watchdog task should not panic");

        assert!(
            watchdog.timed_out(),
            "watchdog should remain timed out when the interrupt handle is published after the \
             deadline"
        );
    }

    #[tokio::test]
    async fn interrupt_all_connections_cancels_running_query() {
        let manager = make_blocking_test_manager();
        let pool = Arc::new(
            build_warm_ducklake_pool(manager.clone(), NonZeroU16::MIN, "test", ())
                .await
                .expect("failed to build blocking test pool"),
        );
        let blocking_slots = Arc::new(Semaphore::new(1));
        let (query_started_tx, query_started_rx) = oneshot::channel();

        let query_task = tokio::spawn({
            let pool = Arc::clone(&pool);
            let blocking_slots = Arc::clone(&blocking_slots);
            async move {
                run_duckdb_blocking_with_timeout(
                    pool,
                    blocking_slots,
                    Duration::from_secs(30),
                    move |conn| -> EtlResult<()> {
                        let _ = query_started_tx.send(());
                        conn.query_row(
                            "SELECT COUNT(*) FROM range(10000000) t1, range(1000000) t2;",
                            [],
                            |row| row.get::<_, i64>(0),
                        )
                        .map_err(|source| {
                            classified_error(
                                ErrorKind::DestinationQueryFailed,
                                "DuckLake interrupt test query failed",
                                RedactedDuckDbError::from(source),
                            )
                        })?;
                        Ok(())
                    },
                )
                .await
            }
        });

        query_started_rx.await.expect("query should start before interrupt");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            manager.interrupt_all_connections() >= 1,
            "expected at least one registered connection to be interrupted"
        );

        let error = tokio::time::timeout(Duration::from_secs(5), query_task)
            .await
            .expect("interrupted query should finish promptly")
            .expect("interrupt test task should not panic")
            .expect_err("interrupted query should fail");

        assert_eq!(error.kind(), ErrorKind::DestinationQueryFailed);
        assert_eq!(error.description(), Some("DuckLake interrupt test query failed"));
    }

    #[tokio::test]
    async fn shutdown_requested_skips_new_blocking_operations() {
        let manager = make_blocking_test_manager();
        let pool = Arc::new(
            build_warm_ducklake_pool(manager.clone(), NonZeroU16::MIN, "shutdown-skip-test", ())
                .await
                .expect("failed to build blocking test pool"),
        );
        let blocking_slots = Arc::new(Semaphore::new(1));

        manager.interrupt_all_connections_for_shutdown();

        let error = run_duckdb_blocking(pool, blocking_slots, |_| Ok(())).await.unwrap_err();
        assert!(is_ducklake_shutdown_requested_error(&error));
    }
}
