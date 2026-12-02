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
            "create table shared_table (id integer); insert into shared_table values (1); create \
             temporary table local_table (id integer); insert into local_table values (2);",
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
    *manager.refresh_pause.lock().unwrap() = Some(NativeRefreshPause { started, resume: release });
    let task = tokio::spawn({
        let manager = manager.clone();
        async move { manager.recreate_shared_instance_with_timeout(guard, Duration::from_secs(1)).await }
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
    let mut drain =
        Box::pin(drain_duckdb_blocking_operations(Arc::clone(&slots), NonZeroU16::new(2).unwrap()));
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
    *manager.refresh_pause.lock().unwrap() = Some(NativeRefreshPause { started, resume: release });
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
        sql: "ATTACH 'ducklake:postgres:host=''localhost'' user=''ducklake'' password=''secret''' \
              AS lake;"
            .to_owned(),
    };
    let error = duckdb::Error::DuckDBFailure(
        duckdb::ffi::Error::new(1),
        Some(
            "attach failed: postgres:host='localhost' user='ducklake' password='secret'".to_owned(),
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
        ("interrupt_handle_before_deadline_then_deadline", &[PublishInterrupt], true, &[], true),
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

    for (name, before_deadline, wait_past_deadline, after_deadline, expected_timed_out) in cases {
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
                         signal_after_deadline={signal_after_deadline}, iteration={iteration}, \
                         error={error}"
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
    let (delayed_handle, interrupt_handle) = delayed_interrupt_handle(Duration::from_millis(100));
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
    let (delayed_handle, interrupt_handle) = delayed_interrupt_handle(Duration::from_millis(100));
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
    let (delayed_handle, interrupt_handle) = delayed_interrupt_handle(Duration::from_millis(100));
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
    let (delayed_handle, interrupt_handle) = delayed_interrupt_handle(Duration::from_millis(100));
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
    let (first_delayed_handle, first_interrupt_handle) = delayed_interrupt_handle(interrupt_delay);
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
        let (first_result, second_result) = tokio::join!(first_watchdog_task, second_watchdog_task);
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
