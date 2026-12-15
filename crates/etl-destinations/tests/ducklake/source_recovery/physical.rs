//! Restore real base backups on new timelines using local PostgreSQL server
//! tools.

use std::{fs, net::TcpListener, process::Stdio, time::Duration};

use etl::{
    config::{PgConnectionConfig, TlsConfig},
    error::ErrorKind,
    event::EventType,
    postgres::client::PgReplicationClient,
    store::{PostgresStore, StateStore, TableStateLifecycleStore, TableStateType, WorkerType},
    test_utils::{
        event::EventCondition,
        pipeline::random_pipeline_id,
        store::{TestStore, wait_for_table_state_type, wait_for_table_sync_complete},
    },
};
use etl_postgres::source::connect_to_source_database;
use sqlx::PgPool;
use tempfile::{TempDir, tempdir};
use tokio::{
    process::{Child, Command},
    time::{sleep, timeout},
};

use crate::{
    ducklake::source_recovery::{
        pipeline, rows, seed, start_copy, write_new_future, write_old_future,
    },
    support::ducklake::create_test_lake,
};

/// Runs one PostgreSQL fixture utility with public, locally generated inputs.
async fn utility(command: &mut Command) {
    let output = command.kill_on_drop(true).output().await.unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
}

/// An isolated loopback postmaster. Killing the parent also releases child
/// sessions.
struct Cluster {
    child: Child,
    config: PgConnectionConfig,
    directory: TempDir,
}

impl Cluster {
    /// Initializes a new WAL stream independent of the test suite's catalog
    /// server.
    async fn fresh() -> Self {
        let directory = tempdir().unwrap();
        utility(Command::new("initdb").arg("-D").arg(directory.path()).args([
            "-U",
            "postgres",
            "-A",
            "trust",
            "--no-locale",
            "-E",
            "UTF8",
            "--no-sync",
        ]))
        .await;
        Self::start(directory).await
    }

    /// Starts a private postmaster and waits until recovery has finished.
    async fn start(directory: TempDir) -> Self {
        let port = TcpListener::bind(("127.0.0.1", 0)).unwrap().local_addr().unwrap().port();
        let config = PgConnectionConfig {
            host: "127.0.0.1".into(),
            hostaddr: None,
            port,
            username: "postgres".into(),
            name: "postgres".into(),
            password: None,
            tls: TlsConfig::disabled(),
            keepalive: Default::default(),
        };
        let log = directory.path().join("fixture-server.log");
        let stderr = fs::File::create(&log).unwrap();
        let mut child = Command::new("postgres")
            .arg("-D")
            .arg(directory.path())
            .args([
                "-h",
                "127.0.0.1",
                "-p",
                &port.to_string(),
                "-c",
                "wal_level=logical",
                "-c",
                "unix_socket_directories=",
                "-c",
                "restore_command=false",
            ])
            .stdout(Stdio::null())
            .stderr(stderr)
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        timeout(Duration::from_secs(30), async {
            loop {
                assert!(child.try_wait().unwrap().is_none());
                if let Ok(pool) = connect_to_source_database(&config, 0, 1, None).await
                    && sqlx::query_scalar::<_, bool>("select not pg_is_in_recovery()")
                        .fetch_one(&pool)
                        .await
                        .unwrap_or(false)
                {
                    break;
                }
                sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!("temporary Postgres did not start: {}", fs::read_to_string(log).unwrap())
        });
        Self { child, config, directory }
    }

    /// Copies the online cluster with its recovery WAL before the abandoned
    /// transaction.
    async fn backup(&self) -> TempDir {
        let directory = tempdir().unwrap();
        fs::set_permissions(
            directory.path(),
            fs::metadata(self.directory.path()).unwrap().permissions(),
        )
        .unwrap();
        utility(
            Command::new("pg_basebackup")
                .args([
                    "-h",
                    "127.0.0.1",
                    "-p",
                    &self.config.port.to_string(),
                    "-U",
                    "postgres",
                    "-X",
                    "stream",
                    "--checkpoint=fast",
                    "--no-sync",
                    "-D",
                ])
                .arg(directory.path()),
        )
        .await;
        fs::write(directory.path().join("recovery.signal"), []).unwrap();
        directory
    }

    /// Shuts down cleanly before removing the temporary cluster.
    async fn stop(mut self) {
        utility(
            Command::new("pg_ctl")
                .arg("-D")
                .arg(self.directory.path())
                .args(["-m", "fast", "-w", "stop"]),
        )
        .await;
        assert!(self.child.wait().await.unwrap().success());
    }
}

/// Advances WAL by at least one segment regardless of table contents.
async fn advance_wal(source: &PgPool) {
    sqlx::raw_sql(
        "create temporary table if not exists wal_padding(i int); insert into wal_padding values \
         (1);
        select pg_logical_emit_message(false,'etl_test','padding'); select pg_switch_wal()",
    )
    .execute(source)
    .await
    .unwrap();
}

/// Captures a backup, advances the original lake, restores, and resynchronizes.
async fn restored_branch(overtake_old_tip: bool) {
    let first = Cluster::fresh().await;
    let (source, table) = seed(&first.config).await;
    let lake = create_test_lake("physical_restore").await;
    let id = random_pipeline_id();
    let store = PostgresStore::new(id.as_str(), first.config.clone()).await.unwrap();
    let (mut original, target) = pipeline(&lake, &first.config, &store, &id).await;
    original.start().await.unwrap();
    let deadline = Duration::from_secs(30);
    wait_for_table_sync_complete(&store, table, deadline).await.unwrap();
    let applied =
        target.wait_for_events(vec![EventCondition::TableCount(EventType::Update, table, 1)]).await;
    sqlx::query("update public.items set value = 'snapshot' where id = 1")
        .execute(&source)
        .await
        .unwrap();
    timeout(deadline, applied.notified()).await.unwrap();
    wait_for_table_state_type(&store, table, TableStateType::Ready, deadline).await.unwrap();
    let baseline = store.get_replication_checkpoint(WorkerType::Apply).await.unwrap().unwrap();
    let backup = first.backup().await;

    for _ in 0..4 {
        advance_wal(&source).await;
    }
    write_old_future(&source, &target, table).await;
    original.shutdown_and_wait().await.unwrap();
    drop(target);
    drop(store);
    let history = PgReplicationClient::connect(first.config.clone())
        .await
        .unwrap()
        .source()
        .history()
        .await
        .unwrap();
    assert_eq!(rows(&lake), [(1, "snapshot".into()), (9, "abandoned".into())]);
    source.close().await;
    first.stop().await;

    let restored = Cluster::start(backup).await;
    let source = connect_to_source_database(&restored.config, 0, 2, None).await.unwrap();
    if overtake_old_tip {
        for _ in 0..8 {
            advance_wal(&source).await;
        }
    }
    let recovered = PgReplicationClient::connect(restored.config.clone())
        .await
        .unwrap()
        .source()
        .history()
        .await
        .unwrap();
    assert_ne!(recovered.branch(), history.branch());
    assert_eq!(recovered.tip() > history.tip(), overtake_old_tip);
    assert!(!recovered.is_compatible(history.branch(), history.tip()));

    // The source-side state rewinds with the backup. Only the lake remembers
    // writes from beyond the fork.
    let store = PostgresStore::new(id.as_str(), restored.config.clone()).await.unwrap();
    let restored_checkpoint =
        store.get_replication_checkpoint(WorkerType::Apply).await.unwrap().unwrap();
    assert!(restored_checkpoint >= baseline);
    assert!(recovered.is_compatible(history.branch(), restored_checkpoint));
    let (mut stale, _) = pipeline(&lake, &restored.config, &store, &id).await;
    let error = stale.start().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidState);
    assert_eq!(error.description(), Some("DuckLake replay source requires a full resync"));
    drop(stale);
    store.reset_table_states_for_resync().await.unwrap();
    let (mut clean, target) = pipeline(&lake, &restored.config, &store, &id).await;
    clean.start().await.unwrap();
    wait_for_table_sync_complete(&store, table, deadline).await.unwrap();
    write_new_future(&source, &target, table).await;
    clean.shutdown_and_wait().await.unwrap();
    drop(target);
    drop(store);
    assert_eq!(rows(&lake), [(1, "updated".into()), (2, "new".into())]);
    source.close().await;
    restored.stop().await;
}

/// A restore can replay inside the numeric gap left by the old primary.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires initdb, postgres, pg_ctl, and pg_basebackup on PATH as a non-root user"]
async fn base_backup_recovery_below_old_tip() {
    restored_branch(false).await;
}

/// A busy restored source can pass the previous numeric tip before
/// reconnecting.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires initdb, postgres, pg_ctl, and pg_basebackup on PATH as a non-root user"]
async fn base_backup_recovery_past_old_tip() {
    restored_branch(true).await;
}

/// Two fresh clusters can generate the same database and table OIDs and
/// overlapping WAL.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires initdb, postgres, and pg_ctl on PATH as a non-root user"]
async fn independent_clusters_replace_snapshot_with_overlapping_wal() {
    let first = Cluster::fresh().await;
    let second = Cluster::fresh().await;
    let (source, table) = seed(&first.config).await;
    let (replacement, new_table) = seed(&second.config).await;
    assert_eq!(table, new_table);
    let lake = create_test_lake("physical_rebuild").await;
    let id = random_pipeline_id();
    let store = TestStore::new();
    let (mut original, target) = pipeline(&lake, &first.config, &store, &id).await;
    start_copy(&mut original, &store, table).await;
    for _ in 0..4 {
        advance_wal(&source).await;
    }
    write_old_future(&source, &target, table).await;
    original.shutdown_and_wait().await.unwrap();
    drop(target);
    let old = PgReplicationClient::connect(first.config.clone())
        .await
        .unwrap()
        .source()
        .history()
        .await
        .unwrap();
    let fresh = TestStore::new();
    let (mut rebuilt, target) = pipeline(&lake, &second.config, &fresh, &id).await;
    start_copy(&mut rebuilt, &fresh, new_table).await;
    write_new_future(&replacement, &target, new_table).await;
    rebuilt.shutdown_and_wait().await.unwrap();
    drop(target);
    let new = PgReplicationClient::connect(second.config.clone())
        .await
        .unwrap()
        .source()
        .history()
        .await
        .unwrap();
    assert!(new.tip() < old.tip());
    assert_eq!(rows(&lake), [(1, "updated".into()), (2, "new".into())]);
    source.close().await;
    replacement.close().await;
    first.stop().await;
    second.stop().await;
}

/// A compatible fork without a surviving slot can hide writes committed
/// before ETL reconnects. A full copy must include that interval.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires initdb, postgres, pg_ctl, and pg_basebackup on PATH as a non-root user"]
async fn promotion_without_slot_requires_copy_including_preconnect_writes() {
    let first = Cluster::fresh().await;
    let (source, table) = seed(&first.config).await;
    let lake = create_test_lake("compatible_promotion").await;
    let id = random_pipeline_id();
    let store = TestStore::new();
    let (mut original, target) = pipeline(&lake, &first.config, &store, &id).await;
    start_copy(&mut original, &store, table).await;
    write_old_future(&source, &target, table).await;
    original.shutdown_and_wait().await.unwrap();
    drop(target);
    let backup = first.backup().await;
    source.close().await;
    first.stop().await;

    let promoted = Cluster::start(backup).await;
    let source = connect_to_source_database(&promoted.config, 0, 2, None).await.unwrap();
    sqlx::query("insert into public.items values (3, 'before reconnect')")
        .execute(&source)
        .await
        .unwrap();

    let (mut stale, _) = pipeline(&lake, &promoted.config, &store, &id).await;
    assert_eq!(stale.start().await.unwrap_err().kind(), ErrorKind::InvalidState);
    drop(stale);

    store.reset_table_states_for_resync().await.unwrap();
    let (mut resumed, target) = pipeline(&lake, &promoted.config, &store, &id).await;
    start_copy(&mut resumed, &store, table).await;
    write_new_future(&source, &target, table).await;
    resumed.shutdown_and_wait().await.unwrap();
    drop(target);

    assert_eq!(
        rows(&lake),
        [
            (1, "updated".into()),
            (2, "new".into()),
            (3, "before reconnect".into()),
            (9, "abandoned".into())
        ]
    );
    source.close().await;
    promoted.stop().await;
}

/// Two independent promotions of exactly the same backup have the same
/// ancestry. A later numeric WAL tip cannot establish continuity.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires local PostgreSQL server tools as a non-root user"]
async fn identical_fork_coordinates_cannot_authorize_an_independent_restore() {
    let origin = Cluster::fresh().await;
    let (source, table) = seed(&origin.config).await;
    let backup = origin.backup().await;
    let twin = tempdir().unwrap();
    fs::set_permissions(twin.path(), fs::metadata(backup.path()).unwrap().permissions()).unwrap();
    utility(Command::new("cp").arg("-R").arg(backup.path().join(".")).arg(twin.path())).await;
    source.close().await;
    origin.stop().await;

    let first = Cluster::start(backup).await;
    let lake = create_test_lake("identical_forks").await;
    let id = random_pipeline_id();
    let store = TestStore::new();
    let (mut original, target) = pipeline(&lake, &first.config, &store, &id).await;
    start_copy(&mut original, &store, table).await;
    let source = connect_to_source_database(&first.config, 0, 2, None).await.unwrap();
    write_old_future(&source, &target, table).await;
    original.shutdown_and_wait().await.unwrap();
    drop(target);
    let old = PgReplicationClient::connect(first.config.clone())
        .await
        .unwrap()
        .source()
        .history()
        .await
        .unwrap();
    source.close().await;
    first.stop().await;

    let second = Cluster::start(twin).await;
    let source = connect_to_source_database(&second.config, 0, 2, None).await.unwrap();
    sqlx::query("insert into public.items values (2, 'independent')")
        .execute(&source)
        .await
        .unwrap();
    for _ in 0..3 {
        advance_wal(&source).await;
    }
    let new = PgReplicationClient::connect(second.config.clone())
        .await
        .unwrap()
        .source()
        .history()
        .await
        .unwrap();
    assert_eq!(new.branch(), old.branch());
    assert!(new.is_compatible(old.branch(), old.tip()));
    assert_ne!(new.server_start(), old.server_start());

    let (mut stale, _) = pipeline(&lake, &second.config, &store, &id).await;
    assert_eq!(stale.start().await.unwrap_err().kind(), ErrorKind::InvalidState);
    drop(stale);
    store.reset_table_states_for_resync().await.unwrap();

    let (mut clean, _) = pipeline(&lake, &second.config, &store, &id).await;
    start_copy(&mut clean, &store, table).await;
    clean.shutdown_and_wait().await.unwrap();

    assert_eq!(rows(&lake), [(1, "snapshot".into()), (2, "independent".into())]);
    source.close().await;
    second.stop().await;
}
