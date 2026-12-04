use std::{
    collections::BTreeSet,
    num::{NonZeroU16, NonZeroU64},
    sync::LazyLock,
    time::Duration,
};

use etl::{
    config::{
        BatchConfig, IntoConnectOptions, InvalidatedSlotBehavior, MemoryBackpressureConfig,
        PgConnectionConfig, PgConnectionOptions, PipelineConfig, TableSyncCopyConfig,
    },
    error::ErrorKind,
    migrations::run_migrations,
    pipeline::Pipeline,
    postgres::{
        client::PgReplicationClient,
        migrations::{
            ETL_SCHEMA_LOCK_ID, postgres_store_migrations_applied, run_source_migrations,
        },
    },
    store::{MemoryStore, PostgresStore, StateStore, WorkerType},
    test_utils::{memory_destination::MemoryDestination, pipeline::test_slot_name},
};
use etl_postgres::{
    test_utils::{
        local_tls_config_from_env, test_database_port_from_env, test_database_replica_port_from_env,
    },
    tokio::test_utils::PgDatabase,
};
use etl_telemetry::tracing::init_test_tracing;
use futures::StreamExt;
use pg_escape::quote_literal;
use postgres_replication::protocol::{LogicalReplicationMessage, ReplicationMessage};
use sqlx::{
    Connection, Executor, PgConnection, migrate::Migrator, postgres::PgConnectOptions, query,
};
use tokio::{time::timeout, try_join};
use tokio_postgres::{Client, types::PgLsn};
use uuid::Uuid;

use crate::support::role::with_test_role;

const DEFAULT_DATABASE_HOST: &str = "localhost";
const DEFAULT_DATABASE_USERNAME: &str = "postgres";
const DEFAULT_DATABASE_PASSWORD: &str = "postgres";
const POSTGRES_STORE_BASE_VERSION: i64 = 20250827000000;
const POSTGRES_STORE_PRE_COMPOSITE_SNAPSHOT_VERSION: i64 = 20260610120000;
const POSTGRES_STORE_PRE_CREATING_STATUS_VERSION: i64 = 20260810120000;
const POSTGRES_STORE_PRE_PIPELINE_ID_V2_VERSION: i64 = 20261002120100;
const POSTGRES_STORE_PRE_MISSING_VALUE_VERSION: i64 = 20261104120000;
const SOURCE_PRE_PUBLICATION_SCHEMA_CHANGE_VERSION: i64 = 20260415100000;
const SOURCE_PRE_PRIMARY_KEY_DEFERRABILITY_VERSION: i64 = 20260724120000;
const SOURCE_PRE_ORDERED_DDL_MESSAGES_VERSION: i64 = 20261109120000;
const APP_NAME_TEST_MIGRATIONS: &str = "supabase_etl_test_migrations";

static TEST_MIGRATION_OPTIONS: LazyLock<PgConnectionOptions> =
    LazyLock::new(|| PgConnectionOptions::builder(APP_NAME_TEST_MIGRATIONS).build());

fn local_pg_connection_config() -> PgConnectionConfig {
    PgConnectionConfig {
        host: std::env::var("TESTS_DATABASE_HOST").unwrap_or(DEFAULT_DATABASE_HOST.into()),
        hostaddr: None,
        port: test_database_port_from_env(),
        name: Uuid::new_v4().to_string(),
        username: std::env::var("TESTS_DATABASE_USERNAME")
            .unwrap_or(DEFAULT_DATABASE_USERNAME.into()),
        password: std::env::var("TESTS_DATABASE_PASSWORD")
            .ok()
            .or(Some(DEFAULT_DATABASE_PASSWORD.into()))
            .map(Into::into),
        tls: local_tls_config_from_env(),
        keepalive: Default::default(),
    }
}

async fn spawn_unmigrated_database() -> PgDatabase<Client> {
    PgDatabase::new(local_pg_connection_config()).await
}

async fn query_bool(database: &PgDatabase<Client>, query: &str) -> bool {
    let client = database.client.as_ref().expect("database client should be initialized");
    let row = client.query_one(query, &[]).await.unwrap();

    row.get(0)
}

async fn source_helper_exists(database: &PgDatabase<Client>) -> bool {
    query_bool(
        database,
        "select exists (
            select 1
            from pg_catalog.pg_proc p
            join pg_catalog.pg_namespace n on n.oid = p.pronamespace
            where n.nspname = 'etl'
              and p.proname = 'describe_table_schema'
        )",
    )
    .await
}

async fn postgres_store_table_exists(database: &PgDatabase<Client>) -> bool {
    query_bool(database, "select to_regclass('etl.replication_state') is not null").await
}

async fn applied_migration_versions(database: &PgDatabase<Client>) -> Vec<i64> {
    let client = database.client.as_ref().expect("database client should be initialized");
    let rows = client
        .query("select version from etl._sqlx_migrations order by version", &[])
        .await
        .unwrap();

    rows.into_iter().map(|row| row.get(0)).collect()
}

async fn migration_connection(connection_config: &PgConnectionConfig) -> PgConnection {
    let options: PgConnectOptions = connection_config.with_db(Some(&TEST_MIGRATION_OPTIONS));
    let mut conn = PgConnection::connect_with(&options).await.unwrap();

    conn.execute("set client_min_messages = warning;").await.unwrap();
    conn.execute("create schema if not exists etl;").await.unwrap();
    conn.execute("set search_path = 'etl';").await.unwrap();

    conn
}

fn source_migrator() -> Migrator {
    let mut migrator = sqlx::migrate!("./migrations/source");
    migrator.set_ignore_missing(true);
    migrator
}

fn postgres_store_migrator() -> Migrator {
    let mut migrator = sqlx::migrate!("./migrations/postgres_store");
    migrator.set_ignore_missing(true);
    migrator
}

fn up_migration_versions(migrator: Migrator) -> Vec<i64> {
    let mut versions = migrator
        .iter()
        .filter(|migration| migration.migration_type.is_up_migration())
        .map(|migration| migration.version)
        .collect::<Vec<_>>();
    versions.sort_unstable();
    versions
}

fn source_migration_versions() -> Vec<i64> {
    up_migration_versions(source_migrator())
}

fn postgres_store_migration_versions() -> Vec<i64> {
    up_migration_versions(postgres_store_migrator())
}

fn all_split_migration_versions() -> Vec<i64> {
    let mut versions = postgres_store_migration_versions();
    versions.extend(source_migration_versions());
    versions.sort_unstable();
    versions
}

fn assert_migration_set_is_reversible(migration_set: &str, migrator: Migrator) {
    let mut up_versions = BTreeSet::new();
    let mut down_versions = BTreeSet::new();

    for migration in migrator.iter() {
        if migration.migration_type.is_up_migration() {
            up_versions.insert(migration.version);
        } else if migration.migration_type.is_down_migration() {
            down_versions.insert(migration.version);
        } else {
            panic!(
                "{migration_set} migration {} is not reversible; use `sqlx migrate add -r`",
                migration.version
            );
        }
    }

    assert_eq!(up_versions, down_versions);
}

fn pipeline_config(pg_connection: PgConnectionConfig) -> PipelineConfig {
    PipelineConfig {
        id: "1".into(),
        publication_name: "missing_publication".to_owned(),
        pg_connection,
        store_pg_connection: None,
        replication_slot: Default::default(),
        batch: BatchConfig {
            max_fill_ms: 5000,
            memory_budget_ratio: 0.2,
            max_bytes: NonZeroU64::new(8 * 1024 * 1024).unwrap(),
        },
        table_error_retry_delay_ms: 10000,
        table_error_retry_max_attempts: PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_MAX_ATTEMPTS,
        max_table_sync_workers: PipelineConfig::DEFAULT_MAX_TABLE_SYNC_WORKERS,
        max_copy_connections_per_table: NonZeroU16::new(2).unwrap(),
        memory_refresh_interval_ms: PipelineConfig::DEFAULT_MEMORY_REFRESH_INTERVAL_MS,
        table_sync_monitor_refresh_interval_ms:
            PipelineConfig::DEFAULT_TABLE_SYNC_MONITOR_REFRESH_INTERVAL_MS,
        replication_lag_refresh_interval_ms:
            PipelineConfig::DEFAULT_REPLICATION_LAG_REFRESH_INTERVAL_MS,
        settle_durable_interval_ms: None,
        memory_backpressure: Some(MemoryBackpressureConfig::default()),
        table_sync_copy: TableSyncCopyConfig::default(),
        invalidated_slot_behavior: InvalidatedSlotBehavior::default(),
        run_source_migrations: true,
        drain_on_shutdown: true,
        shutdown_drain_timeout_ms: PipelineConfig::DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS,
        emit_egress_metrics: PipelineConfig::DEFAULT_EMIT_EGRESS_METRICS,
    }
}

#[test]
fn split_migration_sets_are_reversible() {
    assert_migration_set_is_reversible("postgres_store", postgres_store_migrator());
    assert_migration_set_is_reversible("source", source_migrator());
}

#[test]
fn split_migration_versions_are_globally_unique() {
    let mut seen = BTreeSet::new();

    for (migration_set, version) in postgres_store_migration_versions()
        .into_iter()
        .map(|version| ("postgres_store", version))
        .chain(source_migration_versions().into_iter().map(|version| ("source", version)))
    {
        assert!(
            seen.insert(version),
            "migration version {version} is duplicated in the {migration_set} migration set"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_start_runs_source_migrations_without_postgres_store_tables() {
    init_test_tracing();

    let database = spawn_unmigrated_database().await;
    assert!(!source_helper_exists(&database).await);
    assert!(!postgres_store_table_exists(&database).await);

    let store = MemoryStore::new();
    let destination = MemoryDestination::new(store.clone());
    let mut pipeline = Pipeline::new(pipeline_config(database.config.clone()), store, destination);

    let error = pipeline.start().await.unwrap_err();
    assert!(!error.is_postgres_dial_failure());

    assert!(source_helper_exists(&database).await);
    assert!(!postgres_store_table_exists(&database).await);
    assert_eq!(applied_migration_versions(&database).await, source_migration_versions());
}

/// A reachable server rejecting startup credentials must keep its ordinary
/// authentication error.
#[tokio::test]
async fn source_network_failure_excludes_rejected_credentials() {
    let database = spawn_unmigrated_database().await;
    let mut config = database.config.clone();
    config.username = "nonexistent_source_test_role".to_owned();
    config.password = Some("placeholder".into());

    let migration = run_source_migrations(&config).await.unwrap_err();
    assert_eq!(migration.kind(), ErrorKind::SourceConnectionFailed);
    assert!(!migration.is_postgres_dial_failure());
    let store = PostgresStore::new("1", config.clone()).await.unwrap_err();
    assert_eq!(store.kind(), ErrorKind::SourceError);
    assert!(!store.is_postgres_dial_failure());

    let mut pipeline_config = pipeline_config(config);
    pipeline_config.run_source_migrations = false;
    let store = MemoryStore::new();
    let mut pipeline = Pipeline::new(pipeline_config, store.clone(), MemoryDestination::new(store));
    let error = pipeline.start().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SourceAuthenticationError);
    assert!(!error.is_postgres_dial_failure());
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_store_startup_runs_only_postgres_store_migrations() {
    init_test_tracing();

    let database = spawn_unmigrated_database().await;
    assert!(!source_helper_exists(&database).await);
    assert!(!postgres_store_table_exists(&database).await);

    let _store = PostgresStore::new("1", database.config.clone()).await.unwrap();

    assert!(!source_helper_exists(&database).await);
    assert!(postgres_store_table_exists(&database).await);
    assert_eq!(applied_migration_versions(&database).await, postgres_store_migration_versions());
}

/// Readiness checks leave an uninitialized database unchanged.
#[tokio::test(flavor = "multi_thread")]
async fn store_migration_readiness_without_history_is_read_only() {
    let database = spawn_unmigrated_database().await;
    let options: PgConnectOptions = database.config.with_db(Some(&TEST_MIGRATION_OPTIONS));
    let mut conn = PgConnection::connect_with(&options).await.unwrap();

    let mut tx = conn.begin().await.unwrap();
    tx.execute("set transaction read only").await.unwrap();
    assert!(!postgres_store_migrations_applied(&mut tx).await.unwrap());
    assert!(query_bool(&database, "select to_regnamespace('etl') is null").await);
    tx.commit().await.unwrap();

    conn.execute("create schema etl").await.unwrap();
    let mut tx = conn.begin().await.unwrap();
    tx.execute("set transaction read only").await.unwrap();
    assert!(!postgres_store_migrations_applied(&mut tx).await.unwrap());
    assert!(query_bool(&database, "select to_regclass('etl._sqlx_migrations') is null").await);
    tx.commit().await.unwrap();
}

/// Store readiness waits for actual schema migrations to commit, independently
/// of newer source migration versions in the shared history.
#[tokio::test(flavor = "multi_thread")]
async fn store_migration_readiness_waits_for_commit() {
    let database = spawn_unmigrated_database().await;
    let mut conn = migration_connection(&database.config).await;
    source_migrator().run_direct(None, &mut conn, false).await.unwrap();
    postgres_store_migrator()
        .run_direct(Some(POSTGRES_STORE_PRE_PIPELINE_ID_V2_VERSION), &mut conn, false)
        .await
        .unwrap();
    assert!(postgres_store_table_exists(&database).await);

    let mut reader = migration_connection(&database.config).await;
    let mut read_tx = reader.begin().await.unwrap();
    read_tx.execute("set transaction read only").await.unwrap();
    assert!(!postgres_store_migrations_applied(&mut read_tx).await.unwrap());

    // Hold the real migrations and their history rows in an outer transaction.
    let mut migration = conn.begin().await.unwrap();
    postgres_store_migrator().run_direct(None, &mut *migration, false).await.unwrap();
    assert!(postgres_store_migrations_applied(&mut migration).await.unwrap());
    assert!(
        !timeout(Duration::from_secs(5), postgres_store_migrations_applied(&mut read_tx))
            .await
            .unwrap()
            .unwrap()
    );

    migration.commit().await.unwrap();

    assert!(postgres_store_migrations_applied(&mut read_tx).await.unwrap());
    read_tx.commit().await.unwrap();
}

/// Every bundled store version must be successful, even when later versions
/// are recorded; unrelated versions do not make the store unready.
#[tokio::test(flavor = "multi_thread")]
async fn store_migration_readiness_requires_each_successful_version() {
    let database = spawn_unmigrated_database().await;
    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator().run_direct(None, &mut conn, false).await.unwrap();
    assert!(postgres_store_migrations_applied(&mut conn).await.unwrap());

    conn.execute(
        "insert into etl._sqlx_migrations
             (version, description, success, checksum, execution_time)
         values (99999999999999, 'future migration', true, ''::bytea, 0)",
    )
    .await
    .unwrap();
    assert!(postgres_store_migrations_applied(&mut conn).await.unwrap());

    query("update etl._sqlx_migrations set success = false where version = $1")
        .bind(POSTGRES_STORE_BASE_VERSION)
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(!postgres_store_migrations_applied(&mut conn).await.unwrap());

    query("delete from etl._sqlx_migrations where version = $1")
        .bind(POSTGRES_STORE_BASE_VERSION)
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(!postgres_store_migrations_applied(&mut conn).await.unwrap());
}

/// Invalid history is a database error, not an initialization state.
#[tokio::test(flavor = "multi_thread")]
async fn store_migration_readiness_preserves_database_errors() {
    let database = spawn_unmigrated_database().await;
    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator().run_direct(None, &mut conn, false).await.unwrap();
    conn.execute("alter table etl._sqlx_migrations drop column success").await.unwrap();

    let error = postgres_store_migrations_applied(&mut conn).await.unwrap_err();
    assert_eq!(error.as_database_error().unwrap().code().as_deref(), Some("42703"));
}

/// Backfilled string keys preserve shared checkpoints and reject legacy-only
/// writes.
#[tokio::test(flavor = "multi_thread")]
async fn pipeline_id_v2_preserves_shared_state() {
    let database = spawn_unmigrated_database().await;
    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator()
        .run_direct(Some(POSTGRES_STORE_PRE_PIPELINE_ID_V2_VERSION), &mut conn, false)
        .await
        .unwrap();
    conn.execute(
        "insert into etl.replication_progress (pipeline_id, worker_type, flush_lsn)
         values (150, 'apply', '0/A'), (151, 'apply', '0/B')",
    )
    .await
    .unwrap();

    let (first, second) = tokio::join!(
        PostgresStore::new("150", database.config.clone()),
        PostgresStore::new("151", database.config.clone()),
    );
    let first = first.unwrap();
    let second = second.unwrap();
    assert!(
        query_bool(
            &database,
            "select array_agg(pipeline_id_v2 order by pipeline_id_v2) = array['150', '151'] from \
             etl.replication_progress"
        )
        .await
    );

    let client = database.client.as_ref().unwrap();
    let (legacy, upgraded) = tokio::join!(
        client.execute(
            "insert into etl.replication_progress (pipeline_id, worker_type, table_id, flush_lsn)
             values (151, 'table_sync', 42, '0/C')",
            &[],
        ),
        first.upsert_replication_checkpoint(WorkerType::Apply, PgLsn::from(100)),
    );
    assert!(legacy.is_err());
    assert_eq!(upgraded.unwrap(), PgLsn::from(100));
    second.upsert_replication_checkpoint(WorkerType::Apply, PgLsn::from(200)).await.unwrap();
    assert_eq!(
        first.get_replication_checkpoint(WorkerType::Apply).await.unwrap(),
        Some(PgLsn::from(100))
    );
    assert_eq!(
        second.get_replication_checkpoint(WorkerType::Apply).await.unwrap(),
        Some(PgLsn::from(200))
    );
    assert!(
        query_bool(
            &database,
            "select array_agg(pipeline_id_v2 order by pipeline_id_v2) = array['150', '151'] from \
             etl.replication_progress"
        )
        .await
    );

    let versions = applied_migration_versions(&database).await;
    postgres_store_migrator().run_direct(None, &mut conn, false).await.unwrap();
    assert_eq!(applied_migration_versions(&database).await, versions);
    drop((first, second));
    postgres_store_migrator()
        .undo(&mut conn, POSTGRES_STORE_PRE_PIPELINE_ID_V2_VERSION)
        .await
        .unwrap();
    assert!(query_bool(&database, "select count(*) = 2 from etl.replication_progress").await);
    postgres_store_migrator().run_direct(None, &mut conn, false).await.unwrap();
    assert!(
        query_bool(
            &database,
            "select array_agg(pipeline_id_v2 order by pipeline_id_v2) = array['150', '151'] from \
             etl.replication_progress"
        )
        .await
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn creating_status_migration_disambiguates_initial_setup() {
    init_test_tracing();

    let database = spawn_unmigrated_database().await;
    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator()
        .run_direct(Some(POSTGRES_STORE_PRE_CREATING_STATUS_VERSION), &mut conn, false)
        .await
        .unwrap();

    conn.execute(
        "insert into etl.destination_tables_metadata (
            pipeline_id,
            table_id,
            destination_table_id,
            snapshot_id,
            previous_snapshot_id,
            previous_replication_mask,
            schema_status,
            replication_mask
        )
        values
            (1, 41, 'creating_table', '10:11', null, null, 'applying', decode('01', 'hex')),
            (1, 42, 'applying_table', '20:21', '10:11', decode('01', 'hex'), 'applying', \
         decode('0101', 'hex')),
            (1, 43, 'applied_table', '30:31', null, null, 'applied', decode('01', 'hex'))",
    )
    .await
    .unwrap();

    postgres_store_migrator().run_direct(None, &mut conn, false).await.unwrap();

    let statuses: Vec<(String, String)> = sqlx::query_as(
        "select destination_table_id, schema_status::text
         from etl.destination_tables_metadata
         order by destination_table_id",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        statuses,
        vec![
            ("applied_table".to_owned(), "applied".to_owned()),
            ("applying_table".to_owned(), "applying".to_owned()),
            ("creating_table".to_owned(), "creating".to_owned()),
        ]
    );

    postgres_store_migrator()
        .undo(&mut conn, POSTGRES_STORE_PRE_CREATING_STATUS_VERSION)
        .await
        .unwrap();

    let statuses: Vec<String> = sqlx::query_scalar(
        "select schema_status::text
         from etl.destination_tables_metadata
         order by destination_table_id",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(statuses, vec!["applied", "applying", "applying"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn composite_snapshot_migration_preserves_legacy_message_lsn_ordering() {
    init_test_tracing();

    let database = spawn_unmigrated_database().await;
    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator()
        .run_direct(Some(POSTGRES_STORE_PRE_COMPOSITE_SNAPSHOT_VERSION), &mut conn, false)
        .await
        .unwrap();
    drop(conn);

    let client = database.client.as_ref().expect("database client should be initialized");
    let table_id = 42_u32;
    client
        .execute(
            "insert into etl.table_schemas (
                pipeline_id,
                table_id,
                schema_name,
                table_name,
                snapshot_id
            )
            values ($1, $2, 'public', 'items', '0/2'::pg_catalog.pg_lsn)",
            &[&1_i64, &table_id],
        )
        .await
        .unwrap();
    let above_i64_table_id = 46_u32;
    client
        .execute(
            "insert into etl.table_schemas (
                pipeline_id,
                table_id,
                schema_name,
                table_name,
                snapshot_id
            )
            values (
                $1,
                $2,
                'public',
                'above_i64_snapshot_items',
                '80000000/0'::pg_catalog.pg_lsn
            )",
            &[&1_i64, &above_i64_table_id],
        )
        .await
        .unwrap();
    let initial_table_id = 43_u32;
    client
        .execute(
            "insert into etl.table_schemas (
                pipeline_id,
                table_id,
                schema_name,
                table_name
            )
            values ($1, $2, 'public', 'initial_items')",
            &[&1_i64, &initial_table_id],
        )
        .await
        .unwrap();
    let max_table_id = 45_u32;
    client
        .execute(
            "insert into etl.table_schemas (
                pipeline_id,
                table_id,
                schema_name,
                table_name,
                snapshot_id
            )
            values (
                $1,
                $2,
                'public',
                'max_snapshot_items',
                'FFFFFFFF/FFFFFFFF'::pg_catalog.pg_lsn
            )",
            &[&1_i64, &max_table_id],
        )
        .await
        .unwrap();
    client
        .execute(
            "insert into etl.destination_tables_metadata (
                pipeline_id,
                table_id,
                destination_table_id,
                snapshot_id,
                previous_snapshot_id,
                schema_status,
                replication_mask
            )
            values (
                $1,
                $2,
                'destination_max_snapshot_items',
                'FFFFFFFF/FFFFFFFF'::pg_catalog.pg_lsn,
                '80000000/0'::pg_catalog.pg_lsn,
                'applying',
                decode('01', 'hex')
            )",
            &[&1_i64, &max_table_id],
        )
        .await
        .unwrap();
    client
        .execute(
            "insert into etl.destination_tables_metadata (
                pipeline_id,
                table_id,
                destination_table_id,
                snapshot_id,
                previous_snapshot_id,
                schema_status,
                replication_mask
            )
            values (
                $1,
                $2,
                'destination_items',
                '0/2'::pg_catalog.pg_lsn,
                '0/1'::pg_catalog.pg_lsn,
                'applying',
                decode('01', 'hex')
            )",
            &[&1_i64, &table_id],
        )
        .await
        .unwrap();
    client
        .execute(
            "insert into etl.destination_tables_metadata (
                pipeline_id,
                table_id,
                destination_table_id,
                snapshot_id,
                schema_status,
                replication_mask
            )
            values (
                $1,
                $2,
                'destination_initial_items',
                '0/0'::pg_catalog.pg_lsn,
                'applied',
                decode('01', 'hex')
            )",
            &[&1_i64, &initial_table_id],
        )
        .await
        .unwrap();

    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator().run_direct(None, &mut conn, false).await.unwrap();
    drop(conn);

    let schema_snapshot_id: String = client
        .query_one(
            "select snapshot_id from etl.table_schemas where pipeline_id_v2 = $1 and table_id = $2",
            &[&"1", &table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(schema_snapshot_id, "2:2");
    let initial_schema_snapshot_id: String = client
        .query_one(
            "select snapshot_id from etl.table_schemas where pipeline_id_v2 = $1 and table_id = $2",
            &[&"1", &initial_table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(initial_schema_snapshot_id, "0:0");
    let max_schema_snapshot_id: String = client
        .query_one(
            "select snapshot_id from etl.table_schemas where pipeline_id_v2 = $1 and table_id = $2",
            &[&"1", &max_table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(max_schema_snapshot_id, "18446744073709551615:18446744073709551615");
    let above_i64_schema_snapshot_id: String = client
        .query_one(
            "select snapshot_id from etl.table_schemas where pipeline_id_v2 = $1 and table_id = $2",
            &[&"1", &above_i64_table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(above_i64_schema_snapshot_id, "9223372036854775808:9223372036854775808");

    let metadata_snapshot_ids_row = client
        .query_one(
            "select snapshot_id, previous_snapshot_id
            from etl.destination_tables_metadata
            where pipeline_id_v2 = $1 and table_id = $2",
            &[&"1", &table_id],
        )
        .await
        .unwrap();
    let metadata_snapshot_ids: (String, Option<String>) =
        (metadata_snapshot_ids_row.get(0), metadata_snapshot_ids_row.get(1));
    assert_eq!(metadata_snapshot_ids, ("2:2".to_owned(), Some("1:1".to_owned()),));
    let initial_metadata_row = client
        .query_one(
            "select snapshot_id, previous_snapshot_id
            from etl.destination_tables_metadata
            where pipeline_id_v2 = $1 and table_id = $2",
            &[&"1", &initial_table_id],
        )
        .await
        .unwrap();
    let initial_metadata_snapshot_ids: (String, Option<String>) =
        (initial_metadata_row.get(0), initial_metadata_row.get(1));
    assert_eq!(initial_metadata_snapshot_ids, ("0:0".to_owned(), None));
    let max_metadata_row = client
        .query_one(
            "select snapshot_id, previous_snapshot_id
            from etl.destination_tables_metadata
            where pipeline_id_v2 = $1 and table_id = $2",
            &[&"1", &max_table_id],
        )
        .await
        .unwrap();
    let max_metadata_snapshot_ids: (String, Option<String>) =
        (max_metadata_row.get(0), max_metadata_row.get(1));
    assert_eq!(
        max_metadata_snapshot_ids,
        (
            "18446744073709551615:18446744073709551615".to_owned(),
            Some("9223372036854775808:9223372036854775808".to_owned()),
        )
    );

    let new_initial_table_id = 44_u32;
    let new_initial_snapshot_id: String = client
        .query_one(
            "insert into etl.table_schemas (
                pipeline_id_v2,
                table_id,
                schema_name,
                table_name
            )
            values ($1, $2, 'public', 'new_initial_items')
            returning snapshot_id",
            &[&"1", &new_initial_table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(new_initial_snapshot_id, "0:0");

    let ordered_migrated_snapshot_ids: Vec<String> = client
        .query(
            "select snapshot_id
            from etl.table_schemas
            where pipeline_id_v2 = $1 and table_id in ($2, $3, $4, $5)
            order by
                pg_catalog.split_part(snapshot_id, ':', 1)::pg_catalog.numeric,
                pg_catalog.split_part(snapshot_id, ':', 2)::pg_catalog.numeric",
            &[&"1", &initial_table_id, &table_id, &above_i64_table_id, &max_table_id],
        )
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(
        ordered_migrated_snapshot_ids,
        vec![
            "0:0".to_owned(),
            "2:2".to_owned(),
            "9223372036854775808:9223372036854775808".to_owned(),
            "18446744073709551615:18446744073709551615".to_owned(),
        ]
    );

    let snapshot_columns: Vec<(String, String, String)> = client
        .query(
            "select table_name, column_name, data_type
            from information_schema.columns
            where table_schema = 'etl'
              and column_name in ('snapshot_id', 'previous_snapshot_id')
              and table_name in ('table_schemas', 'destination_tables_metadata')
            order by table_name, column_name",
            &[],
        )
        .await
        .unwrap()
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    assert_eq!(
        snapshot_columns,
        vec![
            (
                "destination_tables_metadata".to_owned(),
                "previous_snapshot_id".to_owned(),
                "text".to_owned(),
            ),
            ("destination_tables_metadata".to_owned(), "snapshot_id".to_owned(), "text".to_owned(),),
            ("table_schemas".to_owned(), "snapshot_id".to_owned(), "text".to_owned(),),
        ]
    );

    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator()
        .undo(&mut conn, POSTGRES_STORE_PRE_COMPOSITE_SNAPSHOT_VERSION)
        .await
        .unwrap();
    drop(conn);

    // Compare LSN values independently of server text formatting.
    let restored_snapshot_id: PgLsn = client
        .query_one(
            "select snapshot_id
            from etl.table_schemas
            where pipeline_id = $1 and table_id = $2",
            &[&1_i64, &table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(restored_snapshot_id, PgLsn::from(2));

    let restored_initial_snapshot_id: PgLsn = client
        .query_one(
            "select snapshot_id
            from etl.table_schemas
            where pipeline_id = $1 and table_id = $2",
            &[&1_i64, &initial_table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(restored_initial_snapshot_id, PgLsn::from(0));

    let restored_max_snapshot_id: PgLsn = client
        .query_one(
            "select snapshot_id
            from etl.table_schemas
            where pipeline_id = $1 and table_id = $2",
            &[&1_i64, &max_table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(restored_max_snapshot_id, PgLsn::from(u64::MAX));

    let above_i64_lsn = PgLsn::from(1 << 63);
    let restored_above_i64_snapshot_id: PgLsn = client
        .query_one(
            "select snapshot_id
            from etl.table_schemas
            where pipeline_id = $1 and table_id = $2",
            &[&1_i64, &above_i64_table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(restored_above_i64_snapshot_id, above_i64_lsn);

    let restored_metadata_row = client
        .query_one(
            "select snapshot_id, previous_snapshot_id
            from etl.destination_tables_metadata
            where pipeline_id = $1 and table_id = $2",
            &[&1_i64, &table_id],
        )
        .await
        .unwrap();
    let restored_metadata_snapshot_ids: (PgLsn, Option<PgLsn>) =
        (restored_metadata_row.get(0), restored_metadata_row.get(1));
    assert_eq!(restored_metadata_snapshot_ids, (PgLsn::from(2), Some(PgLsn::from(1))));

    let restored_initial_metadata_row = client
        .query_one(
            "select snapshot_id, previous_snapshot_id
            from etl.destination_tables_metadata
            where pipeline_id = $1 and table_id = $2",
            &[&1_i64, &initial_table_id],
        )
        .await
        .unwrap();
    let restored_initial_metadata_snapshot_ids: (PgLsn, Option<PgLsn>) =
        (restored_initial_metadata_row.get(0), restored_initial_metadata_row.get(1));
    assert_eq!(restored_initial_metadata_snapshot_ids, (PgLsn::from(0), None));

    let restored_max_metadata_row = client
        .query_one(
            "select snapshot_id, previous_snapshot_id
            from etl.destination_tables_metadata
            where pipeline_id = $1 and table_id = $2",
            &[&1_i64, &max_table_id],
        )
        .await
        .unwrap();
    let restored_max_metadata_snapshot_ids: (PgLsn, Option<PgLsn>) =
        (restored_max_metadata_row.get(0), restored_max_metadata_row.get(1));
    assert_eq!(restored_max_metadata_snapshot_ids, (PgLsn::from(u64::MAX), Some(above_i64_lsn)));
}

#[tokio::test(flavor = "multi_thread")]
async fn source_then_postgres_store_migrations_can_share_sqlx_history() {
    init_test_tracing();

    let database = spawn_unmigrated_database().await;

    run_source_migrations(&database.config).await.unwrap();
    assert_eq!(applied_migration_versions(&database).await, source_migration_versions());

    let _store = PostgresStore::new("1", database.config.clone()).await.unwrap();
    run_source_migrations(&database.config).await.unwrap();

    assert!(source_helper_exists(&database).await);
    assert!(postgres_store_table_exists(&database).await);
    assert_eq!(applied_migration_versions(&database).await, all_split_migration_versions());
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_store_then_source_migrations_can_share_sqlx_history() {
    init_test_tracing();

    let database = spawn_unmigrated_database().await;

    let _store = PostgresStore::new("1", database.config.clone()).await.unwrap();
    run_source_migrations(&database.config).await.unwrap();
    let _store = PostgresStore::new("1", database.config.clone()).await.unwrap();

    assert!(source_helper_exists(&database).await);
    assert!(postgres_store_table_exists(&database).await);
    assert_eq!(applied_migration_versions(&database).await, all_split_migration_versions());
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_store_schema_storage_migration_round_trips_old_state() {
    init_test_tracing();

    let database = spawn_unmigrated_database().await;

    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator().run_direct(None, &mut conn, false).await.unwrap();
    postgres_store_migrator().undo(&mut conn, POSTGRES_STORE_BASE_VERSION).await.unwrap();
    drop(conn);

    let client = database.client.as_ref().expect("database client should be initialized");
    client
        .batch_execute(
            "create table public.migration_round_trip_items (
                id integer not null,
                tenant_id integer not null,
                value text,
                primary key (tenant_id, id)
            );",
        )
        .await
        .unwrap();

    let table_id: u32 = client
        .query_one("select 'public.migration_round_trip_items'::regclass::oid", &[])
        .await
        .unwrap()
        .get(0);
    let schema_id: i64 = client
        .query_one(
            "insert into etl.table_schemas (
                pipeline_id,
                table_id,
                schema_name,
                table_name
            )
            values ($1, $2, $3, $4)
            returning id",
            &[&7_i64, &table_id, &"public", &"migration_round_trip_items"],
        )
        .await
        .unwrap()
        .get(0);

    for (column_name, column_type, nullable, primary_key, column_order) in [
        ("id", "integer", false, true, 0_i32),
        ("tenant_id", "integer", false, true, 1_i32),
        ("value", "text", true, false, 2_i32),
    ] {
        client
            .execute(
                "insert into etl.table_columns (
                    table_schema_id,
                    column_name,
                    column_type,
                    type_modifier,
                    nullable,
                    primary_key,
                    column_order
                )
                values ($1, $2, $3, $4, $5, $6, $7)",
                &[
                    &schema_id,
                    &column_name,
                    &column_type,
                    &(-1_i32),
                    &nullable,
                    &primary_key,
                    &column_order,
                ],
            )
            .await
            .unwrap();
    }

    client
        .execute(
            "insert into etl.table_mappings (
                pipeline_id,
                source_table_id,
                destination_table_id
            )
            values ($1, $2, $3)",
            &[&7_i64, &table_id, &"destination_round_trip_items"],
        )
        .await
        .unwrap();

    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator().run_direct(None, &mut conn, false).await.unwrap();
    drop(conn);

    let migrated_columns: String = client
        .query_one(
            "select string_agg(
                column_name || ':' ||
                ordinal_position::text || ':' ||
                coalesce(primary_key_ordinal_position::text, 'null'),
                ',' order by column_name
            )
            from etl.table_columns",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(migrated_columns, "id:1:2,tenant_id:2:1,value:3:null");

    let destination_metadata_row = client
        .query_one(
            "select destination_table_id, encode(replication_mask, 'hex')
            from etl.destination_tables_metadata
            where pipeline_id_v2 = $1 and table_id = $2",
            &[&"7", &table_id],
        )
        .await
        .unwrap();
    let destination_table_id: String = destination_metadata_row.get(0);
    let replication_mask: String = destination_metadata_row.get(1);
    assert_eq!(destination_table_id, "destination_round_trip_items");
    assert_eq!(replication_mask, "010101");
    assert!(!query_bool(&database, "select to_regclass('etl.table_mappings') is not null").await);

    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator().undo(&mut conn, POSTGRES_STORE_BASE_VERSION).await.unwrap();
    drop(conn);

    assert!(query_bool(&database, "select to_regclass('etl.table_mappings') is not null").await);
    let reverted_columns: String = client
        .query_one(
            "select string_agg(
                column_name || ':' ||
                column_order::text || ':' ||
                primary_key::text,
                ',' order by column_name
            )
            from etl.table_columns",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(reverted_columns, "id:0:true,tenant_id:1:true,value:2:false");

    let restored_mapping: String = client
        .query_one(
            "select destination_table_id
            from etl.table_mappings
            where pipeline_id = $1 and source_table_id = $2",
            &[&7_i64, &table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(restored_mapping, "destination_round_trip_items");
    assert!(
        !query_bool(
            &database,
            "select exists (
                select 1
                from information_schema.columns
                where table_schema = 'etl'
                  and table_name = 'table_schemas'
                  and column_name = 'snapshot_id'
            )"
        )
        .await
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_store_schema_storage_down_migration_keeps_destination_snapshot() {
    init_test_tracing();

    let database = spawn_unmigrated_database().await;
    let _store = PostgresStore::new("1", database.config.clone()).await.unwrap();

    let client = database.client.as_ref().expect("database client should be initialized");
    client
        .batch_execute(
            "create table public.migration_snapshot_items (
                id integer primary key,
                value text,
                extra text
            );",
        )
        .await
        .unwrap();

    let table_id: u32 = client
        .query_one("select 'public.migration_snapshot_items'::regclass::oid", &[])
        .await
        .unwrap()
        .get(0);

    let first_schema_id: i64 = client
        .query_one(
            "insert into etl.table_schemas (
                pipeline_id_v2,
                table_id,
                schema_name,
                table_name,
                snapshot_id
            )
            values ($1, $2, $3, $4, '0:1')
            returning id",
            &[&"11", &table_id, &"public", &"migration_snapshot_items"],
        )
        .await
        .unwrap()
        .get(0);
    let second_schema_id: i64 = client
        .query_one(
            "insert into etl.table_schemas (
                pipeline_id_v2,
                table_id,
                schema_name,
                table_name,
                snapshot_id
            )
            values ($1, $2, $3, $4, '0:2')
            returning id",
            &[&"11", &table_id, &"public", &"migration_snapshot_items"],
        )
        .await
        .unwrap()
        .get(0);

    for (schema_id, columns) in [
        (first_schema_id, [("id", 1_i32, Some(1_i32)), ("value", 2_i32, None)]),
        (second_schema_id, [("id", 1_i32, Some(1_i32)), ("extra", 2_i32, None)]),
    ] {
        for (column_name, ordinal_position, primary_key_ordinal_position) in columns {
            client
                .execute(
                    "insert into etl.table_columns (
                        table_schema_id,
                        column_name,
                        column_type,
                        type_modifier,
                        nullable,
                        ordinal_position,
                        primary_key_ordinal_position
                    )
                    values ($1, $2, $3, $4, $5, $6, $7)",
                    &[
                        &schema_id,
                        &column_name,
                        &"text",
                        &(-1_i32),
                        &false,
                        &ordinal_position,
                        &primary_key_ordinal_position,
                    ],
                )
                .await
                .unwrap();
        }
    }

    client
        .execute(
            "insert into etl.destination_tables_metadata (
                pipeline_id_v2,
                table_id,
                destination_table_id,
                snapshot_id,
                previous_snapshot_id,
                schema_status,
                replication_mask
            )
            values (
                $1,
                $2,
                $3,
                '0:2',
                '0:1',
                'applied',
                decode('0101', 'hex')
            )",
            &[&"11", &table_id, &"destination_snapshot_items"],
        )
        .await
        .unwrap();

    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator().undo(&mut conn, POSTGRES_STORE_BASE_VERSION).await.unwrap();
    drop(conn);

    let schema_count: i64 = client
        .query_one(
            "select count(*)
            from etl.table_schemas
            where pipeline_id = $1 and table_id = $2",
            &[&11_i64, &table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(schema_count, 1);

    let reverted_columns: String = client
        .query_one(
            "select string_agg(
                tc.column_name || ':' ||
                tc.column_order::text || ':' ||
                tc.primary_key::text,
                ',' order by tc.column_name
            )
            from etl.table_schemas ts
            join etl.table_columns tc
              on tc.table_schema_id = ts.id
            where ts.pipeline_id = $1 and ts.table_id = $2",
            &[&11_i64, &table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(reverted_columns, "extra:1:false,id:0:true");

    let restored_mapping: String = client
        .query_one(
            "select destination_table_id
            from etl.table_mappings
            where pipeline_id = $1 and source_table_id = $2",
            &[&11_i64, &table_id],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(restored_mapping, "destination_snapshot_items");
}

/// Fresh installations of the previous source migration set can retain WAL
/// through an upgrade, including payloads readable by the previous decoder.
#[tokio::test(flavor = "multi_thread")]
async fn source_upgrade_from_main_preserves_queued_identity_messages() {
    /// The required identity fields read by the previous decoder.
    #[derive(serde::Deserialize)]
    struct LegacyIdentity {
        /// Destination primary-key metadata.
        primary_key_attnums: Vec<i32>,
        /// Whether the source primary key is deferrable.
        #[serde(default)]
        primary_key_condeferrable: bool,
        /// The source replica-identity mode.
        relreplident: String,
        /// The explicit-index field required by the previous decoder.
        replica_identity_index_attnums: Vec<i32>,
    }

    // GIVEN: a database on the previous source migration with a published table
    // and slot.
    let database = spawn_unmigrated_database().await;
    let mut connection = migration_connection(&database.config).await;
    source_migrator()
        .run_to(SOURCE_PRE_ORDERED_DDL_MESSAGES_VERSION, &mut connection)
        .await
        .unwrap();
    drop(connection);
    assert_eq!(
        applied_migration_versions(&database).await,
        source_migration_versions()
            .into_iter()
            .filter(|version| *version <= SOURCE_PRE_ORDERED_DDL_MESSAGES_VERSION)
            .collect::<Vec<_>>()
    );
    let client = database.client.as_ref().unwrap();
    client
        .batch_execute(
            "create table public.upgrade_identity (id integer primary key, value integer not \
             null);
             create unique index upgrade_identity_value on public.upgrade_identity (value);
             create publication upgrade_pub for table public.upgrade_identity",
        )
        .await
        .unwrap();
    let mut replication_client =
        PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("identity_upgrade");
    let slot = replication_client.create_slot(&slot_name, &Default::default()).await.unwrap();

    // WHEN: DDL runs before and after upgrading the source migrations.
    client
        .batch_execute(
            "alter table public.upgrade_identity replica identity using index \
             upgrade_identity_value",
        )
        .await
        .unwrap();

    run_source_migrations(&database.config).await.unwrap();

    client
        .batch_execute(
            "alter table public.upgrade_identity owner to current_user;
             alter table public.upgrade_identity replica identity default",
        )
        .await
        .unwrap();

    // THEN: queued legacy and upgraded payloads both decode cleanly, including
    // legacy identity fields.
    let (stream, _) = replication_client
        .start_logical_replication("upgrade_pub", &slot_name, slot.consistent_point, None)
        .await
        .unwrap();
    tokio::pin!(stream);

    let mut messages = Vec::<serde_json::Value>::new();
    while messages.len() < 3 {
        let event = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let ReplicationMessage::XLogData(event) = event
            && let LogicalReplicationMessage::Message(message) = event.data()
            && message.prefix().unwrap() == "supabase_etl_ddl"
        {
            messages.push(serde_json::from_slice(message.content()).unwrap());
        }
    }

    assert!(messages[0].get("publication_column_attnums").is_none());
    assert!(messages[0]["identity"].get("replica_identity_attnums").is_none());
    assert_eq!(messages[1]["identity"]["replica_identity_attnums"], serde_json::json!([2]));
    assert_eq!(messages[2]["identity"]["replica_identity_attnums"], serde_json::json!([1]));

    for (message, mode, legacy_keys) in
        [(&messages[0], "i", vec![2]), (&messages[1], "i", vec![2]), (&messages[2], "d", vec![])]
    {
        let legacy: LegacyIdentity = serde_json::from_value(message["identity"].clone()).unwrap();
        assert_eq!(legacy.primary_key_attnums, vec![1]);
        assert!(!legacy.primary_key_condeferrable);
        assert_eq!(legacy.relreplident, mode);
        assert_eq!(legacy.replica_identity_index_attnums, legacy_keys);
    }
}

/// Upgrades replace the trigger function in place, so an operator-disabled
/// event trigger stays disabled.
#[tokio::test(flavor = "multi_thread")]
async fn source_upgrade_preserves_disabled_ddl_trigger() {
    // GIVEN: a pre-upgrade source installation whose DDL event trigger is
    // disabled.
    let database = spawn_unmigrated_database().await;
    let mut conn = migration_connection(&database.config).await;
    source_migrator().run_to(SOURCE_PRE_ORDERED_DDL_MESSAGES_VERSION, &mut conn).await.unwrap();
    drop(conn);
    let client = database.client.as_ref().unwrap();
    client
        .batch_execute("alter event trigger supabase_etl_ddl_message_trigger disable")
        .await
        .unwrap();

    // WHEN: the latest source migrations are applied.
    run_source_migrations(&database.config).await.unwrap();

    // THEN: the event trigger remains disabled and still points to the replaced
    // function.
    assert!(
        query_bool(
            &database,
            "select evtenabled = 'D' and evtfoid = \
             'etl.emit_schema_change_messages()'::pg_catalog.regprocedure
             from pg_catalog.pg_event_trigger where evtname = 'supabase_etl_ddl_message_trigger'",
        )
        .await
    );
}

/// An upgrade run by a different role keeps capture working: the replaced
/// trigger function keeps its original owner, who must be able to call the
/// helpers the upgrade adds.
#[tokio::test(flavor = "multi_thread")]
async fn source_upgrade_by_another_role_keeps_capture_working() {
    // GIVEN: a pre-upgrade ETL schema and trigger owned by a mixed-case
    // non-superuser role.
    let database = spawn_unmigrated_database().await;
    let mut conn = migration_connection(&database.config).await;
    source_migrator().run_to(SOURCE_PRE_ORDERED_DDL_MESSAGES_VERSION, &mut conn).await.unwrap();
    drop(conn);

    let installer = format!(
        "Etl_Installer_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock should be after unix epoch")
            .as_nanos()
    );
    with_test_role(database, &installer, check_upgrade_by_another_role).await;
}

async fn check_upgrade_by_another_role(database: &PgDatabase<Client>, installer: &str) {
    let alter_function_owner = quote_literal(&format!("alter function %s owner to {installer}"));
    let client = database.client.as_ref().unwrap();
    client
        .batch_execute(&format!(
            "alter schema etl owner to {installer};
             do $do$
             declare v_function pg_catalog.regprocedure;
             begin
                 for v_function in
                     select p.oid::pg_catalog.regprocedure from pg_catalog.pg_proc p
                     where p.pronamespace = 'etl'::pg_catalog.regnamespace
                 loop
                     execute pg_catalog.format({alter_function_owner}, v_function);
                 end loop;
             end
             $do$;
             create table public.upgrade_owner (id integer primary key);
             create publication upgrade_owner_pub for table public.upgrade_owner"
        ))
        .await
        .unwrap();

    // WHEN: a different role runs the source upgrade and table plus publication
    // DDL execute.
    run_source_migrations(&database.config).await.unwrap();

    let mut replication_client =
        PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("owner_upgrade");
    let slot = replication_client.create_slot(&slot_name, &Default::default()).await.unwrap();
    client
        .batch_execute(
            "alter table public.upgrade_owner add column value integer;
             alter publication upgrade_owner_pub set (publish = 'insert')",
        )
        .await
        .unwrap();

    // THEN: the original trigger owner can call the new helpers and both
    // snapshots are emitted.
    let (stream, _) = replication_client
        .start_logical_replication("upgrade_owner_pub", &slot_name, slot.consistent_point, None)
        .await
        .unwrap();
    tokio::pin!(stream);
    let mut messages = Vec::<serde_json::Value>::new();
    while messages.len() < 2 {
        let event = tokio::time::timeout(Duration::from_secs(10), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let ReplicationMessage::XLogData(event) = event
            && let LogicalReplicationMessage::Message(message) = event.data()
            && message.prefix().unwrap() == "supabase_etl_ddl"
        {
            messages.push(serde_json::from_slice(message.content()).unwrap());
        }
    }
    assert_eq!(messages[0]["command_tag"], "ALTER TABLE");
    assert_eq!(messages[1]["command_tag"], "ALTER PUBLICATION");
    assert_eq!(messages[1]["publication_name"], "upgrade_owner_pub");
}

#[tokio::test(flavor = "multi_thread")]
async fn split_migrations_can_be_reverted_independently() {
    init_test_tracing();

    let database = spawn_unmigrated_database().await;

    let _store = PostgresStore::new("1", database.config.clone()).await.unwrap();
    run_source_migrations(&database.config).await.unwrap();

    assert!(source_helper_exists(&database).await);
    assert!(postgres_store_table_exists(&database).await);
    assert_eq!(applied_migration_versions(&database).await, all_split_migration_versions());

    let client = database.client.as_ref().expect("database client should be initialized");
    let identity_reports_deferrability = "select etl.describe_table_identity(
            'etl.replication_state'::pg_catalog.regclass
        ) ? 'primary_key_condeferrable'";
    assert!(query_bool(&database, identity_reports_deferrability).await);

    let protocol_identity = "select etl.describe_table_identity(
        'etl.replication_state'::pg_catalog.regclass
    ) ? 'replica_identity_attnums'";
    let publication_helper = "select to_regprocedure(
        'etl.describe_table_publication_columns(oid,text)'
    ) is not null";
    let publication_candidates = "select to_regprocedure(
        'etl.publication_table_candidates(oid)'
    ) is not null";
    let decoder_columns = "select to_regprocedure(
        'etl.describe_table_columns(oid)'
    ) is not null";
    assert!(query_bool(&database, protocol_identity).await);
    assert!(query_bool(&database, publication_helper).await);
    assert!(query_bool(&database, publication_candidates).await);
    assert!(query_bool(&database, decoder_columns).await);

    let stored_missing_value = "select exists (
        select 1 from pg_catalog.pg_attribute
        where attrelid = 'etl.table_columns'::pg_catalog.regclass
          and attname = 'missing_value_expression'
          and not attnotnull and not attisdropped
    )";
    assert!(query_bool(&database, stored_missing_value).await);
    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator()
        .undo(&mut conn, POSTGRES_STORE_PRE_MISSING_VALUE_VERSION)
        .await
        .unwrap();
    drop(conn);
    assert!(!query_bool(&database, stored_missing_value).await);
    assert!(query_bool(&database, decoder_columns).await);
    let _upgraded_store = PostgresStore::new("1", database.config.clone()).await.unwrap();
    assert!(query_bool(&database, stored_missing_value).await);

    let mut conn = migration_connection(&database.config).await;
    source_migrator().undo(&mut conn, SOURCE_PRE_ORDERED_DDL_MESSAGES_VERSION).await.unwrap();
    drop(conn);
    assert!(!query_bool(&database, protocol_identity).await);
    assert!(!query_bool(&database, publication_helper).await);
    assert!(!query_bool(&database, publication_candidates).await);
    assert!(!query_bool(&database, decoder_columns).await);

    let mut conn = migration_connection(&database.config).await;
    source_migrator().undo(&mut conn, SOURCE_PRE_PRIMARY_KEY_DEFERRABILITY_VERSION).await.unwrap();
    drop(conn);
    assert!(!query_bool(&database, identity_reports_deferrability).await);

    let mut conn = migration_connection(&database.config).await;
    source_migrator().undo(&mut conn, SOURCE_PRE_PUBLICATION_SCHEMA_CHANGE_VERSION).await.unwrap();
    drop(conn);

    let tags: Vec<String> = client
        .query_one(
            "select evttags
            from pg_catalog.pg_event_trigger
            where evtname = 'supabase_etl_ddl_message_trigger'",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert_eq!(tags, vec!["ALTER TABLE"]);

    let function_definition: String = client
        .query_one(
            "select pg_catalog.pg_get_functiondef(
                'etl.emit_schema_change_messages()'::pg_catalog.regprocedure
            )",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    assert!(!function_definition.contains("publication_name"));

    let mut conn = migration_connection(&database.config).await;
    source_migrator().undo(&mut conn, 0).await.unwrap();
    drop(conn);

    assert!(!source_helper_exists(&database).await);
    assert!(postgres_store_table_exists(&database).await);
    assert_eq!(applied_migration_versions(&database).await, postgres_store_migration_versions());

    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator().undo(&mut conn, 0).await.unwrap();
    drop(conn);

    assert!(!source_helper_exists(&database).await);
    assert!(!postgres_store_table_exists(&database).await);
    assert_eq!(applied_migration_versions(&database).await, Vec::<i64>::new());
}

#[tokio::test(flavor = "multi_thread")]
async fn source_migrations_wait_for_concurrent_etl_schema_creation() {
    init_test_tracing();

    let database = spawn_unmigrated_database().await;

    // Hold the schema creation open the way a concurrently starting pipeline
    // does: lock taken, catalog row written, transaction not yet committed.
    let options: PgConnectOptions = database.config.with_db(Some(&TEST_MIGRATION_OPTIONS));
    let mut holder = PgConnection::connect_with(&options).await.unwrap();
    let mut creating = holder.begin().await.unwrap();
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(ETL_SCHEMA_LOCK_ID)
        .execute(&mut *creating)
        .await
        .unwrap();
    creating.execute("create schema if not exists etl;").await.unwrap();

    let config = database.config.clone();
    let mut migrations = tokio::spawn(async move { run_source_migrations(&config).await });

    // The migrations must queue behind the lock instead of failing on the
    // uncommitted schema.
    let outcome = tokio::time::timeout(Duration::from_millis(500), &mut migrations).await;
    assert!(
        outcome.is_err(),
        "source migrations completed while the schema creation was still open"
    );

    creating.commit().await.unwrap();
    migrations.await.unwrap().unwrap();
    drop(holder);

    assert!(source_helper_exists(&database).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_source_migrations_bootstrap_a_fresh_database() {
    init_test_tracing();

    let database = spawn_unmigrated_database().await;

    let starts = (0..8)
        .map(|_| {
            let config = database.config.clone();
            tokio::spawn(async move { run_source_migrations(&config).await })
        })
        .collect::<Vec<_>>();
    for start in starts {
        start.await.unwrap().unwrap();
    }

    assert!(source_helper_exists(&database).await);
    assert_eq!(applied_migration_versions(&database).await, source_migration_versions());
}

/// `etl.describe_table_schema` renders defaults in the caller's session, so it
/// pins the output settings ETL's connections use. Changing a connection
/// option without a source migration that updates those pins would render
/// defaults differently from replicated values.
#[tokio::test(flavor = "multi_thread")]
async fn describe_table_schema_pins_etl_connection_output_settings() {
    init_test_tracing();

    let database = spawn_unmigrated_database().await;
    run_source_migrations(&database.config).await.unwrap();

    let client = database.client.as_ref().unwrap();
    let config: Vec<String> = client
        .query_one(
            "select proconfig from pg_catalog.pg_proc where oid = \
             'etl.describe_table_schema(pg_catalog.oid)'::pg_catalog.regprocedure",
            &[],
        )
        .await
        .unwrap()
        .get(0);
    // Postgres stores canonical setting names, such as `DateStyle`.
    let pinned: BTreeSet<(String, String)> = config
        .iter()
        .map(|setting| {
            let (name, value) = setting.split_once('=').unwrap();
            (name.to_ascii_lowercase(), value.to_owned())
        })
        .collect();

    // Settings that do not change how values render as text. A new connection
    // option must either be listed here or be pinned by a source migration.
    let unpinned = [
        "client_encoding",
        "statement_timeout",
        "lock_timeout",
        "idle_in_transaction_session_timeout",
        "application_name",
    ];
    for (name, value) in TEST_MIGRATION_OPTIONS.to_key_value_pairs() {
        if unpinned.contains(&name.as_str()) {
            continue;
        }

        assert!(
            pinned.contains(&(name.clone(), value.clone())),
            "{name}={value} not in {config:?}"
        );
    }
}

/// One-shot upgrades preserve legacy progress without starting replication.
#[tokio::test(flavor = "multi_thread")]
async fn migration_only_upgrades_stopped_sources() {
    let database = spawn_unmigrated_database().await;
    let mut conn = migration_connection(&database.config).await;
    postgres_store_migrator()
        .run_direct(Some(POSTGRES_STORE_PRE_PIPELINE_ID_V2_VERSION), &mut conn, false)
        .await
        .unwrap();
    conn.execute(
        "insert into etl.replication_progress (pipeline_id, worker_type, flush_lsn)
         values (150, 'apply', '0/A')",
    )
    .await
    .unwrap();
    drop(conn);

    // Startup and an operator Job can reach the same database together.
    try_join!(run_migrations(&database.config, None), run_migrations(&database.config, None))
        .unwrap();
    run_migrations(&database.config, None).await.unwrap();

    assert!(source_helper_exists(&database).await);
    assert!(
        query_bool(
            &database,
            "select pipeline_id_v2 = '150' and flush_lsn = '0/A'::pg_lsn from \
             etl.replication_progress"
        )
        .await
    );
    assert!(
        query_bool(
            &database,
            "select not exists (select 1 from pg_replication_slots where database = \
             current_database())"
        )
        .await
    );
    let expected: BTreeSet<_> = source_migration_versions()
        .into_iter()
        .chain(postgres_store_migration_versions())
        .collect();
    assert_eq!(
        applied_migration_versions(&database).await.into_iter().collect::<BTreeSet<_>>(),
        expected
    );
}

/// Explicit upgrades reject a standby before changing a separate writable
/// store.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires a physical standby on TESTS_DATABASE_REPLICA_PORT or source port plus 1000"]
async fn migration_only_rejects_standby_before_upgrading_store() {
    let store = spawn_unmigrated_database().await;
    let mut source = local_pg_connection_config();
    source.port = test_database_replica_port_from_env().unwrap_or(source.port + 1000);
    source.name = "postgres".to_owned();

    let error = run_migrations(&source, Some(&store.config)).await.unwrap_err();

    assert!(error.to_string().contains("standby source"));
    assert!(!postgres_store_table_exists(&store).await);
}
