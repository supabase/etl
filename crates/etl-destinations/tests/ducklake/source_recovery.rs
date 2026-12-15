//! End-to-end recovery of DuckLake targets across source replacement and
//! rewind.

mod legacy;
mod physical;

use std::{num::NonZeroU16, time::Duration};

use etl::{
    config::{BatchConfig, PgConnectionConfig},
    destination::Destination,
    error::ErrorKind,
    etl_error,
    event::EventType,
    pipeline::Pipeline,
    postgres::client::PgReplicationClient,
    schema::{PgLsn, TableId},
    store::{
        PipelineStore, StateStore, TableRetryPolicy, TableState, TableStateLifecycleStore,
        TableStateType, WorkerType,
    },
    test_utils::{
        cdc_workload::wait_for_apply_disconnect,
        database::{spawn_source_database, wait_for_replication_slot_flush_lsn},
        event::EventCondition,
        pipeline::{PipelineBuilder, random_pipeline_id},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
    },
};
use etl_destinations::ducklake::DuckLakeDestination;
use etl_postgres::{slots::EtlReplicationSlot, source::connect_to_source_database};
use pg_escape::quote_identifier;
use sqlx::{AssertSqlSafe, PgPool, postgres::types::Oid};
use tokio::time::timeout;
use tokio_postgres::Client;

use crate::support::ducklake::{
    DuckLakeTestEnv, checkpoint_lake, create_test_lake, open_lake_conn,
};

/// Destination wrapper used to synchronize source writes with durable lake
/// writes.
type Target<S = TestStore> = TestDestinationWrapper<DuckLakeDestination<S>>;

/// Creates the same table and publication on each source.
async fn seed(config: &PgConnectionConfig) -> (PgPool, TableId) {
    let source = connect_to_source_database(config, 0, 2, None).await.unwrap();
    sqlx::raw_sql(
        "create table public.items(id integer primary key, value text not null);
        insert into public.items values (1, 'snapshot');
        create publication source_recovery_pub for table public.items;",
    )
    .execute(&source)
    .await
    .unwrap();
    let oid: Oid = sqlx::query_scalar("select 'public.items'::regclass::oid")
        .fetch_one(&source)
        .await
        .unwrap();
    (source, TableId::new(oid.0))
}

/// Opens a fresh destination instance, which must recover ownership from the
/// catalog.
async fn pipeline<S: PipelineStore>(
    lake: &DuckLakeTestEnv,
    config: &PgConnectionConfig,
    store: &S,
    id: &str,
) -> (Pipeline<S, Target<S>>, Target<S>) {
    pipeline_in_namespace(lake, config, store, id, None).await
}

/// Creates a pipeline in the requested physical DuckLake namespace.
async fn pipeline_in_namespace<S: PipelineStore>(
    lake: &DuckLakeTestEnv,
    config: &PgConnectionConfig,
    store: &S,
    id: &str,
    namespace: Option<&str>,
) -> (Pipeline<S, Target<S>>, Target<S>) {
    let target = DuckLakeDestination::builder(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        NonZeroU16::MIN,
        store.clone(),
    )
    .table_namespace(namespace.map(str::to_owned))
    .build()
    .await
    .unwrap();
    let target = TestDestinationWrapper::wrap(target);
    let pipeline = PipelineBuilder::new(
        config.clone(),
        id,
        "source_recovery_pub".to_owned(),
        store.clone(),
        target.clone(),
    )
    .with_batch_config(BatchConfig { max_fill_ms: 50, ..Default::default() })
    .build();
    (pipeline, target)
}

/// Waits for the fresh snapshot before allowing CDC writes.
async fn start_copy(pipeline: &mut Pipeline<TestStore, Target>, store: &TestStore, table: TableId) {
    let copied = store.notify_on_table_sync_complete(table).await;

    pipeline.start().await.unwrap();

    copied.notified().await;
}

/// Reads *all* rows, including duplicates and changes abandoned by a restore.
fn rows(lake: &DuckLakeTestEnv) -> Vec<(i32, String)> {
    checkpoint_lake(&lake.catalog_url, &lake.data_url);
    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    conn.prepare("select id, value from lake.public.items order by id, value")
        .unwrap()
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap()
}

/// Simulates the loss of the old cluster's slot when exercising a rebuild
/// using two disposable databases on the same shared CI Postgres server.
async fn remove_fixture_slot(source: &Client, id: &str) {
    let slot: String = EtlReplicationSlot::for_apply_worker(id).try_into().unwrap();
    wait_for_apply_disconnect(source, &slot).await.unwrap();
    source.execute("select pg_drop_replication_slot($1)", &[&slot]).await.unwrap();
}

/// Opens the isolated metadata catalog and quotes its generated schema name.
async fn catalog(lake: &DuckLakeTestEnv) -> (PgPool, String) {
    let pool = PgPool::connect(lake.catalog_url.as_str()).await.unwrap();
    let schema: String = sqlx::query_scalar(
        "select table_schema from information_schema.tables
        where table_name = 'ducklake_metadata'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    (pool, quote_identifier(&schema).to_string())
}

/// Replicates a change that will be absent from the replacement source.
async fn write_old_future<S: PipelineStore>(source: &PgPool, target: &Target<S>, table: TableId) {
    let applied =
        target.wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table, 1)]).await;

    sqlx::query("insert into public.items values (9, 'abandoned')").execute(source).await.unwrap();

    applied.notified().await;
}

/// Applies an update and insert on the replacement branch.
async fn write_new_future<S: PipelineStore>(source: &PgPool, target: &Target<S>, table: TableId) {
    let applied = target
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Update, table, 1),
            EventCondition::TableCount(EventType::Insert, table, 1),
        ])
        .await;

    sqlx::raw_sql(
        "update public.items set value = 'updated' where id = 1;
        insert into public.items values (2, 'new')",
    )
    .execute(source)
    .await
    .unwrap();

    applied.notified().await;
}

/// Recreating a slot on the same live server loses the entire gap since the
/// last checkpoint, even when the branch and postmaster are identical.
async fn slot_gap(recreated: bool) {
    let db = spawn_source_database().await;
    let (source, table) = seed(&db.config).await;
    let lake = create_test_lake("missing_slot").await;
    let id = random_pipeline_id();
    let store = TestStore::new();
    let (mut original, target) = pipeline(&lake, &db.config, &store, &id).await;
    start_copy(&mut original, &store, table).await;
    write_old_future(&source, &target, table).await;
    original.shutdown_and_wait().await.unwrap();
    drop(target);

    remove_fixture_slot(db.client.as_ref().unwrap(), &id).await;
    sqlx::query("insert into public.items values (2, 'gap')").execute(&source).await.unwrap();
    if recreated {
        let slot: String = EtlReplicationSlot::for_apply_worker(&id).try_into().unwrap();
        sqlx::query("select pg_create_logical_replication_slot($1, 'pgoutput')")
            .bind(slot)
            .execute(&source)
            .await
            .unwrap();
    }

    let checkpoint = store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
    assert!(checkpoint.is_some());
    let (mut stale, _) = pipeline(&lake, &db.config, &store, &id).await;
    stale.start().await.unwrap();
    let error = timeout(Duration::from_secs(30), stale.wait()).await.unwrap().unwrap_err();
    assert!(error.kinds().contains(&ErrorKind::InvalidState));
    assert_eq!(store.get_replication_checkpoint(WorkerType::Apply).await.unwrap(), checkpoint);
    drop(stale);

    store.reset_table_states_for_resync().await.unwrap();
    let (mut clean, _) = pipeline(&lake, &db.config, &store, &id).await;
    start_copy(&mut clean, &store, table).await;
    clean.shutdown_and_wait().await.unwrap();
    assert_eq!(rows(&lake), [(1, "snapshot".into()), (2, "gap".into()), (9, "abandoned".into())]);
}

/// Recreates the legacy catalog without changing the existing replay epochs.
async fn strip_ownership(catalog: &PgPool, schema: &str) {
    sqlx::raw_sql(AssertSqlSafe(format!(
        "drop table {schema}.__etl_replay_sources;
        truncate {schema}.__etl_replay_writers;
        alter table {schema}.__etl_replay_epochs drop column owner_pipeline, drop column \
         source_generation, drop column physical_key, drop column source_relation, drop column \
         claim_generation, drop column object_id"
    )))
    .execute(catalog)
    .await
    .unwrap();
}

/// Terminates only the admission backend of this isolated lake.
async fn lose_session(pool: &PgPool, schema: &str) -> String {
    let (writer, stopped): (String, bool) = sqlx::query_as(AssertSqlSafe(format!(
        "select writer, pg_terminate_backend(backend) from {schema}.__etl_replay_writers where \
         not retired"
    )))
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(stopped);
    timeout(Duration::from_secs(10), async {
        while sqlx::query_scalar::<_, bool>(AssertSqlSafe(format!(
            "select exists(select from {schema}.__etl_replay_writers w join pg_stat_activity a
             on a.pid = w.backend where not w.retired)"
        )))
        .fetch_one(pool)
        .await
        .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    writer
}

/// Rebuild with an empty store replaces a previously owned physical table.
#[tokio::test(flavor = "multi_thread")]
async fn rebuilt_database_replaces_owned_snapshot_and_replays_new_writes_once() {
    let first = spawn_source_database().await;
    let replacement = spawn_source_database().await;
    let lake = create_test_lake("rebuilt_source").await;
    let id = random_pipeline_id();
    let (old_db, old_table) = seed(&first.config).await;
    let (new_db, new_table) = seed(&replacement.config).await;
    let old_store = TestStore::new();
    let (mut original, target) = pipeline(&lake, &first.config, &old_store, &id).await;
    start_copy(&mut original, &old_store, old_table).await;
    write_old_future(&old_db, &target, old_table).await;
    original.shutdown_and_wait().await.unwrap();
    drop(target);
    assert_eq!(rows(&lake), [(1, "snapshot".into()), (9, "abandoned".into())]);

    // A surviving Ready/SyncDone store cannot authorize a different database.
    let (mut unsafe_resume, _) = pipeline(&lake, &replacement.config, &old_store, &id).await;
    assert_eq!(unsafe_resume.start().await.unwrap_err().kind(), ErrorKind::InvalidState);
    drop(unsafe_resume);

    remove_fixture_slot(first.client.as_ref().unwrap(), &id).await;
    let new_store = TestStore::new();
    let (mut rebuilt, target) = pipeline(&lake, &replacement.config, &new_store, &id).await;
    start_copy(&mut rebuilt, &new_store, new_table).await;
    write_new_future(&new_db, &target, new_table).await;
    rebuilt.shutdown_and_wait().await.unwrap();
    drop(target);
    assert_eq!(rows(&lake), [(1, "updated".into()), (2, "new".into())]);
}

/// A namespaced catalog binds the nested schema and physical object as one
/// target. A healthy restart must reuse it without disturbing its neighbor.
#[tokio::test(flavor = "multi_thread")]
async fn namespaced_sources_resume_only_their_own_physical_table() {
    let db = spawn_source_database().await;
    let (source, table) = seed(&db.config).await;
    let lake = create_test_lake("nested_ownership").await;
    let id = random_pipeline_id();
    let store = TestStore::new();
    let (mut original, target) =
        pipeline_in_namespace(&lake, &db.config, &store, &id, Some("project_a")).await;
    start_copy(&mut original, &store, table).await;
    original.shutdown_and_wait().await.unwrap();
    drop(target);

    let other = TestStore::new();
    let (mut neighbor, _) =
        pipeline_in_namespace(&lake, &db.config, &other, &random_pipeline_id(), Some("project_b"))
            .await;
    start_copy(&mut neighbor, &other, table).await;
    neighbor.shutdown_and_wait().await.unwrap();

    let (catalog, schema) = catalog(&lake).await;
    strip_ownership(&catalog, &schema).await;

    let (mut resumed, target) =
        pipeline_in_namespace(&lake, &db.config, &store, &id, Some("project_a")).await;
    resumed.start().await.unwrap();
    write_old_future(&source, &target, table).await;
    resumed.shutdown_and_wait().await.unwrap();
    assert_eq!(target.write_table_rows_called().await, 0);

    checkpoint_lake(&lake.catalog_url, &lake.data_url);
    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    let counts: (i64, i64) = conn
        .query_row(
            "select (select count(*) from lake.project_a.public.items),
                (select count(*) from lake.project_b.public.items)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(counts, (2, 1));
}

/// A second logical owner cannot adopt or remove an existing pipeline's table.
#[tokio::test(flavor = "multi_thread")]
async fn foreign_copy_target_survives_repeated_copy_attempts() {
    let first = spawn_source_database().await;
    let replacement = spawn_source_database().await;
    let lake = create_test_lake("foreign_owner").await;
    let (_, table) = seed(&first.config).await;
    let (_, replacement_table) = seed(&replacement.config).await;
    let store = TestStore::new();
    let (mut original, _) = pipeline(&lake, &first.config, &store, &random_pipeline_id()).await;
    start_copy(&mut original, &store, table).await;
    original.shutdown_and_wait().await.unwrap();

    let other_id = random_pipeline_id();
    for _ in 0..2 {
        let other_store = TestStore::new();
        let (mut other, _) = pipeline(&lake, &replacement.config, &other_store, &other_id).await;
        let failed = other_store
            .notify_on_table_state_type(replacement_table, TableStateType::Errored)
            .await;

        other.start().await.unwrap();

        failed.notified().await;
        other.shutdown_and_wait().await.unwrap();
        let Some(TableState::Errored { source_err, .. }) =
            other_store.get_table_state(replacement_table).await.unwrap()
        else {
            panic!("expected a copy ownership error");
        };
        assert!(source_err.to_string().contains("unknown owner"));
        assert_eq!(rows(&lake), [(1, "snapshot".into())]);
    }
}

/// A second active writer cannot change the binding, even with an empty store.
#[tokio::test(flavor = "multi_thread")]
async fn live_writer_fences_a_concurrent_source_replacement() {
    let first = spawn_source_database().await;
    let replacement = spawn_source_database().await;
    let lake = create_test_lake("concurrent_source").await;
    let id = random_pipeline_id();
    let (original_db, table) = seed(&first.config).await;
    let (_, replacement_table) = seed(&replacement.config).await;
    let store = TestStore::new();
    let (mut original, target) = pipeline(&lake, &first.config, &store, &id).await;
    start_copy(&mut original, &store, table).await;

    let empty = TestStore::new();
    let (mut other, _) = pipeline(&lake, &replacement.config, &empty, &id).await;
    assert_eq!(other.start().await.unwrap_err().kind(), ErrorKind::ReplicationSlotInUse);
    write_old_future(&original_db, &target, table).await;
    original.shutdown_and_wait().await.unwrap();
    drop(target);

    remove_fixture_slot(first.client.as_ref().unwrap(), &id).await;
    start_copy(&mut other, &empty, replacement_table).await;
    other.shutdown_and_wait().await.unwrap();
    assert_eq!(rows(&lake), [(1, "snapshot".into())]);
}

/// A failed or interrupted copy has no usable CDC snapshot. An apply
/// checkpoint still prevents starting over on a different database.
#[tokio::test(flavor = "multi_thread")]
async fn incomplete_copy_can_change_source_only_without_an_apply_checkpoint() {
    let first = spawn_source_database().await;
    let replacement = spawn_source_database().await;
    let original = PgReplicationClient::connect(first.config.clone()).await.unwrap();
    let other = PgReplicationClient::connect(replacement.config.clone()).await.unwrap();
    let lake = create_test_lake("incomplete").await;
    let table = TableId::new(1);

    for state in [
        TableState::Init,
        TableState::DataSync,
        TableState::FinishedCopy,
        TableState::Errored {
            reason: "Interrupted copy".to_owned(),
            solution: None,
            retry_policy: TableRetryPolicy::NoRetry,
            source_err: etl_error!(ErrorKind::Unknown, "Interrupted copy"),
        },
    ] {
        let id = random_pipeline_id();
        let store = TestStore::new();
        let (_, target) = pipeline(&lake, &first.config, &store, &id).await;
        target.verify_source(&id.as_str().into(), original.source()).await.unwrap();
        target.shutdown().await.unwrap();
        drop(target);

        store.update_table_state(table, state.clone()).await.unwrap();
        store.upsert_replication_checkpoint(WorkerType::Apply, 1.into()).await.unwrap();
        let (_, target) = pipeline(&lake, &replacement.config, &store, &id).await;
        let error = target.verify_source(&id.as_str().into(), other.source()).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidState);

        store.delete_replication_checkpoint(WorkerType::Apply).await.unwrap();
        target.verify_source(&id.as_str().into(), other.source()).await.unwrap();
        target.shutdown().await.unwrap();
        assert_eq!(store.get_table_states().await.unwrap()[&table].as_type(), state.as_type());
    }
}

/// A crash after the physical drop leaves a pending epoch. A restored Ready
/// store cannot resume it, while a requested recopy safely finishes the reset.
#[tokio::test(flavor = "multi_thread")]
async fn pending_epoch_after_physical_drop_requires_and_survives_recopy() {
    let db = spawn_source_database().await;
    let (source, table) = seed(&db.config).await;
    let lake = create_test_lake("pending_epoch").await;
    let id = random_pipeline_id();
    let store = TestStore::new();
    let (mut original, target) = pipeline(&lake, &db.config, &store, &id).await;
    start_copy(&mut original, &store, table).await;
    write_old_future(&source, &target, table).await;
    original.shutdown_and_wait().await.unwrap();
    drop(target);
    let (catalog, schema) = catalog(&lake).await;
    sqlx::query(AssertSqlSafe(format!(
        "update {schema}.__etl_replay_epochs set pending_replay_epoch = 'pending-test-epoch'"
    )))
    .execute(&catalog)
    .await
    .unwrap();
    open_lake_conn(&lake.catalog_url, &lake.data_url)
        .execute_batch("drop table lake.public.items")
        .unwrap();
    let (mut stale, _) = pipeline(&lake, &db.config, &store, &id).await;
    assert_eq!(stale.start().await.unwrap_err().kind(), ErrorKind::InvalidState);
    drop(stale);

    store.reset_table_states_for_resync().await.unwrap();
    let (mut recovered, _) = pipeline(&lake, &db.config, &store, &id).await;
    start_copy(&mut recovered, &store, table).await;
    recovered.shutdown_and_wait().await.unwrap();
    assert_eq!(rows(&lake), [(1, "snapshot".into()), (9, "abandoned".into())]);
}

/// An existing physical target with no ETL ownership evidence stays intact.
#[tokio::test(flavor = "multi_thread")]
async fn unmanaged_physical_table_is_never_adopted_by_name() {
    let db = spawn_source_database().await;
    let (_, table) = seed(&db.config).await;
    let lake = create_test_lake("unmanaged_target").await;
    let store = TestStore::new();
    let (mut candidate, _) = pipeline(&lake, &db.config, &store, &random_pipeline_id()).await;
    open_lake_conn(&lake.catalog_url, &lake.data_url)
        .execute_batch(
            "create schema lake.public;
        create table lake.public.ITEMS(id integer, value varchar);
        insert into lake.public.items values (42, 'unmanaged')",
        )
        .unwrap();
    let failed = store.notify_on_table_state_type(table, TableStateType::Errored).await;

    candidate.start().await.unwrap();

    failed.notified().await;
    candidate.shutdown_and_wait().await.unwrap();
    assert!(store.get_destination_table_metadata(table).await.unwrap().is_none());
    assert_eq!(rows(&lake), [(42, "unmanaged".into())]);
}

/// Selective rollbacks and renames must preserve an existing relation's data.
#[tokio::test(flavor = "multi_thread")]
async fn new_relation_reusing_a_name_cannot_drop_the_original_mapping() {
    let db = spawn_source_database().await;
    let (source, table) = seed(&db.config).await;
    let lake = create_test_lake("reused_relation").await;
    let id = random_pipeline_id();
    let store = TestStore::new();
    let (mut original, target) = pipeline(&lake, &db.config, &store, &id).await;
    start_copy(&mut original, &store, table).await;
    write_old_future(&source, &target, table).await;
    original.shutdown_and_wait().await.unwrap();
    drop(target);

    sqlx::raw_sql(
        "alter table public.items rename to archived;
                   create table public.items(id integer primary key, value text not null);
                   insert into public.items values (2, 'other');
                   alter publication source_recovery_pub add table public.items",
    )
    .execute(&source)
    .await
    .unwrap();
    let oid: Oid = sqlx::query_scalar("select 'public.items'::regclass::oid")
        .fetch_one(&source)
        .await
        .unwrap();
    let replacement = TableId::new(oid.0);
    assert_ne!(replacement, table);

    let (mut resumed, _) = pipeline(&lake, &db.config, &store, &id).await;
    let failed = store.notify_on_table_state_type(replacement, TableStateType::Errored).await;

    resumed.start().await.unwrap();

    failed.notified().await;
    resumed.shutdown_and_wait().await.unwrap();

    assert!(store.get_destination_table_metadata(replacement).await.unwrap().is_none());
    assert_eq!(rows(&lake), [(1, "snapshot".into()), (9, "abandoned".into())]);
}

/// An external drop and create leaves the name and ETL mapping intact.
#[tokio::test(flavor = "multi_thread")]
async fn external_replacement_rejects_both_resume_and_mapped_drop() {
    let db = spawn_source_database().await;
    let (source, table) = seed(&db.config).await;
    let lake = create_test_lake("replaced_object").await;
    let id = random_pipeline_id();
    let store = TestStore::new();
    let (mut original, target) = pipeline(&lake, &db.config, &store, &id).await;
    start_copy(&mut original, &store, table).await;
    write_old_future(&source, &target, table).await;
    original.shutdown_and_wait().await.unwrap();
    drop(target);

    open_lake_conn(&lake.catalog_url, &lake.data_url)
        .execute_batch(
            "drop table lake.public.items;
         create table lake.public.items(id integer, value varchar);
         insert into lake.public.items values (42, 'replacement')",
        )
        .unwrap();
    let (mut stale, _) = pipeline(&lake, &db.config, &store, &id).await;
    assert_eq!(stale.start().await.unwrap_err().kind(), ErrorKind::InvalidState);
    drop(stale);

    store.reset_table_states_for_resync().await.unwrap();
    let (mut copy, _) = pipeline(&lake, &db.config, &store, &id).await;
    let failed = store.notify_on_table_state_type(table, TableStateType::Errored).await;

    copy.start().await.unwrap();

    failed.notified().await;
    copy.shutdown_and_wait().await.unwrap();

    assert_eq!(rows(&lake), [(42, "replacement".into())]);
}

/// Filtered WAL can advance feedback past the last CDC batch. That position
/// must survive a restart, without requiring an unnecessary snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn idle_slot_feedback_is_durable_and_safe_to_resume() {
    let db = spawn_source_database().await;
    db.run_sql(&format!(
        "alter database {} set wal_sender_timeout = '4s'",
        quote_identifier(&db.config.name),
    ))
    .await
    .unwrap();
    let (source, table) = seed(&db.config).await;
    let lake = create_test_lake("idle_feedback").await;
    let id = random_pipeline_id();
    let store = TestStore::new();
    let (mut original, target) = pipeline(&lake, &db.config, &store, &id).await;
    start_copy(&mut original, &store, table).await;
    write_old_future(&source, &target, table).await;

    let client = db.client.as_ref().unwrap();
    client.batch_execute("create table unrelated (id integer)").await.unwrap();
    let tip: PgLsn = client.query_one("select pg_current_wal_lsn()", &[]).await.unwrap().get(0);
    let slot: String = EtlReplicationSlot::for_apply_worker(&id).try_into().unwrap();
    let confirmed = wait_for_replication_slot_flush_lsn(client, &slot, tip).await;
    original.shutdown_and_wait().await.unwrap();
    drop(target);

    let checkpoint = store.get_replication_checkpoint(WorkerType::Apply).await.unwrap().unwrap();
    assert!(checkpoint >= confirmed);
    let (mut resumed, target) = pipeline(&lake, &db.config, &store, &id).await;
    resumed.start().await.unwrap();
    write_new_future(&source, &target, table).await;
    resumed.shutdown_and_wait().await.unwrap();

    assert_eq!(target.write_table_rows_called().await, 0);
    assert_eq!(rows(&lake), [(1, "updated".into()), (2, "new".into()), (9, "abandoned".into())]);
}

#[tokio::test(flavor = "multi_thread")]
async fn missing_slot_cannot_skip_preconnect_writes() {
    slot_gap(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn externally_recreated_slot_cannot_skip_preconnect_writes() {
    slot_gap(true).await;
}

/// The old snapshot transaction must fail even though it began before another
/// writer acquired the admission lock.
#[tokio::test(flavor = "multi_thread")]
async fn lost_session_fences_an_in_flight_ducklake_commit() {
    let db = spawn_source_database().await;
    let (_, table) = seed(&db.config).await;
    let lake = create_test_lake("writer_transfer").await;
    let id = random_pipeline_id();
    let store = TestStore::new();
    let (mut original, target) = pipeline(&lake, &db.config, &store, &id).await;
    start_copy(&mut original, &store, table).await;
    let (catalog, schema) = catalog(&lake).await;
    let (_, replacement) = pipeline(&lake, &db.config, &store, &id).await;
    let client = PgReplicationClient::connect(db.config.clone()).await.unwrap();
    let writer: String = sqlx::query_scalar(AssertSqlSafe(format!(
        "select writer from {schema}.__etl_replay_sources"
    )))
    .fetch_one(&catalog)
    .await
    .unwrap();
    let mut url = lake.catalog_url.clone();
    url.query_pairs_mut().append_pair("options", &format!("-cetl.writer={writer}"));
    let pending = open_lake_conn(&url, &lake.data_url);
    pending.execute_batch("begin; insert into lake.public.items values (42, 'late')").unwrap();

    assert_eq!(lose_session(&catalog, &schema).await, writer);
    replacement.verify_source(&id.as_str().into(), client.source()).await.unwrap();

    let error = pending.execute_batch("commit").unwrap_err();
    assert!(error.to_string().contains("writer has been replaced"));
    drop(pending);
    assert!(target.verify_source(&id.as_str().into(), client.source()).await.is_err());
    original.shutdown_and_wait().await.unwrap();
    replacement.shutdown().await.unwrap();

    assert_eq!(rows(&lake), [(1, "snapshot".into())]);
}

/// A worker retry may re-acquire its own lock after a transient catalog loss.
#[tokio::test(flavor = "multi_thread")]
async fn reconnect_revalidates_ownership_before_resuming() {
    let db = spawn_source_database().await;
    let (source, table) = seed(&db.config).await;
    let lake = create_test_lake("writer_reconnect").await;
    let id = random_pipeline_id();
    let store = TestStore::new();
    let (mut original, target) = pipeline(&lake, &db.config, &store, &id).await;
    start_copy(&mut original, &store, table).await;
    let (catalog, schema) = catalog(&lake).await;

    lose_session(&catalog, &schema).await;

    // The failed commit must exhaust the destination retry budget before
    // the worker reconnects and revalidates the catalog session.
    write_old_future(&source, &target, table).await;
    original.shutdown_and_wait().await.unwrap();

    assert_eq!(rows(&lake), [(1, "snapshot".into()), (9, "abandoned".into())]);
}
