//! Pipeline tests against a primary and its physical standby.
//!
//! Wait for setup WAL to replay before checking copy, CDC, slot feedback,
//! or synchronization of failover slots.

use std::time::{Duration, Instant};

use etl::{
    event::EventType,
    store::TableStateType,
    test_utils::{
        database::{
            local_pg_read_replica_connection_config, spawn_source_database, test_table_name,
            wait_for_replication_slot_flush_lsn,
        },
        event::EventCondition,
        memory_destination::MemoryDestination,
        pipeline::{PipelineBuilder, create_pipeline, random_pipeline_id},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{TableSelection, insert_users_data, setup_test_database_schema},
    },
};
use etl_config::shared::{PgConnectionConfig, TableSyncCopyConfig};
use etl_postgres::{
    below_version,
    slots::EtlReplicationSlot,
    tokio::test_utils::{PgDatabase, try_connect_to_pg_database},
    version::POSTGRES_16,
};
use etl_telemetry::tracing::init_test_tracing;
use tokio::{
    select,
    time::{interval, sleep},
};
use tokio_postgres::{Client, SimpleQueryMessage, types::PgLsn};

use crate::{
    failover_slots::supports_replication_slot_failover, support::wait::wait_for_pg_condition,
};

/// Maximum time to wait for a read-replica condition.
const READ_REPLICA_WAIT_TIMEOUT: Duration = Duration::from_secs(60);

/// Delay between read-replica condition checks.
const READ_REPLICA_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Replica state reported when a replay wait times out.
///
/// Each query names one reason replay can stall: a paused or disconnected WAL
/// receiver, a startup process waiting on a recovery conflict, or a session
/// that holds a conflicting lock.
const REPLICA_DIAGNOSTIC_QUERIES: [(&str, &str); 5] = [
    (
        "recovery",
        "select pg_is_in_recovery() as in_recovery, pg_last_wal_receive_lsn() as receive_lsn, \
         pg_last_wal_replay_lsn() as replay_lsn, pg_last_xact_replay_timestamp() as \
         last_replay_at, case when pg_is_in_recovery() then pg_is_wal_replay_paused() end as \
         replay_paused",
    ),
    (
        "startup process",
        "select wait_event_type, wait_event from pg_stat_activity where backend_type = 'startup'",
    ),
    (
        "wal receiver",
        "select status, written_lsn, flushed_lsn, last_msg_receipt_time from pg_stat_wal_receiver",
    ),
    (
        "recovery conflicts",
        "select datname, confl_tablespace, confl_lock, confl_snapshot, confl_bufferpin, \
         confl_deadlock from pg_stat_database_conflicts where confl_tablespace + confl_lock + \
         confl_snapshot + confl_bufferpin + confl_deadlock > 0",
    ),
    (
        "client sessions",
        "select datname, application_name, state, wait_event_type, wait_event, backend_start from \
         pg_stat_activity where backend_type = 'client backend' and pid <> pg_backend_pid()",
    ),
];

/// Formats the rows of one diagnostic query as `column=value` lines.
fn format_diagnostic_rows(messages: &[SimpleQueryMessage]) -> String {
    let rows = messages
        .iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(
                row.columns()
                    .iter()
                    .enumerate()
                    .map(|(index, column)| {
                        format!("{}={}", column.name(), row.get(index).unwrap_or("null"))
                    })
                    .collect::<Vec<_>>()
                    .join(", "),
            ),
            _ => None,
        })
        .collect::<Vec<_>>();

    if rows.is_empty() { "(no rows)".to_owned() } else { rows.join("\n    ") }
}

/// Reads the replica state that explains why replay has not advanced.
///
/// Failures are reported inline because this runs only to annotate a timeout.
async fn describe_read_replica(monitor_config: &PgConnectionConfig) -> String {
    let client = match try_connect_to_pg_database(monitor_config).await {
        Ok((client, _)) => client,
        Err(error) => return format!("replica diagnostics unavailable: {error}"),
    };

    let mut report = String::from("replica diagnostics:");
    for (label, sql) in REPLICA_DIAGNOSTIC_QUERIES {
        let section = match client.simple_query(sql).await {
            Ok(messages) => format_diagnostic_rows(&messages),
            Err(error) => format!("query failed: {error}"),
        };
        report.push_str(&format!("\n  {label}:\n    {section}"));
    }

    report
}

/// Waits until the read replica replays `target_lsn`.
///
/// On timeout the panic names the last check's outcome and the replica's
/// recovery state, so a stalled replay can be told apart from an unreachable
/// replica.
async fn wait_for_read_replica_replay(replica_config: &PgConnectionConfig, target_lsn: PgLsn) {
    let mut monitor_config = replica_config.clone();
    monitor_config.name = "postgres".to_owned();
    let deadline = Instant::now() + READ_REPLICA_WAIT_TIMEOUT;

    loop {
        let last_check = match try_connect_to_pg_database(&monitor_config).await {
            Ok((client, _)) => {
                let row = client
                    .query_one("select pg_is_in_recovery(), pg_last_wal_replay_lsn()", &[])
                    .await
                    .unwrap();
                let in_recovery: bool = row.get(0);
                let replay_lsn: Option<PgLsn> = row.get(1);

                if in_recovery && replay_lsn.is_some_and(|replay_lsn| replay_lsn >= target_lsn) {
                    return;
                }

                let replay_lsn =
                    replay_lsn.map_or_else(|| "null".to_owned(), |lsn| lsn.to_string());
                format!("in_recovery={in_recovery}, replay_lsn={replay_lsn}")
            }
            Err(error) => format!("connection failed: {error}"),
        };

        if Instant::now() >= deadline {
            let diagnostics = describe_read_replica(&monitor_config).await;
            panic!(
                "timed out waiting for read replica replay to {target_lsn} after \
                 {READ_REPLICA_WAIT_TIMEOUT:?}; last check: {last_check}\n{diagnostics}"
            );
        }

        sleep(READ_REPLICA_POLL_INTERVAL).await;
    }
}

/// Emits a standby snapshot and waits until the read replica replays it.
async fn wait_for_read_replica_to_catch_up(
    primary: &PgDatabase<Client>,
    replica_config: &PgConnectionConfig,
) -> PgLsn {
    // Emit a standby snapshot WAL record so the returned LSN is a concrete
    // replay barrier and standby logical slot creation has fresh transaction
    // snapshot metadata available.
    let target_lsn = primary.log_standby_snapshot().await.unwrap();
    wait_for_read_replica_replay(replica_config, target_lsn).await;

    target_lsn
}

async fn assert_read_replica(replica_config: &PgConnectionConfig) {
    let (client, _) = try_connect_to_pg_database(replica_config).await.unwrap();
    let row = client.query_one("select pg_is_in_recovery()", &[]).await.unwrap();
    let in_recovery: bool = row.get(0);

    assert!(in_recovery, "configured read replica is not in recovery");
}

async fn assert_database_and_publication_visible_on_read_replica(
    replica_config: &PgConnectionConfig,
    expected_database_name: &str,
    publication_name: &str,
) {
    let (client, _) = try_connect_to_pg_database(replica_config).await.unwrap();
    let row = client
        .query_one(
            "select current_database(), exists(select 1 from pg_publication where pubname = $1)",
            &[&publication_name],
        )
        .await
        .unwrap();
    let database_name: String = row.get(0);
    let publication_exists: bool = row.get(1);

    assert_eq!(database_name, expected_database_name);
    assert!(publication_exists, "Publication {publication_name} should be visible on the replica");
}

async fn assert_replication_slot_absent(primary: &PgDatabase<Client>, slot_name: &str) {
    let row = primary
        .client
        .as_ref()
        .unwrap()
        .query_opt("select 1 from pg_replication_slots where slot_name = $1", &[&slot_name])
        .await
        .unwrap();

    assert!(row.is_none(), "Replication slot {slot_name} should not exist on the primary");
}

async fn wait_with_standby_snapshots<F>(primary: &PgDatabase<Client>, future: F)
where
    F: Future<Output = ()>,
{
    tokio::pin!(future);

    let mut snapshot_interval = interval(READ_REPLICA_POLL_INTERVAL);
    loop {
        select! {
            () = &mut future => return,

            _ = snapshot_interval.tick() => {
                // Logical slot creation on a standby may wait for a
                // running-xacts snapshot from the primary when the primary is
                // otherwise idle, so keep nudging the primary while the
                // pipeline starts.
                primary.log_standby_snapshot().await.unwrap();
            }
        }
    }
}

/// Returns whether a synchronized failover slot is promotion-ready.
async fn synchronized_failover_slot_is_ready(
    replica_config: &PgConnectionConfig,
    slot_name: &str,
) -> Result<bool, tokio_postgres::Error> {
    let Ok((client, _)) = try_connect_to_pg_database(replica_config).await else {
        return Ok(false);
    };
    let row = client
        .query_opt(
            "select failover, synced, temporary, invalidation_reason from pg_replication_slots \
             where slot_name = $1",
            &[&slot_name],
        )
        .await?;

    let Some(row) = row else {
        return Ok(false);
    };

    let failover: bool = row.get(0);
    let synced: bool = row.get(1);
    let temporary: bool = row.get(2);
    let invalidation_reason: Option<String> = row.get(3);

    Ok(failover && synced && !temporary && invalidation_reason.is_none())
}

/// Waits until the read replica has a promotion-ready copy of `slot_name`.
async fn wait_for_synchronized_failover_slot(
    database: &PgDatabase<Client>,
    replica_config: &PgConnectionConfig,
    slot_name: &str,
) {
    // Advance the logical slot through a fresh running-xacts snapshot before
    // asking the standby to build its synchronized slot. This keeps the primary
    // slot's catalog horizon from falling behind the standby's.
    let synchronization_lsn = database.log_standby_snapshot().await.unwrap();
    wait_for_replication_slot_flush_lsn(
        database.client.as_ref().unwrap(),
        slot_name,
        synchronization_lsn,
    )
    .await;
    wait_for_read_replica_replay(replica_config, synchronization_lsn).await;

    // Wake the slot-sync worker so the test does not depend on its adaptive
    // idle backoff, which can otherwise add up to one minute.
    let (replica_client, _) = try_connect_to_pg_database(replica_config).await.unwrap();
    let config_reloaded: bool =
        replica_client.query_one("select pg_reload_conf()", &[]).await.unwrap().get(0);
    assert!(config_reloaded);

    wait_for_pg_condition("failover slot synchronization", || {
        synchronized_failover_slot_is_ready(replica_config, slot_name)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn read_replica_replays_multiple_test_databases() {
    init_test_tracing();

    let primary_a = spawn_source_database().await;
    if below_version!(primary_a.server_version(), POSTGRES_16) {
        eprintln!("Skipping test: PostgreSQL 16+ required for logical decoding on standbys");
        return;
    }
    let schema_a = setup_test_database_schema(&primary_a, TableSelection::UsersOnly).await;

    let primary_b = spawn_source_database().await;
    let schema_b = setup_test_database_schema(&primary_b, TableSelection::UsersOnly).await;

    assert_ne!(primary_a.config.name, primary_b.config.name);

    let replica_a = local_pg_read_replica_connection_config(&primary_a.config);
    let replica_b = local_pg_read_replica_connection_config(&primary_b.config);

    // Physical replication is cluster-wide, so wait for the standby to replay
    // each database's setup before connecting to those databases on the
    // replica.
    wait_for_read_replica_to_catch_up(&primary_a, &replica_a).await;
    wait_for_read_replica_to_catch_up(&primary_b, &replica_b).await;

    let publication_name_a = schema_a.publication_name();
    let publication_name_b = schema_b.publication_name();
    assert_database_and_publication_visible_on_read_replica(
        &replica_a,
        &primary_a.config.name,
        &publication_name_a,
    )
    .await;
    assert_database_and_publication_visible_on_read_replica(
        &replica_b,
        &primary_b.config.name,
        &publication_name_b,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_replicates_table_copy_and_cdc_from_read_replica() {
    init_test_tracing();

    let mut primary = spawn_source_database().await;
    if below_version!(primary.server_version(), POSTGRES_16) {
        eprintln!("Skipping test: PostgreSQL 16+ required for logical decoding on standbys");
        return;
    }

    let database_schema = setup_test_database_schema(&primary, TableSelection::UsersOnly).await;
    insert_users_data(&mut primary, &database_schema.users_schema().name, 1..=2).await;

    let replica_config = local_pg_read_replica_connection_config(&primary.config);
    // The publication and schema setup happen on the primary, so the pipeline
    // only starts after the standby has replayed that setup WAL.
    wait_for_read_replica_to_catch_up(&primary, &replica_config).await;
    assert_read_replica(&replica_config).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &replica_config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let users_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;

    pipeline.start().await.unwrap();

    wait_with_standby_snapshots(&primary, users_sync_complete_notify.notified()).await;

    let apply_slot_name: String =
        EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
    // In read-replica mode ETL logical slots must be created on the replica,
    // while the primary should only own the physical standby slot.
    assert_replication_slot_absent(&primary, &apply_slot_name).await;

    let users_insert_notify = destination
        .wait_for_all_events(vec![EventCondition::TableCount(
            EventType::Insert,
            database_schema.users_schema().id,
            3,
        )])
        .await;

    insert_users_data(&mut primary, &database_schema.users_schema().name, 3..=3).await;
    wait_for_read_replica_to_catch_up(&primary, &replica_config).await;

    users_insert_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_rows = destination.get_table_rows().await;
    assert_eq!(table_rows.get(&database_schema.users_schema().id).map_or(0, Vec::len), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_advances_read_replica_slot_on_idle_keepalive() {
    init_test_tracing();

    let primary = spawn_source_database().await;
    if below_version!(primary.server_version(), POSTGRES_16) {
        eprintln!("Skipping test: PostgreSQL 16+ required for logical decoding on standbys");
        return;
    }

    let database_schema = setup_test_database_schema(&primary, TableSelection::UsersOnly).await;
    let unpublished_table = test_table_name("unpublished_wal");
    primary
        .create_table(unpublished_table.clone(), true, &[("value", "int4 not null")])
        .await
        .unwrap();

    let replica_config = local_pg_read_replica_connection_config(&primary.config);
    // The publication and schema setup happen on the primary, so the pipeline
    // only starts after the standby has replayed that setup WAL.
    wait_for_read_replica_to_catch_up(&primary, &replica_config).await;
    assert_read_replica(&replica_config).await;

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &replica_config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let users_sync_complete_notify =
        store.notify_on_table_sync_complete(database_schema.users_schema().id).await;

    pipeline.start().await.unwrap();

    wait_with_standby_snapshots(&primary, users_sync_complete_notify.notified()).await;

    let apply_slot_name: String =
        EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
    // In read-replica mode ETL logical slots must be created on the replica,
    // while the primary should only own the physical standby slot.
    assert_replication_slot_absent(&primary, &apply_slot_name).await;

    primary.insert_values(unpublished_table, &["value"], &[&1_i32]).await.unwrap();
    // Capture the cluster WAL frontier after the unpublished-table write
    // without emitting an extra standby snapshot record.
    let unrelated_change_lsn = primary.current_wal_flush_lsn().await.unwrap();
    // The slot progress assertion below is meaningful only after the standby
    // has replayed the WAL generated by the unpublished table change.
    wait_for_read_replica_replay(&replica_config, unrelated_change_lsn).await;

    // Even though the change is not in the publication and emits no data event,
    // idle keepalive feedback should still advance the replica-side slot.
    let (replica_client, _) = try_connect_to_pg_database(&replica_config).await.unwrap();
    wait_for_replication_slot_flush_lsn(&replica_client, &apply_slot_name, unrelated_change_lsn)
        .await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    assert!(events.iter().all(|event| EventType::from(event) != EventType::Insert));
}

#[tokio::test(flavor = "multi_thread")]
async fn pipeline_failover_slot_is_synced_to_read_replica() {
    init_test_tracing();

    let mut database = spawn_source_database().await;
    if !supports_replication_slot_failover(&database) {
        return;
    }

    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users_schema = database_schema.users_schema();
    let table_id = users_schema.id;
    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let pipeline_id = random_pipeline_id();
    let apply_slot_name: String =
        EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    )
    .with_table_sync_copy_config(TableSyncCopyConfig::SkipAllTables)
    .with_replication_slot_failover(true)
    .build();

    let sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;
    let ready_notify = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;

    pipeline.start().await.unwrap();

    sync_complete_notify.notified().await;

    let insert_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    insert_users_data(&mut database, &users_schema.name, 1..=1).await;

    ready_notify.notified().await;
    insert_notify.notified().await;

    let replica_config = local_pg_read_replica_connection_config(&database.config);
    wait_for_synchronized_failover_slot(&database, &replica_config, &apply_slot_name).await;

    pipeline.shutdown_and_wait().await.unwrap();

    assert!(synchronized_failover_slot_is_ready(&replica_config, &apply_slot_name).await.unwrap());
}
