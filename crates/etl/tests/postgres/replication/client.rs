//! Replication client connections, slot lifecycle, and error mapping.
//!
//! Real PostgreSQL sessions exercise TLS, slot persistence, and failures
//! reported by the replication protocol.

use std::{error::Error, time::Duration};

use etl::{
    error::{ErrorKind, EtlError},
    pipeline::PipelineId,
    postgres::client::{PgReplicationClient, SlotState},
    schema::TableId,
    store::{TableState, TableStates},
    test_utils::{
        database::{spawn_source_database, test_table_name},
        pipeline::{random_pipeline_id, test_slot_name},
    },
};
use etl_config::shared::{IntoConnectOptions, ReplicationSlotConfig, ReplicationSlotPersistence};
use etl_postgres::{
    below_version, slots::EtlReplicationSlot, source::connect_to_source_database,
    tokio::tls::MakeRustlsConnect, version::POSTGRES_17,
};
use etl_telemetry::tracing::init_test_tracing;
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use tokio::time::timeout;
use tokio_postgres::{
    NoTls,
    config::{ChannelBinding, ReplicationMode},
    types::ToSql,
};

use crate::{
    replication::messages::count_replication_messages, support::wait::wait_for_pg_condition,
};

/// Requires SCRAM channel binding when TLS is configured and rejects it without
/// TLS.
#[tokio::test(flavor = "multi_thread")]
async fn replication_channel_binding_requires_tls() {
    init_test_tracing();
    let database = spawn_source_database().await;
    let mut config: tokio_postgres::Config = database.config.with_db(None);
    config.replication_mode(ReplicationMode::Logical).channel_binding(ChannelBinding::Require);

    if !database.config.tls.enabled {
        let error = config.connect(NoTls).await.err().unwrap();
        assert_eq!(error.source().unwrap().to_string(), "server did not use channel binding");
        return;
    }

    let mut roots = RootCertStore::empty();
    for certificate in
        CertificateDer::pem_slice_iter(database.config.tls.trusted_root_certs.as_bytes())
    {
        roots.add(certificate.unwrap()).unwrap();
    }
    let tls_config = ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
    let (client, connection) = config.connect(MakeRustlsConnect::new(tls_config)).await.unwrap();

    let (query, connection) = tokio::join!(
        async move {
            let result = client.simple_query("IDENTIFY_SYSTEM").await;
            drop(client);
            result
        },
        connection,
    );
    assert!(!query.unwrap().is_empty());
    connection.unwrap();
}

/// WAL history survives reconnection and distinguishes databases in one
/// cluster.
#[tokio::test(flavor = "multi_thread")]
async fn source_history_qualifies_positions_by_database() {
    let first = spawn_source_database().await;
    let second = spawn_source_database().await;
    let client = PgReplicationClient::connect(first.config.clone()).await.unwrap();
    let old = client.source().history().await.unwrap();
    drop(client);

    let client = PgReplicationClient::connect(first.config.clone()).await.unwrap();
    assert!(client.source().history().await.unwrap().is_compatible(old.branch(), old.tip()));

    let client = PgReplicationClient::connect(second.config.clone()).await.unwrap();
    assert!(!client.source().history().await.unwrap().is_compatible(old.branch(), old.tip()));
}

/// A missing slot must stay missing and a failed check must never advance it.
#[tokio::test(flavor = "multi_thread")]
async fn verify_apply_slot_is_read_only_and_requires_durable_progress() {
    let database = spawn_source_database().await;
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let id = PipelineId::from(random_pipeline_id());
    let slot: String = EtlReplicationSlot::for_apply_worker(&id).try_into().unwrap();
    let states = TableStates::new([(TableId::new(1), TableState::Ready)].into());

    let error = client.source().verify_apply_slot(&id, None, &states).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidState);
    assert_eq!(
        client.get_slot(&slot).await.unwrap_err().kind(),
        ErrorKind::ReplicationSlotNotFound
    );

    let lsn = client.create_slot(&slot, &Default::default()).await.unwrap().consistent_point;
    for checkpoint in [None, Some(1.into())] {
        let error = client.source().verify_apply_slot(&id, checkpoint, &states).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidState);
    }

    client.source().verify_apply_slot(&id, Some(lsn), &states).await.unwrap();
    assert_eq!(client.get_slot(&slot).await.unwrap().confirmed_flush_lsn, lsn);
}

/// The table-sync handoff covers only that table before the first checkpoint.
#[tokio::test(flavor = "multi_thread")]
async fn verify_apply_slot_checks_every_synchronized_table() {
    let database = spawn_source_database().await;
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let id = PipelineId::from(random_pipeline_id());
    let slot: String = EtlReplicationSlot::for_apply_worker(&id).try_into().unwrap();
    let lsn = client.create_slot(&slot, &Default::default()).await.unwrap().consistent_point;
    let mut states = TableStates::new(
        [
            (TableId::new(1), TableState::SyncDone { lsn, table_decoding_state: None }),
            (TableId::new(2), TableState::DataSync),
        ]
        .into(),
    );

    client.source().verify_apply_slot(&id, None, &states).await.unwrap();

    TableStates::make_mut(&mut states).insert(TableId::new(2), TableState::Ready);
    let error = client.source().verify_apply_slot(&id, None, &states).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidState);
    client.source().verify_apply_slot(&id, Some(lsn), &states).await.unwrap();
}

/// Slot names are cluster-wide, so a matching name can belong to a different
/// database even on the same running server.
#[tokio::test(flavor = "multi_thread")]
async fn verify_apply_slot_rejects_another_database() {
    let first = spawn_source_database().await;
    let second = spawn_source_database().await;
    let mut owner = PgReplicationClient::connect(first.config.clone()).await.unwrap();
    let other = PgReplicationClient::connect(second.config.clone()).await.unwrap();
    let id = PipelineId::from(random_pipeline_id());
    let slot: String = EtlReplicationSlot::for_apply_worker(&id).try_into().unwrap();
    let lsn = owner.create_slot(&slot, &Default::default()).await.unwrap().consistent_point;
    let states = TableStates::new([(TableId::new(1), TableState::Ready)].into());

    let error = other.source().verify_apply_slot(&id, Some(lsn), &states).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidState);
    owner.source().verify_apply_slot(&id, Some(lsn), &states).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn verify_apply_slot_rejects_temporary_slots() {
    let database = spawn_source_database().await;
    let mut owner = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let id = PipelineId::from(random_pipeline_id());
    let slot: String = EtlReplicationSlot::for_apply_worker(&id).try_into().unwrap();
    let config = ReplicationSlotConfig {
        persistence: ReplicationSlotPersistence::Temporary,
        ..Default::default()
    };
    let lsn = owner.create_slot(&slot, &config).await.unwrap().consistent_point;
    let states = TableStates::new([(TableId::new(1), TableState::Ready)].into());

    let error = owner.source().verify_apply_slot(&id, Some(lsn), &states).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidState);
}

#[tokio::test(flavor = "multi_thread")]
async fn permanent_slot_flush_lsn_starts_at_consistent_point() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let slot_name = test_slot_name("my_slot");
    let create_slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();
    assert!(!create_slot.consistent_point.to_string().is_empty());

    let get_slot = client.get_slot(&slot_name).await.unwrap();
    assert!(!get_slot.confirmed_flush_lsn.to_string().is_empty());

    // Without feedback, a new slot has the same consistent point and confirmed
    // flush LSN.
    assert_eq!(create_slot.consistent_point, get_slot.confirmed_flush_lsn);

    drop(client);
    let row = database
        .client
        .as_ref()
        .unwrap()
        .query_one("select temporary from pg_replication_slots where slot_name = $1", &[&slot_name])
        .await
        .unwrap();
    assert!(!row.get::<_, bool>(0));
}

/// Both slot-creation paths keep temporary slots until their session ends.
#[tokio::test(flavor = "multi_thread")]
async fn temporary_slots_are_removed_when_the_creating_session_ends() {
    init_test_tracing();
    let database = spawn_source_database().await;
    let table_id = database
        .create_table(test_table_name("temporary_copy"), true, &[("age", "integer")])
        .await
        .unwrap();
    let config = ReplicationSlotConfig {
        persistence: ReplicationSlotPersistence::Temporary,
        ..Default::default()
    };

    for use_snapshot in [false, true] {
        let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
        let slot_name = test_slot_name("temporary_slot");
        if use_snapshot {
            let (transaction, _) =
                client.create_table_copy_slot(&slot_name, table_id, &config).await.unwrap();
            transaction.commit().await.unwrap();
        } else {
            client.create_slot(&slot_name, &config).await.unwrap();
        }

        let row = database
            .client
            .as_ref()
            .unwrap()
            .query_one(
                "select temporary from pg_replication_slots where slot_name = $1",
                &[&slot_name],
            )
            .await
            .unwrap();
        assert!(row.get::<_, bool>(0));
        client.get_slot(&slot_name).await.unwrap();

        drop(client);
        wait_for_pg_condition("temporary slot cleanup", || async {
            let row = database
                .client
                .as_ref()
                .unwrap()
                .query_opt("select 1 from pg_replication_slots where slot_name = $1", &[&slot_name])
                .await?;
            Ok(row.is_none())
        })
        .await;
    }
}

/// PostgreSQL removes a temporary slot after a replication command fails.
#[tokio::test(flavor = "multi_thread")]
async fn temporary_slot_is_removed_on_error() {
    init_test_tracing();
    let database = spawn_source_database().await;
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("temporary_slot");
    let config = ReplicationSlotConfig {
        persistence: ReplicationSlotPersistence::Temporary,
        ..Default::default()
    };
    client.create_slot(&slot_name, &config).await.unwrap();

    // Missing-slot deletion is tolerated by the client, but PostgreSQL still
    // processes a failed replication command and drops its temporary slots.
    client.delete_slot_if_exists(&test_slot_name("missing_slot")).await.unwrap();
    assert_eq!(
        client.get_slot(&slot_name).await.unwrap_err().kind(),
        ErrorKind::ReplicationSlotNotFound
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn replication_client_rejects_failover_slot_before_postgres_17() {
    init_test_tracing();
    let database = spawn_source_database().await;
    if !below_version!(database.server_version(), POSTGRES_17) {
        return;
    }

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("unsupported_failover_slot");

    let error = client
        .create_slot(
            &slot_name,
            &etl_config::shared::ReplicationSlotConfig { failover: true, ..Default::default() },
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ConfigError);
    assert!(matches!(
        client.get_slot(&slot_name).await,
        Err(ref error) if error.kind() == ErrorKind::ReplicationSlotNotFound
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn create_and_delete_slot() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let slot_name = test_slot_name("my_slot");

    let create_slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();
    assert!(!create_slot.consistent_point.to_string().is_empty());

    let get_slot = client.get_slot(&slot_name).await.unwrap();
    assert!(!get_slot.confirmed_flush_lsn.to_string().is_empty());

    client.delete_slot_if_exists(&slot_name).await.unwrap();

    let result = client.get_slot(&slot_name).await;
    assert!(matches!(result, Err(ref err) if err.kind() == ErrorKind::ReplicationSlotNotFound));
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_slot_if_exists_on_nonexistent_slot() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let slot_name = test_slot_name("delete_if_exists_nonexistent_slot");
    client.delete_slot_if_exists(&slot_name).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn replication_client_reads_wal_sender_timeout() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let wal_sender_timeout = client.get_wal_sender_timeout().await.unwrap();

    assert_eq!(wal_sender_timeout, Some(Duration::from_secs(10)));
}

/// Apply-slot creation must outlive the normal lock timeout while waiting
/// for old writers, since it holds no copy locks.
#[tokio::test(flavor = "multi_thread")]
async fn apply_slot_creation_exempts_lock_timeout() {
    init_test_tracing();
    let database = spawn_source_database().await;
    database.create_table(test_table_name("writer"), true, &[("age", "integer")]).await.unwrap();
    let mut apply_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let apply_slot = test_slot_name("apply_lock_timeout");
    let config = ReplicationSlotConfig::default();

    database.run_sql("begin").await.unwrap();
    database.run_sql("insert into test.writer (id) values (1)").await.unwrap();
    let release_writer = async {
        // Observe slot creation waiting before measuring the exemption.
        timeout(Duration::from_secs(10), async {
            loop {
                let row = database
                    .client
                    .as_ref()
                    .unwrap()
                    .query_one(
                        "select count(*) from pg_stat_activity where datname = current_database() \
                         and backend_type = 'walsender' and wait_event_type = 'Lock' and \
                         wait_event = 'transactionid'",
                        &[],
                    )
                    .await
                    .unwrap();
                if row.get::<_, i64>(0) == 1 {
                    break;
                }
                database.run_sql("select pg_stat_clear_snapshot()").await.unwrap();
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        tokio::time::sleep(Duration::from_secs(31)).await;
        database.run_sql("commit").await.unwrap();
    };
    let (apply_result, ()) = timeout(Duration::from_secs(60), async {
        tokio::join!(apply_client.create_slot(&apply_slot, &config), release_writer,)
    })
    .await
    .unwrap();
    apply_result.unwrap();
}

/// Slot creation success and errors must not leave ordinary catalog queries
/// exempt.
#[tokio::test(flavor = "multi_thread")]
async fn slot_creation_restores_lock_timeout_after_errors() {
    init_test_tracing();
    let database = spawn_source_database().await;
    let table_id = database
        .create_table(test_table_name("copy_target"), true, &[("age", "integer")])
        .await
        .unwrap();
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("restore_lock_timeout");
    client.create_slot(&slot_name, &Default::default()).await.unwrap();
    assert_eq!(
        client.create_slot(&slot_name, &Default::default()).await.unwrap_err().kind(),
        ErrorKind::ReplicationSlotAlreadyExists,
    );
    assert_eq!(
        client
            .create_table_copy_slot(&slot_name, table_id, &Default::default())
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::ReplicationSlotAlreadyExists,
    );

    database.run_sql("begin").await.unwrap();
    database.run_sql("lock table pg_publication in access exclusive mode").await.unwrap();
    let error = timeout(Duration::from_secs(45), client.publication_exists("missing"))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SourceLockTimeout);
    database.run_sql("rollback").await.unwrap();
    assert!(!client.publication_exists("missing").await.unwrap());
}

/// A missing source privilege reports `PermissionDenied` through both source
/// clients, while other access-class errors keep their query kind.
#[tokio::test(flavor = "multi_thread")]
async fn source_privilege_errors_report_permission_denied() {
    init_test_tracing();
    let database = spawn_source_database().await;
    let pool = connect_to_source_database(&database.config, 0, 1, None).await.unwrap();

    for (sql, kind) in [
        (
            "do $$ begin raise exception 'source access failed' using errcode = \
             'insufficient_privilege'; end $$",
            ErrorKind::PermissionDenied,
        ),
        (
            "do $$ begin raise exception 'source access failed' using errcode = \
             'syntax_error_or_access_rule_violation'; end $$",
            ErrorKind::SourceQueryFailed,
        ),
    ] {
        let tokio_error = EtlError::from(database.run_sql(sql).await.unwrap_err());
        let sqlx_error = EtlError::from(sqlx::raw_sql(sql).execute(&pool).await.unwrap_err());

        assert_eq!(tokio_error.kind(), kind, "{sql}");
        assert_eq!(sqlx_error.kind(), kind, "{sql}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_replays_inserts_without_feedback() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let mut parent_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let slot_name = test_slot_name("my_slot");
    let slot = parent_client.create_slot(&slot_name, &Default::default()).await.unwrap();

    database.create_table(test_table_name("table_1"), true, &[("age", "integer")]).await.unwrap();
    database.create_publication("my_publication", &[test_table_name("table_1")]).await.unwrap();
    for i in 0..10 {
        database
            .insert_values(
                test_table_name("table_1"),
                &["age"],
                &[&i as &(dyn ToSql + Sync + 'static)],
            )
            .await
            .unwrap();
    }

    let (stream, _) = parent_client
        .start_logical_replication("my_publication", &slot_name, slot.consistent_point, None)
        .await
        .unwrap();

    let counts = count_replication_messages(stream, |counts| counts.insert_count == 10).await;

    assert_eq!(counts.insert_count, 10);

    // Without feedback, the next session can replay the same WAL.
    let parent_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let (stream, _) = parent_client
        .start_logical_replication("my_publication", &slot_name, slot.consistent_point, None)
        .await
        .unwrap();

    let counts = count_replication_messages(stream, |counts| counts.insert_count == 10).await;

    assert_eq!(counts.insert_count, 10);
}

/// A slot still held by another session is reported as in use, so workers
/// retry until PostgreSQL releases it instead of failing for good.
#[tokio::test(flavor = "multi_thread")]
async fn start_logical_replication_on_an_active_slot_reports_slot_in_use() {
    init_test_tracing();
    let database = spawn_source_database().await;
    database.create_table(test_table_name("table_1"), true, &[("age", "integer")]).await.unwrap();
    database.create_publication("my_publication", &[test_table_name("table_1")]).await.unwrap();
    let mut owner = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("my_slot");
    let slot = owner.create_slot(&slot_name, &Default::default()).await.unwrap();
    let (_owner_stream, _) = owner
        .start_logical_replication("my_publication", &slot_name, slot.consistent_point, None)
        .await
        .unwrap();

    let other = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let error = other
        .start_logical_replication("my_publication", &slot_name, slot.consistent_point, None)
        .await
        .err()
        .unwrap();

    assert_eq!(error.kind(), ErrorKind::ReplicationSlotInUse);
}

#[tokio::test(flavor = "multi_thread")]
async fn get_slot_state_returns_error_for_nonexistent_slot() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let slot_name = test_slot_name("nonexistent_slot");
    let result = client.get_slot_state(&slot_name).await;

    assert!(result.is_err());
    assert_eq!(result.unwrap_err().kind(), ErrorKind::ReplicationSlotNotFound);
}

// Slot invalidation changes cluster-wide WAL settings, so nextest runs this
// case in the shared-pg group.
#[tokio::test(flavor = "multi_thread")]
async fn exclusive_get_slot_state_returns_invalidated_for_lost_slot() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let slot_name = test_slot_name("invalidated_slot");
    client.create_slot(&slot_name, &Default::default()).await.unwrap();

    let slot_state = client.get_slot_state(&slot_name).await.unwrap();
    assert_eq!(slot_state, SlotState::NotInvalidated);

    database.invalidate_slot(&slot_name).await.unwrap();

    let slot_state = client.get_slot_state(&slot_name).await.unwrap();
    assert_eq!(
        slot_state,
        SlotState::Invalidated,
        "Slot should be invalidated after exceeding WAL limit"
    );
}
