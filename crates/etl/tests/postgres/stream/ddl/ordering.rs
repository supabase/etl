//! Logical stream ordering across DDL, DML, and transaction boundaries.
//!
//! Commit order determines when schema changes become visible to readers.
//! Replay must preserve that order and omit rolled-back DDL.

use etl::{
    postgres::client::PgReplicationClient,
    schema::SnapshotId,
    test_utils::database::{spawn_source_database, test_table_name},
};
use etl_postgres::{
    below_version, tokio::test_utils::connect_to_pg_database, version::POSTGRES_15,
};
use etl_telemetry::tracing::init_test_tracing;
use pg_escape::quote_identifier;

use crate::stream::ddl::{
    ExpectedStreamMarker, StreamMarker, assert_stream_markers_and_replay, collect_stream_markers,
    start_replayable_stream,
};

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_replays_consecutive_ddl_only_transactions_without_relations() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("consecutive_ddl_only_transactions");
    let quoted_table_name = table_name.as_quoted_identifier();
    let table_id = database
        .create_table(table_name.clone(), true, &[("a", "integer not null")])
        .await
        .unwrap();

    let publication_name = "consecutive_ddl_only_transactions_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let (client, initial_stream, slot_name, start_lsn) = start_replayable_stream(
        &database,
        publication_name,
        "consecutive_ddl_only_transactions_slot",
    )
    .await;

    // Each ALTER runs in its own transaction. With no DML, pgoutput carries the
    // self-describing DDL messages but has no reason to emit Relation.
    database
        .run_sql(&format!("alter table {quoted_table_name} add column b integer"))
        .await
        .unwrap();
    database.run_sql(&format!("alter table {quoted_table_name} add column c text")).await.unwrap();

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "a".to_owned(), "b".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "a".to_owned(), "b".to_owned(), "c".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
    ];

    assert_stream_markers_and_replay(
        client,
        initial_stream,
        &database,
        publication_name,
        &slot_name,
        start_lsn,
        &expected,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_orders_concurrent_ddl_transactions_by_commit_lsn() {
    init_test_tracing();
    let mut database = spawn_source_database().await;

    let first_table = test_table_name("concurrent_ddl_first");
    let first_table_id = database
        .create_table(first_table.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();
    let second_table = test_table_name("concurrent_ddl_second");
    let second_table_id = database
        .create_table(second_table.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();

    let publication_name = "concurrent_ddl_commit_order_pub";
    database
        .create_publication(publication_name, &[first_table.clone(), second_table.clone()])
        .await
        .unwrap();

    let (client, stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "concurrent_ddl_commit_order_slot")
            .await;

    // The event trigger's pg_publication_tables lookup reads every published
    // table, which serializes otherwise independent concurrent ALTER TABLE
    // commands. Suppress the trigger and emit its transactional schema records
    // explicitly so this test isolates logical-decoding commit order.
    let (mut second_client, _) = connect_to_pg_database(&database.config).await;
    let first_transaction = database.begin_transaction().await;
    first_transaction.run_sql("set local supabase_etl.skip_ddl_log = true").await.unwrap();
    first_transaction
        .run_sql(&format!(
            "alter table {} add column first_change text",
            first_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    first_transaction
        .run_sql(&format!(
            "select pg_catalog.pg_logical_emit_message(
                true,
                'supabase_etl_ddl',
                pg_catalog.jsonb_build_object(
                    'oid', {},
                    'columns', pg_catalog.jsonb_build_array(
                        pg_catalog.jsonb_build_object('attname', 'id'),
                        pg_catalog.jsonb_build_object('attname', 'value'),
                        pg_catalog.jsonb_build_object('attname', 'first_change')
                    )
                )::pg_catalog.text
            )",
            first_table_id.into_inner()
        ))
        .await
        .unwrap();
    first_transaction
        .run_sql(&format!(
            "alter table {} add column second_change text",
            first_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    first_transaction
        .run_sql(&format!(
            "select pg_catalog.pg_logical_emit_message(
                true,
                'supabase_etl_ddl',
                pg_catalog.jsonb_build_object(
                    'oid', {},
                    'columns', pg_catalog.jsonb_build_array(
                        pg_catalog.jsonb_build_object('attname', 'id'),
                        pg_catalog.jsonb_build_object('attname', 'value'),
                        pg_catalog.jsonb_build_object('attname', 'first_change'),
                        pg_catalog.jsonb_build_object('attname', 'second_change')
                    )
                )::pg_catalog.text
            )",
            first_table_id.into_inner()
        ))
        .await
        .unwrap();

    let second_transaction = second_client.transaction().await.unwrap();
    second_transaction
        .batch_execute(&format!(
            "set local supabase_etl.skip_ddl_log = true;
            alter table {} add column committed_first text;
            select pg_catalog.pg_logical_emit_message(
                true,
                'supabase_etl_ddl',
                pg_catalog.jsonb_build_object(
                    'oid', {},
                    'columns', pg_catalog.jsonb_build_array(
                        pg_catalog.jsonb_build_object('attname', 'id'),
                        pg_catalog.jsonb_build_object('attname', 'value'),
                        pg_catalog.jsonb_build_object('attname', 'committed_first')
                    )
                )::pg_catalog.text
            );",
            second_table.as_quoted_identifier(),
            second_table_id.into_inner()
        ))
        .await
        .unwrap();
    second_transaction.commit().await.unwrap();
    first_transaction.commit_transaction().await;

    let markers = collect_stream_markers(stream, 7).await;
    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            second_table_id.into_inner(),
            None,
            vec!["id".to_owned(), "value".to_owned(), "committed_first".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            first_table_id.into_inner(),
            None,
            vec!["id".to_owned(), "value".to_owned(), "first_change".to_owned()],
        ),
        ExpectedStreamMarker::DdlMessage(
            first_table_id.into_inner(),
            None,
            vec![
                "id".to_owned(),
                "value".to_owned(),
                "first_change".to_owned(),
                "second_change".to_owned(),
            ],
        ),
        ExpectedStreamMarker::Commit,
    ];
    assert_eq!(markers.iter().map(StreamMarker::expected).collect::<Vec<_>>(), expected);

    let [
        StreamMarker::Begin(second_commit_lsn),
        StreamMarker::DdlMessage(second_message_lsn, ..),
        StreamMarker::Commit(second_commit_lsn_again),
        StreamMarker::Begin(first_commit_lsn),
        StreamMarker::DdlMessage(first_message_lsn, ..),
        StreamMarker::DdlMessage(first_second_message_lsn, ..),
        StreamMarker::Commit(first_commit_lsn_again),
    ] = markers.as_slice()
    else {
        panic!("expected concurrent DDL transaction markers");
    };

    assert_eq!(second_commit_lsn, second_commit_lsn_again);
    assert_eq!(first_commit_lsn, first_commit_lsn_again);
    assert!(first_message_lsn < first_second_message_lsn);
    assert!(first_second_message_lsn < second_message_lsn);
    assert!(second_commit_lsn < first_commit_lsn);

    let delivered_message_lsns =
        [*second_message_lsn, *first_message_lsn, *first_second_message_lsn];
    assert!(!delivered_message_lsns.windows(2).all(|window| window[0] < window[1]));

    let delivered_snapshot_ids = [
        SnapshotId::new(*second_commit_lsn, *second_message_lsn),
        SnapshotId::new(*first_commit_lsn, *first_message_lsn),
        SnapshotId::new(*first_commit_lsn, *first_second_message_lsn),
    ];
    assert!(delivered_snapshot_ids.windows(2).all(|window| window[0] < window[1]));

    drop(client);
    database.wait_for_slot_inactive(&slot_name).await;

    let replay_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let (replay_stream, _) = replay_client
        .start_logical_replication(publication_name, &slot_name, start_lsn, None)
        .await
        .unwrap();
    let replay_markers = collect_stream_markers(replay_stream, expected.len()).await;
    assert_eq!(replay_markers, markers);
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_replays_consecutive_ddl_before_dml_within_transaction() {
    init_test_tracing();
    let mut database = spawn_source_database().await;

    let table_name = test_table_name("consecutive_ddl_before_dml");
    let table_id = database
        .create_table(table_name.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();

    let publication_name = "consecutive_ddl_before_dml_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "consecutive_ddl_before_dml_slot")
            .await;

    let transaction = database.begin_transaction().await;
    transaction
        .run_sql(&format!(
            "alter table {} add column first_change text",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    transaction
        .run_sql(&format!(
            "alter table {} add column second_change text",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    transaction.insert_values(table_name, &["value"], &[&1]).await.unwrap();
    transaction.commit_transaction().await;

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "value".to_owned(), "first_change".to_owned()],
        ),
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec![
                "id".to_owned(),
                "value".to_owned(),
                "first_change".to_owned(),
                "second_change".to_owned(),
            ],
        ),
        ExpectedStreamMarker::Relation(
            table_id.into_inner(),
            vec![
                "id".to_owned(),
                "value".to_owned(),
                "first_change".to_owned(),
                "second_change".to_owned(),
            ],
        ),
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::Commit,
    ];

    assert_stream_markers_and_replay(
        client,
        initial_stream,
        &database,
        publication_name,
        &slot_name,
        start_lsn,
        &expected,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_replays_consecutive_ddl_after_dml_within_transaction() {
    init_test_tracing();
    let mut database = spawn_source_database().await;

    let table_name = test_table_name("consecutive_ddl_after_dml");
    let table_id = database
        .create_table(table_name.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();

    let publication_name = "consecutive_ddl_after_dml_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "consecutive_ddl_after_dml_slot")
            .await;

    let transaction = database.begin_transaction().await;
    transaction.insert_values(table_name.clone(), &["value"], &[&1]).await.unwrap();
    transaction
        .run_sql(&format!(
            "alter table {} add column first_change text",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    transaction
        .run_sql(&format!(
            "alter table {} add column second_change text",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    transaction.commit_transaction().await;

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            table_id.into_inner(),
            vec!["id".to_owned(), "value".to_owned()],
        ),
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "value".to_owned(), "first_change".to_owned()],
        ),
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec![
                "id".to_owned(),
                "value".to_owned(),
                "first_change".to_owned(),
                "second_change".to_owned(),
            ],
        ),
        ExpectedStreamMarker::Commit,
    ];

    assert_stream_markers_and_replay(
        client,
        initial_stream,
        &database,
        publication_name,
        &slot_name,
        start_lsn,
        &expected,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_replays_cross_table_ddl_dml_interleavings_within_transaction() {
    init_test_tracing();
    let mut database = spawn_source_database().await;

    let first_table = test_table_name("cross_table_interleaving_first");
    let first_table_id = database
        .create_table(first_table.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();
    let second_table = test_table_name("cross_table_interleaving_second");
    let second_table_id = database
        .create_table(second_table.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();

    let publication_name = "cross_table_interleaving_pub";
    database
        .create_publication(publication_name, &[first_table.clone(), second_table.clone()])
        .await
        .unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "cross_table_interleaving_slot").await;

    let transaction = database.begin_transaction().await;
    transaction
        .run_sql(&format!(
            "alter table {} add column schema_version text",
            first_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    transaction.insert_values(second_table.clone(), &["value"], &[&1]).await.unwrap();
    transaction
        .run_sql(&format!(
            "alter table {} add column schema_version text",
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    transaction.insert_values(first_table, &["value"], &[&2]).await.unwrap();
    transaction.insert_values(second_table, &["value"], &[&3]).await.unwrap();
    transaction.commit_transaction().await;

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            first_table_id.into_inner(),
            None,
            vec!["id".to_owned(), "value".to_owned(), "schema_version".to_owned()],
        ),
        ExpectedStreamMarker::Relation(
            second_table_id.into_inner(),
            vec!["id".to_owned(), "value".to_owned()],
        ),
        ExpectedStreamMarker::Insert(second_table_id.into_inner()),
        ExpectedStreamMarker::DdlMessage(
            second_table_id.into_inner(),
            None,
            vec!["id".to_owned(), "value".to_owned(), "schema_version".to_owned()],
        ),
        ExpectedStreamMarker::Relation(
            first_table_id.into_inner(),
            vec!["id".to_owned(), "value".to_owned(), "schema_version".to_owned()],
        ),
        ExpectedStreamMarker::Insert(first_table_id.into_inner()),
        ExpectedStreamMarker::Relation(
            second_table_id.into_inner(),
            vec!["id".to_owned(), "value".to_owned(), "schema_version".to_owned()],
        ),
        ExpectedStreamMarker::Insert(second_table_id.into_inner()),
        ExpectedStreamMarker::Commit,
    ];

    assert_stream_markers_and_replay(
        client,
        initial_stream,
        &database,
        publication_name,
        &slot_name,
        start_lsn,
        &expected,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_replays_table_ddl_between_dml_transactions() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("table_ddl_between_dml_transactions");
    let table_id = database
        .create_table(table_name.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();

    let publication_name = "table_ddl_between_dml_transactions_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let (client, initial_stream, slot_name, start_lsn) = start_replayable_stream(
        &database,
        publication_name,
        "table_ddl_between_dml_transactions_slot",
    )
    .await;

    database.insert_values(table_name.clone(), &["value"], &[&1]).await.unwrap();
    database
        .run_sql(&format!(
            "alter table {} add column schema_version text",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database.insert_values(table_name, &["value"], &[&2]).await.unwrap();

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            table_id.into_inner(),
            vec!["id".to_owned(), "value".to_owned()],
        ),
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "value".to_owned(), "schema_version".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            table_id.into_inner(),
            vec!["id".to_owned(), "value".to_owned(), "schema_version".to_owned()],
        ),
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::Commit,
    ];

    assert_stream_markers_and_replay(
        client,
        initial_stream,
        &database,
        publication_name,
        &slot_name,
        start_lsn,
        &expected,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_discards_rolled_back_ddl_between_dml() {
    init_test_tracing();
    let mut database = spawn_source_database().await;

    let table_name = test_table_name("rolled_back_ddl_between_dml");
    let table_id = database
        .create_table(table_name.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();

    let publication_name = "rolled_back_ddl_between_dml_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "rolled_back_ddl_between_dml_slot")
            .await;

    let transaction = database.begin_transaction().await;
    transaction.insert_values(table_name.clone(), &["value"], &[&1]).await.unwrap();
    transaction.run_sql("savepoint discarded_schema_change").await.unwrap();
    transaction
        .run_sql(&format!(
            "alter table {} add column discarded_change text",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    transaction.run_sql("rollback to savepoint discarded_schema_change").await.unwrap();
    transaction
        .run_sql(&format!(
            "alter table {} add column retained_change text",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    transaction.insert_values(table_name, &["value"], &[&2]).await.unwrap();
    transaction.commit_transaction().await;

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            table_id.into_inner(),
            vec!["id".to_owned(), "value".to_owned()],
        ),
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "value".to_owned(), "retained_change".to_owned()],
        ),
        ExpectedStreamMarker::Relation(
            table_id.into_inner(),
            vec!["id".to_owned(), "value".to_owned(), "retained_change".to_owned()],
        ),
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::Commit,
    ];

    assert_stream_markers_and_replay(
        client,
        initial_stream,
        &database,
        publication_name,
        &slot_name,
        start_lsn,
        &expected,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_replays_interleaved_table_schema_changes_within_transaction() {
    init_test_tracing();
    let mut database = spawn_source_database().await;

    let table_name = test_table_name("ddl_message_ordering");
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[("name", "text not null"), ("age", "integer not null default 0")],
        )
        .await
        .unwrap();

    let publication_name = "ddl_message_ordering_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "ddl_message_ordering_slot").await;

    let transaction = database.begin_transaction().await;
    transaction
        .run_sql(&format!(
            "alter table {} add column status text not null default 'pending'",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    transaction
        .insert_values(table_name.clone(), &["name", "age", "status"], &[&"alice", &30, &"active"])
        .await
        .unwrap();
    transaction
        .run_sql(&format!("alter table {} drop column age", table_name.as_quoted_identifier()))
        .await
        .unwrap();
    transaction
        .insert_values(table_name.clone(), &["name", "status"], &[&"bob", &"pending"])
        .await
        .unwrap();
    transaction.commit_transaction().await;

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "name".to_owned(), "age".to_owned(), "status".to_owned()],
        ),
        ExpectedStreamMarker::Relation(
            table_id.into_inner(),
            vec!["id".to_owned(), "name".to_owned(), "age".to_owned(), "status".to_owned()],
        ),
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "name".to_owned(), "status".to_owned()],
        ),
        ExpectedStreamMarker::Relation(
            table_id.into_inner(),
            vec!["id".to_owned(), "name".to_owned(), "status".to_owned()],
        ),
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::Commit,
    ];

    assert_stream_markers_and_replay(
        client,
        initial_stream,
        &database,
        publication_name,
        &slot_name,
        start_lsn,
        &expected,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_replays_dml_before_table_and_publication_ddl_within_transaction() {
    init_test_tracing();
    let mut database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for column filters");
        return;
    }

    let table_name = test_table_name("interleaved_table_publication_ddl");
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[("a", "integer not null"), ("b", "integer not null"), ("c", "integer not null")],
        )
        .await
        .unwrap();
    let quoted_table_name = table_name.as_quoted_identifier();

    let publication_name = "interleaved_table_publication_ddl_pub";
    let quoted_publication_name = quote_identifier(publication_name);
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let (client, initial_stream, slot_name, start_lsn) = start_replayable_stream(
        &database,
        publication_name,
        "interleaved_table_publication_ddl_slot",
    )
    .await;

    let transaction = database.begin_transaction().await;
    transaction.insert_values(table_name.clone(), &["a", "b", "c"], &[&1, &2, &3]).await.unwrap();
    transaction
        .run_sql(&format!(
            "alter table {quoted_table_name} add column d integer not null default 0"
        ))
        .await
        .unwrap();
    transaction
        .insert_values(table_name.clone(), &["a", "b", "c", "d"], &[&4, &5, &6, &7])
        .await
        .unwrap();
    transaction
        .run_sql(&format!(
            "alter publication {quoted_publication_name} set table {quoted_table_name} (id, a, c, \
             d)"
        ))
        .await
        .unwrap();
    transaction
        .insert_values(table_name.clone(), &["a", "b", "c", "d"], &[&8, &9, &10, &11])
        .await
        .unwrap();
    transaction.commit_transaction().await;

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            table_id.into_inner(),
            vec!["id".to_owned(), "a".to_owned(), "b".to_owned(), "c".to_owned()],
        ),
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "a".to_owned(), "b".to_owned(), "c".to_owned(), "d".to_owned()],
        ),
        ExpectedStreamMarker::Relation(
            table_id.into_inner(),
            vec!["id".to_owned(), "a".to_owned(), "b".to_owned(), "c".to_owned(), "d".to_owned()],
        ),
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            Some(publication_name.to_owned()),
            vec!["id".to_owned(), "a".to_owned(), "b".to_owned(), "c".to_owned(), "d".to_owned()],
        ),
        ExpectedStreamMarker::Relation(
            table_id.into_inner(),
            vec!["id".to_owned(), "a".to_owned(), "c".to_owned(), "d".to_owned()],
        ),
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::Commit,
    ];

    assert_stream_markers_and_replay(
        client,
        initial_stream,
        &database,
        publication_name,
        &slot_name,
        start_lsn,
        &expected,
    )
    .await;
}
