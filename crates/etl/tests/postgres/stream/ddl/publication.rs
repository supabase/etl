//! Schema snapshots for publication changes in logical replication.
//!
//! The cases cover column lists, effective partition identities, and which
//! publication commands emit a schema snapshot.

use etl::{
    schema::TableName,
    test_utils::{
        database::{spawn_source_database, test_table_name},
        test_schema::create_partitioned_table,
    },
};
use etl_postgres::{below_version, version::POSTGRES_15};
use etl_telemetry::tracing::init_test_tracing;
use pg_escape::quote_identifier;

use crate::stream::ddl::{
    ExpectedStreamMarker, assert_stream_markers_and_replay, start_replayable_stream,
};

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_replays_multi_table_publication_column_filter_change_order() {
    init_test_tracing();
    let database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for column filters");
        return;
    }

    let first_table = test_table_name("publication_filter_first");
    let first_table_id = database
        .create_table(
            first_table.clone(),
            true,
            &[("a", "integer not null"), ("b", "integer not null"), ("c", "integer not null")],
        )
        .await
        .unwrap();
    let second_table = test_table_name("publication_filter_second");
    let second_table_id = database
        .create_table(
            second_table.clone(),
            true,
            &[("a", "integer not null"), ("b", "integer not null"), ("c", "integer not null")],
        )
        .await
        .unwrap();

    let publication_name = "publication_filter_multiple_tables_pub";
    database
        .run_sql(&format!(
            "create publication {} for table {} (id, a, b, c), {} (id, a, b, c)",
            quote_identifier(publication_name),
            first_table.as_quoted_identifier(),
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let (client, initial_stream, slot_name, start_lsn) = start_replayable_stream(
        &database,
        publication_name,
        "publication_filter_multiple_tables_slot",
    )
    .await;

    database
        .run_sql(&format!(
            "alter publication {} set table {} (id, a, b), {} (id, a, b)",
            quote_identifier(publication_name),
            first_table.as_quoted_identifier(),
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (a, b, c) values (1, 2, 3)",
            first_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (a, b, c) values (4, 5, 6)",
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            first_table_id.into_inner(),
            Some(publication_name.to_owned()),
            vec!["id".to_owned(), "a".to_owned(), "b".to_owned(), "c".to_owned()],
        ),
        ExpectedStreamMarker::DdlMessage(
            second_table_id.into_inner(),
            Some(publication_name.to_owned()),
            vec!["id".to_owned(), "a".to_owned(), "b".to_owned(), "c".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            first_table_id.into_inner(),
            vec!["id".to_owned(), "a".to_owned(), "b".to_owned()],
        ),
        ExpectedStreamMarker::Insert(first_table_id.into_inner()),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            second_table_id.into_inner(),
            vec!["id".to_owned(), "a".to_owned(), "b".to_owned()],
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
async fn logical_replication_filters_unpublished_transactions_by_server_version() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let published_table = test_table_name("filtered_transaction_published");
    let published_table_id = database
        .create_table(published_table.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();
    let unpublished_table = test_table_name("filtered_transaction_unpublished");
    database
        .create_table(unpublished_table.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();

    let publication_name = "filtered_transaction_pub";
    database
        .create_publication(publication_name, std::slice::from_ref(&published_table))
        .await
        .unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "filtered_transaction_slot").await;

    database.insert_values(unpublished_table.clone(), &["value"], &[&1]).await.unwrap();
    database.insert_values(published_table.clone(), &["value"], &[&2]).await.unwrap();
    database.insert_values(unpublished_table, &["value"], &[&3]).await.unwrap();
    database.insert_values(published_table, &["value"], &[&4]).await.unwrap();

    let mut expected = Vec::new();
    // PostgreSQL 14 emits BEGIN/COMMIT when pgoutput filters every change in a
    // transaction. PostgreSQL 15+ suppresses the empty transaction.
    if below_version!(database.server_version(), POSTGRES_15) {
        expected.extend([ExpectedStreamMarker::Begin, ExpectedStreamMarker::Commit]);
    }
    expected.extend([
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            published_table_id.into_inner(),
            vec!["id".to_owned(), "value".to_owned()],
        ),
        ExpectedStreamMarker::Insert(published_table_id.into_inner()),
        ExpectedStreamMarker::Commit,
    ]);
    if below_version!(database.server_version(), POSTGRES_15) {
        expected.extend([ExpectedStreamMarker::Begin, ExpectedStreamMarker::Commit]);
    }
    expected.extend([
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Insert(published_table_id.into_inner()),
        ExpectedStreamMarker::Commit,
    ]);

    assert_stream_markers_and_replay(
        client,
        initial_stream,
        &database,
        publication_name,
        &slot_name,
        start_lsn,
        expected.as_slice(),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_publication_add_partition_root_emits_snapshot_when_using_root() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let initial_table = test_table_name("publication_add_root_identity_initial");
    database
        .create_table(initial_table.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();
    let root_table = test_table_name("publication_add_root_identity_root");
    let (root_table_id, leaf_table_ids) = create_partitioned_table(
        &database,
        root_table.clone(),
        &[("first", "from (0) to (100)"), ("second", "from (100) to (200)")],
    )
    .await
    .unwrap();

    let publication_name = "publication_add_root_identity_pub";
    database
        .create_publication_with_config(
            publication_name,
            std::slice::from_ref(&initial_table),
            true,
        )
        .await
        .unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "publication_add_root_identity_slot")
            .await;

    database
        .run_sql(&format!(
            "alter publication {} add table {}",
            quote_identifier(publication_name),
            root_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('first', 50), ('second', 150)",
            root_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // pgoutput describes each physical leaf before publishing its tuple under
    // the root relation identity.
    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            root_table_id.into_inner(),
            Some(publication_name.to_owned()),
            vec!["id".to_owned(), "data".to_owned(), "partition_key".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            root_table_id.into_inner(),
            vec!["id".to_owned(), "data".to_owned(), "partition_key".to_owned()],
        ),
        ExpectedStreamMarker::Relation(
            leaf_table_ids[0].into_inner(),
            vec!["id".to_owned(), "data".to_owned(), "partition_key".to_owned()],
        ),
        ExpectedStreamMarker::Insert(root_table_id.into_inner()),
        ExpectedStreamMarker::Relation(
            root_table_id.into_inner(),
            vec!["id".to_owned(), "data".to_owned(), "partition_key".to_owned()],
        ),
        ExpectedStreamMarker::Relation(
            leaf_table_ids[1].into_inner(),
            vec!["id".to_owned(), "data".to_owned(), "partition_key".to_owned()],
        ),
        ExpectedStreamMarker::Insert(root_table_id.into_inner()),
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
async fn logical_replication_publication_add_partition_root_emits_no_snapshot_when_using_leaves() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let initial_table = test_table_name("publication_add_partition_initial");
    database
        .create_table(initial_table.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();
    let root_table = test_table_name("publication_add_partition_root");
    let (_root_table_id, leaf_table_ids) = create_partitioned_table(
        &database,
        root_table.clone(),
        &[("first", "from (0) to (100)"), ("second", "from (100) to (200)")],
    )
    .await
    .unwrap();

    let publication_name = "publication_add_partition_root_pub";
    database
        .create_publication_with_config(
            publication_name,
            std::slice::from_ref(&initial_table),
            false,
        )
        .await
        .unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "publication_add_partition_root_slot")
            .await;

    database
        .run_sql(&format!(
            "alter publication {} add table {}",
            quote_identifier(publication_name),
            root_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('first', 50), ('second', 150)",
            root_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let mut expected = Vec::new();
    // PostgreSQL reports the explicitly added partitioned root as the
    // publication-relation event object, but pgoutput publishes its leaves when
    // publish_via_partition_root is false. The trigger therefore emits no leaf
    // schema snapshots. PostgreSQL 14 still exposes the empty transaction.
    if below_version!(database.server_version(), POSTGRES_15) {
        expected.extend([ExpectedStreamMarker::Begin, ExpectedStreamMarker::Commit]);
    }
    expected.extend([
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            leaf_table_ids[0].into_inner(),
            vec!["id".to_owned(), "data".to_owned(), "partition_key".to_owned()],
        ),
        ExpectedStreamMarker::Insert(leaf_table_ids[0].into_inner()),
        ExpectedStreamMarker::Relation(
            leaf_table_ids[1].into_inner(),
            vec!["id".to_owned(), "data".to_owned(), "partition_key".to_owned()],
        ),
        ExpectedStreamMarker::Insert(leaf_table_ids[1].into_inner()),
        ExpectedStreamMarker::Commit,
    ]);

    assert_stream_markers_and_replay(
        client,
        initial_stream,
        &database,
        publication_name,
        &slot_name,
        start_lsn,
        expected.as_slice(),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_publication_add_partition_leaf_emits_leaf_snapshot() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let initial_table = test_table_name("publication_add_leaf_initial");
    database
        .create_table(initial_table.clone(), true, &[("value", "integer not null")])
        .await
        .unwrap();
    let root_table = test_table_name("publication_add_leaf_root");
    let (_root_table_id, leaf_table_ids) = create_partitioned_table(
        &database,
        root_table.clone(),
        &[("first", "from (0) to (100)"), ("second", "from (100) to (200)")],
    )
    .await
    .unwrap();
    let leaf_table = TableName::new(root_table.schema, format!("{}_first", root_table.name));

    let publication_name = "publication_add_leaf_pub";
    // An explicitly named leaf stays the effective relation even when the
    // publication otherwise uses partition-root identity.
    database
        .create_publication_with_config(
            publication_name,
            std::slice::from_ref(&initial_table),
            true,
        )
        .await
        .unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "publication_add_leaf_slot").await;

    database
        .run_sql(&format!(
            "alter publication {} add table {}",
            quote_identifier(publication_name),
            leaf_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database.insert_values(leaf_table, &["data", "partition_key"], &[&"first", &50]).await.unwrap();

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            leaf_table_ids[0].into_inner(),
            Some(publication_name.to_owned()),
            vec!["id".to_owned(), "data".to_owned(), "partition_key".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            leaf_table_ids[0].into_inner(),
            vec!["id".to_owned(), "data".to_owned(), "partition_key".to_owned()],
        ),
        ExpectedStreamMarker::Insert(leaf_table_ids[0].into_inner()),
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
async fn logical_replication_publication_partition_root_option_changes_ddl_and_dml_identity() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let root_table = test_table_name("publication_partition_identity_root");
    let (root_table_id, leaf_table_ids) = create_partitioned_table(
        &database,
        root_table.clone(),
        &[("first", "from (0) to (100)"), ("second", "from (100) to (200)")],
    )
    .await
    .unwrap();

    let publication_name = "publication_partition_identity_pub";
    database
        .create_publication_with_config(publication_name, std::slice::from_ref(&root_table), false)
        .await
        .unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "publication_partition_identity_slot")
            .await;

    let quoted_publication_name = quote_identifier(publication_name);
    database
        .run_sql(&format!(
            "alter publication {quoted_publication_name} set (publish_via_partition_root = true)"
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('root first', 50), ('root second', 150)",
            root_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "alter publication {quoted_publication_name} set (publish_via_partition_root = false)"
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('leaf first', 50), ('leaf second', 150)",
            root_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let columns = vec!["id".to_owned(), "data".to_owned(), "partition_key".to_owned()];
    // Publication-wide option changes expand the post-command effective table
    // set: first the root, then the two leaves in relation-OID order.
    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            root_table_id.into_inner(),
            Some(publication_name.to_owned()),
            columns.clone(),
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(root_table_id.into_inner(), columns.clone()),
        ExpectedStreamMarker::Relation(leaf_table_ids[0].into_inner(), columns.clone()),
        ExpectedStreamMarker::Insert(root_table_id.into_inner()),
        ExpectedStreamMarker::Relation(root_table_id.into_inner(), columns.clone()),
        ExpectedStreamMarker::Relation(leaf_table_ids[1].into_inner(), columns.clone()),
        ExpectedStreamMarker::Insert(root_table_id.into_inner()),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            leaf_table_ids[0].into_inner(),
            Some(publication_name.to_owned()),
            columns.clone(),
        ),
        ExpectedStreamMarker::DdlMessage(
            leaf_table_ids[1].into_inner(),
            Some(publication_name.to_owned()),
            columns.clone(),
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(leaf_table_ids[0].into_inner(), columns.clone()),
        ExpectedStreamMarker::Insert(leaf_table_ids[0].into_inner()),
        ExpectedStreamMarker::Relation(leaf_table_ids[1].into_inner(), columns),
        ExpectedStreamMarker::Insert(leaf_table_ids[1].into_inner()),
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
async fn logical_replication_replays_publication_add_table_schemas_in_oid_order() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let initial_table = test_table_name("publication_add_multiple_initial");
    database
        .create_table(initial_table.clone(), true, &[("initial_value", "integer not null")])
        .await
        .unwrap();
    let first_added_table = test_table_name("publication_add_multiple_first");
    let first_added_table_id = database
        .create_table(first_added_table.clone(), true, &[("first_value", "integer not null")])
        .await
        .unwrap();
    let second_added_table = test_table_name("publication_add_multiple_second");
    let second_added_table_id = database
        .create_table(second_added_table.clone(), true, &[("second_value", "text not null")])
        .await
        .unwrap();
    assert!(first_added_table_id < second_added_table_id);

    let publication_name = "publication_add_multiple_pub";
    database
        .create_publication(publication_name, std::slice::from_ref(&initial_table))
        .await
        .unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "publication_add_multiple_slot").await;

    database
        .run_sql(&format!(
            "alter publication {} add table {}, {}",
            quote_identifier(publication_name),
            first_added_table.as_quoted_identifier(),
            second_added_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            first_added_table_id.into_inner(),
            Some(publication_name.to_owned()),
            vec!["id".to_owned(), "first_value".to_owned()],
        ),
        ExpectedStreamMarker::DdlMessage(
            second_added_table_id.into_inner(),
            Some(publication_name.to_owned()),
            vec!["id".to_owned(), "second_value".to_owned()],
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
async fn logical_replication_replays_publication_add_and_option_snapshots_but_not_drop() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let first_table = test_table_name("publication_options_first");
    let first_table_id = database
        .create_table(first_table.clone(), true, &[("first_value", "integer not null")])
        .await
        .unwrap();
    let second_table = test_table_name("publication_options_second");
    let second_table_id = database
        .create_table(second_table.clone(), true, &[("second_value", "integer not null")])
        .await
        .unwrap();
    let added_table = test_table_name("publication_options_added");
    let added_table_id = database
        .create_table(added_table.clone(), true, &[("added_value", "integer not null")])
        .await
        .unwrap();

    let publication_name = "publication_membership_and_options_pub";
    database
        .create_publication(publication_name, &[first_table.clone(), second_table.clone()])
        .await
        .unwrap();

    let (client, initial_stream, slot_name, start_lsn) = start_replayable_stream(
        &database,
        publication_name,
        "publication_membership_and_options_slot",
    )
    .await;

    let quoted_publication_name = quote_identifier(publication_name);
    database
        .run_sql(&format!(
            "alter publication {quoted_publication_name} add table {}",
            added_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "alter publication {quoted_publication_name} drop table {}",
            added_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!("alter publication {quoted_publication_name} set (publish = 'insert')"))
        .await
        .unwrap();
    database.insert_values(first_table.clone(), &["first_value"], &[&1]).await.unwrap();

    let mut expected = vec![
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            added_table_id.into_inner(),
            Some(publication_name.to_owned()),
            vec!["id".to_owned(), "added_value".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
    ];
    // PostgreSQL 14's pgoutput emits BEGIN/COMMIT for this empty
    // ALTER PUBLICATION ... DROP TABLE transaction. PostgreSQL 15+ postpones
    // BEGIN until the first publishable change and suppresses both markers when
    // no such change exists:
    // https://www.postgresql.org/docs/15/release-15.html
    // https://github.com/postgres/postgres/commit/d5a9d86d8ffcadc52ff3729cd00fbd83bc38643c
    if below_version!(database.server_version(), POSTGRES_15) {
        expected.extend([ExpectedStreamMarker::Begin, ExpectedStreamMarker::Commit]);
    }
    expected.extend([
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            first_table_id.into_inner(),
            Some(publication_name.to_owned()),
            vec!["id".to_owned(), "first_value".to_owned()],
        ),
        ExpectedStreamMarker::DdlMessage(
            second_table_id.into_inner(),
            Some(publication_name.to_owned()),
            vec!["id".to_owned(), "second_value".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            first_table_id.into_inner(),
            vec!["id".to_owned(), "first_value".to_owned()],
        ),
        ExpectedStreamMarker::Insert(first_table_id.into_inner()),
        ExpectedStreamMarker::Commit,
    ]);

    // The absence of an added-table marker between the ADD and SET-option
    // transactions proves that DROP TABLE emits no schema snapshot.
    assert_stream_markers_and_replay(
        client,
        initial_stream,
        &database,
        publication_name,
        &slot_name,
        start_lsn,
        expected.as_slice(),
    )
    .await;
}
