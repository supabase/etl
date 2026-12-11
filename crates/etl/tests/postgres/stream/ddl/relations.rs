//! Relation messages around table DDL and truncation.
//!
//! With warm and cold relation caches, these cases check when pgoutput sends a
//! fresh Relation message alongside ETL's schema snapshots.

use etl::test_utils::{
    database::{spawn_source_database, test_table_name},
    test_schema::create_partitioned_table,
};
use etl_postgres::{below_version, version::POSTGRES_15};
use etl_telemetry::tracing::init_test_tracing;
use pg_escape::quote_identifier;

use crate::stream::ddl::{
    ExpectedStreamMarker, assert_stream_markers_and_replay, start_replayable_stream,
};

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_replays_consecutive_renames_as_one_final_relation() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("consecutive_rename_cycle");
    let quoted_table_name = table_name.as_quoted_identifier();
    let table_id = database
        .create_table(table_name.clone(), true, &[("a", "text"), ("b", "text")])
        .await
        .unwrap();

    let publication_name = "consecutive_rename_cycle_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "consecutive_rename_cycle_slot").await;

    database
        .run_sql(&format!(
            "alter table {quoted_table_name} rename column a to supabase_etl_source_swap"
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!("alter table {quoted_table_name} rename column b to a"))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "alter table {quoted_table_name} rename column supabase_etl_source_swap to b"
        ))
        .await
        .unwrap();
    database.insert_values(table_name, &["a", "b"], &[&"old-b", &"old-a"]).await.unwrap();

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "supabase_etl_source_swap".to_owned(), "b".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "supabase_etl_source_swap".to_owned(), "a".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "b".to_owned(), "a".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(
            table_id.into_inner(),
            vec!["id".to_owned(), "b".to_owned(), "a".to_owned()],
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
async fn logical_replication_omits_relation_after_noop_alter_table_commands() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("noop_alter_table_relation_cache");
    let quoted_table_name = table_name.as_quoted_identifier();
    let table_id = database
        .create_table(table_name.clone(), true, &[("name", "text not null"), ("age", "integer")])
        .await
        .unwrap();

    let publication_name = "noop_alter_table_relation_cache_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let (client, initial_stream, slot_name, start_lsn) = start_replayable_stream(
        &database,
        publication_name,
        "noop_alter_table_relation_cache_slot",
    )
    .await;

    // Warm pgoutput's relation cache before issuing the no-op DDL commands.
    database.insert_values(table_name.clone(), &["name", "age"], &[&"before", &1]).await.unwrap();

    // These commands are collected by ddl_command_end, but their successful
    // no-op paths do not invalidate the table's relcache entry.
    let mut alter_table_commands = vec![
        format!("alter table {quoted_table_name} owner to current_user"),
        format!("alter table {quoted_table_name} alter column age drop not null"),
        format!("alter table {quoted_table_name} disable trigger user"),
        format!("alter table {quoted_table_name} replica identity default"),
        format!("alter table {quoted_table_name} add column if not exists age integer"),
        format!("alter table {quoted_table_name} drop column if exists missing_column"),
        format!("alter table {quoted_table_name} drop constraint if exists missing_constraint"),
        format!("alter table {quoted_table_name} alter column age drop identity if exists"),
        format!("alter table {quoted_table_name} set logged"),
        format!("alter table {quoted_table_name} set tablespace pg_default"),
        format!("alter table {quoted_table_name} set without cluster"),
        format!("alter table {quoted_table_name} set without oids"),
    ];
    if !below_version!(database.server_version(), POSTGRES_15) {
        alter_table_commands
            .push(format!("alter table {quoted_table_name} set access method heap"));
    }
    for command in &alter_table_commands {
        database.run_sql(command).await.unwrap();
    }
    database.insert_values(table_name, &["name", "age"], &[&"after", &2]).await.unwrap();

    let columns = vec!["id".to_owned(), "name".to_owned(), "age".to_owned()];
    let mut expected = vec![
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(table_id.into_inner(), columns.clone()),
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::Commit,
    ];
    for _ in alter_table_commands {
        expected.extend([
            ExpectedStreamMarker::Begin,
            ExpectedStreamMarker::DdlMessage(table_id.into_inner(), None, columns.clone()),
            ExpectedStreamMarker::Commit,
        ]);
    }
    expected.extend([
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Insert(table_id.into_inner()),
        ExpectedStreamMarker::Commit,
    ]);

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

/// Checks truncate relation ordering with warm caches, table DDL, publication
/// column-list changes, and replay.
#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_emits_relation_before_truncate() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let first_table_name = test_table_name("truncate_relation_first");
    let second_table_name = test_table_name("truncate_relation_second");
    let first_quoted = first_table_name.as_quoted_identifier();
    let second_quoted = second_table_name.as_quoted_identifier();
    let first_table_id = database
        .create_table(
            first_table_name.clone(),
            true,
            &[("name", "text not null"), ("age", "integer")],
        )
        .await
        .unwrap();
    let second_table_id = database
        .create_table(
            second_table_name.clone(),
            true,
            &[("name", "text not null"), ("age", "integer")],
        )
        .await
        .unwrap();

    let publication_name = "truncate_relation_pub";
    database
        .create_publication(
            publication_name,
            &[first_table_name.clone(), second_table_name.clone()],
        )
        .await
        .unwrap();

    let (client, initial_stream, slot_name, start_lsn) =
        start_replayable_stream(&database, publication_name, "truncate_relation_slot").await;

    // Warm pgoutput's relation cache for both tables.
    database
        .insert_values(first_table_name.clone(), &["name", "age"], &[&"before", &1])
        .await
        .unwrap();
    database
        .insert_values(second_table_name.clone(), &["name", "age"], &[&"before", &1])
        .await
        .unwrap();

    // Plain truncate refreshes relation metadata even with a warm cache.
    database.run_sql(&format!("truncate table {first_quoted}, {second_quoted}")).await.unwrap();

    // No-op DDL stores a new schema snapshot without invalidating pgoutput's
    // relation cache. Truncate still emits a protocol relation per table before
    // the truncate message, unlike a later insert.
    database.run_sql(&format!("alter table {first_quoted} owner to current_user")).await.unwrap();
    database.run_sql(&format!("alter table {second_quoted} owner to current_user")).await.unwrap();
    database.run_sql(&format!("truncate table {first_quoted}, {second_quoted}")).await.unwrap();

    // A schema change that adds a column invalidates the relation cache.
    // Truncate still emits a protocol relation, now including the new column.
    database.run_sql(&format!("alter table {first_quoted} add column email text")).await.unwrap();
    database.truncate_table(first_table_name.clone()).await.unwrap();

    let columns = vec!["id".to_owned(), "name".to_owned(), "age".to_owned()];
    let columns_with_email =
        vec!["id".to_owned(), "name".to_owned(), "age".to_owned(), "email".to_owned()];
    let mut expected = vec![
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(first_table_id.into_inner(), columns.clone()),
        ExpectedStreamMarker::Insert(first_table_id.into_inner()),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(second_table_id.into_inner(), columns.clone()),
        ExpectedStreamMarker::Insert(second_table_id.into_inner()),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(first_table_id.into_inner(), columns.clone()),
        ExpectedStreamMarker::Relation(second_table_id.into_inner(), columns.clone()),
        ExpectedStreamMarker::Truncate(vec![
            first_table_id.into_inner(),
            second_table_id.into_inner(),
        ]),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(first_table_id.into_inner(), None, columns.clone()),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(second_table_id.into_inner(), None, columns.clone()),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(first_table_id.into_inner(), columns.clone()),
        ExpectedStreamMarker::Relation(second_table_id.into_inner(), columns.clone()),
        ExpectedStreamMarker::Truncate(vec![
            first_table_id.into_inner(),
            second_table_id.into_inner(),
        ]),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            first_table_id.into_inner(),
            None,
            columns_with_email.clone(),
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(first_table_id.into_inner(), columns_with_email.clone()),
        ExpectedStreamMarker::Truncate(vec![first_table_id.into_inner()]),
        ExpectedStreamMarker::Commit,
    ];

    if !below_version!(database.server_version(), POSTGRES_15) {
        // The DDL snapshot still has all columns; the following relation
        // supplies the new publication mask before truncate, without any row.
        database
            .run_sql(&format!(
                "alter publication {publication_name} set table {first_quoted} (id, name)"
            ))
            .await
            .unwrap();
        database.truncate_table(first_table_name).await.unwrap();
        expected.extend([
            ExpectedStreamMarker::Begin,
            ExpectedStreamMarker::DdlMessage(
                first_table_id.into_inner(),
                Some(publication_name.to_owned()),
                columns_with_email,
            ),
            ExpectedStreamMarker::Commit,
            ExpectedStreamMarker::Begin,
            ExpectedStreamMarker::Relation(
                first_table_id.into_inner(),
                vec!["id".to_owned(), "name".to_owned()],
            ),
            ExpectedStreamMarker::Truncate(vec![first_table_id.into_inner()]),
            ExpectedStreamMarker::Commit,
        ]);
    }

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
async fn logical_replication_replays_schema_changes_before_first_dml() {
    init_test_tracing();
    let database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for column filters");
        return;
    }

    let table_name = test_table_name("schema_changes_before_first_dml");
    let quoted_table_name = table_name.as_quoted_identifier();
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[("a", "integer not null"), ("b", "integer not null"), ("c", "integer not null")],
        )
        .await
        .unwrap();

    let publication_name = "schema_changes_before_first_dml_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let (client, initial_stream, slot_name, start_lsn) = start_replayable_stream(
        &database,
        publication_name,
        "schema_changes_before_first_dml_slot",
    )
    .await;

    // Both schema changes happen before any DML. Each emits a stable schema
    // snapshot, but neither synthesizes a Relation message.
    database
        .run_sql(&format!(
            "alter table {quoted_table_name} add column d integer not null default 0"
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "alter publication {} set table {quoted_table_name} (id, a, c, d)",
            quote_identifier(publication_name)
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!("insert into {quoted_table_name} (a, b, c, d) values (1, 2, 3, 4)"))
        .await
        .unwrap();

    let expected = [
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            vec!["id".to_owned(), "a".to_owned(), "b".to_owned(), "c".to_owned(), "d".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            Some(publication_name.to_owned()),
            vec!["id".to_owned(), "a".to_owned(), "b".to_owned(), "c".to_owned(), "d".to_owned()],
        ),
        ExpectedStreamMarker::Commit,
        ExpectedStreamMarker::Begin,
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

#[tokio::test(flavor = "multi_thread")]
async fn logical_replication_recursive_alter_partitioned_table_emits_leaf_ddl_messages() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let root_table = test_table_name("recursive_alter_partitioned_table");
    let (_root_table_id, leaf_table_ids) = create_partitioned_table(
        &database,
        root_table.clone(),
        &[("first", "from (0) to (100)"), ("second", "from (100) to (200)")],
    )
    .await
    .unwrap();

    let publication_name = "recursive_alter_partitioned_table_pub";
    database
        .create_publication_with_config(publication_name, std::slice::from_ref(&root_table), false)
        .await
        .unwrap();

    let (client, initial_stream, slot_name, start_lsn) = start_replayable_stream(
        &database,
        publication_name,
        "recursive_alter_partitioned_table_slot",
    )
    .await;

    database
        .run_sql(&format!(
            "alter table {} add column category text not null default 'default_category'",
            root_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (data, partition_key, category) values ('first', 50, 'category'), \
             ('second', 150, 'category')",
            root_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // The trigger expands the parent command to effective leaf identities.
    // Both ordered DDL snapshots precede the transaction containing leaf rows.
    let columns =
        vec!["id".to_owned(), "data".to_owned(), "partition_key".to_owned(), "category".to_owned()];
    let mut expected = vec![ExpectedStreamMarker::Begin];
    for table_id in &leaf_table_ids {
        expected.push(ExpectedStreamMarker::DdlMessage(
            table_id.into_inner(),
            None,
            columns.clone(),
        ));
    }
    expected.push(ExpectedStreamMarker::Commit);
    expected.extend([
        ExpectedStreamMarker::Begin,
        ExpectedStreamMarker::Relation(leaf_table_ids[0].into_inner(), columns.clone()),
        ExpectedStreamMarker::Insert(leaf_table_ids[0].into_inner()),
        ExpectedStreamMarker::Relation(leaf_table_ids[1].into_inner(), columns),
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
