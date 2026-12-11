//! DDL capture scope, transaction visibility, and configuration.
//!
//! Real transactions and concurrent sessions verify which snapshots are emitted
//! and when other DDL can proceed.

use std::{collections::HashSet, time::Duration};

use etl::{
    postgres::client::PgReplicationClient,
    schema::TableId,
    test_utils::{
        database::{spawn_source_database, test_table_name},
        pipeline::test_slot_name,
    },
};
use etl_postgres::tokio::test_utils::{PgDatabase, TableModification, connect_to_pg_database};
use etl_telemetry::tracing::init_test_tracing;
use pg_escape::quote_identifier;
use tokio::time::timeout;
use tokio_postgres::{Client, IsolationLevel, types::Type};

use crate::{
    replication::messages::{
        collect_ddl_messages, collect_queued_ddl_messages, column_schemas_from_ddl_message,
        count_replication_messages,
    },
    role::with_test_role,
    support::partition::{create_nested_partition_hierarchy, partition_table_name},
};

async fn assert_table_owner_ddl_is_captured(database: &PgDatabase<Client>, quoted_role_name: &str) {
    let table_name = test_table_name("ddl_table_owner_role");
    database.create_table(table_name.clone(), true, &[("name", "text not null")]).await.unwrap();

    database
        .run_sql(&format!(
            "grant usage on schema {} to {quoted_role_name}",
            quote_identifier(&table_name.schema)
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "alter table {} owner to {quoted_role_name}",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let publication_name = "ddl_table_owner_role_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_table_owner_role_slot");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();
    let (stream, _) = client
        .start_logical_replication(publication_name, &slot_name, slot.consistent_point, None)
        .await
        .unwrap();

    database.run_sql(&format!("set role {quoted_role_name}")).await.unwrap();
    let alter_result = database
        .alter_table(
            table_name,
            &[TableModification::AddColumn { name: "note", data_type: "text" }],
        )
        .await;
    database.run_sql("reset role").await.unwrap();
    alter_result.unwrap();

    let messages = collect_ddl_messages(stream, 1).await;
    let columns = messages[0]["columns"].as_array().unwrap();
    assert!(
        columns.iter().any(|column| column["attname"] == "note"),
        "ddl emitted by a table owner role should include the new column"
    );
}

/// Publication-wide capture work depends on the publication's members, not on
/// how many unrelated tables exist in the database.
#[tokio::test(flavor = "multi_thread")]
async fn schema_change_capture_ignores_unrelated_table_metadata() {
    let mut database = spawn_source_database().await;
    let client = database.client.as_mut().unwrap();
    let transaction = client.transaction().await.unwrap();
    transaction
        .batch_execute(
            "set local track_functions = 'all';
             create table test.capture_published (id integer);
             create publication capture_scope_pub for table test.capture_published",
        )
        .await
        .unwrap();
    // Counts every ETL helper call made by capture, excluding the trigger
    // entry point, so the check does not depend on helper names.
    let helper_calls = "select coalesce(sum(s.calls), 0)::bigint
        from pg_catalog.pg_stat_xact_user_functions s
        join pg_catalog.pg_proc p on p.oid = s.funcid
        where s.schemaname = 'etl' and p.prorettype <> 'pg_catalog.event_trigger'::regtype";
    let alter_publication = "alter publication capture_scope_pub set (publish = 'insert')";

    let initial: i64 = transaction.query_one(helper_calls, &[]).await.unwrap().get(0);
    transaction.batch_execute(alter_publication).await.unwrap();
    let before_unrelated: i64 = transaction.query_one(helper_calls, &[]).await.unwrap().get(0);
    assert!(before_unrelated > initial);

    for index in 0..20 {
        transaction
            .batch_execute(&format!("create table test.capture_unrelated_{index} (id integer)"))
            .await
            .unwrap();
    }
    transaction.batch_execute(alter_publication).await.unwrap();
    let after_unrelated: i64 = transaction.query_one(helper_calls, &[]).await.unwrap().get(0);

    assert_eq!(before_unrelated - initial, after_unrelated - before_unrelated);

    transaction.commit().await.unwrap();
}

/// Default deparsing does not add locks on other published tables, including
/// partition siblings described by publication DDL.
#[tokio::test(flavor = "multi_thread")]
async fn schema_change_capture_does_not_lock_other_published_tables() {
    for partitioned in [false, true] {
        let database = spawn_source_database().await;
        let client = database.client.as_ref().unwrap();
        let setup = if partitioned {
            "create table test.lock_root (id integer, value integer default 1) partition by \
             range(id);
             create table test.lock_target partition of test.lock_root for values from (0) to (10);
             create table test.lock_other partition of test.lock_root for values from (10) to (20);
             create publication lock_pub for table test.lock_root with (publish = 'insert')"
        } else {
            "create table test.lock_target (id integer, value integer default 1);
             create table test.lock_other (id integer, value integer default 1);
             create publication lock_pub for table test.lock_target, test.lock_other with (publish \
             = 'insert')"
        };
        client.batch_execute(setup).await.unwrap();
        let mut replication = PgReplicationClient::connect(database.config.clone()).await.unwrap();
        let slot_name = test_slot_name("ddl_locked_member");
        let slot = replication.create_slot(&slot_name, &Default::default()).await.unwrap();

        let (mut holder, _) = connect_to_pg_database(&database.config).await;
        let lock = holder.transaction().await.unwrap();
        lock.batch_execute("lock table test.lock_other in access exclusive mode").await.unwrap();

        // Bound DDL waits while the other table stays locked.
        let result = client
            .batch_execute(
                "set lock_timeout = '1s';
                 alter table test.lock_target alter column value set default 2;
                 alter publication lock_pub set (publish = 'insert');
                 reset lock_timeout",
            )
            .await;
        lock.rollback().await.unwrap();
        result.unwrap();

        let (stream, _) = replication
            .start_logical_replication("lock_pub", &slot_name, slot.consistent_point, None)
            .await
            .unwrap();
        let messages = collect_ddl_messages(stream, 3).await;
        for message in messages {
            let value = message["columns"]
                .as_array()
                .unwrap()
                .iter()
                .find(|column| column["attname"] == "value")
                .unwrap();
            let expected = if message["relname"] == "lock_target" { "2" } else { "1" };
            assert_eq!(value["default_expression"], expected);
        }
    }
}

/// Read committed capture sees DDL committed after an earlier statement.
#[tokio::test(flavor = "multi_thread")]
async fn schema_change_capture_read_committed_refreshes_visibility() {
    // Read pg_attribute before the other session commits to exercise snapshot
    // refresh within the transaction.
    let database = spawn_source_database().await;
    let table_name = test_table_name("ddl_capture_visibility");
    let table_id =
        database.create_table(table_name.clone(), true, &[("value", "integer")]).await.unwrap();
    database
        .create_publication("ddl_visibility_pub", std::slice::from_ref(&table_name))
        .await
        .unwrap();
    let mut replication = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_visibility");
    let slot = replication.create_slot(&slot_name, &Default::default()).await.unwrap();

    let (mut client, _) = connect_to_pg_database(&database.config).await;
    let transaction = client
        .build_transaction()
        .isolation_level(IsolationLevel::ReadCommitted)
        .start()
        .await
        .unwrap();
    transaction
        .query_one("select count(*) from pg_catalog.pg_attribute where attrelid = $1", &[&table_id])
        .await
        .unwrap();

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn { name: "extra", data_type: "integer" }],
        )
        .await
        .unwrap();

    transaction
        .batch_execute(&format!(
            "alter table {} alter column value set default 1",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    transaction.commit().await.unwrap();

    let messages = collect_queued_ddl_messages(
        &mut replication,
        "ddl_visibility_pub",
        &slot_name,
        slot.consistent_point,
        2,
    )
    .await;
    assert_eq!(messages[0]["columns"].as_array().unwrap().len(), 3);
    let captured_names = messages[1]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .map(|column| column["attname"].as_str().unwrap())
        .collect::<HashSet<_>>();
    assert!(captured_names.contains("extra"));
    let value = messages[1]["columns"]
        .as_array()
        .unwrap()
        .iter()
        .find(|column| column["attname"] == "value")
        .unwrap();
    assert_eq!(value["default_expression"], "1");
}

/// Partition DDL emits a snapshot for every effective published table in the
/// altered subtree, each describing that table's own post-command state.
#[tokio::test(flavor = "multi_thread")]
async fn schema_change_messages_refresh_partition_subtree() {
    for mode in ["root", "leaves", "mixed"] {
        let database = spawn_source_database().await;
        let tree =
            create_nested_partition_hierarchy(&database, test_table_name("ddl_tree_refresh")).await;
        let root = tree.root_table_name.as_quoted_identifier();
        let middle = tree.p_2026_table_name.as_quoted_identifier();
        let leaf_name = partition_table_name(&tree.p_2026_table_name, "01");
        let leaf = leaf_name.as_quoted_identifier();
        let leaves = [
            tree.p_2025_01_table_id,
            tree.p_2025_02_table_id,
            tree.p_2026_01_table_id,
            tree.p_2026_02_table_id,
        ];
        let mut targets = Vec::new();
        if mode != "leaves" {
            database
                .run_sql(&format!(
                    "create publication tree_root_pub for table {root} with \
                     (publish_via_partition_root = true)"
                ))
                .await
                .unwrap();
            targets.push(tree.root_table_id);
        }
        if mode != "root" {
            database
                .run_sql(&format!(
                    "create publication tree_leaf_pub for table {root} with \
                     (publish_via_partition_root = false)"
                ))
                .await
                .unwrap();
            targets.extend(leaves);
        }
        if mode == "mixed" {
            database
                .run_sql(&format!(
                    "create publication tree_middle_pub for table {middle} with \
                     (publish_via_partition_root = true)"
                ))
                .await
                .unwrap();
            targets.push(tree.p_2026_table_id);
        }
        let publication = if mode == "leaves" { "tree_leaf_pub" } else { "tree_root_pub" };
        let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
        let slot_name = test_slot_name("ddl_tree_refresh");
        let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();

        let subtrees = [
            targets.clone(),
            vec![tree.p_2026_table_id, tree.p_2026_01_table_id, tree.p_2026_02_table_id],
            vec![tree.p_2026_01_table_id],
        ];
        let phases = [(&root, "root"), (&middle, "middle"), (&leaf, "leaf")]
            .into_iter()
            .zip(&subtrees)
            .map(|((target, value), subtree)| {
                let ids = targets
                    .iter()
                    .copied()
                    .filter(|id| subtree.contains(id))
                    .collect::<HashSet<_>>();
                (target, value, ids)
            })
            .collect::<Vec<_>>();
        for (target, value, _) in &phases {
            database
                .run_sql(&format!("alter table {target} alter column data set default '{value}'"))
                .await
                .unwrap();
        }

        let expected_count = phases.iter().map(|(_, _, ids)| ids.len()).sum();
        let messages = collect_queued_ddl_messages(
            &mut client,
            publication,
            &slot_name,
            slot.consistent_point,
            expected_count,
        )
        .await;
        let mut messages = messages.as_slice();
        for (_, value, expected_ids) in &phases {
            let (batch, rest) = messages.split_at(expected_ids.len());
            messages = rest;
            let ids = batch
                .iter()
                .map(|m| TableId::new(u32::try_from(m["oid"].as_u64().unwrap()).unwrap()))
                .collect::<HashSet<_>>();
            assert_eq!(&ids, expected_ids, "{mode}: {value}");

            for message in batch {
                let id = TableId::new(u32::try_from(message["oid"].as_u64().unwrap()).unwrap());
                let data = message["columns"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|column| column["attname"] == "data")
                    .unwrap();
                assert_eq!(data["default_expression"], format!("'{value}'::text"), "{mode}: {id}");
                let expected_publication = if id == tree.root_table_id {
                    "tree_root_pub"
                } else if id == tree.p_2026_table_id {
                    "tree_middle_pub"
                } else {
                    "tree_leaf_pub"
                };
                let publications = message["publication_column_attnums"].as_object().unwrap();
                assert_eq!(
                    publications.keys().map(String::as_str).collect::<Vec<_>>(),
                    [expected_publication],
                    "{mode}: {id}"
                );
            }
        }
    }
}

/// Parent DDL captures a published leaf exactly once when it is reachable
/// through multiple inheritance paths.
#[tokio::test(flavor = "multi_thread")]
async fn schema_change_messages_capture_inherited_leaf() {
    // Publish only the shared leaf so the test observes whether the root
    // command describes it twice.
    let database = spawn_source_database().await;
    let root = test_table_name("ddl_diamond_root");
    let left = test_table_name("ddl_diamond_left");
    let right = test_table_name("ddl_diamond_right");
    let leaf = test_table_name("ddl_diamond_leaf");
    database
        .client
        .as_ref()
        .unwrap()
        .batch_execute(&format!(
            "create table {} (id integer); create table {} () inherits ({}); create table {} () \
             inherits ({}); create table {} () inherits ({}, {})",
            root.as_quoted_identifier(),
            left.as_quoted_identifier(),
            root.as_quoted_identifier(),
            right.as_quoted_identifier(),
            root.as_quoted_identifier(),
            leaf.as_quoted_identifier(),
            left.as_quoted_identifier(),
            right.as_quoted_identifier(),
        ))
        .await
        .unwrap();
    database.create_publication("ddl_diamond_pub", std::slice::from_ref(&leaf)).await.unwrap();
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_diamond");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();

    // The leaf command marks the end of the snapshots emitted by the root
    // command.
    database
        .run_sql(&format!(
            "alter table {} add column score integer default 7",
            root.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "alter table {} alter column id set default 1",
            leaf.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let (stream, _) = client
        .start_logical_replication("ddl_diamond_pub", &slot_name, slot.consistent_point, None)
        .await
        .unwrap();
    let messages = collect_ddl_messages(stream, 2).await;
    for message in &messages {
        assert_eq!(message["relname"], leaf.name);
        assert!(message["publication_column_attnums"]["ddl_diamond_pub"].is_null());
    }
    let parent_columns = column_schemas_from_ddl_message(&messages[0]);
    assert_eq!(
        parent_columns.iter().map(|column| column.name.as_str()).collect::<Vec<_>>(),
        ["id", "score"]
    );
    let marker_columns = column_schemas_from_ddl_message(&messages[1]);
    assert_eq!(marker_columns[0].default_expression.as_deref(), Some("1"));
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_change_messages_capture_required_metadata_for_alter_table_variants() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("ddl_message_payload");
    let quoted_table_name = table_name.as_quoted_identifier();
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[("name", "text not null"), ("age", "integer not null default 0")],
        )
        .await
        .unwrap();

    let publication_name = "ddl_message_payload_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_message_payload_slot");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();
    let (stream, _) = client
        .start_logical_replication(publication_name, &slot_name, slot.consistent_point, None)
        .await
        .unwrap();

    database
        .client
        .as_ref()
        .unwrap()
        .batch_execute(&format!(
            "alter table {quoted_table_name} add column email text not null default \
             'unknown@example.com'; insert into {quoted_table_name} (name, age, email) values \
             ('row-only-payload-marker', 30, 'alice@example.com')"
        ))
        .await
        .unwrap();

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::RenameColumn { old_name: "name", new_name: "full_name" }],
        )
        .await
        .unwrap();

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AlterColumn { name: "age", alteration: "type bigint" }],
        )
        .await
        .unwrap();

    database
        .alter_table(table_name.clone(), &[TableModification::ReplicaIdentity { value: "full" }])
        .await
        .unwrap();

    let messages = collect_ddl_messages(stream, 4).await;
    assert_eq!(messages.len(), 4);

    let add_column_message = &messages[0];
    assert!(!add_column_message.to_string().contains("row-only-payload-marker"));
    assert_eq!(add_column_message["command_tag"], "ALTER TABLE");
    assert_eq!(add_column_message["oid"], u64::from(table_id.into_inner()));
    assert_eq!(add_column_message["nspname"], table_name.schema);
    assert_eq!(add_column_message["relname"], table_name.name);
    // The payload must carry what decoding needs; extra fields are allowed.
    let message_keys =
        add_column_message.as_object().unwrap().keys().map(String::as_str).collect::<HashSet<_>>();
    assert!(message_keys.is_superset(&HashSet::from([
        "command_tag",
        "oid",
        "nspname",
        "relname",
        "identity",
        "columns",
    ])));
    assert_eq!(add_column_message["identity"]["primary_key_attnums"], serde_json::json!([1]));
    assert_eq!(add_column_message["identity"]["relreplident"], "d");
    let add_columns = add_column_message["columns"].as_array().expect("columns should be an array");
    let email_column = add_columns
        .iter()
        .find(|column| column["attname"] == "email")
        .expect("email column should be present after add column");
    assert_eq!(email_column["attnum"], 4);
    assert_eq!(email_column["atttypid"], u64::from(Type::TEXT.oid()));
    assert_eq!(email_column["attnotnull"], true);
    let column_keys =
        email_column.as_object().unwrap().keys().map(String::as_str).collect::<HashSet<_>>();
    assert!(column_keys.is_superset(&HashSet::from([
        "attname",
        "attnum",
        "atttypid",
        "atttypmod",
        "formatted_type",
        "attnotnull",
        "default_expression",
    ])));
    assert!(
        email_column["default_expression"]
            .as_str()
            .expect("default expression should exist")
            .contains("unknown@example.com"),
        "default expression should include the added default value"
    );

    let rename_message = &messages[1];
    let rename_columns = rename_message["columns"].as_array().expect("columns should be an array");
    assert!(
        rename_columns
            .iter()
            .any(|column| column["attname"] == "full_name" && column["attnum"] == 2),
        "rename should preserve attnum and expose the new column name"
    );

    let alter_type_message = &messages[2];
    let alter_type_columns =
        alter_type_message["columns"].as_array().expect("columns should be an array");
    let age_column = alter_type_columns
        .iter()
        .find(|column| column["attname"] == "age")
        .expect("age column should still be present after type change");
    assert_eq!(age_column["attnum"], 3);
    assert_eq!(age_column["atttypid"], u64::from(Type::INT8.oid()));

    let replica_identity_message = &messages[3];
    assert_eq!(replica_identity_message["identity"]["relreplident"], "f");
    let replica_identity_columns =
        replica_identity_message["columns"].as_array().expect("columns should be an array");
    assert_eq!(replica_identity_columns.len(), 4);
    assert!(
        replica_identity_columns.iter().any(|column| column["attname"] == "full_name"),
        "replica identity change should keep the current post-ddl schema snapshot"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_change_messages_skip_unpublished_and_temporary_tables() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let published_table = test_table_name("ddl_filter_published");
    let unpublished_table = test_table_name("ddl_filter_unpublished");

    let published_table_id = database
        .create_table(published_table.clone(), true, &[("name", "text not null")])
        .await
        .unwrap();
    database
        .create_table(unpublished_table.clone(), true, &[("name", "text not null")])
        .await
        .unwrap();

    let publication_name = "ddl_filter_pub";
    database
        .create_publication(publication_name, std::slice::from_ref(&published_table))
        .await
        .unwrap();

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_filter_slot");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();

    database
        .alter_table(
            unpublished_table,
            &[TableModification::AddColumn { name: "note", data_type: "text" }],
        )
        .await
        .unwrap();

    database.run_sql("create temporary table temp_ddl_filter (id integer)").await.unwrap();
    database.run_sql("alter table temp_ddl_filter add column note text").await.unwrap();

    database
        .alter_table(
            published_table,
            &[TableModification::AddColumn { name: "ddl_marker", data_type: "integer" }],
        )
        .await
        .unwrap();

    let messages = timeout(
        Duration::from_secs(10),
        collect_queued_ddl_messages(
            &mut client,
            publication_name,
            &slot_name,
            slot.consistent_point,
            1,
        ),
    )
    .await
    .expect("timed out waiting for the published table's ddl marker");
    let message = &messages[0];

    assert_eq!(message["oid"], u64::from(published_table_id.into_inner()));
    let columns = column_schemas_from_ddl_message(message);
    assert_eq!(
        columns.last().unwrap().name,
        "ddl_marker",
        "first ddl message should describe the marker change"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_change_messages_allow_alter_table_from_table_owner_role() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let role_name = format!(
        "ddl_table_owner_role_user_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("system clock should be after unix epoch")
            .as_nanos()
    );
    with_test_role(database, &role_name, assert_table_owner_ddl_is_captured).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn single_alter_table_statement_with_multiple_subcommands_emits_one_ddl_message() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("ddl_multi_subcommand");
    let quoted_table_name = table_name.as_quoted_identifier();

    database.create_table(table_name.clone(), true, &[("name", "text not null")]).await.unwrap();

    let publication_name = "ddl_multi_subcommand_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_multi_subcommand_slot");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();
    let (stream, _) = client
        .start_logical_replication(publication_name, &slot_name, slot.consistent_point, None)
        .await
        .unwrap();

    database
        .alter_table(
            table_name.clone(),
            &[
                TableModification::AddColumn {
                    name: "email",
                    data_type: "text not null default 'unknown@example.com'",
                },
                TableModification::AddColumn {
                    name: "status",
                    data_type: "text not null default 'pending'",
                },
            ],
        )
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {quoted_table_name} (name, email, status) values ('alice', \
             'alice@example.com', 'active')"
        ))
        .await
        .unwrap();

    let counts = count_replication_messages(stream, |counts| {
        counts.insert_count == 1 && counts.relation_count == 1 && counts.ddl_message_count == 1
    })
    .await;

    assert_eq!(counts.ddl_message_count, 1);
    assert_eq!(counts.message_count, 1);
    assert_eq!(counts.relation_count, 1);
    assert_eq!(counts.insert_count, 1);
}

/// Operators can turn capture off, and capture failures never block DDL.
#[tokio::test(flavor = "multi_thread")]
async fn schema_change_capture_can_be_skipped_disabled_or_fail_open() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let table_name = test_table_name("ddl_skip_log");
    database.create_table(table_name.clone(), true, &[("name", "text not null")]).await.unwrap();
    let table = table_name.as_quoted_identifier();
    let publication_name = "ddl_skip_log_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_skip_log_slot");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();

    for sql in [
        "set supabase_etl.skip_ddl_log = 'true'".to_owned(),
        format!("alter table {table} add column skipped text"),
        "reset supabase_etl.skip_ddl_log".to_owned(),
        "alter event trigger supabase_etl_ddl_message_trigger disable".to_owned(),
        format!("alter table {table} add column disabled text"),
        "alter event trigger supabase_etl_ddl_message_trigger enable".to_owned(),
        "alter function etl.describe_table_publication_columns(oid, text) rename to \
         describe_table_publication_columns_moved"
            .to_owned(),
        format!("alter table {table} add column failed text"),
        "alter function etl.describe_table_publication_columns_moved(oid, text) rename to \
         describe_table_publication_columns"
            .to_owned(),
        "set supabase_etl.skip_ddl_log = 'invalid'".to_owned(),
        format!("alter table {table} add column captured text"),
        "reset supabase_etl.skip_ddl_log".to_owned(),
    ] {
        database.run_sql(&sql).await.unwrap();
    }

    let messages = collect_queued_ddl_messages(
        &mut client,
        publication_name,
        &slot_name,
        slot.consistent_point,
        1,
    )
    .await;
    let columns = column_schemas_from_ddl_message(&messages[0]);
    assert_eq!(columns.last().unwrap().name, "captured");
    assert_eq!(columns.len(), 6);
}

/// The session opt-out accepts every spelling PostgreSQL reads as true, and a
/// malformed value leaves capture on without failing the DDL.
#[tokio::test(flavor = "multi_thread")]
async fn schema_change_capture_opt_out_accepts_postgres_boolean_spellings() {
    init_test_tracing();

    let database = spawn_source_database().await;
    let table_name = test_table_name("ddl_skip_spellings");
    database.create_table(table_name.clone(), true, &[("name", "text")]).await.unwrap();
    let table = table_name.as_quoted_identifier();
    let publication_name = "ddl_skip_spellings_pub";
    database.create_publication(publication_name, std::slice::from_ref(&table_name)).await.unwrap();
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("ddl_skip_spellings");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();

    let spellings = ["t", "TRUE", "tru", " yes ", "Y", "on", "1"];
    for (index, spelling) in spellings.iter().enumerate() {
        database.run_sql(&format!("set supabase_etl.skip_ddl_log = '{spelling}'")).await.unwrap();
        database
            .run_sql(&format!("alter table {table} add column skipped_{index} text"))
            .await
            .unwrap();
    }
    database.run_sql("set supabase_etl.skip_ddl_log = 'maybe'").await.unwrap();
    database.run_sql(&format!("alter table {table} add column captured text")).await.unwrap();

    let messages = collect_queued_ddl_messages(
        &mut client,
        publication_name,
        &slot_name,
        slot.consistent_point,
        1,
    )
    .await;
    let columns = column_schemas_from_ddl_message(&messages[0]);
    assert_eq!(columns.last().unwrap().name, "captured");
    assert_eq!(columns.len(), 3 + spellings.len());
}
