//! Discovery of published tables, columns, and partition identities.
//!
//! Catalog discovery and captured DDL must agree on effective relations and
//! column lists across different publication definitions.

use std::collections::HashSet;

use etl::{
    error::ErrorKind,
    postgres::client::PgReplicationClient,
    schema::TableId,
    test_utils::{
        database::{spawn_source_database, test_table_name},
        pipeline::test_slot_name,
        schema::assert_table_schema_columns,
        test_schema::create_partitioned_table,
    },
};
use etl_postgres::{
    below_version,
    tokio::test_utils::{PgDatabase, id_column_schema},
    version::POSTGRES_15,
};
use etl_telemetry::tracing::init_test_tracing;
use pg_escape::quote_identifier;
use tokio_postgres::{Client, types::Type};

use crate::{
    replication::messages::collect_ddl_messages,
    support::{
        partition::{create_nested_partition_hierarchy, partition_table_name},
        schema::test_column,
    },
};

#[derive(Clone, Copy)]
enum PublishedPartitionTarget {
    Top,
    Middle,
    Leaf,
}

#[derive(Clone, Copy)]
enum PublicationExpansion {
    AllTables,
    Schema,
}

/// Publication-wide DDL describes the same effective tables as initial
/// discovery.
async fn assert_publication_ddl_targets_match_discovery(
    database: &PgDatabase<Client>,
    publication_name: &str,
    table_ids: &HashSet<TableId>,
) {
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let slot_name = test_slot_name("publication_ddl_targets");
    let slot = client.create_slot(&slot_name, &Default::default()).await.unwrap();
    let (stream, _) = client
        .start_logical_replication(publication_name, &slot_name, slot.consistent_point, None)
        .await
        .unwrap();

    database
        .run_sql(&format!(
            "alter publication {} set (publish = 'insert')",
            quote_identifier(publication_name)
        ))
        .await
        .unwrap();

    let messages = collect_ddl_messages(stream, table_ids.len()).await;
    let ddl_table_ids = messages
        .iter()
        .map(|message| {
            assert_eq!(message["publication_name"], publication_name);
            TableId::new(u32::try_from(message["oid"].as_u64().unwrap()).unwrap())
        })
        .collect::<HashSet<_>>();
    assert_eq!(&ddl_table_ids, table_ids);
}

async fn assert_publication_table_ids_for_partition_hierarchy(
    test_name: &str,
    published_partition_target: PublishedPartitionTarget,
    publish_via_partition_root: bool,
) {
    init_test_tracing();
    let database = spawn_source_database().await;
    let client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let hierarchy = create_nested_partition_hierarchy(&database, test_table_name(test_name)).await;

    let publication_table_name = match published_partition_target {
        PublishedPartitionTarget::Top => hierarchy.root_table_name.clone(),
        PublishedPartitionTarget::Middle => hierarchy.p_2026_table_name.clone(),
        PublishedPartitionTarget::Leaf => partition_table_name(&hierarchy.p_2026_table_name, "01"),
    };
    let publication_name = format!("pub_{test_name}");
    database
        .create_publication_with_config(
            &publication_name,
            std::slice::from_ref(&publication_table_name),
            publish_via_partition_root,
        )
        .await
        .unwrap();

    let expected_table_ids = match (published_partition_target, publish_via_partition_root) {
        (PublishedPartitionTarget::Top, true) => HashSet::from([hierarchy.root_table_id]),
        (PublishedPartitionTarget::Top, false) => HashSet::from([
            hierarchy.p_2025_01_table_id,
            hierarchy.p_2025_02_table_id,
            hierarchy.p_2026_01_table_id,
            hierarchy.p_2026_02_table_id,
        ]),
        (PublishedPartitionTarget::Middle, true) => HashSet::from([hierarchy.p_2026_table_id]),
        (PublishedPartitionTarget::Middle, false) => {
            HashSet::from([hierarchy.p_2026_01_table_id, hierarchy.p_2026_02_table_id])
        }
        (PublishedPartitionTarget::Leaf, _) => HashSet::from([hierarchy.p_2026_01_table_id]),
    };
    let table_ids = client
        .get_publication_table_ids(&publication_name)
        .await
        .unwrap()
        .into_iter()
        .collect::<HashSet<_>>();

    assert_eq!(table_ids, expected_table_ids);
    assert_publication_ddl_targets_match_discovery(&database, &publication_name, &table_ids).await;
}

async fn assert_publication_table_ids_for_expanded_publication(
    test_name: &str,
    expansion: PublicationExpansion,
    publish_via_partition_root: bool,
) {
    init_test_tracing();
    let database = spawn_source_database().await;

    if matches!(expansion, PublicationExpansion::Schema)
        && below_version!(database.server_version(), POSTGRES_15)
    {
        return;
    }

    let client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let table_name = test_table_name(test_name);
    let (parent_table_id, partition_table_ids) = create_partitioned_table(
        &database,
        table_name.clone(),
        &[("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")],
    )
    .await
    .unwrap();
    let regular_table_id = database
        .create_table(test_table_name(&format!("{test_name}_regular")), true, &[("age", "integer")])
        .await
        .unwrap();

    let publication_name = format!("pub_{test_name}");
    match expansion {
        PublicationExpansion::AllTables => {
            database
                .run_sql(&format!(
                    "create publication {} for all tables with (publish_via_partition_root = {})",
                    quote_identifier(&publication_name),
                    publish_via_partition_root
                ))
                .await
                .unwrap();
        }
        PublicationExpansion::Schema => {
            database
                .run_sql(&format!(
                    "create publication {} for tables in schema {} with \
                     (publish_via_partition_root = {})",
                    quote_identifier(&publication_name),
                    quote_identifier(&table_name.schema),
                    publish_via_partition_root
                ))
                .await
                .unwrap();
        }
    }

    let table_ids = client
        .get_publication_table_ids(&publication_name)
        .await
        .unwrap()
        .into_iter()
        .collect::<HashSet<_>>();
    let expected_table_ids = if publish_via_partition_root {
        HashSet::from([parent_table_id, regular_table_id])
    } else {
        let mut expected_table_ids = partition_table_ids.iter().copied().collect::<HashSet<_>>();
        expected_table_ids.insert(regular_table_id);
        expected_table_ids
    };

    match expansion {
        PublicationExpansion::AllTables => {
            assert!(expected_table_ids.iter().all(|table_id| table_ids.contains(table_id)));
        }
        PublicationExpansion::Schema => {
            assert_eq!(table_ids, expected_table_ids);
        }
    }

    if publish_via_partition_root {
        assert!(partition_table_ids.iter().all(|table_id| !table_ids.contains(table_id)));
    } else {
        assert!(!table_ids.contains(&parent_table_id));
    }
    assert_publication_ddl_targets_match_discovery(&database, &publication_name, &table_ids).await;
}

/// Checks the columns returned for a publication that selects whole tables.
async fn assert_publication_replicates_all_columns(table_specification: &str) {
    init_test_tracing();
    let database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for publication column metadata");
        return;
    }

    let table_name = test_table_name("table_1");
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[("name", "text"), ("age", "integer"), ("email", "text")],
        )
        .await
        .unwrap();
    database.run_sql(&format!("alter table {table_name} replica identity full")).await.unwrap();

    let publication_name = "test_pub";
    database
        .run_sql(&format!("create publication {publication_name} for {table_specification}"))
        .await
        .unwrap();

    let mut parent_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let (transaction, _) = parent_client
        .create_table_copy_slot(&test_slot_name("my_slot"), table_id, &Default::default())
        .await
        .unwrap();
    let (table_schema, _) = transaction.get_table_schema_with_identity(table_id).await.unwrap();
    let replicated_columns = transaction
        .get_replicated_column_names(table_id, &table_schema, publication_name)
        .await
        .unwrap();

    transaction.commit().await.unwrap();

    let expected_columns = ["id", "name", "age", "email"].map(str::to_owned);
    assert_eq!(replicated_columns, HashSet::from(expected_columns));
}

#[tokio::test(flavor = "multi_thread")]
async fn get_replicated_column_names_respects_column_filter() {
    init_test_tracing();
    let database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for column filters");
        return;
    }

    let test_table_name = test_table_name("table_1");
    let test_table_id = database
        .create_table(
            test_table_name.clone(),
            true,
            &[("name", "text"), ("age", "integer"), ("email", "text")],
        )
        .await
        .unwrap();

    database
        .run_sql(&format!(
            "alter table {} replica identity full",
            test_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let publication_name = "test_pub";
    database
        .run_sql(&format!(
            "create publication {} for table {} (id, name, age)",
            quote_identifier(publication_name),
            test_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let mut parent_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    database
        .run_sql(&format!(
            "insert into {} (name, age, email) values ('Alice', 25, 'alice@example.com')",
            test_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (name, age, email) values ('Bob', 30, 'bob@example.com')",
            test_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let (transaction, _) = parent_client
        .create_table_copy_slot(&test_slot_name("my_slot"), test_table_id, &Default::default())
        .await
        .unwrap();

    let (table_schema, _) =
        transaction.get_table_schema_with_identity(test_table_id).await.unwrap();

    assert_eq!(table_schema.id, test_table_id);
    assert_eq!(table_schema.name, test_table_name);
    assert_table_schema_columns(
        &table_schema,
        &[
            id_column_schema(),
            test_column("name", Type::TEXT, 2, true, false),
            test_column("age", Type::INT4, 3, true, false),
            test_column("email", Type::TEXT, 4, true, false),
        ],
    );

    let replicated_columns = transaction
        .get_replicated_column_names(test_table_id, &table_schema, publication_name)
        .await
        .unwrap();

    transaction.commit().await.unwrap();

    assert_eq!(replicated_columns.len(), 3);
    assert!(replicated_columns.contains("id"));
    assert!(replicated_columns.contains("name"));
    assert!(replicated_columns.contains("age"));
    assert!(!replicated_columns.contains("email"));
}

#[tokio::test(flavor = "multi_thread")]
async fn get_replicated_column_names_for_all_tables_publication() {
    assert_publication_replicates_all_columns("all tables").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn get_replicated_column_names_for_tables_in_schema_publication() {
    assert_publication_replicates_all_columns("tables in schema test").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn get_replicated_column_names_errors_when_table_not_in_publication() {
    init_test_tracing();
    let database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for column filters");
        return;
    }

    let table_1_name = test_table_name("table_1");
    let table_1_id = database
        .create_table(table_1_name.clone(), true, &[("name", "text"), ("age", "integer")])
        .await
        .unwrap();

    database.run_sql(&format!("alter table {table_1_name} replica identity full")).await.unwrap();

    let table_2_name = test_table_name("table_2");
    database.create_table(table_2_name.clone(), true, &[("data", "text")]).await.unwrap();

    let publication_name = "test_pub_other";
    database
        .run_sql(&format!("create publication {publication_name} for table {table_2_name}"))
        .await
        .unwrap();

    let mut parent_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let (transaction, _) = parent_client
        .create_table_copy_slot(&test_slot_name("my_slot"), table_1_id, &Default::default())
        .await
        .unwrap();

    let (table_schema, _) = transaction.get_table_schema_with_identity(table_1_id).await.unwrap();

    let result =
        transaction.get_replicated_column_names(table_1_id, &table_schema, publication_name).await;

    transaction.commit().await.unwrap();

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigError);
    assert!(err.to_string().contains("not included in publication"));
}

#[tokio::test(flavor = "multi_thread")]
async fn get_publication_table_ids_errors_when_empty() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let publication_name = "test_pub_empty";
    database.run_sql(&format!("create publication {publication_name}")).await.unwrap();

    let client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let result = client.get_publication_table_ids(publication_name).await;

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigError);
    assert!(err.to_string().contains("does not contain any tables"));
}

#[tokio::test(flavor = "multi_thread")]
async fn new_publication_is_discoverable_with_its_tables() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let parent_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let table_1_id = database
        .create_table(test_table_name("table_1"), true, &[("age", "integer")])
        .await
        .unwrap();
    let table_2_id = database
        .create_table(test_table_name("table_2"), true, &[("age", "integer")])
        .await
        .unwrap();
    database
        .create_publication(
            "my_publication",
            &[test_table_name("table_1"), test_table_name("table_2")],
        )
        .await
        .unwrap();

    let publication_exists = parent_client.publication_exists("my_publication").await.unwrap();
    assert!(publication_exists);

    let table_ids: HashSet<_> = parent_client
        .get_publication_table_ids("my_publication")
        .await
        .unwrap()
        .into_iter()
        .collect();
    assert_eq!(table_ids, HashSet::from([table_1_id, table_2_id]));
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_table_ids_use_published_partition_root() {
    assert_publication_table_ids_for_partition_hierarchy(
        "part_parent",
        PublishedPartitionTarget::Top,
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_table_ids_use_leaf_partitions_without_partition_root() {
    assert_publication_table_ids_for_partition_hierarchy(
        "part_parent_without_root",
        PublishedPartitionTarget::Top,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_table_ids_use_explicit_leaf_with_partition_root() {
    assert_publication_table_ids_for_partition_hierarchy(
        "explicit_leaf_root",
        PublishedPartitionTarget::Leaf,
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_table_ids_use_explicit_leaf_without_partition_root() {
    assert_publication_table_ids_for_partition_hierarchy(
        "explicit_leaf_no_root",
        PublishedPartitionTarget::Leaf,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_table_ids_use_published_partition_ancestor() {
    assert_publication_table_ids_for_partition_hierarchy(
        "nested_part_root",
        PublishedPartitionTarget::Middle,
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_table_ids_use_leaf_partitions_for_published_subtree_without_partition_root() {
    assert_publication_table_ids_for_partition_hierarchy(
        "nested_leaf_root",
        PublishedPartitionTarget::Middle,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_table_ids_for_all_tables_use_partition_roots() {
    assert_publication_table_ids_for_expanded_publication(
        "all_tables_part_parent",
        PublicationExpansion::AllTables,
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_table_ids_for_all_tables_use_leaf_partitions_without_partition_root() {
    assert_publication_table_ids_for_expanded_publication(
        "all_tables_leaf_parent",
        PublicationExpansion::AllTables,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_table_ids_for_schema_use_partition_roots() {
    assert_publication_table_ids_for_expanded_publication(
        "schema_part_parent",
        PublicationExpansion::Schema,
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_table_ids_for_schema_use_leaf_partitions_without_partition_root() {
    assert_publication_table_ids_for_expanded_publication(
        "schema_leaf_parent",
        PublicationExpansion::Schema,
        false,
    )
    .await;
}
