use std::{collections::HashMap, time::Duration};

use etl::{
    data::{Cell, OldTableRow, TableRow, UpdatedTableRow},
    error::ErrorKind,
    event::{Event, EventType, UpdateEvent},
    pipeline::Pipeline,
    schema::{TableId, TableName},
    store::{StateStore, TableRetryPolicy, TableState, TableStateType},
    test_utils::{
        database::{spawn_source_database, test_table_name},
        event::{EventCondition, group_events_by_type_and_table_id},
        memory_destination::MemoryDestination,
        notify::TimedNotify,
        notifying_store::NotifyingStore,
        pipeline::{
            PipelineBuilder, create_pipeline, create_pipeline_with_table_sync_copy_config,
            random_pipeline_id,
        },
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::create_partitioned_table,
    },
};
use etl_config::shared::TableSyncCopyConfig;
use etl_postgres::{below_version, tokio::test_utils::PgDatabase, version::POSTGRES_15};
use etl_telemetry::tracing::init_test_tracing;
use pg_escape::quote_identifier;
use tokio_postgres::{Client, types::Type};

use crate::support::partition::{create_nested_partition_hierarchy, partition_table_name};

/// Upper bound for waits that a correct build satisfies in seconds, so a red
/// run fails quickly instead of waiting for the default notification timeout.
const KEYLESS_ROOT_WAIT: Duration = Duration::from_secs(60);

/// Window in which a notification that must not fire is given the chance to.
const KEYLESS_ROOT_QUIET_WINDOW: Duration = Duration::from_secs(5);

/// Decode-root setup from the issue: keyless root, `FULL` leaf, one row.
const DECODE_ROOT_SETUP: &str = "create table test.decode_root (id integer, value text not null)
         partition by range (id);
     create table test.decode_leaf partition of test.decode_root
         for values from (0) to (1000);
     alter table test.decode_leaf replica identity full;
     insert into test.decode_root values (1, 'before');";

/// Primary-key table that shares a publication with a rejected root.
const PLAIN_TABLE_SETUP: &str = "create table test.plain_t (id integer primary key, v text);
     insert into test.plain_t values (1, 'a');";

fn quoted_qualified_table_name(schema: &str, table: &str) -> String {
    TableName::new(schema.to_owned(), table.to_owned()).as_quoted_identifier()
}

#[derive(Clone, Copy)]
enum PublishedPartitionTarget {
    Top,
    Middle,
    Leaf,
}

#[derive(Clone, Copy)]
enum TableCopyMode {
    Serial,
    Parallel,
}

impl TableCopyMode {
    fn max_copy_connections_per_table(self) -> u16 {
        match self {
            TableCopyMode::Serial => 1,
            TableCopyMode::Parallel => 2,
        }
    }
}

fn assert_table_row_counts(
    table_rows: &HashMap<TableId, Vec<TableRow>>,
    expected_counts: &[(TableId, usize)],
) {
    assert_eq!(table_rows.len(), expected_counts.len());
    for (table_id, expected_count) in expected_counts {
        assert_eq!(table_rows.get(table_id).map_or(0, Vec::len), *expected_count);
    }
}

/// Runs a selective initial-copy case for one partition identity mode.
async fn assert_selective_partition_initial_copy_case(
    test_name: &str,
    publish_via_partition_root: bool,
) {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name(test_name);
    let partition_specs = [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")];
    let (parent_table_id, partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &partition_specs).await.unwrap();
    let [p1_table_id, p2_table_id] = partition_table_ids.as_slice() else {
        panic!("Test partition setup should create exactly two partitions");
    };

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('initial_p1', 50), ('initial_p2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let publication_name = format!("pub_{test_name}");
    database
        .create_publication_with_config(
            &publication_name,
            std::slice::from_ref(&table_name),
            publish_via_partition_root,
        )
        .await
        .unwrap();

    let (selected_table_id, expected_copy_counts, expected_cdc_counts) =
        if publish_via_partition_root {
            (parent_table_id, vec![(parent_table_id, 2)], vec![(parent_table_id, 2)])
        } else {
            (
                *p1_table_id,
                vec![(*p1_table_id, 1), (*p2_table_id, 0)],
                vec![(*p1_table_id, 1), (*p2_table_id, 1)],
            )
        };

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline_with_table_sync_copy_config(
        &database.config,
        pipeline_id.as_str(),
        publication_name,
        state_store.clone(),
        destination.clone(),
        TableSyncCopyConfig::IncludeTables { table_ids: vec![selected_table_id.into_inner()] },
    );

    let mut sync_complete_notifies = Vec::new();
    for (table_id, _) in &expected_copy_counts {
        sync_complete_notifies.push(state_store.notify_on_table_sync_complete(*table_id).await);
    }

    pipeline.start().await.unwrap();

    for notify in &sync_complete_notifies {
        notify.notified().await;
    }

    let event_conditions = expected_cdc_counts
        .iter()
        .filter(|(_, count)| *count > 0)
        .map(|(table_id, count)| {
            EventCondition::TableCount(EventType::Insert, *table_id, *count as u64)
        })
        .collect();
    let inserts_notify = destination.wait_for_events(event_conditions).await;

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('new_p1', 50), ('new_p2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    inserts_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    let table_states = state_store.get_table_states().await;
    assert_eq!(table_states.len(), expected_copy_counts.len());
    for (table_id, _) in &expected_copy_counts {
        assert!(table_states.contains_key(table_id));
    }

    let table_rows = destination.get_table_rows().await;
    assert_table_row_counts(&table_rows, &expected_copy_counts);

    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    for (table_id, expected_count) in expected_cdc_counts {
        let inserts =
            grouped_events.get(&(EventType::Insert, table_id)).cloned().unwrap_or_default();
        assert_eq!(inserts.len(), expected_count);
    }
}

async fn assert_nested_partition_pipeline_case(
    test_name: &str,
    published_partition_target: PublishedPartitionTarget,
    publish_via_partition_root: bool,
) {
    init_test_tracing();
    let database = spawn_source_database().await;

    let hierarchy = create_nested_partition_hierarchy(&database, test_table_name(test_name)).await;

    database
        .run_sql(&format!(
            "insert into {} (data, partition_year, partition_month) values
             ('initial_2025_01', 2025, 1),
             ('initial_2025_02', 2025, 2),
             ('initial_2026_01', 2026, 1),
             ('initial_2026_02', 2026, 2)",
            hierarchy.root_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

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

    let expected_copy_counts = match (published_partition_target, publish_via_partition_root) {
        (PublishedPartitionTarget::Top, true) => vec![(hierarchy.root_table_id, 4)],
        (PublishedPartitionTarget::Top, false) => vec![
            (hierarchy.p_2025_01_table_id, 1),
            (hierarchy.p_2025_02_table_id, 1),
            (hierarchy.p_2026_01_table_id, 1),
            (hierarchy.p_2026_02_table_id, 1),
        ],
        (PublishedPartitionTarget::Middle, true) => vec![(hierarchy.p_2026_table_id, 2)],
        (PublishedPartitionTarget::Middle, false) => {
            vec![(hierarchy.p_2026_01_table_id, 1), (hierarchy.p_2026_02_table_id, 1)]
        }
        (PublishedPartitionTarget::Leaf, _) => vec![(hierarchy.p_2026_01_table_id, 1)],
    };
    let expected_cdc_counts = expected_copy_counts.clone();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name,
        state_store.clone(),
        destination.clone(),
    );

    let mut sync_complete_notifies = Vec::new();
    for (table_id, _) in &expected_copy_counts {
        sync_complete_notifies.push(state_store.notify_on_table_sync_complete(*table_id).await);
    }

    pipeline.start().await.unwrap();

    for notify in &sync_complete_notifies {
        notify.notified().await;
    }

    let table_states = state_store.get_table_states().await;
    assert_eq!(table_states.len(), expected_copy_counts.len());
    for (table_id, _) in &expected_copy_counts {
        assert!(table_states.contains_key(table_id));
    }

    let table_rows = destination.get_table_rows().await;
    assert_table_row_counts(&table_rows, &expected_copy_counts);

    let event_conditions = expected_cdc_counts
        .iter()
        .filter(|(_, count)| *count > 0)
        .map(|(table_id, count)| {
            EventCondition::TableCount(EventType::Insert, *table_id, *count as u64)
        })
        .collect();
    let inserts_notify = destination.wait_for_events(event_conditions).await;

    let cdc_insert_values = match published_partition_target {
        PublishedPartitionTarget::Top => {
            "('new_2025_01', 2025, 1),
             ('new_2025_02', 2025, 2),
             ('new_2026_01', 2026, 1),
             ('new_2026_02', 2026, 2)"
        }
        PublishedPartitionTarget::Middle => "('new_2026_01', 2026, 1), ('new_2026_02', 2026, 2)",
        PublishedPartitionTarget::Leaf => "('new_2026_01', 2026, 1)",
    };
    database
        .run_sql(&format!(
            "insert into {} (data, partition_year, partition_month) values {cdc_insert_values}",
            hierarchy.root_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    inserts_notify.notified().await;

    let _ = pipeline.shutdown_and_wait().await;

    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);
    for (table_id, expected_count) in expected_cdc_counts {
        let inserts = grouped.get(&(EventType::Insert, table_id)).cloned().unwrap_or_default();
        assert_eq!(inserts.len(), expected_count);
    }

    // We check the table rows again just to validate that no new ones were
    // added.
    let table_rows = destination.get_table_rows().await;
    assert_table_row_counts(&table_rows, &expected_copy_counts);
}

async fn assert_nested_partition_pipeline_row_filter_case(
    test_name: &str,
    published_partition_target: PublishedPartitionTarget,
    table_copy_mode: TableCopyMode,
) {
    init_test_tracing();
    let database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_15) {
        return;
    }

    let hierarchy = create_nested_partition_hierarchy(&database, test_table_name(test_name)).await;

    database
        .run_sql(&format!(
            "insert into {} (data, partition_year, partition_month) values
             ('initial_2025_01', 2025, 1),
             ('initial_2025_02', 2025, 2),
             ('initial_2026_01', 2026, 1),
             ('initial_2026_02', 2026, 2)",
            hierarchy.root_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let (publication_table_name, expected_copy_counts) = match published_partition_target {
        PublishedPartitionTarget::Top => {
            (hierarchy.root_table_name.clone(), vec![(hierarchy.root_table_id, 2)])
        }
        PublishedPartitionTarget::Middle => {
            (hierarchy.p_2026_table_name.clone(), vec![(hierarchy.p_2026_table_id, 1)])
        }
        PublishedPartitionTarget::Leaf => (
            partition_table_name(&hierarchy.p_2026_table_name, "01"),
            vec![(hierarchy.p_2026_01_table_id, 1)],
        ),
    };
    let publication_name = format!("pub_{test_name}");
    database
        .run_sql(&format!(
            "create publication {} for table {} where (partition_month = 1) with \
             (publish_via_partition_root = true)",
            quote_identifier(&publication_name),
            publication_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        publication_name,
        state_store.clone(),
        destination.clone(),
    )
    .with_max_copy_connections_per_table(table_copy_mode.max_copy_connections_per_table())
    .build();

    let mut sync_complete_notifies = Vec::new();
    for (table_id, _) in &expected_copy_counts {
        sync_complete_notifies.push(state_store.notify_on_table_sync_complete(*table_id).await);
    }

    pipeline.start().await.unwrap();
    for notify in &sync_complete_notifies {
        notify.notified().await;
    }

    let _ = pipeline.shutdown_and_wait().await;

    let table_rows = destination.get_table_rows().await;
    assert_table_row_counts(&table_rows, &expected_copy_counts);
}

/// Checks that COPY and CDC use the row filter and columns of the published
/// identity.
async fn assert_partition_identity_filters(publish_via_partition_root: bool) {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    if below_version!(database.server_version(), POSTGRES_15) {
        return;
    }

    let table_name = test_table_name("filtered_partitions");
    let (root_id, leaf_ids) =
        create_partitioned_table(&database, table_name.clone(), &[("leaf", "from (0) to (100)")])
            .await
            .unwrap();
    let table = table_name.as_quoted_identifier();
    let leaf = partition_table_name(&table_name, "leaf").as_quoted_identifier();
    let (root_columns_and_filter, leaf_columns) = if publish_via_partition_root {
        (" (id, partition_key) where (id % 2 = 0)", " (id, data, partition_key)")
    } else {
        ("", " (id, partition_key)")
    };
    client
        .batch_execute(&format!(
            "insert into {table} (data, partition_key) values
             ('initial', 10), ('initial', 10);
             create publication filtered_partition_pub for table
             {table}{root_columns_and_filter}, {leaf}{leaf_columns} where (id % 2 = 1)
             with (publish_via_partition_root = {publish_via_partition_root})"
        ))
        .await
        .unwrap();

    let table_id = if publish_via_partition_root { root_id } else { leaf_ids[0] };
    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id(),
        "filtered_partition_pub".to_owned(),
        store.clone(),
        destination.clone(),
    );

    let sync_complete = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    sync_complete.notified().await;

    let included_id = if publish_via_partition_root { 4 } else { 3 };
    let excluded_id = if publish_via_partition_root { 3 } else { 4 };
    let insert = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, table_id, 1)])
        .await;

    client
        .batch_execute(&format!(
            "insert into {table} (id, data, partition_key) values
             ({excluded_id}, 'excluded', 10), ({included_id}, 'included', 10)"
        ))
        .await
        .unwrap();

    insert.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let copied_rows = destination.get_table_rows().await;
    assert_eq!(copied_rows.len(), 1);
    assert_eq!(
        copied_rows[&table_id],
        vec![TableRow::new(vec![
            Cell::I64(if publish_via_partition_root { 2 } else { 1 }),
            Cell::I32(10),
        ])]
    );

    let events = destination.get_events().await;
    let inserts: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            Event::Insert(insert) => Some((insert.replicated_table_schema.id(), &insert.table_row)),
            _ => None,
        })
        .collect();
    assert_eq!(
        inserts,
        vec![(table_id, &TableRow::new(vec![Cell::I64(included_id), Cell::I32(10)]))]
    );
}

/// The parent filters apply to COPY and CDC when publishing via the root.
#[tokio::test(flavor = "multi_thread")]
async fn partition_root_filters_override_leaf_filters() {
    assert_partition_identity_filters(true).await;
}

/// The leaf filters apply to COPY and CDC when publishing leaf identities.
#[tokio::test(flavor = "multi_thread")]
async fn partition_leaf_filters_apply_with_leaf_identity() {
    assert_partition_identity_filters(false).await;
}

/// Tests that initial COPY replicates all rows from a partitioned table. Only
/// the parent table is tracked, not individual child partitions.
#[tokio::test(flavor = "multi_thread")]
async fn partitioned_table_copy_replicates_existing_data() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("partitioned_events");
    let partition_specs =
        [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)"), ("p3", "from (200) to (300)")];

    let (parent_table_id, _partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &partition_specs).await.unwrap();

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event1', 50), ('event2', 150), \
             ('event3', 250)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let publication_name = "test_partitioned_pub".to_owned();
    database
        .create_publication(&publication_name, std::slice::from_ref(&table_name))
        .await
        .unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name,
        state_store.clone(),
        destination.clone(),
    );

    // Register notification for initial copy completion.
    let parent_sync_complete_notify =
        state_store.notify_on_table_sync_complete(parent_table_id).await;

    pipeline.start().await.unwrap();

    parent_sync_complete_notify.notified().await;

    let _ = pipeline.shutdown_and_wait().await;

    // Verify table schema was discovered correctly.
    let table_schemas = state_store.get_latest_table_schemas().await;
    assert!(table_schemas.contains_key(&parent_table_id));

    let parent_schema = &table_schemas[&parent_table_id];
    assert_eq!(parent_schema.id, parent_table_id);
    assert_eq!(parent_schema.name, table_name);

    // Verify columns are correctly discovered.
    assert_eq!(parent_schema.column_schemas.len(), 3);

    // Check id column (added by default).
    let id_column = &parent_schema.column_schemas[0];
    assert_eq!(id_column.name, "id");
    assert_eq!(id_column.typ, Type::INT8);
    assert!(!id_column.nullable);
    assert!(id_column.primary_key());

    // Check data column.
    let data_column = &parent_schema.column_schemas[1];
    assert_eq!(data_column.name, "data");
    assert_eq!(data_column.typ, Type::TEXT);
    assert!(!data_column.nullable);
    assert!(!data_column.primary_key());

    // Check partition_key column.
    let partition_key_column = &parent_schema.column_schemas[2];
    assert_eq!(partition_key_column.name, "partition_key");
    assert_eq!(partition_key_column.typ, Type::INT4);
    assert!(!partition_key_column.nullable);
    assert!(partition_key_column.primary_key());

    let table_rows = destination.get_table_rows().await;
    let total_rows: usize = table_rows.values().map(Vec::len).sum();
    assert_eq!(total_rows, 3);

    let table_states = state_store.get_table_states().await;
    assert!(table_states.contains_key(&parent_table_id));
    assert_eq!(table_states.len(), 1);

    let parent_table_rows = table_rows
        .iter()
        .filter(|(table_id, _)| **table_id == parent_table_id)
        .map(|(_, rows)| rows.len())
        .sum::<usize>();
    assert_eq!(parent_table_rows, 3);
}

/// Tests that selecting a partition root copies existing rows from every leaf.
#[tokio::test(flavor = "multi_thread")]
async fn selective_partition_initial_copy_uses_root_table_id() {
    assert_selective_partition_initial_copy_case("selective_copy_root", true).await;
}

/// Tests that selecting one leaf copies only that leaf while CDC streams every
/// leaf.
#[tokio::test(flavor = "multi_thread")]
async fn selective_partition_initial_copy_uses_leaf_table_id() {
    assert_selective_partition_initial_copy_case("selective_copy_leaf", false).await;
}

/// Tests that CDC streams inserts to partitions created after pipeline startup.
/// New partitions are automatically included without publication changes.
#[tokio::test(flavor = "multi_thread")]
async fn partitioned_table_copy_and_streams_new_data_from_new_partition() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("partitioned_events_late");
    let initial_partition_specs = [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")];

    let (parent_table_id, _initial_partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &initial_partition_specs)
            .await
            .unwrap();

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event1', 50), ('event2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let publication_name = "test_partitioned_pub_late".to_owned();
    database
        .create_publication(&publication_name, std::slice::from_ref(&table_name))
        .await
        .unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name,
        state_store.clone(),
        destination.clone(),
    );

    // Register notification for initial copy completion.
    let parent_sync_complete_notify =
        state_store.notify_on_table_sync_complete(parent_table_id).await;

    pipeline.start().await.unwrap();

    parent_sync_complete_notify.notified().await;

    let new_partition_name = format!("{}_{}", table_name.name, "p3");
    let new_partition_qualified_name =
        quoted_qualified_table_name(&table_name.schema, &new_partition_name);
    database
        .run_sql(&format!(
            "create table {} partition of {} for values from (200) to (300)",
            new_partition_qualified_name,
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // Wait for CDC to deliver the new row.
    let inserts_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, parent_table_id, 1)])
        .await;

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event3', 250)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    inserts_notify.notified().await;

    let _ = pipeline.shutdown_and_wait().await;

    let table_rows = destination.get_table_rows().await;
    let parent_table_rows = table_rows
        .iter()
        .filter(|(table_id, _)| **table_id == parent_table_id)
        .map(|(_, rows)| rows.len())
        .sum::<usize>();
    assert_eq!(parent_table_rows, 2);

    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);
    let parent_inserts =
        grouped.get(&(EventType::Insert, parent_table_id)).cloned().unwrap_or_default();
    assert_eq!(parent_inserts.len(), 1);
}

/// Tests that a new leaf partition is discovered after restart when changes are
/// published using leaf identities.
#[tokio::test(flavor = "multi_thread")]
async fn new_partition_with_leaf_identity_is_discovered_after_restart() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("partitioned_leaf_late");
    let partition_specs = [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")];
    let (_parent_table_id, partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &partition_specs).await.unwrap();
    let [first_partition_table_id, second_partition_table_id] = partition_table_ids.as_slice()
    else {
        panic!("Test partition setup should create exactly two partitions");
    };

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('initial_p1', 50), ('initial_p2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let publication_name = "test_partitioned_leaf_late_pub".to_owned();
    database
        .create_publication_with_config(&publication_name, std::slice::from_ref(&table_name), false)
        .await
        .unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        state_store.clone(),
        destination.clone(),
    );

    let first_sync_complete =
        state_store.notify_on_table_sync_complete(*first_partition_table_id).await;
    let second_sync_complete =
        state_store.notify_on_table_sync_complete(*second_partition_table_id).await;

    pipeline.start().await.unwrap();

    first_sync_complete.notified().await;
    second_sync_complete.notified().await;

    let new_partition_name = format!("{}_p3", table_name.name);
    let new_partition_qualified_name =
        quoted_qualified_table_name(&table_name.schema, &new_partition_name);
    database
        .run_sql(&format!(
            "create table {new_partition_qualified_name} partition of {} for values from (200) to \
             (300)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    let new_partition_row = database
        .client
        .as_ref()
        .unwrap()
        .query_one(
            "select c.oid from pg_class c join pg_namespace n on n.oid = c.relnamespace
             where n.nspname = $1 and c.relname = $2",
            &[&table_name.schema, &new_partition_name],
        )
        .await
        .unwrap();
    let new_partition_table_id: TableId = new_partition_row.get(0);

    // The known-leaf insert is a semantic barrier proving that apply processed
    // the transaction containing the insert for the undiscovered leaf.
    let known_leaf_insert = destination
        .wait_for_events(vec![EventCondition::TableCount(
            EventType::Insert,
            *first_partition_table_id,
            1,
        )])
        .await;

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('new_p1', 50), ('new_p3', 250)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    known_leaf_insert.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    assert!(!state_store.get_table_states().await.contains_key(&new_partition_table_id));
    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);
    assert!(!grouped.contains_key(&(EventType::Insert, new_partition_table_id)));

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name,
        state_store.clone(),
        destination.clone(),
    );

    let new_partition_sync_complete =
        state_store.notify_on_table_sync_complete(new_partition_table_id).await;

    pipeline.start().await.unwrap();

    new_partition_sync_complete.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    assert!(state_store.get_table_states().await.contains_key(&new_partition_table_id));
    let table_rows = destination.get_table_rows().await;
    assert_eq!(table_rows.get(&new_partition_table_id).unwrap().len(), 1);
}

/// Tests that detaching and dropping a partition does not emit DELETE or
/// TRUNCATE events. Partition management is a DDL operation, not DML, so no
/// data events should be generated.
#[tokio::test(flavor = "multi_thread")]
async fn partition_drop_does_not_emit_delete_or_truncate() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("partitioned_events_drop");
    let partition_specs = [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")];

    let (parent_table_id, _partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &partition_specs).await.unwrap();

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event1', 50), ('event2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let publication_name = "test_partitioned_pub_drop".to_owned();
    database
        .create_publication(&publication_name, std::slice::from_ref(&table_name))
        .await
        .unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name,
        state_store.clone(),
        destination.clone(),
    );

    let parent_sync_complete_notify =
        state_store.notify_on_table_sync_complete(parent_table_id).await;

    pipeline.start().await.unwrap();
    parent_sync_complete_notify.notified().await;

    let events_before = destination.get_events().await;
    let grouped_before = group_events_by_type_and_table_id(&events_before);
    let delete_count_before =
        grouped_before.get(&(EventType::Delete, parent_table_id)).map_or(0, Vec::len);
    let truncate_count_before =
        grouped_before.get(&(EventType::Truncate, parent_table_id)).map_or(0, Vec::len);

    // Detach and drop one child partition (DDL should not generate DML events).
    let partition_p1_name = format!("{}_{}", table_name.name, "p1");
    let partition_p1_qualified =
        quoted_qualified_table_name(&table_name.schema, &partition_p1_name);
    database
        .run_sql(&format!(
            "alter table {} detach partition {}",
            table_name.as_quoted_identifier(),
            partition_p1_qualified
        ))
        .await
        .unwrap();
    database.run_sql(&format!("drop table {partition_p1_qualified}")).await.unwrap();

    // Insert a row into an existing partition to ensure the pipeline is still
    // processing events.
    let inserts_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, parent_table_id, 1)])
        .await;

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event3', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    inserts_notify.notified().await;

    let _ = pipeline.shutdown_and_wait().await;

    let events_after = destination.get_events().await;
    let grouped_after = group_events_by_type_and_table_id(&events_after);
    let delete_count_after =
        grouped_after.get(&(EventType::Delete, parent_table_id)).map_or(0, Vec::len);
    let truncate_count_after =
        grouped_after.get(&(EventType::Truncate, parent_table_id)).map_or(0, Vec::len);

    assert_eq!(delete_count_after, delete_count_before);
    assert_eq!(truncate_count_after, truncate_count_before);
}

/// Tests that issuing a TRUNCATE at the parent table level does emit a TRUNCATE
/// event in the replication stream.
#[tokio::test(flavor = "multi_thread")]
async fn parent_table_truncate_does_emit_truncate_event() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("partitioned_events_truncate");
    let partition_specs = [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")];

    let (parent_table_id, _partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &partition_specs).await.unwrap();

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event1', 50), ('event2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let publication_name = "test_partitioned_pub_truncate".to_owned();
    database
        .create_publication(&publication_name, std::slice::from_ref(&table_name))
        .await
        .unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name,
        state_store.clone(),
        destination.clone(),
    );

    let parent_sync_complete_notify =
        state_store.notify_on_table_sync_complete(parent_table_id).await;

    pipeline.start().await.unwrap();

    parent_sync_complete_notify.notified().await;

    // Wait for the parent table truncate to be replicated.
    let truncate_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Truncate, parent_table_id, 1)])
        .await;

    // We truncate the parent table.
    database
        .run_sql(&format!("truncate table {}", table_name.as_quoted_identifier(),))
        .await
        .unwrap();

    truncate_notify.notified().await;

    let _ = pipeline.shutdown_and_wait().await;

    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let truncate_count =
        grouped_events.get(&(EventType::Truncate, parent_table_id)).map_or(0, Vec::len);

    assert_eq!(truncate_count, 1);
}

/// Tests that issuing a TRUNCATE at the child table level does NOT emit a
/// TRUNCATE event in the replication stream.
#[tokio::test(flavor = "multi_thread")]
async fn child_table_truncate_does_not_emit_truncate_event() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("partitioned_events_truncate");
    let partition_specs = [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")];

    let (parent_table_id, _partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &partition_specs).await.unwrap();

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event1', 50), ('event2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let publication_name = "test_partitioned_pub_truncate".to_owned();
    database
        .create_publication(&publication_name, std::slice::from_ref(&table_name))
        .await
        .unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name,
        state_store.clone(),
        destination.clone(),
    );

    let parent_sync_complete_notify =
        state_store.notify_on_table_sync_complete(parent_table_id).await;

    pipeline.start().await.unwrap();

    parent_sync_complete_notify.notified().await;

    // We truncate the child table.
    let partition_p1_name = format!("{}_{}", table_name.name, "p1");
    let partition_p1_qualified =
        quoted_qualified_table_name(&table_name.schema, &partition_p1_name);
    database.run_sql(&format!("truncate table {partition_p1_qualified}")).await.unwrap();

    // Insert a row into an existing partition to ensure the pipeline is still
    // processing events.
    let inserts_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, parent_table_id, 1)])
        .await;

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event3', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    inserts_notify.notified().await;

    let _ = pipeline.shutdown_and_wait().await;

    let events = destination.get_events().await;
    let grouped_events = group_events_by_type_and_table_id(&events);
    let truncate_count =
        grouped_events.get(&(EventType::Truncate, parent_table_id)).map_or(0, Vec::len);

    assert_eq!(truncate_count, 0);
}

/// Tests that detached partitions are not replicated with explicit
/// publications. Once detached, the partition becomes independent and is not in
/// the publication since only the parent table was explicitly added. Inserts to
/// detached partitions are not replicated.
#[tokio::test(flavor = "multi_thread")]
async fn partition_detach_with_explicit_publication_does_not_replicate_detached_inserts() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("partitioned_events_detach");
    let partition_specs = [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")];

    let (parent_table_id, partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &partition_specs).await.unwrap();

    let p1_table_id = partition_table_ids[0];

    // Insert initial data into both partitions.
    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event1', 50), ('event2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // Create explicit publication for parent table only.
    let publication_name = "test_partitioned_pub_detach".to_owned();
    database
        .create_publication(&publication_name, std::slice::from_ref(&table_name))
        .await
        .unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        state_store.clone(),
        destination.clone(),
    );

    let parent_sync_complete_notify =
        state_store.notify_on_table_sync_complete(parent_table_id).await;

    pipeline.start().await.unwrap();
    parent_sync_complete_notify.notified().await;

    // Verify initial sync copied both rows.
    let table_rows = destination.get_table_rows().await;
    assert_eq!(table_rows.len(), 1);
    let parent_rows: usize = table_rows.get(&parent_table_id).map_or(0, Vec::len);
    assert_eq!(parent_rows, 2);

    // Detach partition p1 from parent.
    let partition_p1_name = format!("{}_{}", table_name.name, "p1");
    let partition_p1_qualified =
        quoted_qualified_table_name(&table_name.schema, &partition_p1_name);
    database
        .run_sql(&format!(
            "alter table {} detach partition {}",
            table_name.as_quoted_identifier(),
            partition_p1_qualified
        ))
        .await
        .unwrap();

    // Insert into the detached partition (should NOT be replicated).
    database
        .run_sql(&format!(
            "insert into {partition_p1_qualified} (data, partition_key) values ('detached_event', \
             25)"
        ))
        .await
        .unwrap();

    // Wait for the parent table insert to be replicated.
    let inserts_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, parent_table_id, 1)])
        .await;

    // Insert into the parent table (should be replicated to remaining partition
    // p2).
    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('parent_event', 125)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    inserts_notify.notified().await;

    let _ = pipeline.shutdown_and_wait().await;

    // Verify events
    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);

    // Parent table should have 1 insert event (the insert after detachment).
    let parent_inserts =
        grouped.get(&(EventType::Insert, parent_table_id)).cloned().unwrap_or_default();
    assert_eq!(parent_inserts.len(), 1);

    // Detached partition should have NO insert events.
    let detached_inserts =
        grouped.get(&(EventType::Insert, p1_table_id)).cloned().unwrap_or_default();
    assert_eq!(detached_inserts.len(), 0);
}

/// Tests catalog state when a partition is detached with FOR ALL TABLES
/// publication. The detached partition appears in pg_publication_tables but is
/// not automatically discovered by the running pipeline. Table discovery only
/// happens at pipeline startup, not during execution.
#[tokio::test(flavor = "multi_thread")]
async fn partition_detach_with_all_tables_publication_does_not_replicate_detached_inserts() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("partitioned_events_all_tables");
    let partition_specs = [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")];

    let (parent_table_id, partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &partition_specs).await.unwrap();

    let p1_table_id = partition_table_ids[0];

    // Insert initial data.
    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event1', 50), ('event2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // Create FOR ALL TABLES publication.
    let publication_name = "test_all_tables_pub_detach".to_owned();
    database.create_publication_for_all(&publication_name, None).await.unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        state_store.clone(),
        destination.clone(),
    );

    let parent_sync_complete_notify =
        state_store.notify_on_table_sync_complete(parent_table_id).await;

    pipeline.start().await.unwrap();
    parent_sync_complete_notify.notified().await;

    // Verify the initial state. The parent table is the only table tracked.
    let table_states_before = state_store.get_table_states().await;
    assert!(table_states_before.contains_key(&parent_table_id));
    assert!(!table_states_before.contains_key(&p1_table_id));

    // Detach partition p1.
    let partition_p1_name = format!("{}_{}", table_name.name, "p1");
    let partition_p1_qualified =
        quoted_qualified_table_name(&table_name.schema, &partition_p1_name);
    database
        .run_sql(&format!(
            "alter table {} detach partition {}",
            table_name.as_quoted_identifier(),
            partition_p1_qualified
        ))
        .await
        .unwrap();

    // Verify catalog state. The detached partition is now a standalone table.
    let inherits_check = database
        .client
        .as_ref()
        .unwrap()
        .query("select count(*) as cnt from pg_inherits where inhrelid = $1", &[&p1_table_id.0])
        .await
        .unwrap();
    let inherits_count: i64 = inherits_check[0].get("cnt");
    assert_eq!(inherits_count, 0);

    // Check pg_publication_tables. With FOR ALL TABLES, the detached partition
    // should appear.
    let pub_tables_check = database
        .client
        .as_ref()
        .unwrap()
        .query(
            "select count(*) as cnt from pg_publication_tables
             where pubname = $1 and tablename = $2",
            &[&publication_name, &partition_p1_name],
        )
        .await
        .unwrap();
    let pub_tables_count: i64 = pub_tables_check[0].get("cnt");
    assert_eq!(pub_tables_count, 1);

    // Insert into detached partition.
    database
        .run_sql(&format!(
            "insert into {partition_p1_qualified} (data, partition_key) values ('detached_event', \
             25)"
        ))
        .await
        .unwrap();

    // Note: The running pipeline won't automatically discover the detached
    // partition without re-scanning for new tables. This is expected behavior,
    // the table discovery happens at pipeline start or explicit refresh.

    let _ = pipeline.shutdown_and_wait().await;

    // The pipeline state should still only track the parent table (not the
    // detached partition) because it hasn't re-scanned for new tables.
    let table_states_after = state_store.get_table_states().await;
    assert!(table_states_after.contains_key(&parent_table_id));

    // The detached partition insert should NOT be replicated in this pipeline
    // run because the pipeline hasn't discovered it as a new table.
    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);
    let detached_inserts =
        grouped.get(&(EventType::Insert, p1_table_id)).cloned().unwrap_or_default();
    assert_eq!(detached_inserts.len(), 0);
}

/// Tests that a detached partition is discovered as a new table after pipeline
/// restart. With FOR ALL TABLES publication, the detached partition is
/// re-discovered during table scanning at startup and its data is replicated.
#[tokio::test(flavor = "multi_thread")]
async fn partition_detach_with_all_tables_publication_does_replicate_detached_inserts_on_restart() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let table_name = test_table_name("partitioned_events_restart");
    let partition_specs = [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")];

    let (parent_table_id, partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &partition_specs).await.unwrap();

    let p1_table_id = partition_table_ids[0];

    // Insert initial data.
    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event1', 50), ('event2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // Create FOR ALL TABLES publication.
    let publication_name = "test_all_tables_restart".to_owned();
    database.create_publication_for_all(&publication_name, None).await.unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        state_store.clone(),
        destination.clone(),
    );

    // Register notification for initial copy completion.
    let parent_sync_complete_notify =
        state_store.notify_on_table_sync_complete(parent_table_id).await;

    pipeline.start().await.unwrap();
    parent_sync_complete_notify.notified().await;

    // Verify the initial state. The parent table is the only table tracked.
    let table_states_before = state_store.get_table_states().await;
    assert!(table_states_before.contains_key(&parent_table_id));
    assert!(!table_states_before.contains_key(&p1_table_id));

    // Detach partition p1.
    let partition_p1_name = format!("{}_{}", table_name.name, "p1");
    let partition_p1_qualified =
        quoted_qualified_table_name(&table_name.schema, &partition_p1_name);
    database
        .run_sql(&format!(
            "alter table {} detach partition {}",
            table_name.as_quoted_identifier(),
            partition_p1_qualified
        ))
        .await
        .unwrap();

    // Insert into detached partition (while pipeline is stopped).
    database
        .run_sql(&format!(
            "insert into {partition_p1_qualified} (data, partition_key) values ('detached_event', \
             25)"
        ))
        .await
        .unwrap();

    // Shutdown the pipeline.
    let _ = pipeline.shutdown_and_wait().await;

    // Restart the pipeline. It should now discover the detached partition as a
    // new table.
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        state_store.clone(),
        destination.clone(),
    );

    let detached_sync_complete_notify =
        state_store.notify_on_table_sync_complete(p1_table_id).await;

    pipeline.start().await.unwrap();

    // Wait for the detached partition to be synced.
    detached_sync_complete_notify.notified().await;

    let _ = pipeline.shutdown_and_wait().await;

    // Verify the detached partition was discovered and synced.
    let table_states_after = state_store.get_table_states().await;
    assert!(table_states_after.contains_key(&p1_table_id));

    // Verify the data from the detached partition was copied.
    let table_rows = destination.get_table_rows().await;
    let parent_rows: usize = table_rows.get(&parent_table_id).map_or(0, Vec::len);
    assert_eq!(parent_rows, 2);
    let detached_rows: usize = table_rows.get(&p1_table_id).map_or(0, Vec::len);
    assert_eq!(detached_rows, 2);
}

/// Tests that detached partitions are not automatically discovered with FOR
/// TABLES IN SCHEMA publication. Similar to FOR ALL TABLES, the detached
/// partition appears in pg_publication_tables but is not automatically
/// discovered by the running pipeline without restart. Requires PostgreSQL 15+
/// for FOR TABLES IN SCHEMA support.
#[tokio::test(flavor = "multi_thread")]
async fn partition_detach_with_schema_publication_does_not_replicate_detached_inserts() {
    init_test_tracing();
    let database = spawn_source_database().await;

    // Skip test if PostgreSQL version is < 15 (FOR TABLES IN SCHEMA requires
    // 15+).
    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for FOR TABLES IN SCHEMA");
        return;
    }

    let table_name = test_table_name("partitioned_events_schema_detach");
    let partition_specs = [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")];

    let (parent_table_id, partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &partition_specs).await.unwrap();

    let p1_table_id = partition_table_ids[0];

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event1', 50), ('event2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // Create FOR TABLES IN SCHEMA publication.
    let publication_name = "test_schema_pub_detach".to_owned();
    database.create_publication_for_all(&publication_name, Some(&table_name.schema)).await.unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        state_store.clone(),
        destination.clone(),
    );

    let parent_sync_complete_notify =
        state_store.notify_on_table_sync_complete(parent_table_id).await;

    pipeline.start().await.unwrap();
    parent_sync_complete_notify.notified().await;

    // Verify initial state.
    let table_states_before = state_store.get_table_states().await;
    assert!(table_states_before.contains_key(&parent_table_id));
    assert!(!table_states_before.contains_key(&p1_table_id));

    // Detach partition p1.
    let partition_p1_name = format!("{}_{}", table_name.name, "p1");
    let partition_p1_qualified =
        quoted_qualified_table_name(&table_name.schema, &partition_p1_name);
    database
        .run_sql(&format!(
            "alter table {} detach partition {}",
            table_name.as_quoted_identifier(),
            partition_p1_qualified
        ))
        .await
        .unwrap();

    // Verify catalog state. The detached partition should appear in
    // pg_publication_tables.
    let pub_tables_check = database
        .client
        .as_ref()
        .unwrap()
        .query(
            "select count(*) as cnt from pg_publication_tables
             where pubname = $1 and tablename = $2",
            &[&publication_name, &partition_p1_name],
        )
        .await
        .unwrap();
    let pub_tables_count: i64 = pub_tables_check[0].get("cnt");
    assert_eq!(pub_tables_count, 1);

    // Insert into detached partition.
    database
        .run_sql(&format!(
            "insert into {partition_p1_qualified} (data, partition_key) values ('detached_event', \
             25)"
        ))
        .await
        .unwrap();

    // Wait for the parent table insert to be replicated.
    let inserts_notify = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, parent_table_id, 1)])
        .await;

    // Insert into parent table (should be replicated).
    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('parent_event', 125)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    inserts_notify.notified().await;

    let _ = pipeline.shutdown_and_wait().await;

    // The pipeline state should still only track the parent table.
    let table_states_after = state_store.get_table_states().await;
    assert!(table_states_after.contains_key(&parent_table_id));

    // Verify events.
    let events = destination.get_events().await;
    let grouped = group_events_by_type_and_table_id(&events);

    // Parent table should have 1 insert event.
    let parent_inserts =
        grouped.get(&(EventType::Insert, parent_table_id)).cloned().unwrap_or_default();
    assert_eq!(parent_inserts.len(), 1);

    // Detached partition inserts should NOT be replicated without table
    // re-discovery.
    let detached_inserts =
        grouped.get(&(EventType::Insert, p1_table_id)).cloned().unwrap_or_default();
    assert_eq!(detached_inserts.len(), 0);
}

/// Tests that a detached partition is discovered as a new table after pipeline
/// restart with FOR TABLES IN SCHEMA publication. After restart, the detached
/// partition in the same schema should be discovered and its data replicated.
/// Requires PostgreSQL 15+ for FOR TABLES IN SCHEMA support.
#[tokio::test(flavor = "multi_thread")]
async fn partition_detach_with_schema_publication_does_replicate_detached_inserts_on_restart() {
    init_test_tracing();
    let database = spawn_source_database().await;

    // Skip test if PostgreSQL version is < 15 (FOR TABLES IN SCHEMA requires
    // 15+).
    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for FOR TABLES IN SCHEMA");
        return;
    }

    let table_name = test_table_name("partitioned_events_schema_restart");
    let partition_specs = [("p1", "from (1) to (100)"), ("p2", "from (100) to (200)")];

    let (parent_table_id, partition_table_ids) =
        create_partitioned_table(&database, table_name.clone(), &partition_specs).await.unwrap();

    let p1_table_id = partition_table_ids[0];

    database
        .run_sql(&format!(
            "insert into {} (data, partition_key) values ('event1', 50), ('event2', 150)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // Create FOR TABLES IN SCHEMA publication.
    let publication_name = "test_schema_pub_restart".to_owned();
    database.create_publication_for_all(&publication_name, Some(&table_name.schema)).await.unwrap();

    let state_store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(state_store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        state_store.clone(),
        destination.clone(),
    );

    // Register notification for initial copy completion.
    let parent_sync_complete_notify =
        state_store.notify_on_table_sync_complete(parent_table_id).await;

    pipeline.start().await.unwrap();
    parent_sync_complete_notify.notified().await;

    // Verify initial state.
    let table_states_before = state_store.get_table_states().await;
    assert!(table_states_before.contains_key(&parent_table_id));
    assert!(!table_states_before.contains_key(&p1_table_id));

    // Detach partition p1.
    let partition_p1_name = format!("{}_{}", table_name.name, "p1");
    let partition_p1_qualified =
        quoted_qualified_table_name(&table_name.schema, &partition_p1_name);
    database
        .run_sql(&format!(
            "alter table {} detach partition {}",
            table_name.as_quoted_identifier(),
            partition_p1_qualified
        ))
        .await
        .unwrap();

    // Insert into detached partition (while pipeline is still running).
    database
        .run_sql(&format!(
            "insert into {partition_p1_qualified} (data, partition_key) values ('detached_event', \
             25)"
        ))
        .await
        .unwrap();

    // Shutdown the pipeline.
    let _ = pipeline.shutdown_and_wait().await;

    // Restart the pipeline. It should now discover the detached partition as a
    // new table.
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        state_store.clone(),
        destination.clone(),
    );

    let detached_sync_complete_notify =
        state_store.notify_on_table_sync_complete(p1_table_id).await;

    pipeline.start().await.unwrap();

    // Wait for the detached partition to be synced.
    detached_sync_complete_notify.notified().await;

    let _ = pipeline.shutdown_and_wait().await;

    // Verify the detached partition was discovered and synced.
    let table_states_after = state_store.get_table_states().await;
    assert!(table_states_after.contains_key(&p1_table_id));

    // Verify the data from the detached partition was copied.
    let table_rows = destination.get_table_rows().await;
    let parent_rows: usize = table_rows.get(&parent_table_id).map_or(0, Vec::len);
    assert_eq!(parent_rows, 2);
    let detached_rows: usize = table_rows.get(&p1_table_id).map_or(0, Vec::len);
    assert_eq!(detached_rows, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_pipeline_top_root_with_partition_root() {
    assert_nested_partition_pipeline_case(
        "nested_pipeline_top_root_true",
        PublishedPartitionTarget::Top,
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_pipeline_top_root_without_partition_root() {
    assert_nested_partition_pipeline_case(
        "nested_pipeline_top_root_false",
        PublishedPartitionTarget::Top,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_pipeline_middle_root_with_partition_root() {
    assert_nested_partition_pipeline_case(
        "nested_pipeline_middle_root_true",
        PublishedPartitionTarget::Middle,
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_pipeline_middle_root_without_partition_root() {
    assert_nested_partition_pipeline_case(
        "nested_pipeline_middle_root_false",
        PublishedPartitionTarget::Middle,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_pipeline_leaf_with_partition_root() {
    assert_nested_partition_pipeline_case(
        "nested_pipeline_leaf_true",
        PublishedPartitionTarget::Leaf,
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_pipeline_leaf_without_partition_root() {
    assert_nested_partition_pipeline_case(
        "nested_pipeline_leaf_false",
        PublishedPartitionTarget::Leaf,
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_pipeline_top_root_with_partition_root_respects_row_filter_during_parallel_copy() {
    assert_nested_partition_pipeline_row_filter_case(
        "nested_pipeline_top_root_row_filter_parallel",
        PublishedPartitionTarget::Top,
        TableCopyMode::Parallel,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_pipeline_top_root_with_partition_root_respects_row_filter_during_serial_copy() {
    assert_nested_partition_pipeline_row_filter_case(
        "nested_pipeline_top_root_row_filter_serial",
        PublishedPartitionTarget::Top,
        TableCopyMode::Serial,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_pipeline_middle_root_with_partition_root_respects_row_filter_during_parallel_copy()
{
    assert_nested_partition_pipeline_row_filter_case(
        "nested_pipeline_middle_root_row_filter_parallel",
        PublishedPartitionTarget::Middle,
        TableCopyMode::Parallel,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_pipeline_middle_root_with_partition_root_respects_row_filter_during_serial_copy() {
    assert_nested_partition_pipeline_row_filter_case(
        "nested_pipeline_middle_root_row_filter_serial",
        PublishedPartitionTarget::Middle,
        TableCopyMode::Serial,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_pipeline_leaf_with_partition_root_respects_row_filter_during_parallel_copy() {
    assert_nested_partition_pipeline_row_filter_case(
        "nested_pipeline_leaf_row_filter_parallel",
        PublishedPartitionTarget::Leaf,
        TableCopyMode::Parallel,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_pipeline_leaf_with_partition_root_respects_row_filter_during_serial_copy() {
    assert_nested_partition_pipeline_row_filter_case(
        "nested_pipeline_leaf_row_filter_serial",
        PublishedPartitionTarget::Leaf,
        TableCopyMode::Serial,
    )
    .await;
}

type KeylessRootPipeline =
    Pipeline<NotifyingStore, TestDestinationWrapper<MemoryDestination<NotifyingStore>>>;

/// Source database, store and destination shared by a pipeline and its
/// restarts.
struct KeylessRootRun {
    database: PgDatabase<Client>,
    store: NotifyingStore,
    destination: TestDestinationWrapper<MemoryDestination<NotifyingStore>>,
    pipeline_id: String,
    publication: String,
    root_id: TableId,
    extra_id: Option<TableId>,
}

impl KeylessRootRun {
    fn client(&self) -> &Client {
        self.database.client.as_ref().unwrap()
    }

    /// Builds a pipeline over the shared store and destination.
    ///
    /// Every pipeline uses the same pipeline id, so a restart reuses the
    /// slots of the previous run.
    fn new_pipeline(&self) -> KeylessRootPipeline {
        create_pipeline(
            &self.database.config,
            self.pipeline_id.as_str(),
            self.publication.clone(),
            self.store.clone(),
            self.destination.clone(),
        )
    }

    /// Checks that the root is `Errored` with a manual retry and a replica
    /// identity error that names the expected tables.
    async fn assert_root_rejected(&self, detail_fragments: &[&str]) {
        let state = self.store.get_table_state(self.root_id).await.unwrap().unwrap();
        let TableState::Errored { retry_policy, source_err, .. } = state else {
            panic!("keyless root should be errored, got {state:?}");
        };
        assert!(matches!(retry_policy, TableRetryPolicy::ManualRetry));
        assert_eq!(source_err.kind(), ErrorKind::SourceReplicaIdentityError);
        let detail = source_err.detail().expect("rejection should carry details");
        for fragment in detail_fragments {
            assert!(detail.contains(fragment), "detail {detail:?} should contain {fragment:?}");
        }
    }

    /// Asserts the root never completed table sync and left no rows.
    async fn assert_root_never_synced(&self) {
        let history = self.store.get_table_state_history(self.root_id).await;
        assert!(
            history.iter().all(|state| !state.as_type().has_completed_table_sync()),
            "root should never have completed table sync, history {history:?}"
        );
        let rows = self.destination.get_table_rows().await;
        assert_eq!(rows.get(&self.root_id).map_or(0, Vec::len), 0);
    }

    /// Asserts that no streamed event carries the rejected root.
    async fn assert_no_root_events(&self) {
        let events = self.destination.get_events().await;
        let grouped = group_events_by_type_and_table_id(&events);
        assert!(grouped.keys().all(|(_, table_id)| *table_id != self.root_id));
    }
}

async fn table_oid(client: &Client, qualified_name: &str) -> TableId {
    client
        .query_one("select $1::text::regclass::oid", &[&qualified_name])
        .await
        .unwrap()
        .get::<_, TableId>(0)
}

/// Creates the source objects and returns the run without starting a pipeline,
/// so the caller registers notifications before the producer starts.
///
/// `setup_sql` must create `publication` and `root`.
async fn run_keyless_root_pipeline(
    setup_sql: &str,
    publication: &str,
    root: &str,
    extra_table: Option<&str>,
) -> KeylessRootRun {
    init_test_tracing();

    let database = spawn_source_database().await;
    let client = database.client.as_ref().unwrap();
    client.batch_execute(setup_sql).await.unwrap();

    let root_id = table_oid(client, root).await;
    let extra_id = match extra_table {
        Some(table) => Some(table_oid(client, table).await),
        None => None,
    };

    let store = NotifyingStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    KeylessRootRun {
        database,
        store,
        destination,
        pipeline_id: random_pipeline_id(),
        publication: publication.to_owned(),
        root_id,
        extra_id,
    }
}

/// Runs the issue setup plus a primary-key table in the same publication.
async fn run_decode_root_with_plain_table() -> KeylessRootRun {
    let setup = format!(
        "{DECODE_ROOT_SETUP} {PLAIN_TABLE_SETUP}
         create publication decode_pub for table test.decode_root, test.plain_t
             with (publish_via_partition_root = true);"
    );

    run_keyless_root_pipeline(&setup, "decode_pub", "test.decode_root", Some("test.plain_t")).await
}

fn update_events_for(events: &[Event], table_id: TableId) -> Vec<&UpdateEvent> {
    events
        .iter()
        .filter_map(|event| match event {
            Event::Update(update) if update.replicated_table_schema.id() == table_id => {
                Some(update)
            }
            _ => None,
        })
        .collect()
}

fn id_value_row(id: i32, value: &str) -> TableRow {
    TableRow::new(vec![Cell::I32(id), Cell::String(value.to_owned())])
}

/// Asserts a notification stays silent for [`KEYLESS_ROOT_QUIET_WINDOW`].
async fn assert_not_notified(notify: &TimedNotify) {
    let fired = tokio::time::timeout(
        KEYLESS_ROOT_QUIET_WINDOW,
        notify.wait_for(KEYLESS_ROOT_QUIET_WINDOW + Duration::from_secs(5)).notified(),
    )
    .await;

    assert!(fired.is_err(), "notification should not have fired");
}

/// Runs a rejection case with no extra table: the root must reach `Errored`
/// with a replica identity error and never complete table sync.
async fn assert_root_rejected_case(
    setup_sql: &str,
    publication: &str,
    root: &str,
    detail_fragments: &[&str],
) {
    let run = run_keyless_root_pipeline(setup_sql, publication, root, None).await;
    let mut pipeline = run.new_pipeline();

    let errored = run.store.notify_on_table_state_type(run.root_id, TableStateType::Errored).await;
    pipeline.start().await.unwrap();
    errored.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    run.assert_root_rejected(detail_fragments).await;
    run.assert_root_never_synced().await;
}

/// A keyless partitioned root published via the root is rejected at table
/// sync, and later changes to it do not stop the apply worker.
///
/// PostgreSQL enforces the leaf's replica identity, so an `UPDATE` through
/// the root succeeds and pgoutput emits it against the root. ETL resolves
/// identity from the published relation, which is the root, so the identity
/// mask is empty and the key image has no column to map onto.
#[tokio::test(flavor = "multi_thread")]
async fn keyless_partitioned_root_with_identity_leaf_is_rejected_before_ready() {
    let run = run_decode_root_with_plain_table().await;
    let plain_id = run.extra_id.unwrap();
    let mut pipeline = run.new_pipeline();

    let errored = run.store.notify_on_table_state_type(run.root_id, TableStateType::Errored).await;
    let root_synced = run.store.notify_on_table_sync_complete(run.root_id).await;
    let plain_synced = run.store.notify_on_table_sync_complete(plain_id).await;

    pipeline.start().await.unwrap();
    errored.wait_for(KEYLESS_ROOT_WAIT).notified().await;
    plain_synced.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    // The leaf could identify these rows, so PostgreSQL accepts them. They
    // are the changes that used to crash the apply worker.
    let plain_update = run
        .destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Update, plain_id, 1)])
        .await;
    let client = run.client();
    client.batch_execute("update test.decode_root set value = 'after' where id = 1").await.unwrap();
    client.batch_execute("delete from test.decode_root where id = 1").await.unwrap();
    client
        .batch_execute(
            "insert into test.plain_t values (2, 'b');
             update test.plain_t set v = 'x' where id = 2;",
        )
        .await
        .unwrap();
    plain_update.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    run.assert_root_rejected(&["test.decode_root", "decode_leaf"]).await;
    run.assert_root_never_synced().await;
    assert_not_notified(&root_synced).await;
    run.assert_no_root_events().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn keyless_root_rejection_does_not_stop_other_tables() {
    let run = run_decode_root_with_plain_table().await;
    let plain_id = run.extra_id.unwrap();
    let mut pipeline = run.new_pipeline();

    let errored = run.store.notify_on_table_state_type(run.root_id, TableStateType::Errored).await;
    let plain_synced = run.store.notify_on_table_sync_complete(plain_id).await;

    pipeline.start().await.unwrap();
    errored.wait_for(KEYLESS_ROOT_WAIT).notified().await;
    plain_synced.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    let plain_update = run
        .destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Update, plain_id, 1)])
        .await;
    run.client().batch_execute("update test.plain_t set v = 'x' where id = 1").await.unwrap();
    plain_update.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = run.destination.get_events().await;
    assert_eq!(update_events_for(&events, plain_id).len(), 1);
    run.assert_no_root_events().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn keyless_root_without_leaf_identity_still_syncs() {
    let setup = "create table test.decode_root (id integer, value text not null)
             partition by range (id);
         create table test.decode_leaf partition of test.decode_root
             for values from (0) to (1000);
         create publication decode_pub for table test.decode_root
             with (publish_via_partition_root = true);
         insert into test.decode_root values (1, 'before');";
    let run = run_keyless_root_pipeline(setup, "decode_pub", "test.decode_root", None).await;
    let mut pipeline = run.new_pipeline();

    let synced = run.store.notify_on_table_sync_complete(run.root_id).await;
    pipeline.start().await.unwrap();
    synced.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    let insert = run
        .destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, run.root_id, 1)])
        .await;
    run.client()
        .batch_execute("insert into test.decode_root values (2, 'streamed')")
        .await
        .unwrap();
    insert.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let rows = run.destination.get_table_rows().await;
    assert_eq!(rows.get(&run.root_id).map_or(0, Vec::len), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn keyless_root_with_leaf_identity_and_insert_only_publication_still_syncs() {
    let setup = "create table test.decode_root (id integer, value text not null)
             partition by range (id);
         create table test.decode_leaf partition of test.decode_root
             for values from (0) to (1000);
         alter table test.decode_leaf replica identity full;
         create publication decode_pub for table test.decode_root
             with (publish = 'insert', publish_via_partition_root = true);
         insert into test.decode_root values (1, 'before');";
    let run = run_keyless_root_pipeline(setup, "decode_pub", "test.decode_root", None).await;
    let mut pipeline = run.new_pipeline();

    let synced = run.store.notify_on_table_sync_complete(run.root_id).await;
    pipeline.start().await.unwrap();
    synced.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    let insert = run
        .destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, run.root_id, 1)])
        .await;
    run.client()
        .batch_execute("insert into test.decode_root values (2, 'streamed')")
        .await
        .unwrap();
    insert.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let rows = run.destination.get_table_rows().await;
    assert_eq!(rows.get(&run.root_id).map_or(0, Vec::len), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn full_root_with_full_leaf_replicates_updates_with_full_old_row() {
    let setup = "create table test.decode_root (id integer, value text not null)
             partition by range (id);
         create table test.decode_leaf partition of test.decode_root
             for values from (0) to (1000);
         alter table test.decode_root replica identity full;
         alter table test.decode_leaf replica identity full;
         create publication decode_pub for table test.decode_root
             with (publish_via_partition_root = true);
         insert into test.decode_root values (1, 'before');";
    let run = run_keyless_root_pipeline(setup, "decode_pub", "test.decode_root", None).await;
    let mut pipeline = run.new_pipeline();

    let synced = run.store.notify_on_table_sync_complete(run.root_id).await;
    pipeline.start().await.unwrap();
    synced.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    let update = run
        .destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Update, run.root_id, 1)])
        .await;
    run.client()
        .batch_execute("update test.decode_root set value = 'after' where id = 1")
        .await
        .unwrap();
    update.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = run.destination.get_events().await;
    let updates = update_events_for(&events, run.root_id);
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].old_table_row, Some(OldTableRow::Full(id_value_row(1, "before"))));
    assert_eq!(updates[0].updated_table_row, UpdatedTableRow::Full(id_value_row(1, "after")));
}

#[tokio::test(flavor = "multi_thread")]
async fn pk_root_with_full_leaf_replicates_updates() {
    let setup = "create table test.pk_root (id integer primary key, value text not null)
             partition by range (id);
         create table test.pk_leaf partition of test.pk_root
             for values from (0) to (1000);
         alter table test.pk_leaf replica identity full;
         create publication pk_pub for table test.pk_root
             with (publish_via_partition_root = true);
         insert into test.pk_root values (1, 'before');";
    let run = run_keyless_root_pipeline(setup, "pk_pub", "test.pk_root", None).await;
    let mut pipeline = run.new_pipeline();

    let synced = run.store.notify_on_table_sync_complete(run.root_id).await;
    pipeline.start().await.unwrap();
    synced.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    let update = run
        .destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Update, run.root_id, 1)])
        .await;
    run.client()
        .batch_execute("update test.pk_root set value = 'after' where id = 1")
        .await
        .unwrap();
    update.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = run.destination.get_events().await;
    let updates = update_events_for(&events, run.root_id);
    assert_eq!(updates.len(), 1);
    // The leaf is `FULL` but the root's primary key mask selects `id`, so the
    // old side decodes as a key image holding only `id`.
    assert_eq!(updates[0].old_table_row, Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(1)]))));
    assert_eq!(updates[0].updated_table_row, UpdatedTableRow::Full(id_value_row(1, "after")));
}

#[tokio::test(flavor = "multi_thread")]
async fn nested_keyless_root_with_identity_leaf_is_rejected() {
    let setup = "create table test.n_top (id int, v text not null) partition by range (id);
         create table test.n_mid partition of test.n_top
             for values from (0) to (1000) partition by range (id);
         create table test.n_leaf partition of test.n_mid for values from (0) to (1000);
         alter table test.n_leaf replica identity full;
         create publication nested_pub for table test.n_top
             with (publish_via_partition_root = true);
         insert into test.n_top values (1, 'before');";

    assert_root_rejected_case(setup, "nested_pub", "test.n_top", &["test.n_top", "n_leaf"]).await;
}

/// A leaf with its own primary key is rejected too: the key image is emitted
/// against the keyless root, which has no identity columns to map it onto.
#[tokio::test(flavor = "multi_thread")]
async fn keyless_root_with_pk_leaf_is_rejected() {
    let setup = "create table test.pkl_root (id int, v text not null) partition by range (id);
         create table test.pkl_leaf partition of test.pkl_root for values from (0) to (1000);
         alter table test.pkl_leaf add primary key (id);
         create publication pkl_pub for table test.pkl_root
             with (publish_via_partition_root = true);
         insert into test.pkl_root values (1, 'before');";

    assert_root_rejected_case(setup, "pkl_pub", "test.pkl_root", &["test.pkl_root", "pkl_leaf"])
        .await;
}

/// After the source is remediated and the rejected table state is rolled
/// back, the resync succeeds even though the first attempt left its table
/// sync slot behind.
#[tokio::test(flavor = "multi_thread")]
async fn keyless_root_resync_after_remediation_succeeds() {
    let setup = format!(
        "{DECODE_ROOT_SETUP}
         create publication decode_pub for table test.decode_root
             with (publish_via_partition_root = true);"
    );
    let run = run_keyless_root_pipeline(&setup, "decode_pub", "test.decode_root", None).await;
    let mut pipeline = run.new_pipeline();

    let errored = run.store.notify_on_table_state_type(run.root_id, TableStateType::Errored).await;
    pipeline.start().await.unwrap();
    errored.wait_for(KEYLESS_ROOT_WAIT).notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    run.client()
        .batch_execute(
            "alter table test.decode_root replica identity full;
             alter table test.decode_leaf replica identity full;",
        )
        .await
        .unwrap();
    run.store.rollback_table_state(run.root_id).await.unwrap();

    let mut pipeline = run.new_pipeline();
    let synced = run.store.notify_on_table_sync_complete(run.root_id).await;
    pipeline.start().await.unwrap();
    synced.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    let update = run
        .destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Update, run.root_id, 1)])
        .await;
    run.client()
        .batch_execute("update test.decode_root set value = 'after' where id = 1")
        .await
        .unwrap();
    update.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = run.destination.get_events().await;
    let updates = update_events_for(&events, run.root_id);
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].old_table_row, Some(OldTableRow::Full(id_value_row(1, "before"))));
    assert_eq!(updates[0].updated_table_row, UpdatedTableRow::Full(id_value_row(1, "after")));
}

/// A rejected root is `Errored` with a manual retry policy, so a restart
/// does not resync it.
#[tokio::test(flavor = "multi_thread")]
async fn keyless_root_errored_stays_errored_after_restart() {
    let run = run_decode_root_with_plain_table().await;
    let plain_id = run.extra_id.unwrap();
    let mut pipeline = run.new_pipeline();

    let errored = run.store.notify_on_table_state_type(run.root_id, TableStateType::Errored).await;
    let plain_synced = run.store.notify_on_table_sync_complete(plain_id).await;
    pipeline.start().await.unwrap();
    errored.wait_for(KEYLESS_ROOT_WAIT).notified().await;
    plain_synced.wait_for(KEYLESS_ROOT_WAIT).notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    let mut pipeline = run.new_pipeline();
    let root_synced = run.store.notify_on_table_sync_complete(run.root_id).await;
    // The plain table is already synced, so an update on it is the barrier
    // that proves the restarted apply worker is running.
    let plain_update = run
        .destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Update, plain_id, 1)])
        .await;
    pipeline.start().await.unwrap();
    run.client().batch_execute("update test.plain_t set v = 'x' where id = 1").await.unwrap();
    plain_update.wait_for(KEYLESS_ROOT_WAIT).notified().await;

    assert_not_notified(&root_synced).await;
    pipeline.shutdown_and_wait().await.unwrap();

    run.assert_root_rejected(&["test.decode_root"]).await;
    run.assert_root_never_synced().await;
}
