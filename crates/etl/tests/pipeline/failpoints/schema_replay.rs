use etl::{
    data::Cell,
    event::{Event, EventType, InsertEvent},
    failpoints::{APPLY_LOOP_SKIP_CHECKPOINT_FP, FEEDBACK_SKIP_STATUS_UPDATE_FP},
    schema::{SnapshotId, TableId, TableSchema},
    store::{StateStore, TableStateType, WorkerType},
    test_utils::{
        database::{replication_slot_state, spawn_source_database, test_table_name},
        event::{EventCondition, group_events_by_type_and_table_id},
        memory_destination::MemoryDestination,
        pipeline::{create_pipeline, random_pipeline_id},
        schema::{
            assert_columns_names_types, assert_replicated_schema_column_names_types,
            assert_table_schema_column_names_types,
        },
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::assert_events_equal,
    },
};
use etl_postgres::{
    below_version, slots::EtlReplicationSlot, tokio::test_utils::TableModification,
    version::POSTGRES_15,
};
use etl_telemetry::tracing::init_test_tracing;
use fail::FailScenario;
use pg_escape::quote_identifier;
use rand::random;
use tokio_postgres::types::Type;

use crate::{failpoints::support::assert_table_schema_snapshots, synced_pipeline::SyncedPipeline};

enum ExpectedReplicatedEvent<'a> {
    Relation(&'a [(&'static str, Type)]),
    Insert(&'a [(&'static str, Type)]),
}

fn collect_table_events(events: &[Event], table_id: TableId) -> Vec<Event> {
    events.iter().filter(|event| event.has_table_id(&table_id)).cloned().collect()
}

fn assert_table_event_sequence(
    events: &[Event],
    table_id: TableId,
    expected: &[ExpectedReplicatedEvent<'_>],
) {
    let table_events = collect_table_events(events, table_id);
    let expected_types = expected
        .iter()
        .map(|event| match event {
            ExpectedReplicatedEvent::Relation(_) => EventType::Relation,
            ExpectedReplicatedEvent::Insert(_) => EventType::Insert,
        })
        .collect::<Vec<_>>();

    assert_eq!(table_events.iter().map(Event::event_type).collect::<Vec<_>>(), expected_types);

    for (actual_event, expected_event) in table_events.iter().zip(expected) {
        match (actual_event, expected_event) {
            (Event::Relation(relation), ExpectedReplicatedEvent::Relation(expected_columns)) => {
                assert_replicated_schema_column_names_types(
                    &relation.replicated_table_schema,
                    expected_columns,
                );
            }
            (Event::Insert(insert), ExpectedReplicatedEvent::Insert(expected_columns)) => {
                assert_replicated_schema_column_names_types(
                    &insert.replicated_table_schema,
                    expected_columns,
                );
            }
            (unexpected_event, ExpectedReplicatedEvent::Relation(_)) => {
                panic!("expected relation event, got {unexpected_event:?}");
            }
            (unexpected_event, ExpectedReplicatedEvent::Insert(_)) => {
                panic!("expected insert event, got {unexpected_event:?}");
            }
        }
    }
}

/// Asserts one filtered relation followed by one insert for a table.
fn assert_filtered_table_events(
    events: &[Event],
    table_id: TableId,
    expected_columns: &[(&str, Type)],
    expected_mask: &[u8],
    expected_snapshot_id: SnapshotId,
    expected_values: &[Cell],
) {
    let table_events = collect_table_events(events, table_id);
    assert_eq!(
        table_events.iter().map(Event::event_type).collect::<Vec<_>>(),
        vec![EventType::Relation, EventType::Insert]
    );

    for event in table_events {
        let replicated_table_schema = match event {
            Event::Relation(relation) => relation.replicated_table_schema,
            Event::Insert(insert) => {
                assert_eq!(insert.table_row.values(), expected_values);
                insert.replicated_table_schema
            }
            unexpected => panic!("expected relation or insert, got {unexpected:?}"),
        };

        assert_columns_names_types(replicated_table_schema.column_schemas(), expected_columns);
        assert_eq!(replicated_table_schema.replication_mask().as_slice(), expected_mask);
        assert_eq!(replicated_table_schema.inner().snapshot_id, expected_snapshot_id);
    }
}

/// Asserts that each relation and its following insert use the same schema
/// snapshot and masks.
fn assert_relation_insert_schema_pairs(
    events: &[Event],
    table_id: TableId,
    expected_snapshot_ids: &[SnapshotId],
) {
    let table_events = collect_table_events(events, table_id);
    let relations = table_events
        .iter()
        .filter_map(|event| match event {
            Event::Relation(relation) => Some(&relation.replicated_table_schema),
            _ => None,
        })
        .collect::<Vec<_>>();
    let inserts = table_events
        .iter()
        .filter_map(|event| match event {
            Event::Insert(insert) => Some(&insert.replicated_table_schema),
            _ => None,
        })
        .collect::<Vec<_>>();

    assert_eq!(relations.len(), inserts.len());
    assert_eq!(relations.len(), expected_snapshot_ids.len());

    for ((relation_schema, insert_schema), expected_snapshot_id) in
        relations.into_iter().zip(inserts).zip(expected_snapshot_ids)
    {
        assert_eq!(relation_schema.inner().snapshot_id, *expected_snapshot_id);
        assert_eq!(relation_schema.inner().snapshot_id, insert_schema.inner().snapshot_id);
        assert_eq!(relation_schema.replication_mask(), insert_schema.replication_mask());
        assert_eq!(relation_schema.identity_mask(), insert_schema.identity_mask());
    }
}

fn assert_restarted_schema_snapshot_pairs(
    restarted_snapshots: &[(SnapshotId, TableSchema)],
    initial_snapshots: &[(SnapshotId, TableSchema)],
) {
    assert!(initial_snapshots.len() >= 2);
    assert_eq!(restarted_snapshots, initial_snapshots);
}

/// Whether the first replicated row precedes the first schema change.
#[derive(Clone, Copy)]
enum SchemaReplayOrder {
    DmlBeforeDdl,
    DdlBeforeDml,
}

/// Whether the replay sequence is committed atomically or incrementally.
#[derive(Clone, Copy)]
enum SchemaReplayTransactionScope {
    OneTransaction,
    SeparateTransactions,
}

/// Exercises one cell of the schema-replay order and transaction matrix.
async fn run_schema_replay_scenario(
    order: SchemaReplayOrder,
    transaction_scope: SchemaReplayTransactionScope,
) {
    let _scenario = FailScenario::setup();
    fail::cfg(FEEDBACK_SKIP_STATUS_UPDATE_FP, "return").unwrap();
    fail::cfg(APPLY_LOOP_SKIP_CHECKPOINT_FP, "return(apply)").unwrap();

    init_test_tracing();

    let SyncedPipeline {
        mut database,
        table_name,
        table_id,
        store,
        destination,
        pipeline,
        pipeline_id,
        publication,
    } = SyncedPipeline::start(
        "schema_add_column",
        &[("name", "text not null"), ("age", "integer not null")],
    )
    .await;

    destination.clear_events().await;

    let event_count = match order {
        SchemaReplayOrder::DmlBeforeDdl => 3,
        SchemaReplayOrder::DdlBeforeDml => 2,
    };
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, event_count),
            EventCondition::TableCount(EventType::Insert, table_id, event_count),
        ])
        .await;

    match transaction_scope {
        SchemaReplayTransactionScope::OneTransaction => {
            let transaction = database.begin_transaction().await;

            if matches!(order, SchemaReplayOrder::DmlBeforeDdl) {
                transaction
                    .insert_values(table_name.clone(), &["name", "age"], &[&"first", &25])
                    .await
                    .unwrap();
            }
            transaction
                .alter_table(
                    table_name.clone(),
                    &[TableModification::AddColumn {
                        name: "status",
                        data_type: "text not null default 'pending'",
                    }],
                )
                .await
                .unwrap();
            transaction
                .insert_values(
                    table_name.clone(),
                    &["name", "age", "status"],
                    &[&"second", &28, &"active"],
                )
                .await
                .unwrap();
            transaction
                .alter_table(table_name.clone(), &[TableModification::DropColumn { name: "age" }])
                .await
                .unwrap();
            transaction
                .insert_values(table_name.clone(), &["name", "status"], &[&"third", &"pending"])
                .await
                .unwrap();
            transaction.commit_transaction().await;
        }
        SchemaReplayTransactionScope::SeparateTransactions => {
            if matches!(order, SchemaReplayOrder::DmlBeforeDdl) {
                database
                    .insert_values(table_name.clone(), &["name", "age"], &[&"first", &25])
                    .await
                    .unwrap();
            }
            database
                .alter_table(
                    table_name.clone(),
                    &[TableModification::AddColumn {
                        name: "status",
                        data_type: "text not null default 'pending'",
                    }],
                )
                .await
                .unwrap();
            database
                .insert_values(
                    table_name.clone(),
                    &["name", "age", "status"],
                    &[&"second", &28, &"active"],
                )
                .await
                .unwrap();
            database
                .alter_table(table_name.clone(), &[TableModification::DropColumn { name: "age" }])
                .await
                .unwrap();
            database
                .insert_values(table_name.clone(), &["name", "status"], &[&"third", &"pending"])
                .await
                .unwrap();
        }
    }

    events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let initial_columns = [("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4)];
    let added_columns =
        [("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4), ("status", Type::TEXT)];
    let final_columns = [("id", Type::INT8), ("name", Type::TEXT), ("status", Type::TEXT)];
    let mut expected_events = Vec::new();
    if matches!(order, SchemaReplayOrder::DmlBeforeDdl) {
        expected_events.extend([
            ExpectedReplicatedEvent::Relation(initial_columns.as_slice()),
            ExpectedReplicatedEvent::Insert(initial_columns.as_slice()),
        ]);
    }
    expected_events.extend([
        ExpectedReplicatedEvent::Relation(added_columns.as_slice()),
        ExpectedReplicatedEvent::Insert(added_columns.as_slice()),
        ExpectedReplicatedEvent::Relation(final_columns.as_slice()),
        ExpectedReplicatedEvent::Insert(final_columns.as_slice()),
    ]);
    assert_table_event_sequence(&events, table_id, &expected_events);

    let table_schemas = store.table_schema_snapshots().await;
    let table_schemas_snapshots = table_schemas.get(&table_id).unwrap();
    assert_table_schema_snapshots(
        table_schemas_snapshots,
        &[initial_columns.as_slice(), added_columns.as_slice(), final_columns.as_slice()],
    );
    let expected_event_snapshot_ids = match order {
        SchemaReplayOrder::DmlBeforeDdl => table_schemas_snapshots.as_slice(),
        SchemaReplayOrder::DdlBeforeDml => &table_schemas_snapshots[1..],
    }
    .iter()
    .map(|(snapshot_id, _)| *snapshot_id)
    .collect::<Vec<_>>();
    assert_relation_insert_schema_pairs(&events, table_id, &expected_event_snapshot_ids);

    let initial_events = collect_table_events(&events, table_id);
    let initial_table_schema_snapshots = table_schemas_snapshots.clone();

    if matches!(transaction_scope, SchemaReplayTransactionScope::OneTransaction) {
        // Adjacent commits can leave the previous transaction's end LSN equal
        // to this transaction's commit LSN. Recreate that durable restart
        // boundary with all of this transaction's schemas already stored.
        let restart_lsn = table_schemas_snapshots[1].0.commit_lsn();
        assert_eq!(restart_lsn, table_schemas_snapshots[2].0.commit_lsn());

        let apply_slot_name: String =
            EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
        let (confirmed_flush_lsn, _) =
            replication_slot_state(database.client.as_ref().unwrap(), &apply_slot_name).await;
        assert!(confirmed_flush_lsn < restart_lsn);

        store.upsert_replication_checkpoint(WorkerType::Apply, restart_lsn).await.unwrap();
    }

    fail::remove(FEEDBACK_SKIP_STATUS_UPDATE_FP);
    destination.clear_events().await;

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id,
        publication,
        store.clone(),
        destination.clone(),
    );

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, event_count),
            EventCondition::TableCount(EventType::Insert, table_id, event_count),
        ])
        .await;

    pipeline.start().await.unwrap();

    events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let restarted_events = destination.get_events().await;
    assert_events_equal(&collect_table_events(&restarted_events, table_id), &initial_events);
    assert_relation_insert_schema_pairs(&restarted_events, table_id, &expected_event_snapshot_ids);

    let restarted_table_schemas = store.table_schema_snapshots().await;
    assert_restarted_schema_snapshot_pairs(
        restarted_table_schemas.get(&table_id).unwrap(),
        &initial_table_schema_snapshots,
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_replay_preserves_dml_before_ddl_in_one_transaction() {
    run_schema_replay_scenario(
        SchemaReplayOrder::DmlBeforeDdl,
        SchemaReplayTransactionScope::OneTransaction,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_replay_preserves_dml_before_ddl_across_transactions() {
    run_schema_replay_scenario(
        SchemaReplayOrder::DmlBeforeDdl,
        SchemaReplayTransactionScope::SeparateTransactions,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_replay_preserves_ddl_before_dml_in_one_transaction() {
    run_schema_replay_scenario(
        SchemaReplayOrder::DdlBeforeDml,
        SchemaReplayTransactionScope::OneTransaction,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_replay_preserves_ddl_before_dml_across_transactions() {
    run_schema_replay_scenario(
        SchemaReplayOrder::DdlBeforeDml,
        SchemaReplayTransactionScope::SeparateTransactions,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_snapshots_are_pruned_after_durable_relation_batch() {
    let _scenario = FailScenario::setup();

    init_test_tracing();

    let SyncedPipeline { database, table_name, table_id, store, destination, pipeline, .. } =
        SyncedPipeline::start(
            "schema_cleanup",
            &[("name", "text not null"), ("age", "integer not null")],
        )
        .await;

    let ready_notify = store.notify_on_table_state_type(table_id, TableStateType::Ready).await;
    let prune_notify = store.notify_on_table_schema_prune().await;
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 2),
            EventCondition::TableCount(EventType::Insert, table_id, 2),
        ])
        .await;

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn {
                name: "email",
                data_type: "text not null default 'unknown@example.com'",
            }],
        )
        .await
        .unwrap();

    database
        .insert_values(
            table_name.clone(),
            &["name", "age", "email"],
            &[&"Alice", &25, &"alice@example.com"],
        )
        .await
        .unwrap();

    database
        .alter_table(table_name.clone(), &[TableModification::DropColumn { name: "age" }])
        .await
        .unwrap();

    database
        .insert_values(table_name.clone(), &["name", "email"], &[&"Bob", &"bob@example.com"])
        .await
        .unwrap();

    ready_notify.notified().await;
    events_notify.notified().await;
    prune_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let table_schemas = store.table_schema_snapshots().await;
    let after_snapshots = table_schemas.get(&table_id).unwrap();
    assert_eq!(after_snapshots.len(), 1);
    assert_table_schema_column_names_types(
        &after_snapshots[0].1,
        &[("id", Type::INT8), ("name", Type::TEXT), ("email", Type::TEXT)],
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn first_relation_after_restart_retries_schema_cleanup() {
    let _scenario = FailScenario::setup();
    fail::cfg(APPLY_LOOP_SKIP_CHECKPOINT_FP, "return(apply)").unwrap();

    init_test_tracing();

    let SyncedPipeline {
        database,
        table_name,
        table_id,
        store,
        destination,
        pipeline,
        pipeline_id,
        publication,
    } = SyncedPipeline::start(
        "schema_cleanup_restart",
        &[("name", "text not null"), ("age", "integer not null")],
    )
    .await;

    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 2),
            EventCondition::TableCount(EventType::Insert, table_id, 2),
        ])
        .await;

    database
        .alter_table(
            table_name.clone(),
            &[TableModification::AddColumn {
                name: "email",
                data_type: "text not null default 'unknown@example.com'",
            }],
        )
        .await
        .unwrap();
    database
        .insert_values(
            table_name.clone(),
            &["name", "age", "email"],
            &[&"Alice", &25, &"alice@example.com"],
        )
        .await
        .unwrap();

    database
        .alter_table(table_name.clone(), &[TableModification::DropColumn { name: "age" }])
        .await
        .unwrap();
    database
        .insert_values(table_name.clone(), &["name", "email"], &[&"Bob", &"bob@example.com"])
        .await
        .unwrap();

    events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    // Without a persisted checkpoint, cleanup cannot determine a crash-safe
    // retention boundary. All schema versions therefore remain available.
    let table_schemas = store.table_schema_snapshots().await;
    assert_table_schema_snapshots(
        table_schemas.get(&table_id).unwrap(),
        &[
            &[("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4)],
            &[("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4), ("email", Type::TEXT)],
            &[("id", Type::INT8), ("name", Type::TEXT), ("email", Type::TEXT)],
        ],
    );

    fail::remove(APPLY_LOOP_SKIP_CHECKPOINT_FP);

    let mut pipeline =
        create_pipeline(&database.config, pipeline_id, publication, store.clone(), destination);
    let mut prune_notify = store.notify_on_table_schema_prune().await;

    pipeline.start().await.unwrap();

    // The first post-restart DML emits a relation even without another DDL.
    // That relation reconstructs the in-memory cleanup candidate lost at
    // shutdown.
    database
        .insert_values(table_name, &["name", "email"], &[&"Charlie", &"charlie@example.com"])
        .await
        .unwrap();

    loop {
        prune_notify.notified().await;

        // Register the next notification before checking so a cleanup between
        // the check and the next wait cannot be missed.
        let next_prune_notify = store.notify_on_table_schema_prune().await;
        let table_schemas = store.table_schema_snapshots().await;
        if table_schemas.get(&table_id).unwrap().len() == 1 {
            break;
        }

        prune_notify = next_prune_notify;
    }

    pipeline.shutdown_and_wait().await.unwrap();

    let table_schemas = store.table_schema_snapshots().await;
    let after_snapshots = table_schemas.get(&table_id).unwrap();
    assert_eq!(after_snapshots.len(), 1);
    assert_table_schema_column_names_types(
        &after_snapshots[0].1,
        &[("id", Type::INT8), ("name", Type::TEXT), ("email", Type::TEXT)],
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn publication_schema_snapshots_replay_before_each_table_first_relation() {
    let _scenario = FailScenario::setup();
    fail::cfg(FEEDBACK_SKIP_STATUS_UPDATE_FP, "return").unwrap();

    init_test_tracing();
    let database = spawn_source_database().await;

    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for column filters");
        return;
    }

    let first_table = test_table_name("publication_replay_first");
    let first_table_id = database
        .create_table(
            first_table.clone(),
            true,
            &[("a", "integer not null"), ("b", "integer not null"), ("c", "integer not null")],
        )
        .await
        .unwrap();
    let second_table = test_table_name("publication_replay_second");
    let second_table_id = database
        .create_table(
            second_table.clone(),
            true,
            &[("x", "integer not null"), ("y", "integer not null"), ("z", "integer not null")],
        )
        .await
        .unwrap();

    let publication_name = format!("PublicationReplay{}", random::<u32>());
    let quoted_publication_name = quote_identifier(&publication_name);
    database
        .run_sql(&format!(
            "create publication {quoted_publication_name} for table {} (id, a, b, c), {} (id, x, \
             y, z)",
            first_table.as_quoted_identifier(),
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    let other_publication_name = format!("other_pub_{}", random::<u32>());
    database
        .run_sql(&format!(
            "create publication {other_publication_name} for table {} (id, a, b, c), {} (id, x, \
             y, z)",
            first_table.as_quoted_identifier(),
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        store.clone(),
        destination.clone(),
    );

    let first_sync_complete_notify = store.notify_on_table_sync_complete(first_table_id).await;
    let second_sync_complete_notify = store.notify_on_table_sync_complete(second_table_id).await;

    pipeline.start().await.unwrap();

    first_sync_complete_notify.notified().await;
    second_sync_complete_notify.notified().await;
    fail::cfg(APPLY_LOOP_SKIP_CHECKPOINT_FP, "return").unwrap();

    let first_schema_stored_notify = store.notify_on_table_schema_count(first_table_id, 3).await;
    let second_schema_stored_notify = store.notify_on_table_schema_count(second_table_id, 2).await;
    let ddl_commits_notify =
        destination.wait_for_events(vec![EventCondition::AnyCount(EventType::Commit, 3)]).await;

    // A logical message for another publication is visible in this slot but
    // must not create a schema snapshot or invalidate either table's cache.
    database
        .run_sql(&format!(
            "alter publication {other_publication_name} set table {} (id, b, c), {} (id, x, z)",
            first_table.as_quoted_identifier(),
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // A physical schema change also advances the schema snapshot without
    // synthesizing a Relation because no DML has occurred.
    database
        .run_sql(&format!(
            "alter table {} add column d integer not null default 0",
            first_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // Both affected tables are carried by one source transaction as separate
    // self-describing schema messages. No DML has occurred for either table.
    database
        .run_sql(&format!(
            "alter publication {quoted_publication_name} set table {} (id, a, c, d), {} (id, y, z)",
            first_table.as_quoted_identifier(),
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    first_schema_stored_notify.notified().await;
    second_schema_stored_notify.notified().await;
    ddl_commits_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let first_run_events = destination.get_events().await;
    assert!(
        collect_table_events(&first_run_events, first_table_id).is_empty()
            && collect_table_events(&first_run_events, second_table_id).is_empty()
    );

    let first_run_schemas = store.table_schema_snapshots().await;
    let first_snapshots = first_run_schemas.get(&first_table_id).unwrap();
    let second_snapshots = first_run_schemas.get(&second_table_id).unwrap();
    assert_table_schema_snapshots(
        first_snapshots,
        &[
            &[("id", Type::INT8), ("a", Type::INT4), ("b", Type::INT4), ("c", Type::INT4)],
            &[
                ("id", Type::INT8),
                ("a", Type::INT4),
                ("b", Type::INT4),
                ("c", Type::INT4),
                ("d", Type::INT4),
            ],
            &[
                ("id", Type::INT8),
                ("a", Type::INT4),
                ("b", Type::INT4),
                ("c", Type::INT4),
                ("d", Type::INT4),
            ],
        ],
    );
    assert_table_schema_snapshots(
        second_snapshots,
        &[
            &[("id", Type::INT8), ("x", Type::INT4), ("y", Type::INT4), ("z", Type::INT4)],
            &[("id", Type::INT8), ("x", Type::INT4), ("y", Type::INT4), ("z", Type::INT4)],
        ],
    );
    // Isolate the replay phase without clearing stored schemas. Replayed
    // snapshots are de-duplicated by table and snapshot ID.
    fail::remove(FEEDBACK_SKIP_STATUS_UPDATE_FP);
    destination.clear_events().await;

    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        store.clone(),
        destination.clone(),
    );

    let row_events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, first_table_id, 1),
            EventCondition::TableCount(EventType::Insert, first_table_id, 1),
            EventCondition::TableCount(EventType::Relation, second_table_id, 1),
            EventCondition::TableCount(EventType::Insert, second_table_id, 1),
        ])
        .await;

    pipeline.start().await.unwrap();

    database
        .run_sql(&format!(
            "insert into {} (a, b, c, d) values (1, 2, 3, 4)",
            first_table.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (x, y, z) values (4, 5, 6)",
            second_table.as_quoted_identifier()
        ))
        .await
        .unwrap();

    row_events_notify.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    let replayed_schemas = store.table_schema_snapshots().await;
    assert_eq!(replayed_schemas, first_run_schemas);

    let events = destination.get_events().await;
    assert_filtered_table_events(
        &events,
        first_table_id,
        &[("id", Type::INT8), ("a", Type::INT4), ("c", Type::INT4), ("d", Type::INT4)],
        &[1, 1, 0, 1, 1],
        first_snapshots[2].0,
        &[Cell::I64(1), Cell::I32(1), Cell::I32(3), Cell::I32(4)],
    );
    assert_filtered_table_events(
        &events,
        second_table_id,
        &[("id", Type::INT8), ("y", Type::INT4), ("z", Type::INT4)],
        &[1, 0, 1, 1],
        second_snapshots[1].0,
        &[Cell::I64(1), Cell::I32(5), Cell::I32(6)],
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn table_and_publication_schema_changes_replay_after_restart() {
    let _scenario = FailScenario::setup();
    fail::cfg(FEEDBACK_SKIP_STATUS_UPDATE_FP, "return").unwrap();

    init_test_tracing();
    let database = spawn_source_database().await;

    // Column filters in publication are only available from Postgres 15+.
    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for column filters");
        return;
    }

    let table_name = test_table_name("col_removal");
    let table_id = database
        .create_table(
            table_name.clone(),
            true,
            &[("name", "text not null"), ("age", "integer not null"), ("email", "text not null")],
        )
        .await
        .unwrap();

    // Start without a column list so a physical ADD COLUMN is immediately
    // visible to the publication.
    let publication_name = format!("pub_{}", random::<u32>());
    database
        .create_publication(&publication_name, std::slice::from_ref(&table_name))
        .await
        .unwrap();

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        store.clone(),
        destination.clone(),
    );

    let table_sync_complete_notify = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    table_sync_complete_notify.notified().await;
    fail::cfg(APPLY_LOOP_SKIP_CHECKPOINT_FP, "return").unwrap();

    // We expect one relation and insert for the initial state, the physical
    // table change, and the publication-filter change.
    let events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 3),
            EventCondition::TableCount(EventType::Insert, table_id, 3),
        ])
        .await;

    // State 1: Insert with all 4 columns (id, name, age, email).
    database
        .run_sql(&format!(
            "insert into {} (name, age, email) values ('Alice', 25, 'alice@example.com')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // State 2: Add a physical column, then insert with the expanded schema.
    database
        .run_sql(&format!(
            "alter table {} add column status text not null default 'pending'",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    database
        .run_sql(&format!(
            "insert into {} (name, age, email, status) values ('Bob', 30, 'bob@example.com', \
             'active')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    // State 3: Keep the physical schema but remove age from the publication.
    database
        .run_sql(&format!(
            "alter publication {publication_name} set table {} (id, name, email, status)",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    database
        .run_sql(&format!(
            "insert into {} (name, age, email, status) values ('Charlie', 35, \
             'charlie@example.com', 'inactive')",
            table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    events_notify.notified().await;

    // Helper to verify events after each run.
    let verify_events = |events: &[Event], table_id: TableId| {
        let grouped = group_events_by_type_and_table_id(events);

        let relation_events: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                Event::Relation(relation) if relation.replicated_table_schema.id() == table_id => {
                    Some(relation.clone())
                }
                _ => None,
            })
            .collect();
        assert_eq!(relation_events.len(), 3);

        assert!(
            relation_events[0].replicated_table_schema.inner().snapshot_id
                < relation_events[1].replicated_table_schema.inner().snapshot_id
        );
        assert!(
            relation_events[1].replicated_table_schema.inner().snapshot_id
                < relation_events[2].replicated_table_schema.inner().snapshot_id
        );

        let relation_1_cols: Vec<&str> = relation_events[0]
            .replicated_table_schema
            .column_schemas()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(relation_1_cols, vec!["id", "name", "age", "email"]);

        let relation_2_cols: Vec<&str> = relation_events[1]
            .replicated_table_schema
            .column_schemas()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(relation_2_cols, vec!["id", "name", "age", "email", "status"]);

        let relation_3_cols: Vec<&str> = relation_events[2]
            .replicated_table_schema
            .column_schemas()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(relation_3_cols, vec!["id", "name", "email", "status"]);

        assert_eq!(
            relation_events[0].replicated_table_schema.replication_mask().as_slice(),
            &[1, 1, 1, 1]
        );
        assert_eq!(
            relation_events[1].replicated_table_schema.replication_mask().as_slice(),
            &[1, 1, 1, 1, 1]
        );
        assert_eq!(
            relation_events[2].replicated_table_schema.replication_mask().as_slice(),
            &[1, 1, 0, 1, 1]
        );

        // The final publication mask removes `age`, but the stored physical
        // schema still contains it.
        assert_eq!(relation_events[2].replicated_table_schema.inner().column_schemas.len(), 5);

        let insert_events = grouped.get(&(EventType::Insert, table_id)).unwrap();

        // A publication-column shift can preserve the number of decoded values
        // while assigning them to the wrong columns.
        let insert_values: Vec<Vec<Cell>> = insert_events
            .iter()
            .filter_map(|event| {
                if let Event::Insert(InsertEvent { table_row, .. }) = event {
                    Some(table_row.values().to_vec())
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(
            insert_values,
            vec![
                vec![
                    Cell::I64(1),
                    Cell::String("Alice".to_owned()),
                    Cell::I32(25),
                    Cell::String("alice@example.com".to_owned()),
                ],
                vec![
                    Cell::I64(2),
                    Cell::String("Bob".to_owned()),
                    Cell::I32(30),
                    Cell::String("bob@example.com".to_owned()),
                    Cell::String("active".to_owned()),
                ],
                vec![
                    Cell::I64(3),
                    Cell::String("Charlie".to_owned()),
                    Cell::String("charlie@example.com".to_owned()),
                    Cell::String("inactive".to_owned()),
                ],
            ]
        );
    };

    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    verify_events(&events, table_id);

    let table_schemas = store.table_schema_snapshots().await;
    let table_schemas_snapshots = table_schemas.get(&table_id).unwrap();
    assert_table_schema_snapshots(
        table_schemas_snapshots,
        &[
            &[("id", Type::INT8), ("name", Type::TEXT), ("age", Type::INT4), ("email", Type::TEXT)],
            &[
                ("id", Type::INT8),
                ("name", Type::TEXT),
                ("age", Type::INT4),
                ("email", Type::TEXT),
                ("status", Type::TEXT),
            ],
            &[
                ("id", Type::INT8),
                ("name", Type::TEXT),
                ("age", Type::INT4),
                ("email", Type::TEXT),
                ("status", Type::TEXT),
            ],
        ],
    );
    let expected_snapshot_ids =
        table_schemas_snapshots.iter().map(|(snapshot_id, _)| *snapshot_id).collect::<Vec<_>>();
    assert_relation_insert_schema_pairs(&events, table_id, &expected_snapshot_ids);

    let initial_events = collect_table_events(&events, table_id);
    let initial_table_schema_snapshots = table_schemas_snapshots.clone();

    // Discard the first run's events before collecting the replay.
    destination.clear_events().await;

    // Remove the failpoint now that run 1 has shut down. Run 1 never acked
    // progress, so the slot still holds all of run 1's WAL for replay; we no
    // longer need to suppress acks in run 2. Doing so risks wal_sender_timeout
    // firing under slow CI and producing duplicates that invalidate the
    // assertions below.
    fail::remove(FEEDBACK_SKIP_STATUS_UPDATE_FP);

    // Restart the pipeline. PostgreSQL resends the first run because its slot
    // received no progress feedback.
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        publication_name.clone(),
        store.clone(),
        destination.clone(),
    );

    let restart_events_notify = destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 3),
            EventCondition::TableCount(EventType::Insert, table_id, 3),
        ])
        .await;

    pipeline.start().await.unwrap();

    restart_events_notify.notified().await;
    pipeline.shutdown_and_wait().await.unwrap();

    let events_after_restart = destination.get_events().await;
    assert_events_equal(&collect_table_events(&events_after_restart, table_id), &initial_events);
    let restarted_table_schemas = store.table_schema_snapshots().await;
    assert_restarted_schema_snapshot_pairs(
        restarted_table_schemas.get(&table_id).unwrap(),
        &initial_table_schema_snapshots,
    );
    assert_relation_insert_schema_pairs(&events_after_restart, table_id, &expected_snapshot_ids);
}
