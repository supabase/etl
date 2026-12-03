//! Unsupported source values during streaming: Postgres accepts the value,
//! but ETL can't decode it.

use etl::{
    event::EventType,
    store::{StateStore, TableRetryPolicy, TableState, TableStateType},
    test_utils::{
        database::{spawn_source_database, test_table_name},
        event::EventCondition,
        memory_destination::MemoryDestination,
        pipeline::{create_pipeline, random_pipeline_id},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
    },
};
use etl_telemetry::tracing::init_test_tracing;
use rand::random;

/// Nesting depth one past what the JSON decoder accepts.
///
/// Postgres stores such a document as valid `jsonb`, so it reaches ETL as a
/// value the source accepted but the decoder rejects with
/// `UnsupportedSourceValue`.
const UNSUPPORTED_JSON_DEPTH: usize = 128;

/// Returns a JSON array literal nested [`UNSUPPORTED_JSON_DEPTH`] levels deep.
fn unsupported_json_document() -> String {
    format!("{}{}", "[".repeat(UNSUPPORTED_JSON_DEPTH), "]".repeat(UNSUPPORTED_JSON_DEPTH))
}

/// A permanent decode error during streaming errors only the affected table.
///
/// The initial copy already isolates such errors per table. During streaming,
/// the other tables in the publication must keep replicating, and the affected
/// table must wait for a manual retry, which resyncs it from a new snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn streaming_unsupported_value_errors_only_its_table() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let orders = test_table_name("orders");
    let orders_id =
        database.create_table(orders.clone(), true, &[("value", "int4 not null")]).await.unwrap();
    let audit_log = test_table_name("audit_log");
    let audit_log_id = database
        .create_table(audit_log.clone(), true, &[("payload", "jsonb not null")])
        .await
        .unwrap();
    let publication_name = format!("pub_{}", random::<u32>());
    database
        .create_publication(&publication_name, &[orders.clone(), audit_log.clone()])
        .await
        .unwrap();

    let store = TestStore::new();
    let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
    let mut pipeline = create_pipeline(
        &database.config,
        random_pipeline_id(),
        publication_name.clone(),
        store.clone(),
        destination.clone(),
    );

    // Register every notification before startup so no transition is missed.
    let orders_copied = store.notify_on_table_sync_complete(orders_id).await;
    let audit_log_copied = store.notify_on_table_sync_complete(audit_log_id).await;
    let orders_ready = store.notify_on_table_state_type(orders_id, TableStateType::Ready).await;
    let audit_log_ready =
        store.notify_on_table_state_type(audit_log_id, TableStateType::Ready).await;
    let audit_log_errored =
        store.notify_on_table_state_type(audit_log_id, TableStateType::Errored).await;

    pipeline.start().await.unwrap();

    // Both tables must be streaming before the bad row arrives, otherwise the
    // error would hit the initial copy, which already isolates it. A synced
    // table only becomes ready once the apply worker sees a change for it.
    orders_copied.notified().await;
    audit_log_copied.notified().await;
    database
        .run_sql(&format!("insert into {} (value) values (1)", orders.as_quoted_identifier()))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "insert into {} (payload) values ('{{}}'::jsonb)",
            audit_log.as_quoted_identifier()
        ))
        .await
        .unwrap();
    orders_ready.notified().await;
    audit_log_ready.notified().await;

    database
        .run_sql(&format!(
            "insert into {} (payload) values ('{}'::jsonb)",
            audit_log.as_quoted_identifier(),
            unsupported_json_document()
        ))
        .await
        .unwrap();

    // Fail fast with a clear message if the whole pipeline stops instead.
    tokio::select! {
        biased;

        _ = audit_log_errored.notified() => {}
        result = pipeline.wait() => {
            panic!("pipeline stopped instead of erroring only audit_log: {result:?}")
        }
    }

    let audit_log_state = store.get_table_state(audit_log_id).await.unwrap();
    assert!(
        matches!(
            audit_log_state,
            Some(TableState::Errored { retry_policy: TableRetryPolicy::ManualRetry, .. })
        ),
        "unexpected audit_log state: {audit_log_state:?}"
    );

    // A later change to an unrelated table must still be replicated.
    let orders_insert = destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, orders_id, 2)])
        .await;
    database
        .run_sql(&format!("insert into {} (value) values (2)", orders.as_quoted_identifier()))
        .await
        .unwrap();
    orders_insert.notified().await;

    // A clean shutdown proves the pipeline kept running after the error.
    pipeline.shutdown_and_wait().await.unwrap();

    let events = destination.get_events().await;
    let audit_log_inserts = events
        .iter()
        .filter(|event| {
            event.event_type() == EventType::Insert && event.has_table_id(&audit_log_id)
        })
        .count();
    assert_eq!(audit_log_inserts, 1, "only the row before the undecodable one must be replicated");
}
