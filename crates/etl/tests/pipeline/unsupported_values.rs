//! Unsupported source values during streaming: Postgres accepts the value,
//! but ETL can't decode it.

use std::time::Duration;

use etl::{
    config::UnsupportedSourceValueBehavior,
    error::ErrorKind,
    event::EventType,
    pipeline::Pipeline,
    schema::{TableId, TableName},
    store::{StateStore, TableRetryPolicy, TableState, TableStateType},
    test_utils::{
        database::{spawn_source_database, test_table_name},
        event::EventCondition,
        memory_destination::MemoryDestination,
        pipeline::{PipelineBuilder, random_pipeline_id, wait_for_pipeline_error},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
    },
};
use etl_postgres::tokio::test_utils::PgDatabase;
use etl_telemetry::tracing::init_test_tracing;
use rand::random;
use tokio_postgres::Client;

/// Nesting depth one past what the JSON decoder accepts.
///
/// Postgres stores such a document as valid `jsonb`, so it reaches ETL as a
/// value the source accepted but the decoder rejects with
/// `UnsupportedSourceValue`.
const UNSUPPORTED_JSON_DEPTH: usize = 128;

type TestDestination = TestDestinationWrapper<MemoryDestination<TestStore>>;

/// A running pipeline whose two tables are both streaming.
struct StreamingTables {
    database: PgDatabase<Client>,
    store: TestStore,
    destination: TestDestination,
    pipeline: Pipeline<TestStore, TestDestination>,
    orders: TableName,
    orders_id: TableId,
    audit_log: TableName,
    audit_log_id: TableId,
}

impl StreamingTables {
    /// Starts a pipeline on `orders` and `audit_log` and waits until both
    /// tables are ready.
    async fn start(behavior: UnsupportedSourceValueBehavior) -> Self {
        let database = spawn_source_database().await;

        let orders = test_table_name("orders");
        let orders_id = database
            .create_table(orders.clone(), true, &[("value", "int4 not null")])
            .await
            .unwrap();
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
        let mut pipeline = PipelineBuilder::new(
            database.config.clone(),
            random_pipeline_id(),
            publication_name,
            store.clone(),
            destination.clone(),
        )
        .with_unsupported_source_value_behavior(behavior)
        .build();

        // Register every notification before startup so no transition is
        // missed.
        let orders_copied = store.notify_on_table_sync_complete(orders_id).await;
        let audit_log_copied = store.notify_on_table_sync_complete(audit_log_id).await;
        let orders_ready = store.notify_on_table_state_type(orders_id, TableStateType::Ready).await;
        let audit_log_ready =
            store.notify_on_table_state_type(audit_log_id, TableStateType::Ready).await;

        pipeline.start().await.unwrap();

        // Both tables must be streaming before the bad row arrives, otherwise
        // the error would hit the initial copy, which already isolates it. A
        // synced table only becomes ready once the apply worker sees a change
        // for it.
        orders_copied.notified().await;
        audit_log_copied.notified().await;

        let tables = Self {
            database,
            store,
            destination,
            pipeline,
            orders,
            orders_id,
            audit_log,
            audit_log_id,
        };
        tables.insert_order(1).await;
        tables.insert_audit_log("{}").await;
        orders_ready.notified().await;
        audit_log_ready.notified().await;

        tables
    }

    async fn insert_order(&self, value: i32) {
        self.database
            .run_sql(&format!(
                "insert into {} (value) values ({value})",
                self.orders.as_quoted_identifier()
            ))
            .await
            .unwrap();
    }

    async fn insert_audit_log(&self, payload: &str) {
        self.database
            .run_sql(&format!(
                "insert into {} (payload) values ('{payload}'::jsonb)",
                self.audit_log.as_quoted_identifier()
            ))
            .await
            .unwrap();
    }

    /// Inserts a JSON array nested [`UNSUPPORTED_JSON_DEPTH`] levels deep.
    async fn insert_unsupported_audit_log(&self) {
        let payload =
            format!("{}{}", "[".repeat(UNSUPPORTED_JSON_DEPTH), "]".repeat(UNSUPPORTED_JSON_DEPTH));
        self.insert_audit_log(&payload).await;
    }
}

/// With the default behavior, an unsupported source value stops the pipeline,
/// so no change is skipped.
#[tokio::test(flavor = "multi_thread")]
async fn stop_pipeline_stops_on_unsupported_value() {
    init_test_tracing();
    let tables = StreamingTables::start(UnsupportedSourceValueBehavior::default()).await;

    tables.insert_unsupported_audit_log().await;

    let err = wait_for_pipeline_error(&tables.pipeline).await;
    assert!(
        err.kinds().contains(&ErrorKind::UnsupportedSourceValue),
        "unexpected pipeline error: {err:?}"
    );

    let audit_log_state = tables.store.get_table_state(tables.audit_log_id).await.unwrap();
    assert!(
        matches!(audit_log_state, Some(TableState::Ready)),
        "audit_log must stay ready: {audit_log_state:?}"
    );
}

/// With [`UnsupportedSourceValueBehavior::StopTable`], an unsupported source
/// value during streaming errors only the affected table, like the initial
/// copy already does, and the other tables keep replicating.
#[tokio::test(flavor = "multi_thread")]
async fn stop_table_errors_only_the_affected_table() {
    init_test_tracing();
    let tables = StreamingTables::start(UnsupportedSourceValueBehavior::StopTable).await;
    let audit_log_errored =
        tables.store.notify_on_table_state_type(tables.audit_log_id, TableStateType::Errored).await;

    tables.insert_unsupported_audit_log().await;

    // Bounded so a pipeline that stops instead fails fast, not after the
    // default notification timeout. Racing `Pipeline::wait` would shut the
    // pipeline down when that future is dropped.
    tokio::time::timeout(Duration::from_secs(30), audit_log_errored.notified())
        .await
        .expect("audit_log was not marked errored, the pipeline likely stopped instead");

    let audit_log_state = tables.store.get_table_state(tables.audit_log_id).await.unwrap();
    assert!(
        matches!(
            audit_log_state,
            Some(TableState::Errored { retry_policy: TableRetryPolicy::ManualRetry, .. })
        ),
        "unexpected audit_log state: {audit_log_state:?}"
    );

    // A later change to an unrelated table must still be replicated.
    let orders_insert = tables
        .destination
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, tables.orders_id, 2)])
        .await;
    tables.insert_order(2).await;
    orders_insert.notified().await;

    // A clean shutdown proves the pipeline kept running after the error.
    tables.pipeline.shutdown_and_wait().await.unwrap();

    let events = tables.destination.get_events().await;
    let audit_log_inserts = events
        .iter()
        .filter(|event| {
            event.event_type() == EventType::Insert && event.has_table_id(&tables.audit_log_id)
        })
        .count();
    assert_eq!(audit_log_inserts, 1, "only the row before the undecodable one must be replicated");
}
