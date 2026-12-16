//! Synchronization barriers for initial copy and streamed changes.

use etl::{
    config::PgConnectionConfig,
    destination::PipelineDestination,
    event::EventType,
    pipeline::{Pipeline, PipelineId},
    schema::TableId,
    test_utils::{
        event::EventCondition, notify::TimedNotify, pipeline::create_pipeline, store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
    },
};

/// Register every table barrier before starting the pipeline so even a fast
/// copy of an empty table cannot race the test.
pub(crate) async fn start_synced_pipeline<D: PipelineDestination>(
    config: &PgConnectionConfig,
    pipeline_id: impl Into<PipelineId>,
    publication: impl Into<String>,
    store: TestStore,
    destination: D,
    tables: &[TableId],
) -> Pipeline<TestStore, D> {
    let mut copied = Vec::with_capacity(tables.len());
    for &table in tables {
        copied.push(store.notify_on_table_sync_complete(table).await);
    }

    let mut pipeline = create_pipeline(config, pipeline_id, publication.into(), store, destination);
    pipeline.start().await.unwrap();

    for notification in copied {
        notification.notified().await;
    }

    pipeline
}

/// Register before the DDL and the insert that makes PostgreSQL send the
/// updated relation.
pub(crate) async fn notify_on_relation_and_insert<D>(
    destination: &TestDestinationWrapper<D>,
    table_id: TableId,
) -> TimedNotify {
    destination
        .wait_for_events(vec![
            EventCondition::TableCount(EventType::Relation, table_id, 1),
            EventCondition::TableCount(EventType::Insert, table_id, 1),
        ])
        .await
}

/// Two-table inputs for copy, restart and truncate tests.
#[cfg(any(feature = "ducklake", all(feature = "bigquery", feature = "test-utils")))]
pub(crate) mod users_and_orders {
    use std::ops::RangeInclusive;

    use etl::{
        event::EventType,
        test_utils::{
            event::EventCondition,
            notify::TimedNotify,
            test_destination_wrapper::TestDestinationWrapper,
            test_schema::{TestDatabaseSchema, insert_mock_data},
        },
    };
    use etl_postgres::tokio::test_utils::PgDatabase;
    use tokio_postgres::Client;

    pub(crate) async fn insert(
        database: &mut PgDatabase<Client>,
        schema: &TestDatabaseSchema,
        range: RangeInclusive<usize>,
    ) {
        insert_mock_data(
            database,
            &schema.users_schema().name,
            &schema.orders_schema().name,
            range,
            false,
        )
        .await;
    }

    /// The count is cumulative per table, including inserts before a truncate.
    pub(crate) async fn notify_on_inserts<D>(
        destination: &TestDestinationWrapper<D>,
        schema: &TestDatabaseSchema,
        count: u64,
    ) -> TimedNotify {
        destination
            .wait_for_events(vec![
                EventCondition::TableCount(EventType::Insert, schema.users_schema().id, count),
                EventCondition::TableCount(EventType::Insert, schema.orders_schema().id, count),
            ])
            .await
    }
}
