//! A one-table pipeline fixture for schema and feedback tests. It starts
//! with an empty source and waits for initial synchronization before
//! returning control to the test.

use etl::{
    pipeline::{Pipeline, PipelineId},
    schema::{TableId, TableName},
    test_utils::{
        database::{spawn_source_database, test_table_name},
        memory_destination::MemoryDestination,
        pipeline::{create_pipeline, random_pipeline_id},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
    },
};
use etl_postgres::tokio::test_utils::PgDatabase;
use rand::random;
use tokio_postgres::Client;

type TestDestination = TestDestinationWrapper<MemoryDestination<TestStore>>;

/// A running pipeline, its source table, and the fixtures used to observe it.
pub(crate) struct SyncedPipeline {
    pub(crate) table_name: TableName,
    pub(crate) table_id: TableId,
    pub(crate) store: TestStore,
    pub(crate) destination: TestDestination,
    pub(crate) pipeline: Pipeline<TestStore, TestDestination>,
    pub(crate) pipeline_id: PipelineId,
    pub(crate) publication: String,
    /// Owns the source database and drops after the pipeline.
    pub(crate) database: PgDatabase<Client>,
}

impl SyncedPipeline {
    /// Starts replicating an empty table and waits for initial table
    /// synchronization.
    ///
    /// # Panics
    ///
    /// Panics if fixture setup, pipeline startup, or table synchronization
    /// fails.
    pub(crate) async fn start(table_suffix: &str, columns: &[(&str, &str)]) -> Self {
        let database = spawn_source_database().await;
        let table_name = test_table_name(table_suffix);
        let table_id = database.create_table(table_name.clone(), true, columns).await.unwrap();

        let publication = format!("pub_{}", random::<u32>());
        database.create_publication(&publication, std::slice::from_ref(&table_name)).await.unwrap();

        let store = TestStore::new();
        let destination = TestDestinationWrapper::wrap(MemoryDestination::new(store.clone()));
        let pipeline_id: PipelineId = random_pipeline_id().into();
        let mut pipeline = create_pipeline(
            &database.config,
            pipeline_id.clone(),
            publication.clone(),
            store.clone(),
            destination.clone(),
        );

        let sync_complete = store.notify_on_table_sync_complete(table_id).await;

        pipeline.start().await.unwrap();

        sync_complete.notified().await;

        Self {
            table_name,
            table_id,
            store,
            destination,
            pipeline,
            pipeline_id,
            publication,
            database,
        }
    }
}
