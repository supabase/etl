use std::{collections::HashMap, sync::Arc};

use tokio::sync::Mutex;
use tracing::info;

use crate::{
    data::TableRow,
    destination::{
        Destination, DestinationTableMetadata, DestinationWriteStatus, DropTableForCopyResult,
        TableCopyBatchId, WriteEventsDurability, WriteEventsResult, WriteTableRowsResult,
    },
    error::EtlResult,
    event::Event,
    schema::{ReplicatedTableSchema, TableId},
    store::SharedStateStore,
};

#[derive(Debug)]
struct Inner {
    events: Vec<Event>,
    table_rows: HashMap<TableId, Vec<TableRow>>,
}

/// In-memory destination for testing and development purposes.
///
/// [`MemoryDestination`] stores all replicated data in memory, making it ideal
/// for testing ETL pipelines, debugging replication behavior, and development
/// workflows. All data is held in memory and will be lost when the process
/// terminates.
///
/// Like real destinations (BigQuery), this destination tracks table
/// metadata (snapshot IDs and replication masks) in a state store to mirror
/// destinations that persist table-copy state.
#[derive(Clone)]
pub struct MemoryDestination<S> {
    inner: Arc<Mutex<Inner>>,
    store: S,
}

impl<S> MemoryDestination<S>
where
    S: SharedStateStore,
{
    /// Creates a new memory destination with a state store.
    ///
    /// The state store is used to track table metadata (snapshot IDs and
    /// replication masks), mirroring the behavior of real destinations like
    /// BigQuery.
    pub fn new(store: S) -> Self {
        let inner = Inner { events: Vec::new(), table_rows: HashMap::new() };

        Self { inner: Arc::new(Mutex::new(inner)), store }
    }

    /// Returns a copy of all events stored in this destination.
    ///
    /// This method is useful for testing and verification of pipeline behavior.
    /// It provides access to all replication events that have been written to
    /// this destination since creation or the last clear operation.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn events(&self) -> Vec<Event> {
        let inner = self.inner.lock().await;
        inner.events.clone()
    }

    /// Returns a copy of all table rows stored in this destination.
    ///
    /// This method is useful for testing and verification of pipeline behavior.
    /// It provides access to all table row data that has been written to this
    /// destination, organized by table ID.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn table_rows(&self) -> HashMap<TableId, Vec<TableRow>> {
        let inner = self.inner.lock().await;
        inner.table_rows.clone()
    }

    /// Clears all stored events and table rows.
    ///
    /// This method is useful for resetting the destination state between tests
    /// or during development workflows.
    pub async fn clear(&self) {
        let mut inner = self.inner.lock().await;
        inner.events.clear();
        inner.table_rows.clear();
    }

    /// Stores or advances destination table metadata for a table.
    async fn sync_destination_table_metadata(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
    ) -> EtlResult<()> {
        let table_id = replicated_table_schema.id();
        let existing_metadata = self.store.get_destination_table_metadata(table_id).await?;
        let metadata = match existing_metadata {
            Some(metadata)
                if metadata.snapshot_id() > replicated_table_schema.inner().snapshot_id =>
            {
                return Ok(());
            }
            Some(metadata)
                if metadata.snapshot_id() == replicated_table_schema.inner().snapshot_id
                    && metadata.replication_mask()
                        == replicated_table_schema.replication_mask() =>
            {
                metadata.to_applied()
            }
            Some(metadata) => DestinationTableMetadata::new_applied(
                metadata.table_id().to_owned(),
                replicated_table_schema.inner().snapshot_id,
                replicated_table_schema.replication_mask().clone(),
            ),
            None => Self::build_destination_table_metadata(replicated_table_schema),
        };

        self.store.store_destination_table_metadata(table_id, metadata).await?;

        Ok(())
    }

    /// Builds applied destination table metadata for a memory-backed table.
    fn build_destination_table_metadata(
        replicated_table_schema: &ReplicatedTableSchema,
    ) -> DestinationTableMetadata {
        let table_id = replicated_table_schema.id();
        let snapshot_id = replicated_table_schema.inner().snapshot_id;
        let replication_mask = replicated_table_schema.replication_mask().clone();
        let destination_table_id = format!("memory_{}", table_id.into_inner());

        DestinationTableMetadata::new_applied(destination_table_id, snapshot_id, replication_mask)
    }
}

impl<S> Destination for MemoryDestination<S>
where
    S: SharedStateStore,
{
    fn name() -> &'static str {
        "memory"
    }

    async fn drop_table_for_copy(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        // For table drops, we simulate removing all table rows for a specific
        // table and also the events of that table.
        let mut inner = self.inner.lock().await;

        let table_id = replicated_table_schema.id();
        info!(%table_id, "dropping table for copy");

        inner.table_rows.remove(&table_id);
        inner.events.retain_mut(|event| {
            let has_table_id = event.has_table_id(&table_id);
            if let Event::Truncate(truncate_event) = event
                && has_table_id
            {
                truncate_event.truncated_tables.retain(|s| s.id() != table_id);
                if truncate_event.truncated_tables.is_empty() {
                    return false;
                }

                return true;
            }

            !has_table_id
        });

        async_result.send(Ok(()));

        Ok(())
    }

    async fn write_table_rows(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        _batch_id: Option<TableCopyBatchId>,
        table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        let table_id = replicated_table_schema.id();

        // Store destination table metadata on first write, like real
        // destinations (BigQuery) do.
        self.sync_destination_table_metadata(replicated_table_schema).await?;

        let mut inner = self.inner.lock().await;
        info!(%table_id, row_count = table_rows.len(), "writing table rows");
        // Copies arrive in several batches; append them like a real table.
        // A recopy starts clean only if the table was dropped first.
        inner.table_rows.entry(table_id).or_default().extend(table_rows);

        async_result.send(Ok(DestinationWriteStatus::Durable));

        Ok(())
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        _durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        let mut table_schemas = HashMap::new();
        for event in &events {
            match event {
                Event::Insert(event) => {
                    table_schemas.insert(
                        event.replicated_table_schema.id(),
                        event.replicated_table_schema.clone(),
                    );
                }
                Event::Update(event) => {
                    table_schemas.insert(
                        event.replicated_table_schema.id(),
                        event.replicated_table_schema.clone(),
                    );
                }
                Event::Delete(event) => {
                    table_schemas.insert(
                        event.replicated_table_schema.id(),
                        event.replicated_table_schema.clone(),
                    );
                }
                Event::Relation(event) => {
                    table_schemas.insert(
                        event.replicated_table_schema.id(),
                        event.replicated_table_schema.clone(),
                    );
                }
                Event::Truncate(event) => {
                    for replicated_table_schema in &event.truncated_tables {
                        table_schemas
                            .insert(replicated_table_schema.id(), replicated_table_schema.clone());
                    }
                }
                Event::Begin(_) | Event::Commit(_) => {}
            }
        }

        for replicated_table_schema in table_schemas.into_values() {
            self.sync_destination_table_metadata(&replicated_table_schema).await?;
        }

        let mut inner = self.inner.lock().await;
        info!(event_count = events.len(), "writing events");
        inner.events.extend(events);

        async_result.send(Ok(DestinationWriteStatus::Durable));

        Ok(())
    }
}
