use std::{collections::HashMap, slice, sync::Arc};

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

/// Records copied rows and change events separately for pipeline tests.
/// Only the destination table metadata is written to the supplied store.
#[derive(Clone)]
pub struct MemoryDestination<S> {
    inner: Arc<Mutex<Inner>>,
    store: S,
}

impl<S> MemoryDestination<S>
where
    S: SharedStateStore,
{
    /// Creates an empty destination backed by the given metadata store.
    pub fn new(store: S) -> Self {
        let inner = Inner { events: Vec::new(), table_rows: HashMap::new() };

        Self { inner: Arc::new(Mutex::new(inner)), store }
    }

    /// Returns all events written since creation or the last clear.
    pub async fn events(&self) -> Vec<Event> {
        let inner = self.inner.lock().await;
        inner.events.clone()
    }

    /// Returns copied rows grouped by source table.
    pub async fn table_rows(&self) -> HashMap<TableId, Vec<TableRow>> {
        let inner = self.inner.lock().await;
        inner.table_rows.clone()
    }

    /// Clears recorded rows and events, keeping table metadata intact.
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
        let destination_id = match self.store.get_destination_table_metadata(table_id).await? {
            Some(metadata) => metadata.table_id().to_owned(),
            None => format!("memory_{}", table_id.into_inner()),
        };
        let metadata = DestinationTableMetadata::new_applied(
            destination_id,
            replicated_table_schema.inner().snapshot_id,
            replicated_table_schema.replication_mask().clone(),
        );

        self.store.store_destination_table_metadata(table_id, metadata).await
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

        self.sync_destination_table_metadata(replicated_table_schema).await?;

        let mut inner = self.inner.lock().await;
        info!(%table_id, row_count = table_rows.len(), "writing table rows");
        // Only a drop starts the next copy from scratch.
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
        // Persist the last schema seen for each table in the batch.
        let mut table_schemas = HashMap::new();
        for event in &events {
            let schemas = match event {
                Event::Insert(event) => slice::from_ref(&event.replicated_table_schema),
                Event::Update(event) => slice::from_ref(&event.replicated_table_schema),
                Event::Delete(event) => slice::from_ref(&event.replicated_table_schema),
                Event::Relation(event) => slice::from_ref(&event.replicated_table_schema),
                Event::Truncate(event) => event.truncated_tables.as_slice(),
                Event::Begin(_) | Event::Commit(_) => continue,
            };
            for schema in schemas {
                table_schemas.insert(schema.id(), schema);
            }
        }

        for schema in table_schemas.into_values() {
            self.sync_destination_table_metadata(schema).await?;
        }

        let mut inner = self.inner.lock().await;
        info!(event_count = events.len(), "writing events");
        inner.events.extend(events);

        async_result.send(Ok(DestinationWriteStatus::Durable));

        Ok(())
    }
}
