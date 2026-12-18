use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use tokio_postgres::types::PgLsn;

use crate::{
    destination::DestinationTableMetadata,
    error::EtlResult,
    replication::{WorkerType, state::TableState},
    schema::{SnapshotId, TableId, TableSchema},
    store::{
        CachedStore, DestinationTablesMetadata, SchemaStore, StateStore, TableSchemaSnapshots,
        TableStateLifecycleStore, TableStateOperation, TableStates,
    },
};

/// Unsynchronized in-memory store contents and operations.
///
/// Callers supply the lock, so the test store can check its observers
/// atomically with each update while sharing these semantics.
#[derive(Debug, Default)]
pub(crate) struct MemoryStoreData {
    /// Current state for each table.
    table_states: TableStates,
    /// Stored table schema snapshots.
    table_schemas: TableSchemaSnapshots,
    /// Destination table metadata indexed by table ID.
    destination_tables_metadata: DestinationTablesMetadata,
    /// Replication checkpoints indexed by worker type.
    replication_checkpoints: HashMap<WorkerType, PgLsn>,
}

impl MemoryStoreData {
    /// Returns the current state of a table.
    pub(crate) fn table_state(&self, table_id: TableId) -> Option<TableState> {
        self.table_states.get(&table_id).cloned()
    }

    /// Returns a snapshot of every current table state.
    pub(crate) fn table_states(&self) -> TableStates {
        Arc::clone(&self.table_states)
    }

    /// Sets the current state for each table in the update.
    pub(crate) fn update_table_states(
        &mut self,
        updates: impl IntoIterator<Item = (TableId, TableState)>,
    ) {
        Arc::make_mut(&mut self.table_states).extend(updates);
    }

    /// Returns the persisted checkpoint for a worker.
    pub(crate) fn replication_checkpoint(&self, worker_type: WorkerType) -> Option<PgLsn> {
        self.replication_checkpoints.get(&worker_type).copied()
    }

    /// Stores a checkpoint unless a later one exists and returns the stored
    /// checkpoint.
    pub(crate) fn upsert_replication_checkpoint(
        &mut self,
        worker_type: WorkerType,
        checkpoint_lsn: PgLsn,
    ) -> PgLsn {
        let persisted_checkpoint_lsn =
            self.replication_checkpoints.entry(worker_type).or_insert(checkpoint_lsn);
        *persisted_checkpoint_lsn = (*persisted_checkpoint_lsn).max(checkpoint_lsn);

        *persisted_checkpoint_lsn
    }

    /// Removes the persisted checkpoint for a worker.
    pub(crate) fn delete_replication_checkpoint(&mut self, worker_type: WorkerType) {
        self.replication_checkpoints.remove(&worker_type);
    }

    /// Returns the destination metadata for a table.
    pub(crate) fn destination_table_metadata(
        &self,
        table_id: TableId,
    ) -> Option<DestinationTableMetadata> {
        self.destination_tables_metadata.get(&table_id).cloned()
    }

    /// Stores the destination metadata for a table.
    pub(crate) fn store_destination_table_metadata(
        &mut self,
        table_id: TableId,
        metadata: DestinationTableMetadata,
    ) {
        self.destination_tables_metadata.insert(table_id, metadata);
    }

    /// Returns the newest schema of a table at or before `snapshot_id`.
    pub(crate) fn table_schema(
        &self,
        table_id: TableId,
        snapshot_id: SnapshotId,
    ) -> Option<Arc<TableSchema>> {
        self.table_schemas.get_at_or_before(table_id, snapshot_id)
    }

    /// Returns every stored schema snapshot.
    pub(crate) fn table_schemas(&self) -> Vec<Arc<TableSchema>> {
        self.table_schemas.all()
    }

    /// Stores a schema snapshot and returns the shared stored schema.
    pub(crate) fn store_table_schema(&mut self, table_schema: TableSchema) -> Arc<TableSchema> {
        self.table_schemas.insert(table_schema)
    }

    /// Removes schemas older than each table's retention snapshot and returns
    /// how many were removed.
    pub(crate) fn prune_table_schemas(
        &mut self,
        retention_snapshot_ids: &BTreeMap<TableId, SnapshotId>,
    ) -> u64 {
        self.table_schemas.prune(retention_snapshot_ids)
    }

    /// Applies a table lifecycle operation to every affected store domain.
    pub(crate) fn apply_table_state_operation(&mut self, operation: TableStateOperation) {
        match operation {
            TableStateOperation::PrepareForCopy { table_id }
            | TableStateOperation::Detach { table_id }
            | TableStateOperation::Delete { table_id } => {
                if !matches!(operation, TableStateOperation::PrepareForCopy { .. }) {
                    Arc::make_mut(&mut self.table_states).remove(&table_id);
                }

                if !matches!(operation, TableStateOperation::Detach { .. }) {
                    self.table_schemas.remove_table(table_id);
                    self.destination_tables_metadata.remove(&table_id);
                }
                self.replication_checkpoints.remove(&WorkerType::TableSync { table_id });
            }
            TableStateOperation::ResetForResync => {
                for state in Arc::make_mut(&mut self.table_states).values_mut() {
                    *state = TableState::Init;
                }

                self.replication_checkpoints.remove(&WorkerType::Apply);
            }
        }
    }

    /// Returns the number of stored schema snapshots for a table.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn table_schema_count(&self, table_id: TableId) -> usize {
        self.table_schemas.snapshots_count(table_id)
    }
}

/// In-memory storage for ETL pipeline state and schema information.
///
/// [`MemoryStore`] implements the store traits required by
/// [`crate::store::PipelineStore`], providing a complete storage solution that
/// keeps all data in memory. This is ideal for testing, development, and
/// scenarios where persistence is not required.
///
/// All state information, including table states, schema definitions, and
/// destination table metadata are stored in memory and will be lost on process
/// restart.
#[derive(Debug, Clone, Default)]
pub struct MemoryStore {
    data: Arc<Mutex<MemoryStoreData>>,
}

impl MemoryStore {
    /// Creates a new empty memory store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Locks the store contents; every operation leaves them valid, so
    /// poisoning is ignored.
    fn data(&self) -> MutexGuard<'_, MemoryStoreData> {
        self.data.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl CachedStore for MemoryStore {
    async fn load_cache(&self) -> EtlResult<()> {
        Ok(())
    }
}

impl StateStore for MemoryStore {
    async fn get_table_state(&self, table_id: TableId) -> EtlResult<Option<TableState>> {
        Ok(self.data().table_state(table_id))
    }

    async fn get_table_states(&self) -> EtlResult<TableStates> {
        Ok(self.data().table_states())
    }

    async fn update_table_states(&self, updates: Vec<(TableId, TableState)>) -> EtlResult<()> {
        self.data().update_table_states(updates);

        Ok(())
    }

    async fn get_replication_checkpoint(
        &self,
        worker_type: WorkerType,
    ) -> EtlResult<Option<PgLsn>> {
        Ok(self.data().replication_checkpoint(worker_type))
    }

    async fn upsert_replication_checkpoint(
        &self,
        worker_type: WorkerType,
        checkpoint_lsn: PgLsn,
    ) -> EtlResult<PgLsn> {
        Ok(self.data().upsert_replication_checkpoint(worker_type, checkpoint_lsn))
    }

    async fn delete_replication_checkpoint(&self, worker_type: WorkerType) -> EtlResult<()> {
        self.data().delete_replication_checkpoint(worker_type);

        Ok(())
    }

    async fn get_destination_table_metadata(
        &self,
        table_id: TableId,
    ) -> EtlResult<Option<DestinationTableMetadata>> {
        Ok(self.data().destination_table_metadata(table_id))
    }

    async fn store_destination_table_metadata(
        &self,
        table_id: TableId,
        metadata: DestinationTableMetadata,
    ) -> EtlResult<()> {
        self.data().store_destination_table_metadata(table_id, metadata);

        Ok(())
    }
}

impl SchemaStore for MemoryStore {
    async fn get_table_schema(
        &self,
        table_id: &TableId,
        snapshot_id: SnapshotId,
    ) -> EtlResult<Option<Arc<TableSchema>>> {
        Ok(self.data().table_schema(*table_id, snapshot_id))
    }

    async fn get_table_schemas(&self) -> EtlResult<Vec<Arc<TableSchema>>> {
        Ok(self.data().table_schemas())
    }

    async fn store_table_schema(&self, table_schema: TableSchema) -> EtlResult<Arc<TableSchema>> {
        Ok(self.data().store_table_schema(table_schema))
    }

    async fn prune_table_schemas(
        &self,
        retention_snapshot_ids: BTreeMap<TableId, SnapshotId>,
    ) -> EtlResult<u64> {
        Ok(self.data().prune_table_schemas(&retention_snapshot_ids))
    }
}

impl TableStateLifecycleStore for MemoryStore {
    async fn apply_table_state_operation(&self, operation: TableStateOperation) -> EtlResult<()> {
        self.data().apply_table_state_operation(operation);

        Ok(())
    }
}
