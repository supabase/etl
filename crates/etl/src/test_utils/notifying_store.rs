use std::{
    collections::{BTreeMap, HashMap},
    fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use tokio::sync::{Notify, RwLock};
use tokio_postgres::types::PgLsn;

use crate::{
    destination::DestinationTableMetadata,
    error::{ErrorKind, EtlResult},
    etl_error,
    replication::{
        WorkerType,
        state::{TableState, TableStateType},
    },
    schema::{SnapshotId, TableId, TableSchema},
    store::{
        CachedStore, MemoryStoreData, SchemaStore, StateStore, TableStateLifecycleStore,
        TableStateOperation, TableStates,
    },
    test_utils::notify::TimedNotify,
};

type TableStateTypeCondition = (TableId, TableStateType, Arc<Notify>);
type TableStateCondition = (TableId, Arc<Notify>, Box<dyn Fn(&TableState) -> bool + Send + Sync>);
type TableSchemaCountCondition = (TableId, usize, Arc<Notify>);
type TableSchemaPruneCondition = Arc<Notify>;

/// Store data, observers, and injected failures guarded by one lock.
///
/// Conditions are checked under the same write lock as the update that may
/// satisfy them, so no state transition is missed.
#[derive(Default)]
struct Inner {
    data: MemoryStoreData,
    /// Replaced states retained for assertions in transition order.
    table_state_history: HashMap<TableId, Vec<TableState>>,
    table_state_type_conditions: Vec<TableStateTypeCondition>,
    table_state_conditions: Vec<TableStateCondition>,
    table_schema_count_conditions: Vec<TableSchemaCountCondition>,
    table_schema_prune_conditions: Vec<TableSchemaPruneCondition>,
    table_state_update_rejection: Option<TableStateCondition>,
    checkpoint_deletion_rejection: Option<(WorkerType, Arc<Notify>)>,
}

impl Inner {
    fn check_conditions(&mut self) {
        let table_states = self.data.table_states();
        self.table_state_type_conditions.retain(|(tid, expected_state, notify)| {
            if let Some(state) = table_states.get(tid) {
                let should_retain = *expected_state != state.as_type();
                if !should_retain {
                    notify.notify_one();
                }
                should_retain
            } else {
                true
            }
        });

        self.table_state_conditions.retain(|(tid, notify, condition)| {
            if let Some(state) = table_states.get(tid) {
                let should_retain = !condition(state);
                if !should_retain {
                    notify.notify_one();
                }
                should_retain
            } else {
                true
            }
        });

        self.table_schema_count_conditions.retain(|(tid, expected_count, notify)| {
            let schemas_count = self.data.table_schema_count(*tid);
            let should_retain = schemas_count < *expected_count;
            if !should_retain {
                notify.notify_one();
            }
            should_retain
        });
    }
}

/// In-memory store that supports notifications and injected store failures.
///
/// Store operations use the same data as [`crate::store::MemoryStore`].
///
/// Notifications only observe operations that happen after registration.
/// Register the returned [`TimedNotify`] before starting the producer that is
/// expected to satisfy it.
#[derive(Clone, Default)]
pub struct NotifyingStore {
    inner: Arc<RwLock<Inner>>,
}

impl NotifyingStore {
    /// Creates an empty notifying store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the current table states.
    pub async fn get_table_states(&self) -> TableStates {
        self.inner.read().await.data.table_states()
    }

    /// Returns the previously stored states for one table in update order.
    pub async fn get_table_state_history(&self, table_id: TableId) -> Vec<TableState> {
        self.inner.read().await.table_state_history.get(&table_id).cloned().unwrap_or_default()
    }

    /// Returns the latest schema snapshot stored for each table.
    pub async fn get_latest_table_schemas(&self) -> HashMap<TableId, TableSchema> {
        let inner = self.inner.read().await;

        let mut table_schemas = HashMap::new();
        for schema in inner.data.table_schemas() {
            table_schemas
                .entry(schema.id)
                .and_modify(|current: &mut TableSchema| {
                    if current.snapshot_id < schema.snapshot_id {
                        *current = Arc::as_ref(&schema).clone();
                    }
                })
                .or_insert_with(|| Arc::as_ref(&schema).clone());
        }

        table_schemas
    }

    /// Returns all stored schema snapshots grouped by table.
    pub async fn get_table_schemas(&self) -> HashMap<TableId, Vec<(SnapshotId, TableSchema)>> {
        let inner = self.inner.read().await;

        let mut table_schemas: HashMap<TableId, Vec<_>> = HashMap::new();
        for schema in inner.data.table_schemas() {
            table_schemas
                .entry(schema.id)
                .or_default()
                .push((schema.snapshot_id, Arc::as_ref(&schema).clone()));
        }

        table_schemas
    }

    /// Registers a notification that fires when a future state update reaches
    /// the expected table state type.
    ///
    /// Returns a [`TimedNotify`] that will automatically timeout after the
    /// specified timeout if the expected state is not reached. This prevents
    /// tests from hanging indefinitely.
    pub async fn notify_on_table_state_type(
        &self,
        table_id: TableId,
        expected_state: TableStateType,
    ) -> TimedNotify {
        let notify = Arc::new(Notify::new());
        let mut inner = self.inner.write().await;
        inner.table_state_type_conditions.push((table_id, expected_state, Arc::clone(&notify)));

        TimedNotify::new(notify)
    }

    /// Registers a notification that fires on the next transition to a state
    /// that completes table synchronization.
    ///
    /// This matches both [`TableState::SyncDone`] for copied tables and
    /// [`TableState::Ready`] for tables whose copy was skipped.
    ///
    /// If the table is already in either state, the notification first waits
    /// for an incomplete state. This allows callers to wait for a resync
    /// without an unrelated store update satisfying the previous completion.
    pub async fn notify_on_table_sync_complete(&self, table_id: TableId) -> TimedNotify {
        let notify = Arc::new(Notify::new());
        let mut inner = self.inner.write().await;
        let starts_incomplete = inner
            .data
            .table_states()
            .get(&table_id)
            .is_none_or(|state| !state.as_type().has_completed_table_sync());
        let saw_incomplete = AtomicBool::new(starts_incomplete);

        inner.table_state_conditions.push((
            table_id,
            Arc::clone(&notify),
            Box::new(move |state| {
                if state.as_type().has_completed_table_sync() {
                    saw_incomplete.load(Ordering::Relaxed)
                } else {
                    saw_incomplete.store(true, Ordering::Relaxed);
                    false
                }
            }),
        ));

        TimedNotify::new(notify)
    }

    /// Registers a notification that fires when a future state update matches a
    /// custom condition.
    ///
    /// Returns a [`TimedNotify`] that will automatically timeout after the
    /// specified timeout if the condition is not met. This prevents tests from
    /// hanging indefinitely.
    pub async fn notify_on_table_state<F>(&self, table_id: TableId, condition: F) -> TimedNotify
    where
        F: Fn(&TableState) -> bool + Send + Sync + 'static,
    {
        let notify = Arc::new(Notify::new());
        let mut inner = self.inner.write().await;
        inner.table_state_conditions.push((table_id, Arc::clone(&notify), Box::new(condition)));

        TimedNotify::new(notify)
    }

    /// Registers a notification that fires when a future schema write brings a
    /// table to at least the expected number of stored snapshots.
    ///
    /// Returns a [`TimedNotify`] that will automatically timeout after the
    /// specified timeout if the expected schema count is not reached. This
    /// prevents tests from hanging indefinitely.
    pub async fn notify_on_table_schema_count(
        &self,
        table_id: TableId,
        expected_count: usize,
    ) -> TimedNotify {
        let notify = Arc::new(Notify::new());
        let mut inner = self.inner.write().await;
        inner.table_schema_count_conditions.push((table_id, expected_count, Arc::clone(&notify)));

        TimedNotify::new(notify)
    }

    /// Registers a notification that fires after a future schema prune call.
    pub async fn notify_on_table_schema_prune(&self) -> TimedNotify {
        let notify = Arc::new(Notify::new());
        let mut inner = self.inner.write().await;
        inner.table_schema_prune_conditions.push(Arc::clone(&notify));

        TimedNotify::new(notify)
    }

    /// Rejects the next state update containing a matching state for this
    /// table. The returned notification fires when the update is rejected.
    pub async fn reject_next_table_state_update<F>(
        &self,
        table_id: TableId,
        condition: F,
    ) -> TimedNotify
    where
        F: Fn(&TableState) -> bool + Send + Sync + 'static,
    {
        let rejected = Arc::new(Notify::new());
        self.inner.write().await.table_state_update_rejection =
            Some((table_id, Arc::clone(&rejected), Box::new(condition)));

        TimedNotify::new(rejected)
    }

    /// Rejects the next checkpoint deletion for the specified worker.
    /// The returned notification fires when the deletion is rejected.
    pub async fn reject_next_checkpoint_deletion(&self, worker_type: WorkerType) -> TimedNotify {
        let rejected = Arc::new(Notify::new());
        self.inner.write().await.checkpoint_deletion_rejection =
            Some((worker_type, Arc::clone(&rejected)));

        TimedNotify::new(rejected)
    }

    /// Resets one table to [`TableState::Init`] and clears its state history.
    pub async fn reset_table_state(&self, table_id: TableId) -> EtlResult<()> {
        let mut inner = self.inner.write().await;
        inner.data.update_table_states([(table_id, TableState::Init)]);
        inner.table_state_history.remove(&table_id);
        inner.check_conditions();

        Ok(())
    }
}

impl CachedStore for NotifyingStore {
    async fn load_cache(&self) -> EtlResult<()> {
        Ok(())
    }
}

impl StateStore for NotifyingStore {
    async fn get_table_state(&self, table_id: TableId) -> EtlResult<Option<TableState>> {
        Ok(self.inner.read().await.data.table_state(table_id))
    }

    async fn get_table_states(&self) -> EtlResult<TableStates> {
        Ok(self.get_table_states().await)
    }

    async fn update_table_states(&self, updates: Vec<(TableId, TableState)>) -> EtlResult<()> {
        let mut inner = self.inner.write().await;

        if let Some((_, rejected, _)) =
            inner.table_state_update_rejection.take_if(|(table_id, _, condition)| {
                updates.iter().any(|(id, state)| id == table_id && condition(state))
            })
        {
            rejected.notify_one();
            return Err(etl_error!(
                ErrorKind::SourceQueryFailed,
                "Test rejected table state update"
            ));
        }

        for (table_id, state) in updates {
            if let Some(previous_state) = inner.data.table_state(table_id) {
                inner.table_state_history.entry(table_id).or_default().push(previous_state);
            }

            inner.data.update_table_states([(table_id, state)]);
        }

        inner.check_conditions();

        Ok(())
    }

    async fn get_replication_checkpoint(
        &self,
        worker_type: WorkerType,
    ) -> EtlResult<Option<PgLsn>> {
        Ok(self.inner.read().await.data.replication_checkpoint(worker_type))
    }

    async fn upsert_replication_checkpoint(
        &self,
        worker_type: WorkerType,
        checkpoint_lsn: PgLsn,
    ) -> EtlResult<PgLsn> {
        Ok(self.inner.write().await.data.upsert_replication_checkpoint(worker_type, checkpoint_lsn))
    }

    async fn delete_replication_checkpoint(&self, worker_type: WorkerType) -> EtlResult<()> {
        let mut inner = self.inner.write().await;

        if let Some((_, rejected)) =
            inner.checkpoint_deletion_rejection.take_if(|(worker, _)| *worker == worker_type)
        {
            rejected.notify_one();
            return Err(etl_error!(
                ErrorKind::SourceQueryFailed,
                "Test rejected checkpoint deletion"
            ));
        }

        inner.data.delete_replication_checkpoint(worker_type);

        Ok(())
    }

    async fn get_destination_table_metadata(
        &self,
        table_id: TableId,
    ) -> EtlResult<Option<DestinationTableMetadata>> {
        Ok(self.inner.read().await.data.destination_table_metadata(table_id))
    }

    async fn store_destination_table_metadata(
        &self,
        table_id: TableId,
        metadata: DestinationTableMetadata,
    ) -> EtlResult<()> {
        self.inner.write().await.data.store_destination_table_metadata(table_id, metadata);

        Ok(())
    }
}

impl SchemaStore for NotifyingStore {
    async fn get_table_schema(
        &self,
        table_id: &TableId,
        snapshot_id: SnapshotId,
    ) -> EtlResult<Option<Arc<TableSchema>>> {
        Ok(self.inner.read().await.data.table_schema(*table_id, snapshot_id))
    }

    async fn get_table_schemas(&self) -> EtlResult<Vec<Arc<TableSchema>>> {
        Ok(self.inner.read().await.data.table_schemas())
    }

    async fn store_table_schema(&self, table_schema: TableSchema) -> EtlResult<Arc<TableSchema>> {
        let mut inner = self.inner.write().await;
        let table_schema = inner.data.store_table_schema(table_schema);
        inner.check_conditions();

        Ok(table_schema)
    }

    async fn prune_table_schemas(
        &self,
        retention_snapshot_ids: BTreeMap<TableId, SnapshotId>,
    ) -> EtlResult<u64> {
        let mut inner = self.inner.write().await;
        let removed_count = inner.data.prune_table_schemas(&retention_snapshot_ids);

        if removed_count > 0 {
            for notify in std::mem::take(&mut inner.table_schema_prune_conditions) {
                notify.notify_one();
            }
        }

        Ok(removed_count)
    }
}

impl TableStateLifecycleStore for NotifyingStore {
    async fn apply_table_state_operation(&self, operation: TableStateOperation) -> EtlResult<()> {
        let mut inner = self.inner.write().await;

        match operation {
            TableStateOperation::ResetForResync => {
                for (&table_id, state) in inner.data.table_states().iter() {
                    inner.table_state_history.entry(table_id).or_default().push(state.clone());
                }
            }
            TableStateOperation::Delete { table_id } => {
                inner.table_state_history.remove(&table_id);
            }
            TableStateOperation::PrepareForCopy { .. } => {}
        }

        inner.data.apply_table_state_operation(operation);
        inner.check_conditions();

        Ok(())
    }
}

impl fmt::Debug for NotifyingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NotifyingStore").finish()
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::FutureExt;

    use super::*;

    #[tokio::test]
    async fn table_sync_completion_waits_for_resync_when_already_complete() {
        let store = NotifyingStore::new();
        let table_id = TableId::new(1);
        store.update_table_state(table_id, TableState::Ready).await.unwrap();

        let sync_complete = store.notify_on_table_sync_complete(table_id).await;

        // Repeating the completed state must not satisfy a wait for the next
        // synchronization.
        store.update_table_state(table_id, TableState::Ready).await.unwrap();
        assert!(sync_complete.inner().notified().now_or_never().is_none());
        assert_eq!(store.get_table_state_history(table_id).await, [TableState::Ready]);

        store.reset_table_state(table_id).await.unwrap();
        store.update_table_state(table_id, TableState::Ready).await.unwrap();

        sync_complete.wait_for(Duration::from_secs(1)).notified().await;
        assert_eq!(store.get_table_state_history(table_id).await, [TableState::Init]);
    }
}
