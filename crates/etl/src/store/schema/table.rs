use std::{collections::BTreeMap, sync::Arc};

use crate::schema::{SnapshotId, TableId, TableSchema};

/// In-memory index of table schema snapshots grouped by table.
///
/// This type owns the rules for snapshot lookup and cleanup so store
/// implementations do not each reimplement retention behavior.
#[derive(Debug, Default)]
pub(crate) struct TableSchemaSnapshots {
    /// Schema versions keyed first by table and then by snapshot.
    table_schemas: BTreeMap<TableId, BTreeMap<SnapshotId, Arc<TableSchema>>>,
}

impl TableSchemaSnapshots {
    /// Returns the number of stored schema snapshots for a table.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn snapshots_count(&self, table_id: TableId) -> usize {
        self.table_schemas.get(&table_id).map_or(0, BTreeMap::len)
    }

    /// Returns all stored schema snapshots.
    pub(crate) fn all(&self) -> Vec<Arc<TableSchema>> {
        self.table_schemas.values().flat_map(|schemas| schemas.values().map(Arc::clone)).collect()
    }

    /// Returns the newest schema snapshot at or before `snapshot_id`.
    pub(crate) fn get_at_or_before(
        &self,
        table_id: TableId,
        snapshot_id: SnapshotId,
    ) -> Option<Arc<TableSchema>> {
        self.table_schemas
            .get(&table_id)?
            .range(..=snapshot_id)
            .next_back()
            .map(|(_, schema)| Arc::clone(schema))
    }

    /// Inserts or replaces a schema snapshot.
    pub(crate) fn insert(&mut self, table_schema: TableSchema) -> Arc<TableSchema> {
        let table_id = table_schema.id;
        let snapshot_id = table_schema.snapshot_id;
        let table_schema = Arc::new(table_schema);

        self.table_schemas
            .entry(table_id)
            .or_default()
            .insert(snapshot_id, Arc::clone(&table_schema));

        table_schema
    }

    /// Replaces all stored schema snapshots with the supplied values.
    pub(crate) fn replace_all(&mut self, table_schemas: impl IntoIterator<Item = TableSchema>) {
        self.table_schemas.clear();
        for table_schema in table_schemas {
            self.insert(table_schema);
        }
    }

    /// Removes all schema snapshots for a table.
    pub(crate) fn remove_table(&mut self, table_id: TableId) {
        self.table_schemas.remove(&table_id);
    }

    /// Prunes obsolete schema snapshots according to per-table retention
    /// limits.
    ///
    /// For each table, this preserves the newest schema at or before the
    /// retention snapshot and every newer schema. Older schemas are removed.
    pub(crate) fn prune(&mut self, retention_snapshot_ids: &BTreeMap<TableId, SnapshotId>) -> u64 {
        let mut removed_count = 0u64;

        for (table_id, schemas) in &mut self.table_schemas {
            let Some(retention_snapshot_id) = retention_snapshot_ids.get(table_id) else {
                continue;
            };

            // The map is ordered by `(commit_lsn, message_lsn)`, so the last
            // entry at or below the inclusive boundary is the schema active at
            // that point.
            let retained_snapshot_id = schemas
                .range(..=retention_snapshot_id)
                .next_back()
                .map(|(snapshot_id, _)| *snapshot_id);

            let Some(retained_snapshot_id) = retained_snapshot_id else {
                continue;
            };

            // Keep the retained snapshot and every newer snapshot.
            let before_count = schemas.len();
            schemas.retain(|snapshot_id, _| *snapshot_id >= retained_snapshot_id);
            removed_count =
                removed_count.saturating_add(before_count.saturating_sub(schemas.len()) as u64);
        }

        removed_count
    }
}

#[cfg(test)]
#[path = "table_test.rs"]
mod tests;
