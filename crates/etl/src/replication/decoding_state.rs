//! Connection-local per-table decoding state for logical replication workers.

use std::sync::Arc;

use crate::schema::{ReplicatedTableSchema, TableSchema};

/// The latest observed table schema and the last usable row decoder.
///
/// Table DDL can establish both together. Publication DDL advances the
/// snapshot while pgoutput still controls when a new projection takes effect.
#[derive(Debug, Clone)]
pub(crate) struct TableDecodingState {
    table_schema: Arc<TableSchema>,
    last_decoder: Option<ReplicatedTableSchema>,
    projection_captured: bool,
}

impl TableDecodingState {
    /// Wraps a decoder established without a captured table DDL projection.
    pub(crate) fn with_schema(decoder: ReplicatedTableSchema) -> Self {
        Self::with_decoder(decoder, false)
    }

    /// Records a decoder and whether table DDL established its projection.
    pub(crate) fn with_decoder(decoder: ReplicatedTableSchema, projection_captured: bool) -> Self {
        Self {
            table_schema: decoder.shared_table_schema(),
            last_decoder: Some(decoder),
            projection_captured,
        }
    }

    /// Advances the snapshot while retaining the last wire-compatible masks.
    pub(crate) fn with_publication_schema(
        table_schema: Arc<TableSchema>,
        previous: Option<Self>,
    ) -> Self {
        Self {
            table_schema,
            last_decoder: previous.and_then(|state| state.last_decoder),
            projection_captured: false,
        }
    }

    /// Returns the latest observed table snapshot.
    pub(crate) fn table_schema(&self) -> &Arc<TableSchema> {
        &self.table_schema
    }

    /// Returns the last usable decoder, even if its snapshot is older.
    pub(crate) fn last_decoder(&self) -> Option<&ReplicatedTableSchema> {
        self.last_decoder.as_ref()
    }

    /// Returns the decoder once its masks are resolved for the latest snapshot.
    pub(crate) fn current_decoder(&self) -> Option<&ReplicatedTableSchema> {
        self.last_decoder()
            .filter(|decoder| decoder.inner().snapshot_id == self.table_schema.snapshot_id)
    }

    /// Returns the current decoder if table DDL established its projection.
    pub(crate) fn captured_decoder(&self) -> Option<&ReplicatedTableSchema> {
        self.current_decoder().filter(|_| self.projection_captured)
    }
}
