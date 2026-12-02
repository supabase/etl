use std::{fmt, sync::Arc};

use etl_postgres::store::table_state::{StoredTableStateRow, StoredTableStateType};
use serde::{Deserialize, Serialize};
use tokio_postgres::types::PgLsn;

use crate::{
    bail,
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
    replication::state::{TableError, TableRetryPolicy},
    schema::{IdentityMask, ReplicatedTableSchema, ReplicationMask, SnapshotId, TableSchema},
};

/// Compact durable form of `crate::replication::TableDecodingState` stored at
/// `SyncDone`.
///
/// The three fields are serialized together inside
/// `SyncDone.table_decoding_state`. This stores the exact schema snapshot and
/// masks needed to reconstruct `TableDecodingState::WithSchema`, but does not
/// duplicate the full [`TableSchema`], which remains in the schema store. The
/// masks use the same ordered raw bytes stored in destination table metadata;
/// JSON represents those bytes as arrays of `0` and `1` values.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredTableDecodingState {
    /// Exact schema snapshot used by the table-sync decoder.
    #[serde(with = "snapshot_id_serde")]
    snapshot_id: SnapshotId,
    /// Publication-column membership in table-schema order.
    replication_mask: Vec<u8>,
    /// Replica-identity membership in table-schema order.
    identity_mask: Vec<u8>,
}

impl StoredTableDecodingState {
    /// Captures decoding state from a materialized replicated schema.
    fn from_replicated_table_schema(schema: &ReplicatedTableSchema) -> Self {
        Self {
            snapshot_id: schema.inner().snapshot_id,
            replication_mask: schema.replication_mask().to_bytes(),
            identity_mask: schema.identity_mask().to_bytes(),
        }
    }

    /// Returns the exact schema snapshot used by this decoding state.
    pub(crate) fn snapshot_id(&self) -> SnapshotId {
        self.snapshot_id
    }

    /// Materializes and validates this decoding state against its stored
    /// schema.
    pub(crate) fn materialize(
        &self,
        table_schema: Arc<TableSchema>,
        sync_done_lsn: PgLsn,
    ) -> EtlResult<ReplicatedTableSchema> {
        // Exact lookup proves that the snapshot exists, but not that it was
        // reachable by this handover. Durable JSON can also outlive the writer
        // version or be malformed independently, so validate the complete
        // stored representation before rebuilding unchecked mask types.
        let sync_done_snapshot_frontier = SnapshotId::before_lsn(sync_done_lsn);
        if self.snapshot_id > sync_done_snapshot_frontier {
            bail!(
                ErrorKind::InvalidState,
                "Table-schema decoding snapshot is ahead of SyncDone",
                format!(
                    "Table {} decoding snapshot {} exceeds SyncDone LSN {}",
                    table_schema.id, self.snapshot_id, sync_done_lsn
                )
            );
        }

        let column_count = table_schema.column_schemas.len();
        if self.replication_mask.len() != column_count || self.identity_mask.len() != column_count {
            bail!(
                ErrorKind::InvalidState,
                "Table-schema decoding mask width does not match its schema",
                format!(
                    "Table {} snapshot {} has {} columns, replication mask width {}, and identity \
                     mask width {}",
                    table_schema.id,
                    self.snapshot_id,
                    column_count,
                    self.replication_mask.len(),
                    self.identity_mask.len()
                )
            );
        }
        if self.replication_mask.iter().chain(&self.identity_mask).any(|value| *value > 1) {
            bail!(
                ErrorKind::InvalidState,
                "Table-schema decoding state contains a non-binary mask"
            );
        }
        if self
            .replication_mask
            .iter()
            .zip(&self.identity_mask)
            .any(|(replicated, identity)| *identity == 1 && *replicated == 0)
        {
            bail!(
                ErrorKind::InvalidState,
                "Table-schema decoding identity mask is not a subset of its replication mask"
            );
        }

        Ok(ReplicatedTableSchema::from_masks(
            table_schema,
            ReplicationMask::from_bytes(self.replication_mask.clone()),
            IdentityMask::from_bytes(self.identity_mask.clone()),
        ))
    }
}

/// Replication lifecycle state for a source table.
///
/// Table states coordinate initial table copy, catch-up, steady-state
/// streaming, and per-table errors. Some states are durable and stored in the
/// configured [`crate::store::StateStore`], while transitional coordination
/// states are memory-only.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TableState {
    /// Set by the pipeline when it first starts and encounters a table for the
    /// first time.
    Init,
    /// Set by table-sync worker just before starting initial table copy.
    DataSync,
    /// Set by table-sync worker when initial table copy is done.
    FinishedCopy,
    /// Set by table-sync worker when waiting for the apply worker to pause.
    ///
    /// The apply worker checks for `SyncWait` at transaction boundaries and
    /// while idle before reading more WAL. When found, it moves the worker to
    /// `Catchup` and waits for the table-sync worker to reach `SyncDone` or
    /// `Errored`.
    ///
    /// This state is stored in memory only and not persisted to the state
    /// store.
    SyncWait {
        /// The LSN of the snapshot used for the initial table copy.
        ///
        /// This LSN represents the consistent point from which the table sync
        /// worker will start streaming changes. The apply worker will use
        /// `max(this LSN, current_lsn)` when setting the Catchup LSN to ensure
        /// no data loss, following PostgreSQL's pattern.
        #[serde(with = "lsn_serde")]
        lsn: PgLsn,
    },
    /// Set by the apply worker when it is paused. The table-sync worker waits
    /// for the apply worker to set this state after setting the state to
    /// `SyncWait`. A restarted apply loop that finds an active worker already
    /// in `Catchup` must wait for that worker before reading more WAL.
    ///
    /// This state is stored in memory only and not persisted to the state
    /// store.
    Catchup {
        /// The LSN to catch up before shutting down the table sync worker and
        /// handing over streaming to the apply worker.
        #[serde(with = "lsn_serde")]
        lsn: PgLsn,
    },
    /// Set by the table-sync worker when catch-up work is completed and the
    /// table-sync worker has caught up with the apply worker's LSN position.
    ///
    /// The apply worker waits for this state before continuing to process
    /// events for the table.
    SyncDone {
        /// The exclusive LSN up to which the table-sync worker has caught up.
        ///
        /// This LSN is guaranteed to be >= `Catchup.lsn`. A transaction whose
        /// commit record starts here belongs to the apply worker; its schema
        /// changes are not part of the stored handoff decoder.
        #[serde(with = "lsn_serde")]
        lsn: PgLsn,
        /// Compact durable decoding state captured at `SyncDone`.
        ///
        /// `None` is accepted only for compatibility with `SyncDone` rows
        /// written before decoding state was persisted. New rows always store
        /// `Some`, whose type guarantees that the snapshot ID and both masks
        /// are present together. An eventless table may remain in this state
        /// indefinitely so the first future row can restore this exact decoder
        /// without adding another retained-decoder lifecycle state.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        table_decoding_state: Option<StoredTableDecodingState>,
    },
    /// Set by apply worker when it has caught up with the table-sync worker's
    /// catch-up LSN position. Tables with this state have successfully run
    /// their initial table copy and catch-up work and any changes to them will
    /// now be applied by the apply worker only.
    ///
    /// `Ready` no longer retains the [`StoredTableDecodingState`] from
    /// `SyncDone`. Before persisting `Ready`, the apply worker therefore
    /// requires the current connection to have crossed `SyncDone.lsn`, a
    /// durable apply checkpoint at or beyond that boundary, and decoding state
    /// materialized as `WithSchema`. That local state proves this connection
    /// either received a relation or restored the complete `SyncDone` decoder
    /// while handling relation-less DML.
    ///
    /// These conditions protect different attempts. The local decoder protects
    /// only the current connection, which may not receive another relation
    /// message after handover. Restart safety comes from the durable
    /// checkpoint: the next apply worker starts at the later of its
    /// replication-slot position and that checkpoint, so its bootstrap is at or
    /// beyond `SyncDone.lsn`. A fresh pgoutput connection emits relation
    /// metadata before its first row change, allowing it to resolve the newest
    /// stored schema committed strictly before the restart position.
    Ready,
    /// Set by either the table-sync worker or the apply worker when a table
    /// encounters an error during replication. Contains diagnostic information
    /// and retry policy.
    Errored {
        /// Human-readable description of what went wrong.
        reason: String,
        /// Optional suggestion for how to fix the issue.
        solution: Option<String>,
        /// Retry policy specifying how/when to retry.
        retry_policy: TableRetryPolicy,
        /// Original error that triggered the table error state.
        ///
        /// This field is **not persisted** — it is skipped during serialization
        /// and replaced with a generic placeholder on deserialization. Code
        /// that reads states from the state store should not rely on
        /// `source_err` containing the original error; it is only meaningful
        /// for the in-memory lifetime of the state that produced it.
        #[serde(skip, default = "default_source_err")]
        source_err: EtlError,
    },
}

/// Builds a fallback source error when restoring state from storage.
fn default_source_err() -> EtlError {
    etl_error!(ErrorKind::Unknown, "Table replication error restored from state store")
}

impl TableState {
    /// Creates a durable `SyncDone` state from the table-sync decoder.
    ///
    /// The snapshot and both masks form one logical decoding state and are
    /// always stored together for newly written rows.
    pub(crate) fn sync_done(lsn: PgLsn, schema: &ReplicatedTableSchema) -> Self {
        Self::SyncDone {
            lsn,
            table_decoding_state: Some(StoredTableDecodingState::from_replicated_table_schema(
                schema,
            )),
        }
    }

    /// Returns this state's type without associated data.
    pub fn as_type(&self) -> TableStateType {
        self.into()
    }

    /// Returns whether this state represents an errored state.
    pub fn is_errored(&self) -> bool {
        matches!(self, Self::Errored { .. })
    }

    /// Converts this state to the database storage format.
    ///
    /// Returns the state type enum and serialized JSON metadata for persisting
    /// to the state store. Returns an error for in-memory-only states that
    /// cannot be persisted.
    pub fn to_storage_format(&self) -> EtlResult<(StoredTableStateType, serde_json::Value)> {
        let state_type = self.as_type();
        if !state_type.should_store() {
            bail!(
                ErrorKind::InvalidState,
                "In-memory table state cannot be persisted",
                "In-memory table states (SyncWait, Catchup) cannot be saved to state store"
            );
        }

        let state_type = state_type.to_storage_type()?;
        let metadata = serde_json::to_value(self).map_err(|err| {
            etl_error!(
                ErrorKind::SerializationError,
                "Table state serialization failed",
                source: err
            )
        })?;

        Ok((state_type, metadata))
    }

    /// Deserializes a [`TableState`] from a state store row's metadata.
    pub(crate) fn from_state_row(row: StoredTableStateRow) -> EtlResult<Self> {
        let Some(metadata) = row.metadata else {
            bail!(
                ErrorKind::InvalidState,
                "Table state not found",
                "Table state does not exist in metadata column in PostgreSQL"
            );
        };

        serde_json::from_value(metadata).map_err(|err| {
            etl_error!(
                ErrorKind::DeserializationError,
                "Table state deserialization failed",
                format!(
                    "Failed to deserialize table state from metadata column in PostgreSQL: {err}"
                )
            )
        })
    }
}

impl fmt::Display for TableState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Init => write!(f, "init"),
            Self::DataSync => write!(f, "data_sync"),
            Self::FinishedCopy => write!(f, "finished_copy"),
            Self::SyncWait { lsn } => write!(f, "sync_wait({lsn})"),
            Self::Catchup { lsn } => write!(f, "catchup({lsn})"),
            Self::SyncDone { lsn, .. } => write!(f, "sync_done({lsn})"),
            Self::Ready => write!(f, "ready"),
            Self::Errored { .. } => write!(f, "errored"),
        }
    }
}

impl From<TableError> for TableState {
    fn from(value: TableError) -> Self {
        Self::Errored {
            reason: value.reason,
            solution: value.solution,
            retry_policy: value.retry_policy,
            source_err: value.source_err,
        }
    }
}

/// A variant of [`TableState`] that can be used to determine the current state
/// of a table without having to pattern match on the data fields.
#[derive(Debug, Copy, Clone, Eq, PartialEq, Hash)]
pub enum TableStateType {
    /// Table has been discovered but no copy work has started.
    Init,
    /// Table is currently being copied by a table sync worker.
    DataSync,
    /// Initial table copy completed.
    FinishedCopy,
    /// Table sync is waiting for the apply worker to pause.
    SyncWait,
    /// Apply worker is paused while the table sync worker catches up.
    Catchup,
    /// Table sync worker caught up to the handoff LSN.
    SyncDone,
    /// Table is ready for steady-state apply-worker replication.
    Ready,
    /// Table replication is stopped on an error.
    Errored,
}

impl TableStateType {
    /// Returns `true` if the state should be saved into the state store,
    /// `false` otherwise.
    pub fn should_store(&self) -> bool {
        !matches!(self, Self::SyncWait | Self::Catchup)
    }

    /// Returns whether a table with this state is still synchronizing.
    ///
    /// Synchronization includes the handoff to the apply worker, so
    /// [`TableStateType::SyncDone`] remains a syncing state until it
    /// transitions to [`TableStateType::Ready`]. Errored tables are not
    /// actively syncing.
    pub fn is_syncing(&self) -> bool {
        !matches!(self, Self::Ready | Self::Errored)
    }

    /// Returns whether a table has completed its initial table sync.
    ///
    /// Tables in these states keep their existing destination data when the
    /// pipeline restarts. Earlier non-error syncing states restart the table
    /// copy from a fresh snapshot. Errored tables are neither completed nor
    /// automatically recopied.
    ///
    /// [`TableStateType::FinishedCopy`] is deliberately excluded because the
    /// bulk copy completed without a durable catchup handoff, so restart
    /// repeats the copy. [`TableStateType::SyncDone`] is included because
    /// catchup completed durably even though the final transition to
    /// [`TableStateType::Ready`] remains.
    pub fn has_completed_table_sync(&self) -> bool {
        matches!(self, Self::SyncDone | Self::Ready)
    }

    /// Returns `true` if a table with this state would perform the initial
    /// table sync, `false` otherwise.
    pub fn would_perform_table_sync(&self) -> bool {
        !matches!(self, Self::SyncDone | Self::Ready | Self::Errored)
    }

    /// Returns `true` if a table with this state is in error, `false`
    /// otherwise.
    pub fn is_errored(&self) -> bool {
        matches!(self, Self::Errored)
    }

    /// Converts this public state type to its persistent storage enum.
    pub(crate) fn to_storage_type(self) -> EtlResult<StoredTableStateType> {
        match self {
            Self::Init => Ok(StoredTableStateType::Init),
            Self::DataSync => Ok(StoredTableStateType::DataSync),
            Self::FinishedCopy => Ok(StoredTableStateType::FinishedCopy),
            Self::SyncDone => Ok(StoredTableStateType::SyncDone),
            Self::Ready => Ok(StoredTableStateType::Ready),
            Self::Errored => Ok(StoredTableStateType::Errored),
            Self::SyncWait | Self::Catchup => Err(etl_error!(
                ErrorKind::InvalidState,
                "In-memory table state cannot be converted to storage state",
                "In-memory table states (SyncWait, Catchup) cannot be saved to state store"
            )),
        }
    }
}

impl From<TableStateType> for &'static str {
    fn from(value: TableStateType) -> Self {
        match value {
            TableStateType::Init => "init",
            TableStateType::DataSync => "data_sync",
            TableStateType::FinishedCopy => "finished_copy",
            TableStateType::SyncWait => "sync_wait",
            TableStateType::Catchup => "catchup",
            TableStateType::SyncDone => "sync_done",
            TableStateType::Ready => "ready",
            TableStateType::Errored => "errored",
        }
    }
}

impl From<&TableState> for TableStateType {
    fn from(state: &TableState) -> Self {
        match state {
            TableState::Init => Self::Init,
            TableState::DataSync => Self::DataSync,
            TableState::FinishedCopy => Self::FinishedCopy,
            TableState::SyncWait { .. } => Self::SyncWait,
            TableState::Catchup { .. } => Self::Catchup,
            TableState::SyncDone { .. } => Self::SyncDone,
            TableState::Ready => Self::Ready,
            TableState::Errored { .. } => Self::Errored,
        }
    }
}

impl fmt::Display for TableStateType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value: &'static str = (*self).into();
        f.write_str(value)
    }
}

/// Serde serialization helpers for Postgres LSN values.
mod lsn_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use tokio_postgres::types::PgLsn;

    pub(super) fn serialize<S>(lsn: &PgLsn, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        lsn.to_string().serialize(serializer)
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<PgLsn, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        s.parse().map_err(|e| serde::de::Error::custom(format!("{e:?}")))
    }
}

/// Serde helpers for schema snapshot identifiers.
mod snapshot_id_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use crate::schema::SnapshotId;

    pub(super) fn serialize<S>(snapshot_id: &SnapshotId, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        snapshot_id.to_string().serialize(serializer)
    }

    pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<SnapshotId, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        value.parse::<SnapshotId>().map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
#[path = "lifecycle_test.rs"]
mod tests;
