//! Replication events emitted by the ETL pipeline.
//!
//! This module contains transaction, row, truncate, and relation events passed
//! to destinations during streaming replication. Each data-bearing event
//! carries the [`crate::schema::ReplicatedTableSchema`] needed to interpret its
//! row payload.
//!
//! Pgoutput synthesizes transaction framing (`BEGIN`) and metadata
//! (`RELATION`, `TYPE`, `ORIGIN`). `COMMIT`, row changes, `TRUNCATE`, and
//! `MESSAGE` represent decoded WAL events; publication rules can suppress or
//! transform row operations. ETL emits [`RelationEvent`] as a
//! schema barrier derived from protocol metadata and stored schema snapshots.

use std::{fmt, mem::size_of};

use crate::{
    data::{OldTableRow, SizeHint, TableRow, UpdatedTableRow, owned_heap_size_hint},
    schema::{PgLsn, ReplicatedTableSchema, TableId},
};

/// Transaction begin event synthesized by pgoutput.
///
/// Opens the logical envelope of an already-committed transaction in ETL's
/// non-streaming session; it is not a source `BEGIN` WAL record.
#[derive(Debug, Clone, PartialEq)]
pub struct BeginEvent {
    /// Start of the transaction's COMMIT WAL record.
    pub commit_lsn: PgLsn,
    /// Zero-based ordinal of this event within the transaction.
    pub tx_ordinal: u64,
    /// Transaction commit timestamp in microseconds since the Postgres epoch
    /// (2000-01-01 UTC).
    pub timestamp: i64,
    /// Transaction ID for tracking and coordination.
    pub xid: u32,
}

impl BeginEvent {
    /// Returns the event position for this event.
    pub fn event_position(&self) -> EventPosition {
        EventPosition::new(self.commit_lsn, self.tx_ordinal)
    }
}

/// Transaction commit event decoded from a COMMIT WAL record.
#[derive(Debug, Clone, PartialEq)]
pub struct CommitEvent {
    /// Start of the transaction's COMMIT WAL record.
    pub commit_lsn: PgLsn,
    /// Zero-based ordinal of this event within the transaction.
    pub tx_ordinal: u64,
    /// Transaction commit flags from Postgres.
    pub flags: i8,
    /// Exclusive position after the transaction's COMMIT WAL record.
    ///
    /// Completed-transaction progress advances to this LSN after destination
    /// durability. A different transaction whose commit record starts here
    /// remains replayable.
    pub end_lsn: PgLsn,
    /// Transaction commit timestamp in microseconds since the Postgres epoch
    /// (2000-01-01 UTC).
    pub timestamp: i64,
}

impl CommitEvent {
    /// Returns the event position for this event.
    pub fn event_position(&self) -> EventPosition {
        EventPosition::new(self.commit_lsn, self.tx_ordinal)
    }
}

/// Logical row insertion decoded by pgoutput from WAL.
///
/// [`InsertEvent`] represents a new row being added to a table. It contains the
/// complete row data for the inserted source row.
#[derive(Debug)]
#[cfg_attr(any(test, feature = "test-utils"), derive(Clone))]
pub struct InsertEvent {
    /// Start of the transaction's COMMIT WAL record.
    pub commit_lsn: PgLsn,
    /// Zero-based ordinal of this event within the transaction.
    pub tx_ordinal: u64,
    /// The replicated table schema for this event.
    pub replicated_table_schema: ReplicatedTableSchema,
    /// Complete row data for the inserted row.
    pub table_row: TableRow,
}

impl InsertEvent {
    /// Returns the event position for this event.
    pub fn event_position(&self) -> EventPosition {
        EventPosition::new(self.commit_lsn, self.tx_ordinal)
    }
}

/// Logical row update decoded by pgoutput from WAL.
///
/// [`UpdateEvent`] represents an existing row being modified.
///
/// The updated row is the authoritative post-update payload. The old row, when
/// present, is auxiliary context from PostgreSQL's replica identity and may be
/// a full old image or only replica-identity columns.
///
/// A few details matter for consumers:
///
/// - `old_table_row == None` is valid for updates under key-based replica
///   identities when PostgreSQL determines no old-side tuple is needed.
/// - [`OldTableRow::Key`] contains replica-identity columns only. That is not
///   necessarily the source primary key.
/// - [`UpdatedTableRow::Partial`] can occur when PostgreSQL emits
///   `UnchangedToast` for columns ETL cannot reconstruct from the available
///   old-side row image.
#[derive(Debug)]
#[cfg_attr(any(test, feature = "test-utils"), derive(Clone))]
pub struct UpdateEvent {
    /// Start of the transaction's COMMIT WAL record.
    pub commit_lsn: PgLsn,
    /// Zero-based ordinal of this event within the transaction.
    pub tx_ordinal: u64,
    /// The replicated table schema for this event.
    pub replicated_table_schema: ReplicatedTableSchema,
    /// New row data after the update.
    ///
    /// [`UpdatedTableRow::Full`] means ETL knows every replicated column value.
    /// [`UpdatedTableRow::Partial`] means some replicated columns were emitted
    /// by PostgreSQL as `UnchangedToast` and could not be reconstructed safely
    /// from the old-side row image.
    pub updated_table_row: UpdatedTableRow,
    /// Previous row data before the update, when PostgreSQL emitted one.
    ///
    /// For `REPLICA IDENTITY FULL`, this is a full row image. For `DEFAULT`
    /// with a primary key or `USING INDEX`, this may be a key image or may be
    /// absent entirely when PostgreSQL did not need to log an old-side tuple.
    pub old_table_row: Option<OldTableRow>,
}

impl UpdateEvent {
    /// Returns the event position for this event.
    pub fn event_position(&self) -> EventPosition {
        EventPosition::new(self.commit_lsn, self.tx_ordinal)
    }
}

/// Logical row deletion decoded by pgoutput from WAL.
///
/// [`DeleteEvent`] represents a row being removed from a table.
///
/// Unlike updates, deletes carry only old-side data.
/// [`DeleteEvent::old_table_row`] is the payload used to identify the removed
/// source row.
///
/// PostgreSQL pgoutput sends an old-side tuple for every published delete:
/// [`OldTableRow::Full`] for `REPLICA IDENTITY FULL`, otherwise
/// [`OldTableRow::Key`] for key-based replica identity. The field remains
/// optional at the Rust API boundary for malformed or non-pgoutput inputs.
#[derive(Debug)]
#[cfg_attr(any(test, feature = "test-utils"), derive(Clone))]
pub struct DeleteEvent {
    /// Start of the transaction's COMMIT WAL record.
    pub commit_lsn: PgLsn,
    /// Zero-based ordinal of this event within the transaction.
    pub tx_ordinal: u64,
    /// The replicated table schema for this event.
    pub replicated_table_schema: ReplicatedTableSchema,
    /// Old-side payload from the deleted row.
    pub old_table_row: Option<OldTableRow>,
}

impl DeleteEvent {
    /// Returns the event position for this event.
    pub fn event_position(&self) -> EventPosition {
        EventPosition::new(self.commit_lsn, self.tx_ordinal)
    }
}

/// Table truncation decoded by pgoutput from WAL.
///
/// [`TruncateEvent`] represents one or more tables being truncated (all rows
/// deleted). This is a bulk operation that clears entire tables and may affect
/// multiple tables in a single operation when using cascading truncates.
#[derive(Debug)]
#[cfg_attr(any(test, feature = "test-utils"), derive(Clone))]
pub struct TruncateEvent {
    /// Start of the transaction's COMMIT WAL record.
    pub commit_lsn: PgLsn,
    /// Zero-based ordinal of this event within the transaction.
    pub tx_ordinal: u64,
    /// Truncate operation options from Postgres.
    pub options: i8,
    /// List of schemas for tables that were truncated in this operation.
    pub truncated_tables: Vec<ReplicatedTableSchema>,
}

impl TruncateEvent {
    /// Returns the event position for this event.
    pub fn event_position(&self) -> EventPosition {
        EventPosition::new(self.commit_lsn, self.tx_ordinal)
    }
}

/// Schema barrier synthesized by ETL from source schema metadata.
///
/// Carries the schema and column masks for subsequent table events.
///
/// In ETL's non-streaming `pgoutput` session, PostgreSQL sends relation
/// metadata lazily before a published row change or truncate:
///
/// - On first use of a table in a decoding session, including after reconnect.
/// - After invalidation of its relation or publication cache. Table and
///   publication DDL, namespace changes, and maintenance such as `ANALYZE`,
///   `VACUUM`, index creation, or `TRUNCATE` can trigger a resend without
///   changing columns.
///
/// These protocol messages are generated from session-local metadata, not
/// decoded as individual WAL changes, and do not create schema versions. ETL
/// selects the exact pending DDL snapshot or the current decoder snapshot;
/// only bootstrap uses the newest stored snapshot at or before its safe lookup
/// boundary.
///
/// The [`crate::schema::SnapshotId`] starts at `0:0` and advances with ETL's
/// transactional messages for supported table and publication DDL, including
/// no-op commands. Publication column-list changes need a new snapshot to
/// order replication-mask changes even when the full table schema is unchanged.
///
/// Table DDL with captured publication and identity metadata emits this
/// event at the DDL's position even without a row change. A subsequent
/// protocol relation validates the decoder. An equivalent relation need not be
/// emitted again. Publication DDL and older payloads use the pending snapshot
/// and wait for a protocol relation or reuse previous masks before a row.
///
/// Destinations compare the snapshot and replication mask with their applied
/// metadata. An identical pair needs no schema transition. A newer snapshot
/// requires a supported transition: evaluate the projected schema diff and
/// record the new endpoint, even if no physical DDL is needed. An equal
/// snapshot with a different replication mask is ambiguous and must not drive
/// destination DDL.
///
/// PostgreSQL emits relation-message columns in `pg_attribute.attnum` order,
/// skipping unpublished columns, and sends tuple data in that same order. The
/// masks are built by unique column name, so ordering is not needed for mask
/// membership. Applying those masks to ETL's `attnum`-ordered stored table
/// schema creates a [`ReplicatedTableSchema`] whose column order matches the
/// tuple payloads. Event conversion can then decode row values by
/// replicated-column position.
///
/// Relation messages have no durable replay identity, so this event has no
/// LSN or event position and does not consume a transaction ordinal.
#[derive(Debug)]
#[cfg_attr(any(test, feature = "test-utils"), derive(Clone))]
pub struct RelationEvent {
    /// The replicated table schema containing the stable snapshot ID, table
    /// schema, replication mask, and identity mask.
    pub replicated_table_schema: ReplicatedTableSchema,
}

/// Represents a single replication event from Postgres logical replication.
///
/// [`Event`] carries decoded changes, synthesized transaction framing, and
/// derived schema barriers for destinations.
#[derive(Debug)]
#[cfg_attr(any(test, feature = "test-utils"), derive(Clone))]
pub enum Event {
    /// Synthesized start marker for a committed logical transaction.
    Begin(BeginEvent),
    /// Transaction commit decoded from source WAL.
    Commit(CommitEvent),
    /// Row insertion event with new row data.
    Insert(InsertEvent),
    /// Row update event with old and new row data.
    Update(UpdateEvent),
    /// Row deletion event with deleted row data.
    Delete(DeleteEvent),
    /// Table truncation event clearing all rows from tables.
    Truncate(TruncateEvent),
    /// Relation (schema) event notifying about table schema and replication
    /// mask.
    Relation(RelationEvent),
}

impl Event {
    /// Returns the [`EventType`] that corresponds to this event.
    ///
    /// This provides a lightweight way to identify the event type without
    /// pattern matching on the full event structure.
    pub fn event_type(&self) -> EventType {
        self.into()
    }

    /// Returns true if the event is associated with the specified table.
    ///
    /// This method checks whether the event operates on the given table ID.
    /// Transaction control events (Begin/Commit) are not associated with
    /// specific tables and will always return false.
    pub fn has_table_id(&self, table_id: &TableId) -> bool {
        match self {
            Event::Insert(event) => event.replicated_table_schema.id() == *table_id,
            Event::Update(event) => event.replicated_table_schema.id() == *table_id,
            Event::Delete(event) => event.replicated_table_schema.id() == *table_id,
            Event::Truncate(event) => event.truncated_tables.iter().any(|s| s.id() == *table_id),
            Event::Relation(event) => event.replicated_table_schema.id() == *table_id,
            Event::Begin(_) | Event::Commit(_) => false,
        }
    }
}

impl SizeHint for Event {
    fn size_hint(&self) -> usize {
        let owned_heap_bytes = match self {
            Self::Begin(_) | Self::Commit(_) | Self::Relation(_) => 0,
            Self::Insert(event) => owned_heap_size_hint(&event.table_row),
            Self::Update(event) => {
                let old_row_heap_bytes =
                    event.old_table_row.as_ref().map(owned_heap_size_hint).unwrap_or_default();
                owned_heap_size_hint(&event.updated_table_row).saturating_add(old_row_heap_bytes)
            }
            Self::Delete(event) => {
                event.old_table_row.as_ref().map(owned_heap_size_hint).unwrap_or_default()
            }
            Self::Truncate(event) => {
                event.truncated_tables.capacity().saturating_mul(size_of::<ReplicatedTableSchema>())
            }
        };

        size_of::<Self>().saturating_add(owned_heap_bytes)
    }
}

/// Position of a source event in the logical replication stream.
///
/// Identifies a source event by transaction commit position and event ordinal,
/// independent of delivery batch boundaries. Replaying the event retains this
/// position even when size limits or timing put it in a different batch.
/// Initial copy batches instead carry [`crate::destination::TableCopyBatchId`],
/// which identifies work within one snapshot attempt and does not order row
/// versions.
///
/// Positions order by commit LSN first, then transaction-local ordinal. This
/// ordering is meaningful within the same replication stream and replay epoch;
/// it does not establish comparability across unrelated pipelines or epochs.
///
/// Destinations choose their own storage and wire representation instead of
/// relying on a generic string encoding for this domain value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct EventPosition {
    /// Commit LSN identifying transaction order across transactions.
    pub commit_lsn: PgLsn,
    /// Zero-based ordinal identifying position-bearing event order within
    /// the same transaction.
    pub tx_ordinal: u64,
}

impl EventPosition {
    /// Creates a new event position from commit LSN and transaction-local
    /// ordinal.
    pub fn new(commit_lsn: PgLsn, tx_ordinal: u64) -> Self {
        Self { commit_lsn, tx_ordinal }
    }

    /// Returns the canonical packed `u128` form: `commit_lsn` in the high 64
    /// bits, `tx_ordinal` in the low 64 bits. Used by destinations that need a
    /// single totally-ordered numeric key for CDC dedup (e.g. ClickHouse's
    /// `ReplacingMergeTree` version column).
    pub fn as_u128(self) -> u128 {
        (u128::from(u64::from(self.commit_lsn)) << 64) | u128::from(self.tx_ordinal)
    }
}

/// Classification of Postgres replication event types.
///
/// [`EventType`] provides a lightweight enumeration of possible replication
/// events without carrying the associated data. This is useful for filtering,
/// routing, and processing decisions based on event type alone.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum EventType {
    /// Transaction begin marker.
    Begin,
    /// Transaction commit marker.
    Commit,
    /// Row insertion operation.
    Insert,
    /// Row update operation.
    Update,
    /// Row deletion operation.
    Delete,
    /// Table schema definition.
    Relation,
    /// Table truncation operation.
    Truncate,
}

impl fmt::Display for EventType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Begin => write!(f, "Begin"),
            Self::Commit => write!(f, "Commit"),
            Self::Insert => write!(f, "Insert"),
            Self::Update => write!(f, "Update"),
            Self::Delete => write!(f, "Delete"),
            Self::Relation => write!(f, "Relation"),
            Self::Truncate => write!(f, "Truncate"),
        }
    }
}

impl From<&Event> for EventType {
    fn from(event: &Event) -> Self {
        match event {
            Event::Begin(_) => EventType::Begin,
            Event::Commit(_) => EventType::Commit,
            Event::Insert(_) => EventType::Insert,
            Event::Update(_) => EventType::Update,
            Event::Delete(_) => EventType::Delete,
            Event::Truncate(_) => EventType::Truncate,
            Event::Relation(_) => EventType::Relation,
        }
    }
}

impl From<Event> for EventType {
    fn from(event: Event) -> Self {
        (&event).into()
    }
}

#[cfg(kani)]
mod verification;

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio_postgres::types::Type;

    use super::*;
    use crate::{
        data::Cell,
        schema::{ColumnSchema, TableName, TableSchema},
    };

    /// Creates a shared schema that should not be charged to each event.
    fn replicated_schema() -> ReplicatedTableSchema {
        let table_schema = TableSchema::new(
            TableId::new(1),
            TableName::new("public".to_owned(), "users".to_owned()),
            vec![ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1)],
        );

        ReplicatedTableSchema::all(Arc::new(table_schema))
    }

    /// Native ordering and packed CDC versions agree at unsigned boundaries.
    #[test]
    fn event_position_order_matches_packed_cdc_version() {
        let positions = [
            (0, 0),
            (0, 1),
            (0, u64::MAX),
            (1, 0),
            ((1 << 63) - 1, u64::MAX),
            (1 << 63, 0),
            (1 << 63, u64::MAX),
            (u64::MAX, 0),
            (u64::MAX, u64::MAX),
        ]
        .map(|(lsn, ordinal)| EventPosition::new(PgLsn::from(lsn), ordinal));

        for (left_index, left) in positions.iter().enumerate() {
            for (right_index, right) in positions.iter().enumerate() {
                let expected = left_index.cmp(&right_index);

                assert_eq!(left.cmp(right), expected);
                assert_eq!(left.as_u128().cmp(&right.as_u128()), expected);
            }
        }
    }

    #[test]
    fn event_size_hints_count_only_variant_owned_heap() {
        let schema = replicated_schema();
        let mut text = String::with_capacity(257);
        text.push_str("payload");
        let row = TableRow::new(vec![Cell::I64(1), Cell::String(text)]);

        let begin = Event::Begin(BeginEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 0,
            timestamp: 0,
            xid: 1,
        });
        assert_eq!(begin.size_hint(), size_of::<Event>());

        let commit = Event::Commit(CommitEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 1,
            flags: 0,
            end_lsn: PgLsn::from(2),
            timestamp: 0,
        });
        assert_eq!(commit.size_hint(), size_of::<Event>());

        let insert = Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 2,
            replicated_table_schema: schema.clone(),
            table_row: row.clone(),
        });
        let Event::Insert(insert_event) = &insert else {
            unreachable!();
        };
        assert_eq!(
            insert.size_hint(),
            size_of::<Event>() + owned_heap_size_hint(&insert_event.table_row)
        );

        let update = Event::Update(UpdateEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 3,
            replicated_table_schema: schema.clone(),
            updated_table_row: UpdatedTableRow::Full(row.clone()),
            old_table_row: Some(OldTableRow::Key(row)),
        });
        let Event::Update(update_event) = &update else {
            unreachable!();
        };
        let update_heap_bytes = owned_heap_size_hint(&update_event.updated_table_row)
            + update_event.old_table_row.as_ref().map(owned_heap_size_hint).unwrap_or_default();
        assert_eq!(update.size_hint(), size_of::<Event>() + update_heap_bytes);

        let delete_row = TableRow::new(vec![Cell::I64(1), Cell::String("deleted".to_owned())]);
        let delete_row_heap_bytes = owned_heap_size_hint(&delete_row);
        let delete = Event::Delete(DeleteEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 4,
            replicated_table_schema: schema.clone(),
            old_table_row: Some(OldTableRow::Full(delete_row)),
        });
        assert_eq!(delete.size_hint(), size_of::<Event>() + delete_row_heap_bytes);

        let relation = Event::Relation(RelationEvent { replicated_table_schema: schema });
        assert_eq!(relation.size_hint(), size_of::<Event>());

        let truncated_tables = Vec::with_capacity(8);
        let truncated_tables_capacity = truncated_tables.capacity();
        let truncate = Event::Truncate(TruncateEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 5,
            options: 0,
            truncated_tables,
        });
        assert_eq!(
            truncate.size_hint(),
            size_of::<Event>() + truncated_tables_capacity * size_of::<ReplicatedTableSchema>()
        );
    }
}
