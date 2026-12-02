use std::sync::Arc;

use tokio_postgres::types::{PgLsn, Type};

use super::*;
use crate::{
    event::{DeleteEvent, InsertEvent, TruncateEvent, UpdateEvent},
    schema::{ColumnSchema, ReplicatedTableSchema, TableName, TableSchema},
};

/// Table every test event targets.
const TABLE_ID: TableId = TableId(1);

/// Row shape `(id, note, counter)` keyed by `id`.
#[derive(Debug, PartialEq)]
struct Record {
    /// Primary key.
    id: i64,
    /// Nullable note column.
    note: Option<String>,
    /// Counter column.
    counter: i32,
}

impl FromTableRow for Record {
    type Id = i64;

    fn from_table_row(table_row: &TableRow) -> Option<Self> {
        let [Cell::I64(id), note, Cell::I32(counter)] = table_row.values() else {
            return None;
        };
        let note = match note {
            Cell::Null => None,
            Cell::String(note) => Some(note.clone()),
            _ => return None,
        };

        Some(Self { id: *id, note, counter: *counter })
    }

    fn id(&self) -> Self::Id {
        self.id
    }

    fn id_from_key_row(key_row: &TableRow) -> Option<Self::Id> {
        let [Cell::I64(id)] = key_row.values() else {
            return None;
        };

        Some(*id)
    }
}

/// Returns the `(id, note, counter)` schema with a primary-key identity.
fn schema() -> ReplicatedTableSchema {
    let table_schema = TableSchema::new(
        TABLE_ID,
        TableName::new("public".to_owned(), "t".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("note".to_owned(), Type::TEXT, -1, 2, true),
            ColumnSchema::new("counter".to_owned(), Type::INT4, -1, 3, false),
        ],
    );

    ReplicatedTableSchema::all(Arc::new(table_schema))
}

/// Builds a full row.
fn row(id: i64, note: &str, counter: i32) -> TableRow {
    TableRow::new(vec![Cell::I64(id), Cell::String(note.to_owned()), Cell::I32(counter)])
}

/// Builds an expected materialized entry.
fn record(id: i64, note: &str, counter: i32) -> (i64, Record) {
    (id, Record { id, note: Some(note.to_owned()), counter })
}

/// Builds an insert event.
fn insert(table_row: TableRow) -> Event {
    Event::Insert(InsertEvent {
        commit_lsn: PgLsn::from(1),
        tx_ordinal: 0,
        replicated_table_schema: schema(),
        table_row,
    })
}

/// Builds an update event.
fn update(updated_table_row: UpdatedTableRow, old_table_row: Option<OldTableRow>) -> Event {
    Event::Update(UpdateEvent {
        commit_lsn: PgLsn::from(1),
        tx_ordinal: 0,
        replicated_table_schema: schema(),
        updated_table_row,
        old_table_row,
    })
}

/// Builds a delete event carrying a key row.
fn delete_key(id: i64) -> Event {
    Event::Delete(DeleteEvent {
        commit_lsn: PgLsn::from(1),
        tx_ordinal: 0,
        replicated_table_schema: schema(),
        old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I64(id)]))),
    })
}

/// Builds a truncate event for the test table.
fn truncate() -> Event {
    Event::Truncate(TruncateEvent {
        commit_lsn: PgLsn::from(1),
        tx_ordinal: 0,
        options: 0,
        truncated_tables: vec![schema()],
    })
}

#[test]
fn truncate_clears_copied_and_streamed_rows() {
    let events = [insert(row(2, "b", 0)), truncate(), insert(row(3, "c", 0))];

    let materialized = materialize_events::<Record>(&[row(1, "a", 0)], &events, TABLE_ID).unwrap();

    assert_eq!(materialized, BTreeMap::from([record(3, "c", 0)]));
}

#[test]
fn key_rows_address_deletes_and_key_changes() {
    let events = [
        insert(row(1, "a", 0)),
        insert(row(2, "b", 0)),
        update(
            UpdatedTableRow::Full(row(3, "a", 0)),
            Some(OldTableRow::Key(TableRow::new(vec![Cell::I64(1)]))),
        ),
        delete_key(2),
    ];

    let materialized = materialize_events::<Record>(&[], &events, TABLE_ID).unwrap();

    assert_eq!(materialized, BTreeMap::from([record(3, "a", 0)]));
}

#[test]
fn partial_update_keeps_unchanged_columns_from_stored_row() {
    let partial = PartialTableRow::new(3, TableRow::new(vec![Cell::I64(1), Cell::I32(7)]), vec![1]);
    let events = [insert(row(1, "toasted", 0)), update(UpdatedTableRow::Partial(partial), None)];

    let materialized = materialize_events::<Record>(&[], &events, TABLE_ID).unwrap();

    assert_eq!(materialized, BTreeMap::from([record(1, "toasted", 7)]));
}

#[test]
fn partial_key_change_moves_unchanged_columns_to_new_key() {
    let partial = PartialTableRow::new(3, TableRow::new(vec![Cell::I64(5), Cell::I32(0)]), vec![1]);
    let events = [
        insert(row(1, "toasted", 0)),
        update(
            UpdatedTableRow::Partial(partial),
            Some(OldTableRow::Key(TableRow::new(vec![Cell::I64(1)]))),
        ),
    ];

    let materialized = materialize_events::<Record>(&[], &events, TABLE_ID).unwrap();

    assert_eq!(materialized, BTreeMap::from([record(5, "toasted", 0)]));
}

#[test]
fn partial_update_without_stored_row_is_an_error() {
    let partial = PartialTableRow::new(3, TableRow::new(vec![Cell::I64(1), Cell::I32(7)]), vec![1]);
    let events = [update(UpdatedTableRow::Partial(partial), None)];

    let error = materialize_events::<Record>(&[], &events, TABLE_ID).unwrap_err();

    assert!(matches!(error, MaterializeError::MissingKey { operation: "Update", .. }));
}

/// A re-inserted key would otherwise hide a lost delete.
#[test]
fn insert_of_present_key_is_an_error() {
    let events = [insert(row(1, "a", 0)), insert(row(1, "a", 0))];

    let error = materialize_events::<Record>(&[], &events, TABLE_ID).unwrap_err();

    assert!(matches!(error, MaterializeError::DuplicateKey { .. }));
}

#[test]
fn delete_of_missing_key_is_an_error() {
    let events = [insert(row(1, "a", 0)), delete_key(2)];

    let error = materialize_events::<Record>(&[], &events, TABLE_ID).unwrap_err();

    assert!(matches!(error, MaterializeError::MissingKey { operation: "Delete", .. }));
}

#[test]
fn key_change_onto_present_key_is_an_error() {
    let events = [
        insert(row(1, "a", 0)),
        insert(row(2, "b", 0)),
        update(
            UpdatedTableRow::Full(row(2, "a", 0)),
            Some(OldTableRow::Key(TableRow::new(vec![Cell::I64(1)]))),
        ),
    ];

    let error = materialize_events::<Record>(&[], &events, TABLE_ID).unwrap_err();

    assert!(matches!(error, MaterializeError::DuplicateKey { .. }));
}
