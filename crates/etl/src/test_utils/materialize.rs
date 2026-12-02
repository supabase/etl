//! Destination-state oracle for replicated table histories.
//!
//! [`materialize_events`] applies copied rows and CDC events the way a keyed
//! destination would, so tests can compare the result with the committed
//! source table. Pass each event once: callers check replays for identity
//! instead of applying them again, which keeps a partial update that finds no
//! stored row a hard error.

use std::{collections::BTreeMap, fmt};

use crate::{
    data::{Cell, OldTableRow, PartialTableRow, TableRow, UpdatedTableRow},
    event::{Event, UpdateEvent},
    schema::TableId,
};

/// Converts a [`TableRow`] into a typed record keyed by its row identity.
pub trait FromTableRow: Sized {
    /// Row identity used to address updates and deletes.
    type Id: Ord + Clone + fmt::Debug;

    /// Converts a full row, returning [`None`] when the row has another shape.
    fn from_table_row(table_row: &TableRow) -> Option<Self>;

    /// Returns the row identity.
    fn id(&self) -> Self::Id;

    /// Extracts the identity from a replica-identity key row.
    fn id_from_key_row(key_row: &TableRow) -> Option<Self::Id>;
}

/// Event payloads that the oracle cannot apply to the materialized table.
#[derive(Debug, thiserror::Error)]
pub enum MaterializeError {
    /// A full row did not convert to the record type.
    #[error("Row {values} did not convert")]
    UnconvertibleRow {
        /// Debug rendering of the row values.
        values: String,
    },
    /// A key row did not yield an identity.
    #[error("Key row {values} did not convert")]
    UnconvertibleKeyRow {
        /// Debug rendering of the key values.
        values: String,
    },
    /// A delete carried no old-side row.
    #[error("Delete carried no old row")]
    DeleteWithoutOldRow,
    /// An insert, or an update to a new key, targeted a key already present.
    #[error("Key {id} is already present")]
    DuplicateKey {
        /// Debug rendering of the key.
        id: String,
    },
    /// An update or delete targeted a key that is not present.
    #[error("{operation} targeted missing key {id}")]
    MissingKey {
        /// Operation that needed the key.
        operation: &'static str,
        /// Debug rendering of the key.
        id: String,
    },
}

/// Returns the identity of a full row.
fn full_row_id<T: FromTableRow>(row: &TableRow) -> Result<T::Id, MaterializeError> {
    T::from_table_row(row)
        .map(|record| record.id())
        .ok_or_else(|| MaterializeError::UnconvertibleRow { values: format!("{:?}", row.values()) })
}

/// Returns the identity carried by an old-side row.
fn old_row_id<T: FromTableRow>(old_row: &OldTableRow) -> Result<T::Id, MaterializeError> {
    match old_row {
        OldTableRow::Full(row) => full_row_id::<T>(row),
        OldTableRow::Key(row) => T::id_from_key_row(row).ok_or_else(|| {
            MaterializeError::UnconvertibleKeyRow { values: format!("{:?}", row.values()) }
        }),
    }
}

/// Fills a partial row's missing columns from `base`.
///
/// Present values fill every index not listed as missing, in order. Without
/// a base, missing columns become [`Cell::Null`]; that is enough to read the
/// row identity because identity columns are never unchanged TOAST.
fn merge_partial_row(base: Option<&TableRow>, partial: &PartialTableRow) -> TableRow {
    let mut present = partial.values().iter();
    let values = (0..partial.total_columns())
        .map(|index| {
            if partial.missing_column_indexes().contains(&index) {
                base.and_then(|base| base.values().get(index)).cloned().unwrap_or(Cell::Null)
            } else {
                present.next().cloned().unwrap_or(Cell::Null)
            }
        })
        .collect();

    TableRow::new(values)
}

/// Returns the key an update modifies: the old-side identity when present,
/// otherwise the new row's own identity.
fn update_old_id<T: FromTableRow>(update: &UpdateEvent) -> Result<T::Id, MaterializeError> {
    if let Some(old_row) = &update.old_table_row {
        return old_row_id::<T>(old_row);
    }

    match &update.updated_table_row {
        UpdatedTableRow::Full(row) => full_row_id::<T>(row),
        UpdatedTableRow::Partial(partial) => full_row_id::<T>(&merge_partial_row(None, partial)),
    }
}

/// Returns a [`MaterializeError::MissingKey`] for `id`.
fn missing_key<I: fmt::Debug>(operation: &'static str, id: &I) -> MaterializeError {
    MaterializeError::MissingKey { operation, id: format!("{id:?}") }
}

/// Materializes copied rows plus CDC events for one table.
///
/// `copied_rows` is the table-copy snapshot. Events then apply in order with
/// strict keyed semantics: an insert needs an absent key; an update needs its
/// old key present and, when the key changes, the new key absent; a partial
/// update keeps unchanged columns from the stored row; a delete needs its key
/// present; a truncate that includes the table clears it. Events for other
/// tables are skipped. Pass each event once, since a replayed event would
/// break these rules.
pub fn materialize_events<T>(
    copied_rows: &[TableRow],
    events: &[Event],
    table_id: TableId,
) -> Result<BTreeMap<T::Id, T>, MaterializeError>
where
    T: FromTableRow,
{
    let mut rows = BTreeMap::<T::Id, TableRow>::new();

    for row in copied_rows {
        let id = full_row_id::<T>(row)?;
        if rows.insert(id.clone(), row.clone()).is_some() {
            return Err(MaterializeError::DuplicateKey { id: format!("{id:?}") });
        }
    }

    for event in events {
        match event {
            Event::Insert(insert) if insert.replicated_table_schema.id() == table_id => {
                let id = full_row_id::<T>(&insert.table_row)?;
                if rows.contains_key(&id) {
                    return Err(MaterializeError::DuplicateKey { id: format!("{id:?}") });
                }
                rows.insert(id, insert.table_row.clone());
            }
            Event::Update(update) if update.replicated_table_schema.id() == table_id => {
                let old_id = update_old_id::<T>(update)?;
                let base = rows.remove(&old_id).ok_or_else(|| missing_key("Update", &old_id))?;
                let new_row = match &update.updated_table_row {
                    UpdatedTableRow::Full(row) => row.clone(),
                    UpdatedTableRow::Partial(partial) => merge_partial_row(Some(&base), partial),
                };
                let new_id = full_row_id::<T>(&new_row)?;
                if rows.contains_key(&new_id) {
                    return Err(MaterializeError::DuplicateKey { id: format!("{new_id:?}") });
                }
                rows.insert(new_id, new_row);
            }
            Event::Delete(delete) if delete.replicated_table_schema.id() == table_id => {
                let old_row =
                    delete.old_table_row.as_ref().ok_or(MaterializeError::DeleteWithoutOldRow)?;
                let id = old_row_id::<T>(old_row)?;
                rows.remove(&id).ok_or_else(|| missing_key("Delete", &id))?;
            }
            Event::Truncate(truncate)
                if truncate.truncated_tables.iter().any(|schema| schema.id() == table_id) =>
            {
                rows.clear();
            }
            _ => {}
        }
    }

    rows.into_iter()
        .map(|(id, row)| {
            T::from_table_row(&row).map(|record| (id, record)).ok_or_else(|| {
                MaterializeError::UnconvertibleRow { values: format!("{:?}", row.values()) }
            })
        })
        .collect()
}

#[cfg(test)]
#[path = "materialize_test.rs"]
mod tests;
