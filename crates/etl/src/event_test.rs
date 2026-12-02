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
