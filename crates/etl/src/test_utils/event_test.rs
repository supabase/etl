use super::*;
use crate::{event::BeginEvent, schema::PgLsn};

#[test]
fn event_conditions_use_exact_counts() {
    let begin = Event::Begin(BeginEvent {
        commit_lsn: PgLsn::from(1),
        tx_ordinal: 0,
        timestamp: 0,
        xid: 1,
    });
    let events = vec![begin.clone(), begin];

    assert!(check_event_conditions(&events, &[EventCondition::AnyCount(EventType::Begin, 2)]));
    assert!(!check_event_conditions(&events, &[EventCondition::AnyCount(EventType::Begin, 1)]));
    assert!(!check_event_conditions(&events, &[EventCondition::AnyCount(EventType::Begin, 3)]));
}

#[test]
fn all_event_conditions_treat_copied_rows_as_inserts() {
    let table_id = TableId::new(1);
    let table_rows =
        HashMap::from([(table_id, vec![TableRow::new(Vec::new()), TableRow::new(Vec::new())])]);

    assert!(check_all_event_conditions(
        &[],
        &table_rows,
        &[
            EventCondition::AnyCount(EventType::Insert, 2),
            EventCondition::TableCount(EventType::Insert, table_id, 2),
        ],
    ));
    assert!(!check_all_event_conditions(
        &[],
        &table_rows,
        &[EventCondition::TableCount(EventType::Insert, table_id, 1)],
    ));
    assert!(!check_event_conditions(
        &[],
        &[EventCondition::TableCount(EventType::Insert, table_id, 1)],
    ));
}
