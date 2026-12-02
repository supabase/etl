use tokio_postgres::types::PgLsn;

use super::{CreateSlotResult, GetOrCreateSlotResult, GetSlotResult};

#[test]
fn existing_logical_slot_resumes_from_confirmed_flush_lsn() {
    let confirmed_flush_lsn = PgLsn::from(100u64);
    let slot = GetOrCreateSlotResult::GetSlot(GetSlotResult { confirmed_flush_lsn });

    assert_eq!(slot.get_start_lsn(), confirmed_flush_lsn);
}

#[test]
fn new_logical_slot_starts_from_consistent_point() {
    let consistent_point = PgLsn::from(200u64);
    let slot = GetOrCreateSlotResult::CreateSlot(CreateSlotResult { consistent_point });

    assert_eq!(slot.get_start_lsn(), consistent_point);
}
