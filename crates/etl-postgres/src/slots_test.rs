use crate::{
    schema::TableId,
    slots::{
        APPLY_WORKER_PREFIX, EtlReplicationSlot, EtlReplicationSlotError, MAX_PIPELINE_ID_LENGTH,
        MAX_SLOT_NAME_LENGTH, TABLE_SYNC_WORKER_PREFIX, validate_pipeline_id,
    },
};

/// IDs retain their exact contents while fitting PostgreSQL slot syntax.
#[test]
fn pipeline_id_validation_preserves_supported_strings() {
    for id in ["1", "00150", "03dg2o5teb2eucxr9ggh3uie6", "_", "_a", "a_"] {
        validate_pipeline_id(id).unwrap();
    }
    for id in ["", "A", "pipeline-example", "a.b", "a/b", "a b", "a\0b", "é"] {
        validate_pipeline_id(id).unwrap_err();
    }
}

/// The full table OID fits at the pipeline-ID length boundary.
#[test]
fn pipeline_id_validation_reserves_the_largest_table_oid() {
    let id = "a".repeat(MAX_PIPELINE_ID_LENGTH);
    validate_pipeline_id(&id).unwrap();
    let apply: String = EtlReplicationSlot::for_apply_worker(&id).try_into().unwrap();
    let sync: String =
        EtlReplicationSlot::for_table_sync_worker(&id, TableId::new(u32::MAX)).try_into().unwrap();
    assert!(apply.len() <= MAX_SLOT_NAME_LENGTH);
    assert_eq!(sync.len(), MAX_SLOT_NAME_LENGTH);
    validate_pipeline_id(&(id + "a")).unwrap_err();
}

#[test]
fn apply_worker_slot_name() {
    let pipeline_id = 1;
    let result: String = EtlReplicationSlot::for_apply_worker(pipeline_id).try_into().unwrap();

    assert!(result.starts_with(APPLY_WORKER_PREFIX));
    assert!(result.len() <= MAX_SLOT_NAME_LENGTH);
    assert_eq!(result, "supabase_etl_apply_1");
}

#[test]
fn table_sync_slot_name() {
    let pipeline_id = 1;
    let result: String = EtlReplicationSlot::for_table_sync_worker(pipeline_id, TableId::new(123))
        .try_into()
        .unwrap();

    assert!(result.starts_with(TABLE_SYNC_WORKER_PREFIX));
    assert!(result.len() <= MAX_SLOT_NAME_LENGTH);
    assert_eq!(result, "supabase_etl_table_sync_1_123");
}

#[test]
fn slot_name_length_validation() {
    // Test that normal slot names are within limits Max u64
    let pipeline_id = 9223372036854775807_u64;
    // Max u32
    let result: Result<String, EtlReplicationSlotError> =
        EtlReplicationSlot::for_table_sync_worker(pipeline_id, TableId::new(4294967295)).try_into();
    assert!(result.is_ok());

    let slot_name = result.unwrap();
    assert!(slot_name.len() <= MAX_SLOT_NAME_LENGTH);

    // The longest possible slot name with current prefixes should still be
    // valid
    assert_eq!(slot_name, "supabase_etl_table_sync_9223372036854775807_4294967295");
    assert!(slot_name.len() <= MAX_SLOT_NAME_LENGTH);
}

#[test]
fn apply_sync_slot_prefix() {
    let prefix = EtlReplicationSlot::apply_prefix(42).unwrap();
    assert_eq!(prefix, "supabase_etl_apply_42");
}

#[test]
fn table_sync_slot_prefix() {
    let prefix = EtlReplicationSlot::table_sync_prefix(42).unwrap();
    assert_eq!(prefix, "supabase_etl_table_sync_42_");
}

#[test]
fn parse_apply_slot() {
    let parsed = EtlReplicationSlot::try_from("supabase_etl_apply_13").unwrap();
    assert_eq!(parsed, EtlReplicationSlot::Apply { pipeline_id: "13".to_owned() });
}

#[test]
fn parse_table_sync_slot() {
    let parsed = EtlReplicationSlot::try_from("supabase_etl_table_sync_7_12345").unwrap();
    assert_eq!(
        parsed,
        EtlReplicationSlot::TableSync {
            pipeline_id: "7".to_owned(),
            table_id: TableId::new(12345_u32)
        }
    );
}

#[test]
fn parse_invalid_slot() {
    assert!(EtlReplicationSlot::try_from("unknown_slot").is_err());
    assert!(EtlReplicationSlot::try_from("supabase_etl_apply_").is_err());
    assert!(EtlReplicationSlot::try_from("supabase_etl_table_sync_abc").is_err());
}
