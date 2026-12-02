use std::sync::Arc;

use etl::{
    destination::DestinationTableMetadata,
    error::ErrorKind,
    schema::{
        ColumnSchema, PgLsn, ReplicatedTableSchema, ReplicationMask, SnapshotId, TableId,
        TableName, TableSchema, Type,
    },
};

use crate::recovery::{
    ensure_destination_schema_matches_metadata, ensure_relation_schema_transition,
};

/// Creates a synthetic composite snapshot ID for tests.
fn test_snapshot_id(commit_lsn: u64, message_lsn: u64) -> SnapshotId {
    SnapshotId::new(PgLsn::from(commit_lsn), PgLsn::from(message_lsn))
}

#[test]
fn relation_schema_transition_accepts_identical_or_newer_state() {
    let table_id = TableId::new(7);
    let applied_snapshot_id = test_snapshot_id(200_u64, 200_u64);
    let applied_mask = ReplicationMask::from_bytes(vec![1, 1, 0]);

    ensure_relation_schema_transition(
        "Test",
        table_id,
        applied_snapshot_id,
        &applied_mask,
        applied_snapshot_id,
        &applied_mask,
    )
    .unwrap();
    ensure_relation_schema_transition(
        "Test",
        table_id,
        applied_snapshot_id,
        &applied_mask,
        test_snapshot_id(300_u64, 300_u64),
        &ReplicationMask::from_bytes(vec![1, 0, 1]),
    )
    .unwrap();
}

#[test]
fn relation_schema_transition_rejects_older_snapshot() {
    let table_id = TableId::new(7);
    let applied_snapshot_id = test_snapshot_id(200_u64, 200_u64);
    let applied_mask = ReplicationMask::from_bytes(vec![1, 1, 0]);
    let older_error = ensure_relation_schema_transition(
        "Test",
        table_id,
        applied_snapshot_id,
        &applied_mask,
        test_snapshot_id(100_u64, 100_u64),
        &applied_mask,
    )
    .unwrap_err();
    assert_eq!(older_error.kind(), ErrorKind::DestinationSchemaRewind);
}

#[test]
fn relation_schema_transition_rejects_different_mask_at_equal_snapshot() {
    let table_id = TableId::new(7);
    let applied_snapshot_id = test_snapshot_id(200_u64, 200_u64);
    let applied_mask = ReplicationMask::from_bytes(vec![1, 1, 0]);
    let ambiguous_error = ensure_relation_schema_transition(
        "Test",
        table_id,
        applied_snapshot_id,
        &applied_mask,
        applied_snapshot_id,
        &ReplicationMask::from_bytes(vec![1, 0, 1]),
    )
    .unwrap_err();
    assert_eq!(ambiguous_error.kind(), ErrorKind::DestinationSchemaRewind);
}

#[test]
fn destination_schema_match_requires_snapshot_and_replication_mask() {
    let table_id = TableId::new(7);
    let snapshot_id = test_snapshot_id(200_u64, 200_u64);
    let table_schema = Arc::new(TableSchema::with_snapshot_id(
        table_id,
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false)],
        snapshot_id,
    ));
    let schema = ReplicatedTableSchema::all(table_schema);
    let metadata = DestinationTableMetadata::new_applied(
        "users".to_owned(),
        snapshot_id,
        schema.replication_mask().clone(),
    );

    ensure_destination_schema_matches_metadata("Test", table_id, &metadata, &schema).unwrap();

    let different_snapshot = DestinationTableMetadata::new_applied(
        "users".to_owned(),
        test_snapshot_id(300_u64, 300_u64),
        schema.replication_mask().clone(),
    );
    let snapshot_error =
        ensure_destination_schema_matches_metadata("Test", table_id, &different_snapshot, &schema)
            .unwrap_err();
    assert_eq!(snapshot_error.kind(), ErrorKind::DestinationSchemaRewind);

    let different_mask = DestinationTableMetadata::new_applied(
        "users".to_owned(),
        snapshot_id,
        ReplicationMask::from_bytes(vec![0]),
    );
    let mask_error =
        ensure_destination_schema_matches_metadata("Test", table_id, &different_mask, &schema)
            .unwrap_err();
    assert_eq!(mask_error.kind(), ErrorKind::DestinationSchemaRewind);
}
