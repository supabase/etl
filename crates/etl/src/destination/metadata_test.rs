use super::*;
use crate::schema::PgLsn;

#[test]
fn creating_metadata_contains_only_the_target_schema() {
    let snapshot_id = SnapshotId::initial();
    let replication_mask = ReplicationMask::from_bytes(vec![1]);
    let metadata = DestinationTableMetadata::new_creating(
        "users".to_owned(),
        snapshot_id,
        replication_mask.clone(),
    );

    assert_eq!(
        metadata.table_schema(),
        &DestinationTableSchema::Creating { snapshot_id, replication_mask }
    );
}

#[test]
fn applying_metadata_contains_both_schemas() {
    let snapshot_id = SnapshotId::new(PgLsn::from(20), PgLsn::from(21));
    let replication_mask = ReplicationMask::from_bytes(vec![1, 1, 1]);
    let previous_snapshot_id = SnapshotId::new(PgLsn::from(10), PgLsn::from(11));
    let previous_replication_mask = ReplicationMask::from_bytes(vec![1, 0, 1]);

    let metadata = DestinationTableMetadata::new_applied(
        "users".to_owned(),
        previous_snapshot_id,
        previous_replication_mask.clone(),
    )
    .with_schema_change(snapshot_id, replication_mask.clone())
    .unwrap();

    assert_eq!(
        metadata.table_schema(),
        &DestinationTableSchema::Applying {
            snapshot_id,
            replication_mask,
            previous_snapshot_id,
            previous_replication_mask,
        }
    );
}

#[test]
fn applied_metadata_discards_the_previous_schema() {
    let snapshot_id = SnapshotId::new(PgLsn::from(20), PgLsn::from(21));
    let replication_mask = ReplicationMask::from_bytes(vec![1, 1]);
    let metadata = DestinationTableMetadata::new_applied(
        "users".to_owned(),
        SnapshotId::initial(),
        ReplicationMask::from_bytes(vec![1, 0]),
    )
    .with_schema_change(snapshot_id, replication_mask.clone())
    .unwrap()
    .to_applied();

    assert_eq!(
        metadata.table_schema(),
        &DestinationTableSchema::Applied { snapshot_id, replication_mask }
    );
}

#[test]
fn pending_metadata_cannot_start_another_schema_change() {
    let snapshot_id = SnapshotId::new(PgLsn::from(20), PgLsn::from(21));
    let replication_mask = ReplicationMask::from_bytes(vec![1]);
    let creating_metadata = DestinationTableMetadata::new_creating(
        "users".to_owned(),
        SnapshotId::initial(),
        replication_mask.clone(),
    );
    let error =
        creating_metadata.with_schema_change(snapshot_id, replication_mask.clone()).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidState);

    let applying_metadata = DestinationTableMetadata::new_applied(
        "users".to_owned(),
        SnapshotId::initial(),
        replication_mask.clone(),
    )
    .with_schema_change(snapshot_id, replication_mask.clone())
    .unwrap();
    let error = applying_metadata
        .with_schema_change(SnapshotId::new(PgLsn::from(30), PgLsn::from(31)), replication_mask)
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidState);
}
