use tokio_postgres::types::{PgLsn, Type};

use super::*;
use crate::schema::{ColumnSchema, TableName};

/// Creates a synthetic composite snapshot ID for tests.
fn test_snapshot_id(commit_lsn: u64, message_lsn: u64) -> SnapshotId {
    SnapshotId::new(PgLsn::from(commit_lsn), PgLsn::from(message_lsn))
}

/// Builds a schema with a snapshot-specific non-key column.
fn test_schema(table_id: TableId, snapshot_id: u64) -> TableSchema {
    test_schema_at(table_id, test_snapshot_id(snapshot_id, snapshot_id))
}

/// Builds a schema at an exact composite snapshot.
fn test_schema_at(table_id: TableId, snapshot_id: SnapshotId) -> TableSchema {
    TableSchema::with_snapshot_id(
        table_id,
        TableName::new("public".to_owned(), format!("table_{table_id}")),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("value".to_owned(), Type::TEXT, -1, 2, true),
        ],
        snapshot_id,
    )
}

#[test]
fn get_at_or_before_returns_newest_eligible_snapshot() {
    let table_id = TableId::new(10);
    let mut snapshots = TableSchemaSnapshots::default();

    snapshots.insert(test_schema(table_id, 100));
    snapshots.insert(test_schema(table_id, 300));

    let schema = snapshots
        .get_at_or_before(table_id, test_snapshot_id(250, 250))
        .expect("schema should exist");
    assert_eq!(schema.snapshot_id, test_snapshot_id(100, 100));

    let schema = snapshots
        .get_at_or_before(table_id, test_snapshot_id(300, 300))
        .expect("schema should exist");
    assert_eq!(schema.snapshot_id, test_snapshot_id(300, 300));

    assert!(snapshots.get_at_or_before(table_id, test_snapshot_id(50, 50)).is_none());
}

#[test]
fn restart_frontier_excludes_schemas_committed_at_the_frontier() {
    let table_id = TableId::new(10);
    let mut snapshots = TableSchemaSnapshots::default();
    let first_snapshot_id = SnapshotId::new(PgLsn::from(300), PgLsn::from(100));
    let second_snapshot_id = SnapshotId::new(PgLsn::from(300), PgLsn::from(200));
    let next_commit_snapshot_id = SnapshotId::new(PgLsn::from(500), PgLsn::from(150));

    snapshots.insert(test_schema(table_id, 0));
    snapshots.insert(test_schema_at(table_id, first_snapshot_id));
    snapshots.insert(test_schema_at(table_id, second_snapshot_id));
    snapshots.insert(test_schema_at(table_id, next_commit_snapshot_id));
    snapshots.insert(test_schema_at(table_id, SnapshotId::max()));

    // A preceding transaction's end can equal the next transaction's commit
    // LSN. Every schema in that next transaction must remain excluded.
    for (frontier, expected) in [
        (0, SnapshotId::initial()),
        (200, SnapshotId::initial()),
        (300, SnapshotId::initial()),
        (301, second_snapshot_id),
        (499, second_snapshot_id),
        (500, second_snapshot_id),
        (501, next_commit_snapshot_id),
        (u64::MAX, next_commit_snapshot_id),
    ] {
        let schema = snapshots
            .get_at_or_before(table_id, SnapshotId::before_lsn(PgLsn::from(frontier)))
            .unwrap();
        assert_eq!(schema.snapshot_id, expected, "frontier {frontier}");
    }
}

#[test]
fn prune_preserves_retained_snapshot_and_newer_versions() {
    let table_id = TableId::new(10);
    let other_table_id = TableId::new(20);
    let untouched_table_id = TableId::new(30);
    let mut snapshots = TableSchemaSnapshots::default();

    for snapshot_id in [0, 100, 200, 300] {
        snapshots.insert(test_schema(table_id, snapshot_id));
    }
    for snapshot_id in [0, 150] {
        snapshots.insert(test_schema(other_table_id, snapshot_id));
    }
    snapshots.insert(test_schema(untouched_table_id, 0));

    let removed = snapshots.prune(&BTreeMap::from([
        (table_id, test_snapshot_id(250, 250)),
        (other_table_id, SnapshotId::at_lsn(PgLsn::from(150))),
    ]));

    assert_eq!(removed, 3);
    assert!(snapshots.get_at_or_before(table_id, test_snapshot_id(100, 100)).is_none());
    assert_eq!(
        snapshots
            .get_at_or_before(table_id, test_snapshot_id(250, 250))
            .expect("schema should exist")
            .snapshot_id,
        test_snapshot_id(200, 200)
    );
    assert_eq!(
        snapshots
            .get_at_or_before(table_id, test_snapshot_id(400, 400))
            .expect("schema should exist")
            .snapshot_id,
        test_snapshot_id(300, 300)
    );
    assert_eq!(snapshots.snapshots_count(other_table_id), 1);
    assert_eq!(snapshots.snapshots_count(untouched_table_id), 1);
}

#[test]
fn prune_skips_table_when_no_snapshot_is_before_retention() {
    let table_id = TableId::new(10);
    let mut snapshots = TableSchemaSnapshots::default();

    snapshots.insert(test_schema(table_id, 200));

    let removed = snapshots.prune(&BTreeMap::from([(table_id, test_snapshot_id(100, 100))]));

    assert_eq!(removed, 0);
    assert_eq!(snapshots.snapshots_count(table_id), 1);
}

#[test]
fn prune_exact_boundary_preserves_earlier_message_in_same_commit() {
    let table_id = TableId::new(10);
    let mut snapshots = TableSchemaSnapshots::default();
    let first_snapshot_id = SnapshotId::new(PgLsn::from(300), PgLsn::from(100));
    let second_snapshot_id = SnapshotId::new(PgLsn::from(300), PgLsn::from(200));

    snapshots.insert(test_schema(table_id, 0));
    snapshots.insert(test_schema_at(table_id, first_snapshot_id));
    snapshots.insert(test_schema_at(table_id, second_snapshot_id));

    let removed = snapshots.prune(&BTreeMap::from([(table_id, first_snapshot_id)]));

    assert_eq!(removed, 1);
    assert_eq!(snapshots.snapshots_count(table_id), 2);
    assert_eq!(
        snapshots
            .get_at_or_before(table_id, first_snapshot_id)
            .expect("destination snapshot should remain")
            .snapshot_id,
        first_snapshot_id
    );
    assert_eq!(
        snapshots
            .get_at_or_before(table_id, SnapshotId::at_lsn(PgLsn::from(300)))
            .expect("later same-commit snapshot should remain")
            .snapshot_id,
        second_snapshot_id
    );
}

#[test]
fn prune_exclusive_frontier_preserves_replayed_transaction_schemas() {
    let table_id = TableId::new(10);
    let mut snapshots = TableSchemaSnapshots::default();
    let predecessor = test_snapshot_id(200, 100);
    let first_message = test_snapshot_id(300, 150);
    let second_message = test_snapshot_id(300, 250);
    let later_transaction = test_snapshot_id(400, 50);

    for snapshot_id in
        [SnapshotId::initial(), predecessor, first_message, second_message, later_transaction]
    {
        snapshots.insert(test_schema_at(table_id, snapshot_id));
    }

    // Progress at 300 leaves the transaction committed at 300 replayable,
    // including its old-shape rows before either DDL message.
    let removed =
        snapshots.prune(&BTreeMap::from([(table_id, SnapshotId::before_lsn(PgLsn::from(300)))]));
    assert_eq!(removed, 1);
    assert_eq!(snapshots.snapshots_count(table_id), 4);
    for snapshot_id in [predecessor, first_message, second_message, later_transaction] {
        assert_eq!(
            snapshots.get_at_or_before(table_id, snapshot_id).unwrap().snapshot_id,
            snapshot_id
        );
    }

    // Once progress passes the commit, only its final schema and newer
    // versions are needed by this retention boundary.
    let removed =
        snapshots.prune(&BTreeMap::from([(table_id, SnapshotId::before_lsn(PgLsn::from(301)))]));
    assert_eq!(removed, 2);
    assert_eq!(snapshots.snapshots_count(table_id), 2);
    assert!(snapshots.get_at_or_before(table_id, first_message).is_none());
    for snapshot_id in [second_message, later_transaction] {
        assert_eq!(
            snapshots.get_at_or_before(table_id, snapshot_id).unwrap().snapshot_id,
            snapshot_id
        );
    }
}

#[test]
fn prune_zero_boundary_preserves_initial_and_newer_snapshots() {
    let table_id = TableId::new(10);
    let mut snapshots = TableSchemaSnapshots::default();

    snapshots.insert(test_schema_at(table_id, SnapshotId::initial()));
    snapshots.insert(test_schema_at(table_id, test_snapshot_id(2, 2)));

    let removed = snapshots.prune(&BTreeMap::from([(table_id, SnapshotId::initial())]));

    assert_eq!(removed, 0);
    assert_eq!(snapshots.snapshots_count(table_id), 2);
    assert!(snapshots.get_at_or_before(table_id, SnapshotId::initial()).is_some());
}

#[test]
fn prune_is_idempotent_for_repeated_and_out_of_order_boundaries() {
    let table_id = TableId::new(10);
    let mut snapshots = TableSchemaSnapshots::default();

    for snapshot_id in [100, 200, 300] {
        snapshots.insert(test_schema(table_id, snapshot_id));
    }

    let newer_retention = BTreeMap::from([(table_id, SnapshotId::at_lsn(PgLsn::from(350)))]);
    assert_eq!(snapshots.prune(&newer_retention), 2);
    assert_eq!(snapshots.prune(&newer_retention), 0);

    let older_retention = BTreeMap::from([(table_id, SnapshotId::at_lsn(PgLsn::from(250)))]);
    assert_eq!(snapshots.prune(&older_retention), 0);
    assert_eq!(snapshots.snapshots_count(table_id), 1);
    assert_eq!(
        snapshots
            .get_at_or_before(table_id, SnapshotId::max())
            .expect("newest schema should remain")
            .snapshot_id,
        test_snapshot_id(300, 300)
    );
}
