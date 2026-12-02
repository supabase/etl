use super::*;

/// Creates the `M:M` representation produced by the legacy-data migration.
fn migrated_snapshot_id(lsn: PgLsn) -> SnapshotId {
    SnapshotId::new(lsn, lsn)
}

#[test]
fn snapshot_id_orders_by_commit_then_message_lsn() {
    let committed_first = SnapshotId::new(PgLsn::from(200), PgLsn::from(150));
    let committed_second_first_message = SnapshotId::new(PgLsn::from(400), PgLsn::from(100));
    let committed_second_second_message = SnapshotId::new(PgLsn::from(400), PgLsn::from(175));

    assert!(SnapshotId::initial() < committed_first);
    assert!(committed_first < committed_second_first_message);
    assert!(committed_second_first_message < committed_second_second_message);
}

#[test]
fn snapshot_id_commit_bound_includes_every_message_at_commit_lsn() {
    let commit_lsn = PgLsn::from(400);

    assert!(SnapshotId::new(commit_lsn, PgLsn::from(100)) <= SnapshotId::at_lsn(commit_lsn));
    assert!(SnapshotId::new(commit_lsn, PgLsn::from(300)) <= SnapshotId::at_lsn(commit_lsn));
    assert_eq!(SnapshotId::new(commit_lsn, PgLsn::from(u64::MAX)), SnapshotId::at_lsn(commit_lsn));
    assert!(SnapshotId::new(PgLsn::from(401), PgLsn::from(1)) > SnapshotId::at_lsn(commit_lsn));
    assert_eq!(SnapshotId::at_lsn(PgLsn::from(u64::MAX)), SnapshotId::max());
}

#[test]
fn snapshot_id_progress_bound_excludes_every_message_at_commit_lsn() {
    for frontier in [1, 400, u64::MAX] {
        let bound = SnapshotId::before_lsn(PgLsn::from(frontier));

        assert!(SnapshotId::initial() <= bound);
        assert!(SnapshotId::new(PgLsn::from(frontier - 1), PgLsn::from(u64::MAX)) <= bound);
        for message_lsn in [0, 100, u64::MAX] {
            assert!(SnapshotId::new(PgLsn::from(frontier), PgLsn::from(message_lsn)) > bound);
        }
    }
    assert_eq!(SnapshotId::before_lsn(PgLsn::from(0)), SnapshotId::initial());
}

#[test]
fn migrated_snapshot_preserves_message_lsn_frontier_ordering() {
    let migrated_snapshot = migrated_snapshot_id(PgLsn::from(200));

    assert!(migrated_snapshot > SnapshotId::at_lsn(PgLsn::from(199)));
    assert!(migrated_snapshot <= SnapshotId::at_lsn(PgLsn::from(200)));
    assert!(migrated_snapshot <= SnapshotId::at_lsn(PgLsn::from(201)));
    assert!(migrated_snapshot < SnapshotId::new(PgLsn::from(201), PgLsn::from(150)));
    assert_eq!(migrated_snapshot_id(PgLsn::from(u64::MAX)), SnapshotId::max());
}

#[test]
fn snapshot_id_string_representation_uses_decimal_u64_components() {
    assert_eq!(SnapshotId::initial().to_string(), "0:0");
    assert_eq!(SnapshotId::max().to_string(), "18446744073709551615:18446744073709551615");
    let composite = SnapshotId::new(PgLsn::from(0x1_0000_0000), PgLsn::from(u64::MAX));
    assert_eq!(composite.to_string(), "4294967296:18446744073709551615");
}

#[test]
fn snapshot_id_parses_composite_and_rejects_legacy_strings() {
    let composite = SnapshotId::new(PgLsn::from(0x200), PgLsn::from(0x100));

    assert_eq!(composite.to_string().parse::<SnapshotId>().unwrap(), composite);
    assert_eq!("512:256".parse::<SnapshotId>().unwrap(), composite);
    assert_eq!(
        "18446744073709551615:18446744073709551615".parse::<SnapshotId>().unwrap(),
        SnapshotId::max()
    );
    assert_eq!(
        migrated_snapshot_id(PgLsn::from(0x300)),
        SnapshotId::new(PgLsn::from(0x300), PgLsn::from(0x300))
    );
    assert!("0/300".parse::<SnapshotId>().is_err());
    assert!("0/0".parse::<SnapshotId>().is_err());
    assert!("not-an-lsn".parse::<SnapshotId>().is_err());
    assert!("1:2:3".parse::<SnapshotId>().is_err());
    assert!("18446744073709551616:0".parse::<SnapshotId>().is_err());
    assert!("0:18446744073709551616".parse::<SnapshotId>().is_err());
}
