use std::num::NonZeroUsize;

use super::*;
use crate::runtime::MemoryMonitor;

#[test]
fn batch_size_target_divides_global_target_by_registered_batch_slots() {
    let memory_monitor = MemoryMonitor::new_for_test();
    memory_monitor.set_total_memory_bytes_for_test(10_000);
    let governor = BatchMemoryGovernor::new(
        "1".into(),
        memory_monitor,
        0.2,
        NonZeroUsize::new(10_000).unwrap(),
    );
    let _guard = governor.register_batch_slots(4);

    assert_eq!(governor.batch_size_target_bytes(), 500);
}

#[test]
fn batch_size_target_is_stable_across_used_memory_changes() {
    let memory_monitor = MemoryMonitor::new_for_test();
    memory_monitor.set_memory_snapshot_for_test(2_000, 10_000);
    let governor = BatchMemoryGovernor::new(
        "1".into(),
        memory_monitor.clone(),
        0.2,
        NonZeroUsize::new(10_000).unwrap(),
    );
    let revision = memory_monitor.capacity_revision();

    assert_eq!(governor.batch_size_target_bytes(), 2_000);

    memory_monitor.set_memory_snapshot_for_test(9_000, 10_000);
    assert_eq!(memory_monitor.capacity_revision(), revision);
    assert_eq!(governor.batch_size_target_bytes(), 2_000);
}

#[test]
fn batch_size_target_tracks_vertical_memory_limit_changes() {
    let memory_monitor = MemoryMonitor::new_for_test();
    memory_monitor.set_memory_snapshot_for_test(4_000, 10_000);
    let governor = BatchMemoryGovernor::new(
        "1".into(),
        memory_monitor.clone(),
        0.2,
        NonZeroUsize::new(10_000).unwrap(),
    );
    let _guard = governor.register_batch_slots(2);

    assert_eq!(governor.batch_size_target_bytes(), 1_000);

    memory_monitor.set_memory_snapshot_for_test(4_000, 6_000);
    assert_eq!(governor.batch_size_target_bytes(), 600);

    memory_monitor.set_memory_snapshot_for_test(4_000, 4_000);
    assert_eq!(governor.batch_size_target_bytes(), 400);

    memory_monitor.set_memory_snapshot_for_test(4_000, 12_000);
    assert_eq!(governor.batch_size_target_bytes(), 1_200);
}

#[test]
fn shared_target_refreshes_when_batch_slot_count_changes() {
    let memory_monitor = MemoryMonitor::new_for_test();
    memory_monitor.set_memory_snapshot_for_test(0, 10_000);
    let governor = BatchMemoryGovernor::new(
        "1".into(),
        memory_monitor,
        0.2,
        NonZeroUsize::new(10_000).unwrap(),
    );
    let _first_slot = governor.register_batch_slots(1);
    assert_eq!(governor.batch_size_target_bytes(), 2_000);

    let second_slot = governor.register_batch_slots(1);
    assert_eq!(governor.batch_size_target_bytes(), 1_000);

    drop(second_slot);
    assert_eq!(governor.batch_size_target_bytes(), 2_000);
}

#[test]
fn shared_target_refreshes_when_capacity_revision_wraps() {
    let memory_monitor = MemoryMonitor::new_for_test();
    memory_monitor.set_memory_snapshot_for_test(0, 10_000);
    memory_monitor.set_capacity_revision_for_test(u64::MAX);
    let governor = BatchMemoryGovernor::new(
        "1".into(),
        memory_monitor.clone(),
        0.2,
        NonZeroUsize::new(10_000).unwrap(),
    );

    assert_eq!(governor.batch_size_target_bytes(), 2_000);

    memory_monitor.set_memory_snapshot_for_test(4_000, 5_000);

    assert_eq!(memory_monitor.capacity_revision(), 0);
    assert_eq!(governor.batch_size_target_bytes(), 1_000);
}

#[test]
fn target_read_does_not_wait_for_an_update_in_progress() {
    let memory_monitor = MemoryMonitor::new_for_test();
    memory_monitor.set_memory_snapshot_for_test(0, 10_000);
    let governor = BatchMemoryGovernor::new(
        "1".into(),
        memory_monitor.clone(),
        0.2,
        NonZeroUsize::new(10_000).unwrap(),
    );

    let update_guard = governor.state.update_state.lock().unwrap_or_else(PoisonError::into_inner);
    memory_monitor.set_memory_snapshot_for_test(4_000, 5_000);

    // A competing producer keeps using the previous advisory target while
    // another caller owns the short update lock.
    assert_eq!(governor.batch_size_target_bytes(), 2_000);

    drop(update_guard);
    assert_eq!(governor.batch_size_target_bytes(), 1_000);
}

#[test]
fn batch_size_target_is_capped_by_configured_max_bytes() {
    let memory_monitor = MemoryMonitor::new_for_test();
    memory_monitor.set_total_memory_bytes_for_test(10 * 1024 * 1024 * 1024);
    let governor = BatchMemoryGovernor::new(
        "1".into(),
        memory_monitor,
        0.2,
        NonZeroUsize::new(8 * 1024 * 1024).unwrap(),
    );

    assert_eq!(governor.batch_size_target_bytes(), 8 * 1024 * 1024);
}

#[test]
fn batch_size_target_uses_global_target_when_lower_than_configured_max_bytes() {
    let memory_monitor = MemoryMonitor::new_for_test();
    memory_monitor.set_total_memory_bytes_for_test(10_000);
    let governor = BatchMemoryGovernor::new(
        "1".into(),
        memory_monitor,
        0.2,
        NonZeroUsize::new(10_000).unwrap(),
    );

    assert_eq!(governor.batch_size_target_bytes(), 2_000);
}
