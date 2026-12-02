use std::num::NonZeroU16;

use super::{
    MAX_CTID_COPY_PARTITIONS, TableCopyAttempt, partitions_for_table_weight,
    target_ctid_partition_count,
};
use crate::destination::{TableCopyAttemptId, TableCopyBatchId};

#[test]
fn table_copy_batch_ids_distinguish_sequences_and_attempts() {
    let first_attempt = TableCopyAttemptId::from_u128(1);
    let first_generator = TableCopyAttempt::new(first_attempt);

    assert_eq!(first_generator.next_batch_id().unwrap(), TableCopyBatchId::new(first_attempt, 0));
    assert_eq!(first_generator.next_batch_id().unwrap(), TableCopyBatchId::new(first_attempt, 1));

    let second_attempt = TableCopyAttemptId::from_u128(2);
    let second_generator = TableCopyAttempt::new(second_attempt);
    assert_ne!(second_generator.next_batch_id().unwrap(), TableCopyBatchId::new(first_attempt, 0));
}

#[test]
fn target_ctid_partition_count_matches_workers() {
    assert_eq!(target_ctid_partition_count(NonZeroU16::MIN, Some(10_000_000)), 1);
    assert_eq!(target_ctid_partition_count(NonZeroU16::new(8).unwrap(), None), 32);
    assert_eq!(target_ctid_partition_count(NonZeroU16::new(8).unwrap(), Some(2_000_000)), 32);
    assert_eq!(target_ctid_partition_count(NonZeroU16::new(8).unwrap(), Some(20_000_000)), 80);
}

#[test]
fn target_ctid_partition_count_caps_large_values() {
    assert_eq!(
        target_ctid_partition_count(NonZeroU16::MAX, Some(i64::MAX as u128)),
        MAX_CTID_COPY_PARTITIONS
    );
}

#[test]
fn target_ctid_partition_count_uses_wide_row_estimates() {
    assert_eq!(
        target_ctid_partition_count(NonZeroU16::new(8).unwrap(), Some((i64::MAX as u128) * 2)),
        MAX_CTID_COPY_PARTITIONS
    );
}

#[test]
fn partitions_for_table_weight_allocates_by_weight() {
    assert_eq!(partitions_for_table_weight(250, 1000, 250, 128), 32);
    assert_eq!(partitions_for_table_weight(750, 1000, 750, 128), 96);
}

#[test]
fn partitions_for_table_weight_represents_small_tables() {
    assert_eq!(partitions_for_table_weight(1, 10_000, 1, 128), 1);
    assert_eq!(partitions_for_table_weight(4, 10_000, 4, 128), 1);
}

#[test]
fn partitions_for_table_weight_does_not_exceed_table_blocks() {
    assert_eq!(partitions_for_table_weight(1000, 1000, 3, 128), 3);
}
