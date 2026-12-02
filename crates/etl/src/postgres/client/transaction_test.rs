use super::{
    CtidPartition, TableCopyPlanningEstimate, build_ctid_copy_query, ctid_partition_block_range,
};
use crate::schema::TableName;

#[test]
fn build_ctid_copy_query_quotes_mixed_case_table_names() {
    let query = build_ctid_copy_query(
        &TableName::new("public".to_owned(), "User".to_owned()),
        "\"id\", \"email\"",
        None,
        &CtidPartition::OpenEnd { start_tid: "(0,1)".to_owned() },
    );

    assert!(query.contains("from only public.\"User\""));
    assert!(!query.contains("from only public.User"));
}

#[test]
fn build_ctid_copy_query_quotes_mixed_case_table_names_with_row_filter() {
    let query = build_ctid_copy_query(
        &TableName::new("public".to_owned(), "CommentReadStatus".to_owned()),
        "\"id\"",
        Some("\"tenantId\" is not null"),
        &CtidPartition::OpenStart { end_tid: "(10,1)".to_owned() },
    );

    assert!(query.contains("from only public.\"CommentReadStatus\""));
    assert!(query.contains("and (\"tenantId\" is not null)"));
    assert!(!query.contains("from only public.CommentReadStatus"));
}

#[test]
fn ctid_partition_block_ranges_cover_all_blocks_once() {
    let table_blocks = 10;
    let effective_partitions = 6;

    let ranges = (0..effective_partitions)
        .map(|index| ctid_partition_block_range(index, table_blocks, effective_partitions))
        .collect::<Vec<_>>();

    assert_eq!(ranges, vec![(0, 1), (1, 3), (3, 5), (5, 6), (6, 8), (8, 10)]);
    assert_eq!(ranges.first(), Some(&(0, 1)));
    assert_eq!(ranges.last(), Some(&(8, table_blocks)));

    let mut expected_start_block = 0;
    for (start_block, end_block_exclusive) in ranges {
        assert_eq!(start_block, expected_start_block);
        assert!(end_block_exclusive > start_block);
        expected_start_block = end_block_exclusive;
    }

    assert_eq!(expected_start_block, table_blocks);
}

#[test]
fn ctid_partition_block_ranges_are_single_block_when_partition_count_matches_blocks() {
    let table_blocks = 4;
    let effective_partitions = 4;

    let ranges = (0..effective_partitions)
        .map(|index| ctid_partition_block_range(index, table_blocks, effective_partitions))
        .collect::<Vec<_>>();

    assert_eq!(ranges, vec![(0, 1), (1, 2), (2, 3), (3, 4)]);
}

#[test]
fn planned_ctid_partitions_include_assigned_blocks() {
    let estimate = TableCopyPlanningEstimate::new(10, 0);
    let partitions = estimate.plan_ctid_partitions(6).unwrap();
    let planned_blocks =
        partitions.into_iter().map(|partition| partition.into_parts().1).collect::<Vec<_>>();

    assert_eq!(planned_blocks, vec![1, 2, 2, 1, 2, 2]);
    assert_eq!(planned_blocks.iter().sum::<u64>(), 10);
}

#[test]
fn planned_ctid_partitions_are_clamped_to_table_blocks() {
    let estimate = TableCopyPlanningEstimate::new(4, 0);
    let partitions = estimate.plan_ctid_partitions(128).unwrap();
    let planned_blocks =
        partitions.into_iter().map(|partition| partition.into_parts().1).collect::<Vec<_>>();

    assert_eq!(planned_blocks, vec![1, 1, 1, 1]);
}
