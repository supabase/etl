//! COPY streams and CTID partition planning.
//!
//! Snapshot workers must drain complete COPY responses, copy every planned row
//! once, and apply publication row filters.

use std::collections::HashSet;

use etl::{
    error::ErrorKind,
    postgres::client::{CtidPartition, PgReplicationClient},
    schema::TableId,
    test_utils::{
        database::{spawn_source_database, test_table_name},
        pipeline::test_slot_name,
    },
};
use etl_postgres::{below_version, version::POSTGRES_15};
use etl_telemetry::tracing::init_test_tracing;
use futures::StreamExt;
use pg_escape::quote_identifier;
use tokio::pin;
use tokio_postgres::{CopyOutStream, types::Type};

use crate::support::schema::test_column;

async fn count_stream_rows(stream: CopyOutStream) -> u64 {
    pin!(stream);

    let mut row_count = 0;
    while let Some(row) = stream.next().await {
        row.unwrap();
        row_count += 1;
    }

    row_count
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_stream_reads_all_rows_from_exported_snapshot() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let mut parent_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let table_1_id = database
        .create_table(test_table_name("table_1"), true, &[("age", "integer")])
        .await
        .unwrap();

    // Use a larger COPY so buffered messages cannot hide a commit before the
    // stream is exhausted.
    let expected_rows_count = 1_0000;

    database
        .insert_generate_series(test_table_name("table_1"), &["age"], 1, expected_rows_count, 1)
        .await
        .unwrap();

    let (transaction, _) = parent_client
        .create_table_copy_slot(&test_slot_name("my_slot"), table_1_id, &Default::default())
        .await
        .unwrap();

    let column_schemas = [test_column("age", Type::INT4, 2, true, false)];
    let snapshot = transaction.export_snapshot().await.unwrap();
    let mut copy_child = transaction.fork_child().await.unwrap();
    let mut copy_transaction = copy_child.begin_transaction(&snapshot).await.unwrap();
    let stream = copy_transaction
        .get_table_copy_stream_with_ctid_partition(
            table_1_id,
            table_1_id,
            &column_schemas,
            None,
            &CtidPartition::OpenEnd { start_tid: "(0,1)".to_owned() },
        )
        .await
        .unwrap();

    let rows_count = count_stream_rows(stream).await;

    copy_transaction.commit().await.unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(rows_count, expected_rows_count as u64);
}

#[tokio::test(flavor = "multi_thread")]
async fn ctid_plan_uses_open_bounds_within_requested_partition_count() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let table_id = database
        .create_table(test_table_name("table_1"), true, &[("age", "integer")])
        .await
        .unwrap();

    database.insert_generate_series(test_table_name("table_1"), &["age"], 1, 100, 1).await.unwrap();

    let (transaction, _) = client
        .create_table_copy_slot(&test_slot_name("my_slot"), table_id, &Default::default())
        .await
        .unwrap();

    let estimate = transaction
        .get_table_copy_planning_estimates(&[table_id])
        .await
        .unwrap()
        .remove(&table_id)
        .unwrap();
    let partitions = estimate.plan_ctid_partitions(4).unwrap();

    assert!(!partitions.is_empty(), "expected at least one partition for non-empty table");
    assert!(partitions.len() <= 4, "planner should not exceed requested partitions");

    let partitions = partitions
        .into_iter()
        .map(|planned_partition| planned_partition.into_parts().0)
        .collect::<Vec<_>>();

    if partitions.len() == 1 {
        assert!(matches!(partitions.first(), Some(CtidPartition::OpenEnd { .. })));
    } else {
        assert!(matches!(partitions.first(), Some(CtidPartition::OpenStart { .. })));
        assert!(matches!(partitions.last(), Some(CtidPartition::OpenEnd { .. })));
    }

    for partition in &partitions {
        match partition {
            CtidPartition::OpenStart { end_tid } => {
                assert!(
                    end_tid.starts_with('(') && end_tid.ends_with(')'),
                    "end_tid should be a valid tid format: {end_tid}"
                );
            }
            CtidPartition::Closed { start_tid, end_tid } => {
                assert!(
                    start_tid.starts_with('(') && start_tid.ends_with(')'),
                    "start_tid should be a valid tid format: {start_tid}"
                );
                assert!(
                    end_tid.starts_with('(') && end_tid.ends_with(')'),
                    "end_tid should be a valid tid format: {end_tid}"
                );
            }
            CtidPartition::OpenEnd { start_tid } => {
                assert!(
                    start_tid.starts_with('(') && start_tid.ends_with(')'),
                    "start_tid should be a valid tid format: {start_tid}"
                );
            }
        }
    }

    transaction.commit().await.unwrap();
}

/// Batched planning handles empty input, empty tables, and nonempty tables, and
/// reports a missing source table rather than silently omitting its data.
#[tokio::test(flavor = "multi_thread")]
async fn table_copy_planning_estimates_cover_all_requested_tables() {
    let database = spawn_source_database().await;
    let full_name = test_table_name("planning_full");
    let full = database.create_table(full_name.clone(), true, &[("age", "integer")]).await.unwrap();
    let empty = database
        .create_table(test_table_name("planning_empty"), true, &[("age", "integer")])
        .await
        .unwrap();
    database.insert_generate_series(full_name, &["age"], 1, 100, 1).await.unwrap();
    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();
    let (transaction, _) = client
        .create_table_copy_slot(&test_slot_name("planning"), full, &Default::default())
        .await
        .unwrap();
    assert!(transaction.get_table_copy_planning_estimates(&[]).await.unwrap().is_empty());
    let estimates = transaction.get_table_copy_planning_estimates(&[empty, full]).await.unwrap();
    assert_eq!(estimates.len(), 2);
    assert!(estimates[&empty].plan_ctid_partitions(2).unwrap().is_empty());
    assert!(!estimates[&full].plan_ctid_partitions(2).unwrap().is_empty());
    assert_eq!(
        transaction
            .get_table_copy_planning_estimates(&[full, TableId::new(0)])
            .await
            .unwrap_err()
            .kind(),
        ErrorKind::SourceSchemaError
    );
    transaction.commit().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_ctid_partitions_cover_each_row_once() {
    init_test_tracing();
    let database = spawn_source_database().await;

    let mut client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let table_id = database
        .create_table(test_table_name("table_1"), true, &[("age", "integer")])
        .await
        .unwrap();

    // Use enough heap pages to exercise all four CTID ranges.
    let expected_rows = 4_096;
    database
        .insert_generate_series(test_table_name("table_1"), &["age"], 1, expected_rows, 1)
        .await
        .unwrap();

    let (transaction, _) = client
        .create_table_copy_slot(&test_slot_name("my_slot"), table_id, &Default::default())
        .await
        .unwrap();

    let column_schemas = [test_column("age", Type::INT4, 2, true, false)];
    let estimate = transaction
        .get_table_copy_planning_estimates(&[table_id])
        .await
        .unwrap()
        .remove(&table_id)
        .unwrap();
    let partitions = estimate.plan_ctid_partitions(4).unwrap();
    assert_eq!(partitions.len(), 4);

    let snapshot_id = transaction.export_snapshot().await.unwrap();
    assert!(!snapshot_id.is_empty(), "snapshot id should not be empty");

    let mut remaining_ages: HashSet<_> = (1..=expected_rows).collect();
    for planned_partition in partitions {
        let (partition, _) = planned_partition.into_parts();
        let mut child = transaction.fork_child().await.unwrap();
        let mut child_tx = child.begin_transaction(&snapshot_id).await.unwrap();

        let stream = child_tx
            .get_table_copy_stream_with_ctid_partition(
                table_id,
                table_id,
                &column_schemas,
                None,
                &partition,
            )
            .await
            .unwrap();

        pin!(stream);
        while let Some(row) = stream.next().await {
            let age = str::from_utf8(&row.unwrap()).unwrap().trim_end().parse::<i64>().unwrap();
            assert!(remaining_ages.remove(&age), "unexpected or repeated age {age}");
        }

        child_tx.commit().await.unwrap();
    }

    transaction.commit().await.unwrap();

    assert!(remaining_ages.is_empty(), "missing ages: {remaining_ages:?}");
}

/// Partitioned COPY quotes names without changing the row filter.
#[tokio::test(flavor = "multi_thread")]
async fn table_copy_stream_quotes_names_and_respects_row_filter() {
    init_test_tracing();
    let database = spawn_source_database().await;

    // Publication row filters require PostgreSQL 15+.
    if below_version!(database.server_version(), POSTGRES_15) {
        eprintln!("Skipping test: PostgreSQL 15+ required for row filters");
        return;
    }
    let publication_name = r#"pub'"; select 1; --\"#;
    let column_name = r#"age'"; select 1; --\"#;
    let quoted_column = quote_identifier(column_name);
    let test_table_name = test_table_name(r#"table'"; select 1; --\"#);
    let test_table_id = database
        .create_table(test_table_name.clone(), true, &[(&quoted_column, "integer")])
        .await
        .unwrap();

    database
        .run_sql(&format!(
            "alter table {} replica identity full",
            test_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "create publication {} for table {} where ({quoted_column} >= 18)",
            quote_identifier(publication_name),
            test_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let mut parent_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    database.insert_generate_series(test_table_name, &[&quoted_column], 1, 30, 1).await.unwrap();

    let (transaction, _) = parent_client
        .create_table_copy_slot(&test_slot_name("my_slot"), test_table_id, &Default::default())
        .await
        .unwrap();

    let column_schemas = [test_column(column_name, Type::INT4, 2, true, false)];
    let estimate = transaction
        .get_table_copy_planning_estimates(&[test_table_id])
        .await
        .unwrap()
        .remove(&test_table_id)
        .unwrap();
    let snapshot = transaction.export_snapshot().await.unwrap();
    let mut partitioned_rows = 0;
    for planned in estimate.plan_ctid_partitions(2).unwrap() {
        let (partition, _) = planned.into_parts();
        let mut child = transaction.fork_child().await.unwrap();
        let mut child_tx = child.begin_transaction(&snapshot).await.unwrap();
        let stream = child_tx
            .get_table_copy_stream_with_ctid_partition(
                test_table_id,
                test_table_id,
                &column_schemas,
                Some(publication_name),
                &partition,
            )
            .await
            .unwrap();
        partitioned_rows += count_stream_rows(stream).await;
        child_tx.commit().await.unwrap();
    }

    transaction.commit().await.unwrap();
    assert_eq!(partitioned_rows, 13);
}

#[tokio::test(flavor = "multi_thread")]
async fn table_copy_stream_reads_all_rows_without_row_filter() {
    init_test_tracing();
    let database = spawn_source_database().await;
    let test_table_name = test_table_name("table_1");
    let test_table_id =
        database.create_table(test_table_name.clone(), true, &[("age", "integer")]).await.unwrap();

    database
        .run_sql(&format!(
            "alter table {} replica identity full",
            test_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();
    database
        .run_sql(&format!(
            "create publication {} for table {}",
            quote_identifier("test_pub"),
            test_table_name.as_quoted_identifier()
        ))
        .await
        .unwrap();

    let mut parent_client = PgReplicationClient::connect(database.config.clone()).await.unwrap();

    let expected_rows_count = 30;

    database
        .insert_generate_series(test_table_name, &["age"], 1, expected_rows_count, 1)
        .await
        .unwrap();

    let (transaction, _) = parent_client
        .create_table_copy_slot(&test_slot_name("my_slot"), test_table_id, &Default::default())
        .await
        .unwrap();

    let column_schemas = [test_column("age", Type::INT4, 2, true, false)];
    let snapshot = transaction.export_snapshot().await.unwrap();
    let mut copy_child = transaction.fork_child().await.unwrap();
    let mut copy_transaction = copy_child.begin_transaction(&snapshot).await.unwrap();
    let stream = copy_transaction
        .get_table_copy_stream_with_ctid_partition(
            test_table_id,
            test_table_id,
            &column_schemas,
            Some("test_pub"),
            &CtidPartition::OpenEnd { start_tid: "(0,1)".to_owned() },
        )
        .await
        .unwrap();

    let rows_count = count_stream_rows(stream).await;

    copy_transaction.commit().await.unwrap();
    transaction.commit().await.unwrap();

    assert_eq!(rows_count, expected_rows_count as u64);
}
