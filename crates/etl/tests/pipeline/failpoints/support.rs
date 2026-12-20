//! Shared failpoint pauses and probes for WAL, schemas, and metrics.

use std::sync::Mutex;

use etl::{
    pipeline::PipelineId,
    schema::{SnapshotId, TableSchema},
    test_utils::{
        database::wait_for_replication_slot_flush_lsn,
        schema::{assert_schema_snapshots_ordering, assert_table_schema_column_names_types},
    },
};
use etl_postgres::{slots::EtlReplicationSlot, tokio::test_utils::PgDatabase};
use tokio_postgres::{
    Client,
    types::{PgLsn, Type},
};

/// Suspends every task reaching `name` until the returned sender is dropped.
///
/// `fail`'s `pause` action blocks a Tokio worker thread together with its LIFO
/// slot, which other workers cannot steal. A task woken just before the
/// failpoint, such as one waiting on state the paused task just stored, would
/// starve until release. [`tokio::task::block_in_place`] first hands the
/// worker's queued tasks to another thread.
pub(super) fn pause_failpoint(name: &str) -> std::sync::mpsc::Sender<()> {
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = Mutex::new(release_rx);
    fail::cfg_callback(name, move || {
        tokio::task::block_in_place(|| {
            // Disconnection releases this and every later hit.
            let _ = release_rx.lock().unwrap().recv();
        });
    })
    .unwrap();

    release_tx
}

/// Reads a single main apply-worker durability age from exported metrics.
pub(super) fn durability_age(rendered: &str, pipeline_id: PipelineId) -> f64 {
    rendered
        .lines()
        .find(|line| {
            line.starts_with("etl_destination_durability_age_seconds{")
                && line.contains(&format!("pipeline_id=\"{pipeline_id}\""))
                && line.contains("worker_type=\"apply\"")
        })
        .unwrap()
        .split_whitespace()
        .last()
        .unwrap()
        .parse()
        .unwrap()
}

/// Waits until the apply worker confirms the provided WAL target and returns
/// the confirmed position.
pub(super) async fn wait_for_apply_worker_to_reach(
    database: &PgDatabase<Client>,
    pipeline_id: PipelineId,
    target_lsn: PgLsn,
) -> PgLsn {
    let apply_slot_name: String =
        EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
    let client = database.client.as_ref().unwrap();

    wait_for_replication_slot_flush_lsn(client, &apply_slot_name, target_lsn).await
}

/// Compares stored column schemas in snapshot order.
pub(super) fn assert_table_schema_snapshots(
    snapshots: &[(SnapshotId, TableSchema)],
    expected_schemas: &[&[(&'static str, Type)]],
) {
    assert_eq!(snapshots.len(), expected_schemas.len());
    assert_schema_snapshots_ordering(snapshots, true);

    for ((_, schema), expected_columns) in snapshots.iter().zip(expected_schemas) {
        assert_table_schema_column_names_types(schema, expected_columns);
    }
}
