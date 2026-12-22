//! DuckLake snapshots and CDC across publication changes and table resets.

use std::{num::NonZeroU16, time::Duration};

use etl::{
    config::BatchConfig,
    data::Cell,
    destination::{Destination, DestinationTableMetadata},
    error::ErrorKind,
    event::{Event, EventType},
    pipeline::Pipeline,
    schema::{PgLsn, TableId, TableName},
    store::{
        PostgresStore, SchemaStore, StateStore, TableState, TableStateLifecycleStore,
        TableStateType, WorkerType,
    },
    test_utils::{
        database::spawn_source_database,
        event::EventCondition,
        faults::{FaultAction, FaultyOp},
        pipeline::{PipelineBuilder, random_pipeline_id},
        store::{wait_for_table_state_type, wait_for_table_sync_complete},
        test_destination_wrapper::TestDestinationWrapper,
    },
};
use etl_config::shared::DuckLakeCopyBufferConfig;
use etl_destinations::ducklake::{DuckLakeDestination, DuckLakeTableName};
use etl_maintenance::ducklake::RedactedDuckDbError;
use etl_postgres::{
    slots::EtlReplicationSlot,
    source::connect_to_source_database,
    store::{checkpoint::load_replication_checkpoints, table_state::replace_table_state_raw},
    tokio::test_utils::PgDatabase,
};
use tokio::time::timeout;
use tokio_postgres::Client;

use crate::support::ducklake::{
    DuckLakeTestEnv, checkpoint_lake, create_test_lake, open_lake_conn,
};

/// Bounds waits for a new snapshot or streamed write.
const DEADLINE: Duration = Duration::from_secs(60);

/// Records the operations of one writer, independently of prior runs.
type Target = TestDestinationWrapper<DuckLakeDestination<PostgresStore>>;

/// Keeps the source, catalog and slot across restarts. A new PostgresStore on
/// each run ensures a warm cache cannot mask a lost destination mapping.
struct Resync {
    db: PgDatabase<Client>,
    lake: DuckLakeTestEnv,
    id: String,
    items: TableId,
    other: TableId,
}

impl Resync {
    /// Seed both the snapshot and replay progress before any reset.
    async fn replicated() -> Self {
        let db = spawn_source_database().await;
        let items = TableName::new("public".into(), "items".into());
        let other = TableName::new("public".into(), "other".into());
        let columns = &[("amount", "integer not null")];
        let item_id = db.create_table(items.clone(), true, columns).await.unwrap();
        let other_id = db.create_table(other.clone(), true, columns).await.unwrap();
        db.create_publication("resync_pub", &[items, other]).await.unwrap();
        db.run_sql("insert into public.items values (1, 10), (2, 20)").await.unwrap();
        db.run_sql("insert into public.other values (1, 100)").await.unwrap();
        let fixture = Self {
            db,
            lake: create_test_lake("resync").await,
            id: random_pipeline_id(),
            items: item_id,
            other: other_id,
        };
        let (mut pipeline, store, target) = fixture.writer().await;

        pipeline.start().await.unwrap();

        for table in [item_id, other_id] {
            wait_for_table_sync_complete(&store, table, DEADLINE).await.unwrap();
        }
        let applied = target
            .wait_for_events(vec![
                EventCondition::TableCount(EventType::Insert, item_id, 1),
                EventCondition::TableCount(EventType::Insert, other_id, 1),
            ])
            .await;

        fixture.db.run_sql("insert into public.items values (3, 30)").await.unwrap();
        fixture.db.run_sql("insert into public.other values (2, 200)").await.unwrap();

        applied.wait_for(DEADLINE).notified().await;
        for table in [item_id, other_id] {
            wait_for_table_state_type(&store, table, TableStateType::Ready, DEADLINE)
                .await
                .unwrap();
        }
        pipeline.shutdown_and_wait().await.unwrap();
        assert!(store.get_replication_checkpoint(WorkerType::Apply).await.unwrap().is_some());
        fixture
    }

    /// Reopen the same catalog and reload the persisted pipeline state.
    async fn writer(&self) -> (Pipeline<PostgresStore, Target>, PostgresStore, Target) {
        self.writer_with_buffer(Default::default()).await
    }

    /// Immediate commits let the interruption test hold a durable copy
    /// response.
    async fn writer_with_buffer(
        &self,
        buffer: DuckLakeCopyBufferConfig,
    ) -> (Pipeline<PostgresStore, Target>, PostgresStore, Target) {
        let store = PostgresStore::new(self.id.as_str(), self.db.config.clone()).await.unwrap();
        let destination = DuckLakeDestination::builder(
            self.lake.catalog_url.clone(),
            self.lake.data_url.clone(),
            NonZeroU16::MIN,
            store.clone(),
        )
        .copy_buffer(buffer)
        .build()
        .await
        .unwrap();
        let target = TestDestinationWrapper::wrap(destination);
        let pipeline = PipelineBuilder::new(
            self.db.config.clone(),
            self.id.as_str(),
            "resync_pub".to_owned(),
            store.clone(),
            target.clone(),
        )
        .with_batch_config(BatchConfig { max_fill_ms: 50, ..Default::default() })
        .with_max_table_sync_workers(2)
        .with_max_copy_connections_per_table(1)
        .build();
        (pipeline, store, target)
    }

    /// Publish a fresh relation after the original was dropped or renamed.
    async fn publish_replacement(&mut self, column: &str) -> TableId {
        let old = self.items;
        self.items = self
            .db
            .create_table(
                TableName::new("public".into(), "items".into()),
                true,
                &[(column, "integer not null")],
            )
            .await
            .unwrap();
        assert_ne!(self.items, old);
        self.db.run_sql("alter publication resync_pub add table public.items").await.unwrap();
        old
    }

    /// Recreate the table while ETL is stopped, keeping its qualified name.
    async fn recreate_items(&mut self) -> TableId {
        self.db.run_sql("drop table public.items").await.unwrap();
        let old = self.publish_replacement("amount").await;
        self.db.run_sql("insert into public.items values (1, 99), (4, 40)").await.unwrap();
        old
    }

    /// Check that only the new OID owns mapping and schema after a cold reload.
    async fn assert_retired(&self, old: TableId) {
        let store = PostgresStore::new(self.id.as_str(), self.db.config.clone()).await.unwrap();
        assert!(store.get_table_state(old).await.unwrap().is_none());
        assert!(store.get_destination_table_metadata(old).await.unwrap().is_none());
        assert!(!store.get_table_schemas().await.unwrap().iter().any(|schema| schema.id == old));
        assert!(
            store.get_destination_table_metadata(self.items).await.unwrap().unwrap().is_applied()
        );
    }

    /// Distinguish a rejected drop from a lost acknowledgement after commit.
    fn lake_items_exist(&self) -> bool {
        open_lake_conn(&self.lake.catalog_url, &self.lake.data_url)
            .query_row(
                "select exists (select 1 from information_schema.tables
                 where table_catalog = 'lake' and table_schema = 'public' and table_name = 'items')",
                [],
                |row| row.get(0),
            )
            .map_err(RedactedDuckDbError::from)
            .unwrap()
    }

    /// Leave an unchanged row, change one, remove one and introduce a new key.
    async fn change_items(&self) {
        self.db.run_sql("update public.items set amount = 11 where id = 1").await.unwrap();
        self.db.run_sql("delete from public.items where id = 2").await.unwrap();
        self.db.run_sql("insert into public.items values (4, 40)").await.unwrap();
    }

    /// Let startup prune the unpublished table, then advance the pipeline
    /// through changes that are outside that table's publication membership.
    async fn remove_and_readd(&self) {
        self.db.run_sql("alter publication resync_pub drop table public.items").await.unwrap();
        {
            let (mut pipeline, store, target) = self.writer().await;
            pipeline.start().await.unwrap();
            let applied = target
                .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, self.other, 1)])
                .await;

            self.change_items().await;
            self.db.run_sql("insert into public.other values (3, 300)").await.unwrap();

            applied.wait_for(DEADLINE).notified().await;
            pipeline.shutdown_and_wait().await.unwrap();
            assert!(store.get_table_state(self.items).await.unwrap().is_none());
            assert!(store.get_destination_table_metadata(self.items).await.unwrap().is_some());
            assert!(
                store
                    .get_replication_checkpoint(WorkerType::TableSync { table_id: self.items })
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(self.items(), [(1, 10), (2, 20), (3, 30)]);

        self.db.run_sql("alter publication resync_pub add table public.items").await.unwrap();
    }

    /// Apply the same atomic state replacement as rollback-tables while the
    /// pipeline is stopped. Keep the shared checkpoint and per-table mappings.
    async fn reset(&self, tables: &[TableId]) {
        let pool = connect_to_source_database(&self.db.config, 0, 1, None).await.unwrap();
        let checkpoint = |rows: Vec<(Option<TableId>, PgLsn)>| {
            rows.into_iter().find(|(id, _)| id.is_none()).unwrap().1
        };
        let before = checkpoint(load_replication_checkpoints(&pool, &self.id).await.unwrap());
        let mut tx = pool.begin().await.unwrap();
        for table in tables {
            let (state, metadata) = TableState::Init.to_storage_format().unwrap();
            replace_table_state_raw(&mut tx, &self.id, *table, state, metadata).await.unwrap();
        }
        tx.commit().await.unwrap();

        let after = checkpoint(load_replication_checkpoints(&pool, &self.id).await.unwrap());
        assert_eq!(after, before);
    }

    /// Wait for the snapshot, then confirm a specific post-copy insert.
    async fn finish(
        &self,
        pipeline: Pipeline<PostgresStore, Target>,
        store: &PostgresStore,
        target: &Target,
    ) {
        wait_for_table_sync_complete(store, self.items, DEADLINE).await.unwrap();

        // Catch-up can already have recorded another insert for this table.
        let items = self.items;
        let applied = target
            .notify_on_events(move |events| {
                events.iter().any(|event| {
                    let Event::Insert(insert) = event else {
                        return false;
                    };
                    insert.replicated_table_schema.id() == items
                        && insert.table_row.values().first() == Some(&Cell::I64(5))
                })
            })
            .await;

        self.db.run_sql("insert into public.items values (5, 50)").await.unwrap();

        applied.wait_for(DEADLINE).notified().await;
        wait_for_table_state_type(store, self.items, TableStateType::Ready, DEADLINE)
            .await
            .unwrap();
        pipeline.shutdown_and_wait().await.unwrap();
    }

    /// Count distinct copy epochs to distinguish a fresh copy from a replay.
    fn copy_epochs(&self) -> (i64, i64) {
        let conn = open_lake_conn(&self.lake.catalog_url, &self.lake.data_url);
        conn.query_row(
            "select count(distinct replay_epoch) filter (where table_name = 'public.items'),
                    count(distinct replay_epoch) filter (where table_name = 'public.other')
             from lake.__etl_applied_table_batches where batch_kind = 'copy'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap()
    }

    /// Read the second table independently of the table under test.
    fn other_rows(&self) -> Vec<(i64, i32)> {
        self.rows("select id, amount from lake.public.other order by id, amount")
    }

    /// Check the snapshot and subsequent CDC in a fresh DuckDB session.
    fn rows(&self, query: &str) -> Vec<(i64, i32)> {
        checkpoint_lake(&self.lake.catalog_url, &self.lake.data_url);
        let conn = open_lake_conn(&self.lake.catalog_url, &self.lake.data_url);
        let mut stmt = conn.prepare(query).map_err(RedactedDuckDbError::from).unwrap();
        let mut rows = stmt.query([]).map_err(RedactedDuckDbError::from).unwrap();
        let mut result = Vec::new();
        while let Some(row) = rows.next().map_err(RedactedDuckDbError::from).unwrap() {
            result.push((row.get(0).unwrap(), row.get(1).unwrap()));
        }
        result
    }

    /// Order duplicates by value as well as key so a stale copy is visible.
    fn items(&self) -> Vec<(i64, i32)> {
        self.rows("select id, amount from lake.public.items order by id, amount")
    }
}

/// Restart after a failed drop, on either side of the DuckLake commit.
async fn check_recreated_table_drop_retry(fault: FaultAction, committed: bool) {
    let mut fixture = Resync::replicated().await;
    let old = fixture.recreate_items().await;
    {
        let (mut pipeline, store, target) = fixture.writer().await;
        target.inject_fault(FaultyOp::DropTableForCopy, fault).await;

        pipeline.start().await.unwrap();

        wait_for_table_state_type(&store, fixture.items, TableStateType::Errored, DEADLINE)
            .await
            .unwrap();
        pipeline.shutdown_and_wait().await.unwrap();

        assert_eq!(fixture.lake_items_exist(), !committed);
        assert!(store.get_destination_table_metadata(fixture.items).await.unwrap().is_none());
        let metadata = store.get_destination_table_metadata(old).await.unwrap().unwrap();
        assert!(store.get_table_schema(&old, metadata.snapshot_id()).await.unwrap().is_some());
    }

    fixture.reset(&[fixture.items]).await;
    let (mut pipeline, store, target) = fixture.writer().await;

    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert!(target.was_table_dropped_for_copy(old).await);
    assert_eq!(fixture.items(), [(1, 99), (4, 40), (5, 50)]);
    fixture.assert_retired(old).await;
}

/// A failed drop must leave the old mapping available for retry.
#[tokio::test(flavor = "multi_thread")]
async fn recreated_table_retries_a_rejected_drop() {
    check_recreated_table_drop_retry(
        FaultAction::reject(ErrorKind::InvalidState, "injected drop rejection"),
        false,
    )
    .await;
}

/// Lose the drop acknowledgement before ETL can clean up the old metadata.
#[tokio::test(flavor = "multi_thread")]
async fn recreated_table_retries_after_a_committed_drop() {
    check_recreated_table_drop_retry(
        FaultAction::fail_after_write(ErrorKind::InvalidState, "lost drop acknowledgement"),
        true,
    )
    .await;
}

/// Kill the writer while the committed drop is unacknowledged. The next
/// writer must resume directly from DataSync without an administrative reset.
#[tokio::test(flavor = "multi_thread")]
async fn recreated_table_restarts_without_a_reset_after_a_crash_during_drop() {
    let mut fixture = Resync::replicated().await;
    let old = fixture.recreate_items().await;
    {
        let (mut pipeline, store, target) = fixture.writer().await;
        let held = target.hold_next(FaultyOp::DropTableForCopy).await;

        pipeline.start().await.unwrap();

        timeout(DEADLINE, held.wait_reached()).await.unwrap();
        drop(pipeline);
        for slot in [
            EtlReplicationSlot::for_apply_worker(&fixture.id),
            EtlReplicationSlot::for_table_sync_worker(&fixture.id, fixture.items),
        ] {
            let name: String = slot.try_into().unwrap();
            fixture.db.wait_for_slot_inactive(&name).await;
        }
        drop(held);
        target.shutdown().await.unwrap();

        assert!(!fixture.lake_items_exist());
        assert_eq!(store.get_table_state(fixture.items).await.unwrap(), Some(TableState::DataSync));
        assert!(store.get_destination_table_metadata(old).await.unwrap().is_some());
    }

    let (mut pipeline, store, target) = fixture.writer().await;
    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert!(target.was_table_dropped_for_copy(old).await);
    assert_eq!(fixture.items(), [(1, 99), (4, 40), (5, 50)]);
    fixture.assert_retired(old).await;
}

/// Startup while unpublished prunes the table state but keeps the lake table.
/// Adding the same source relation back must yield exactly one current
/// snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn readding_a_pruned_table_replaces_the_old_snapshot() {
    let fixture = Resync::replicated().await;
    fixture.remove_and_readd().await;
    let (mut pipeline, store, target) = fixture.writer().await;
    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert!(target.was_table_dropped_for_copy(fixture.items).await);
    let copied = target.get_table_rows().await;
    assert_eq!(copied.get(&fixture.items).map(Vec::len), Some(3));
    assert!(!copied.contains_key(&fixture.other));
    assert_eq!(fixture.other_rows(), [(1, 100), (2, 200), (3, 300)]);
    assert_eq!(fixture.items(), [(1, 11), (3, 30), (4, 40), (5, 50)]);
    assert_eq!(fixture.copy_epochs(), (2, 1));
}

/// Reusing a name under a new OID must replace the old snapshot and replay
/// epoch.
#[tokio::test(flavor = "multi_thread")]
async fn recreated_table_replaces_the_snapshot_and_retires_the_old_mapping() {
    let mut fixture = Resync::replicated().await;
    let old = fixture.recreate_items().await;
    let (mut pipeline, store, target) = fixture.writer().await;

    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert!(target.was_table_dropped_for_copy(old).await);
    assert_eq!(fixture.items(), [(1, 99), (4, 40), (5, 50)]);
    assert_eq!(fixture.copy_epochs(), (2, 1));
    fixture.assert_retired(old).await;
}

/// The new source columns may no longer fit the previous DuckLake schema.
#[tokio::test(flavor = "multi_thread")]
async fn recreated_table_uses_the_new_schema_for_copy_and_cdc() {
    let mut fixture = Resync::replicated().await;
    fixture.db.run_sql("drop table public.items").await.unwrap();
    let old = fixture.publish_replacement("score").await;
    fixture.db.run_sql("insert into public.items values (4, 40)").await.unwrap();
    let (mut pipeline, store, target) = fixture.writer().await;

    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert_eq!(
        fixture.rows("select id, score from lake.public.items order by id"),
        [(4, 40), (5, 50)]
    );
    fixture.assert_retired(old).await;
}

/// An empty initial copy still has to replace the previous incarnation.
#[tokio::test(flavor = "multi_thread")]
async fn recreated_empty_table_only_contains_subsequent_cdc() {
    let mut fixture = Resync::replicated().await;
    fixture.db.run_sql("drop table public.items").await.unwrap();
    let old = fixture.publish_replacement("amount").await;
    let (mut pipeline, store, target) = fixture.writer().await;

    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert_eq!(fixture.items(), [(5, 50)]);
    fixture.assert_retired(old).await;
}

/// Startup must remember the old target even if the source disappears for
/// several restarts before it is recreated.
#[tokio::test(flavor = "multi_thread")]
async fn recreated_table_recovers_a_mapping_detached_across_restarts() {
    let mut fixture = Resync::replicated().await;
    fixture.db.run_sql("drop table public.items").await.unwrap();
    for _ in 0..2 {
        let (mut pipeline, store, _) = fixture.writer().await;

        pipeline.start().await.unwrap();
        pipeline.shutdown_and_wait().await.unwrap();

        assert!(store.get_table_state(fixture.items).await.unwrap().is_none());
        assert!(store.get_destination_table_metadata(fixture.items).await.unwrap().is_some());
        assert_eq!(fixture.items(), [(1, 10), (2, 20), (3, 30)]);
    }
    let old = fixture.publish_replacement("amount").await;
    fixture.db.run_sql("insert into public.items values (4, 40)").await.unwrap();
    let (mut pipeline, store, target) = fixture.writer().await;

    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert_eq!(fixture.items(), [(4, 40), (5, 50)]);
    fixture.assert_retired(old).await;
}

/// The new OID's copy must not reset or stall apply for ready tables.
#[tokio::test(flavor = "multi_thread")]
async fn recreated_table_allows_unrelated_cdc_while_copy_is_held() {
    let mut fixture = Resync::replicated().await;
    let old = fixture.recreate_items().await;
    let (mut pipeline, store, target) = fixture.writer().await;
    let before = store.get_replication_checkpoint(WorkerType::Apply).await.unwrap().unwrap();
    let held = target.hold_next(FaultyOp::WriteTableRows).await;

    pipeline.start().await.unwrap();

    timeout(DEADLINE, held.wait_reached()).await.unwrap();
    let applied = target
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, fixture.other, 1)])
        .await;

    fixture.db.run_sql("insert into public.other values (3, 300)").await.unwrap();

    applied.wait_for(DEADLINE).notified().await;
    held.release_ok();
    fixture.finish(pipeline, &store, &target).await;

    assert!(store.get_replication_checkpoint(WorkerType::Apply).await.unwrap().unwrap() > before);
    assert!(!target.was_table_dropped_for_copy(fixture.other).await);
    assert_eq!(fixture.other_rows(), [(1, 100), (2, 200), (3, 300)]);
    assert_eq!(fixture.items(), [(1, 99), (4, 40), (5, 50)]);
    assert_eq!(fixture.copy_epochs(), (2, 1));
    fixture.assert_retired(old).await;
}

/// Two dropped OIDs targeting the same name must not let iteration order
/// decide which mapping authorizes a drop.
#[tokio::test(flavor = "multi_thread")]
async fn recreated_table_refuses_ambiguous_mappings() {
    let mut fixture = Resync::replicated().await;
    let first = fixture.recreate_items().await;
    let second = fixture.recreate_items().await;
    let (mut pipeline, store, target) = fixture.writer().await;
    let metadata = store.get_destination_table_metadata(first).await.unwrap().unwrap();
    let mut schema =
        (*store.get_table_schema(&first, metadata.snapshot_id()).await.unwrap().unwrap()).clone();
    schema.id = second;
    store.store_table_schema(schema).await.unwrap();
    store.store_destination_table_metadata(second, metadata).await.unwrap();

    pipeline.start().await.unwrap();

    wait_for_table_state_type(&store, fixture.items, TableStateType::Errored, DEADLINE)
        .await
        .unwrap();
    pipeline.shutdown_and_wait().await.unwrap();

    for id in [first, second] {
        assert!(!target.was_table_dropped_for_copy(id).await);
        assert!(store.get_destination_table_metadata(id).await.unwrap().is_some());
    }
    assert!(store.get_destination_table_metadata(fixture.items).await.unwrap().is_none());
    assert_eq!(fixture.items(), [(1, 10), (2, 20), (3, 30)]);
}

/// A creating record may predate the DDL and cannot authorize a different
/// OID to remove the object now at that name.
#[tokio::test(flavor = "multi_thread")]
async fn recreated_table_refuses_a_pending_mapping() {
    let mut fixture = Resync::replicated().await;
    let old = fixture.recreate_items().await;
    let (mut pipeline, store, target) = fixture.writer().await;
    let metadata = store.get_destination_table_metadata(old).await.unwrap().unwrap();
    let pending = DestinationTableMetadata::new_creating(
        metadata.table_id().to_owned(),
        metadata.snapshot_id(),
        metadata.replication_mask().clone(),
    );
    store.store_destination_table_metadata(old, pending.clone()).await.unwrap();

    pipeline.start().await.unwrap();

    wait_for_table_state_type(&store, fixture.items, TableStateType::Errored, DEADLINE)
        .await
        .unwrap();
    pipeline.shutdown_and_wait().await.unwrap();

    assert!(!target.was_table_dropped_for_copy(old).await);
    assert_eq!(store.get_destination_table_metadata(old).await.unwrap(), Some(pending));
    assert!(store.get_destination_table_metadata(fixture.items).await.unwrap().is_none());
    assert_eq!(fixture.items(), [(1, 10), (2, 20), (3, 30)]);
}

/// An unrelated live OID must survive even if its old name is published again.
#[tokio::test(flavor = "multi_thread")]
async fn renamed_source_blocks_reclaiming_its_old_name() {
    let mut fixture = Resync::replicated().await;
    fixture.db.run_sql("alter publication resync_pub drop table public.items").await.unwrap();
    fixture.db.run_sql("alter table public.items rename to archived_items").await.unwrap();
    let old = fixture.publish_replacement("amount").await;
    let (mut pipeline, store, target) = fixture.writer().await;

    pipeline.start().await.unwrap();
    wait_for_table_state_type(&store, fixture.items, TableStateType::Errored, DEADLINE)
        .await
        .unwrap();
    pipeline.shutdown_and_wait().await.unwrap();

    assert!(!target.was_table_dropped_for_copy(old).await);
    assert!(store.get_destination_table_metadata(old).await.unwrap().is_some());
    assert!(store.get_destination_table_metadata(fixture.items).await.unwrap().is_none());
    assert_eq!(fixture.items(), [(1, 10), (2, 20), (3, 30)]);
}

/// After the first re-copy has persisted a mapping again, an explicit reset
/// must replace all retained data without rewinding the other table.
#[tokio::test(flavor = "multi_thread")]
async fn explicit_resync_after_readding_a_table_rebuilds_it() {
    let fixture = Resync::replicated().await;
    fixture.remove_and_readd().await;
    {
        let (mut pipeline, store, _target) = fixture.writer().await;
        pipeline.start().await.unwrap();

        wait_for_table_sync_complete(&store, fixture.items, DEADLINE).await.unwrap();
        pipeline.shutdown_and_wait().await.unwrap();
        assert!(store.get_destination_table_metadata(fixture.items).await.unwrap().is_some());
    }

    fixture.reset(&[fixture.items]).await;
    let (mut pipeline, store, target) = fixture.writer().await;

    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert!(target.was_table_dropped_for_copy(fixture.items).await);
    assert!(!target.was_table_dropped_for_copy(fixture.other).await);
    assert_eq!(fixture.items(), [(1, 11), (3, 30), (4, 40), (5, 50)]);
    assert_eq!(fixture.other_rows(), [(1, 100), (2, 200), (3, 300)]);
}

/// A snapshot with no rows still needs to clear the old table and accept CDC.
#[tokio::test(flavor = "multi_thread")]
async fn resetting_an_empty_table_removes_all_old_rows() {
    let fixture = Resync::replicated().await;
    fixture.reset(&[fixture.items]).await;
    fixture.db.run_sql("delete from public.items").await.unwrap();
    let (mut pipeline, store, target) = fixture.writer().await;

    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert!(target.was_table_dropped_for_copy(fixture.items).await);
    assert_eq!(fixture.items(), [(5, 50)]);
    assert_eq!(fixture.other_rows(), [(1, 100), (2, 200)]);
}

/// A normal reset takes a fresh snapshot and resumes CDC on the existing slot.
#[tokio::test(flavor = "multi_thread")]
async fn resetting_one_table_replaces_its_snapshot_and_restarts_cdc() {
    let fixture = Resync::replicated().await;
    fixture.reset(&[fixture.items]).await;
    fixture.change_items().await;
    let (mut pipeline, store, target) = fixture.writer().await;

    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert!(target.was_table_dropped_for_copy(fixture.items).await);
    assert!(!target.was_table_dropped_for_copy(fixture.other).await);
    assert_eq!(fixture.items(), [(1, 11), (3, 30), (4, 40), (5, 50)]);
    assert_eq!(fixture.copy_epochs(), (2, 1));
}

/// An all-tables API reset preserves apply progress and refreshes both copies.
#[tokio::test(flavor = "multi_thread")]
async fn resetting_all_tables_replaces_both_snapshots() {
    let fixture = Resync::replicated().await;
    fixture.reset(&[fixture.items, fixture.other]).await;
    fixture.change_items().await;
    fixture.db.run_sql("delete from public.other where id = 1").await.unwrap();
    let (mut pipeline, store, target) = fixture.writer().await;

    pipeline.start().await.unwrap();
    wait_for_table_sync_complete(&store, fixture.other, DEADLINE).await.unwrap();
    let applied = target
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, fixture.other, 1)])
        .await;

    fixture.db.run_sql("insert into public.other values (3, 300)").await.unwrap();

    applied.wait_for(DEADLINE).notified().await;
    fixture.finish(pipeline, &store, &target).await;

    assert!(target.was_table_dropped_for_copy(fixture.items).await);
    assert!(target.was_table_dropped_for_copy(fixture.other).await);
    assert_eq!(fixture.items(), [(1, 11), (3, 30), (4, 40), (5, 50)]);
    assert_eq!(fixture.other_rows(), [(2, 200), (3, 300)]);
    assert_eq!(fixture.copy_epochs(), (2, 2));
}

/// A held snapshot must not stall or replay changes to a Ready table.
#[tokio::test(flavor = "multi_thread")]
async fn unrelated_table_streams_while_a_resync_is_in_progress() {
    let fixture = Resync::replicated().await;
    fixture.reset(&[fixture.items]).await;
    let (mut pipeline, store, target) = fixture.writer().await;
    let held = target.hold_next(FaultyOp::WriteTableRows).await;

    pipeline.start().await.unwrap();

    timeout(DEADLINE, held.wait_reached()).await.unwrap();
    let applied = target
        .wait_for_events(vec![EventCondition::TableCount(EventType::Insert, fixture.other, 1)])
        .await;

    fixture.change_items().await;
    fixture.db.run_sql("insert into public.other values (3, 300)").await.unwrap();

    applied.wait_for(DEADLINE).notified().await;
    held.release_ok();
    fixture.finish(pipeline, &store, &target).await;

    assert!(!target.was_table_dropped_for_copy(fixture.other).await);
    assert_eq!(fixture.items(), [(1, 11), (3, 30), (4, 40), (5, 50)]);
    assert_eq!(fixture.other_rows(), [(1, 100), (2, 200), (3, 300)]);
    assert_eq!(fixture.copy_epochs(), (2, 1));
}

/// Stop after DuckLake commits the copy batch but before ETL gets its result.
/// A retry must remove rows that were deleted while the writer was stopped.
#[tokio::test(flavor = "multi_thread")]
async fn interrupted_resync_discards_the_committed_partial_copy() {
    let fixture = Resync::replicated().await;
    fixture.reset(&[fixture.items]).await;
    {
        let (mut pipeline, store, target) = fixture
            .writer_with_buffer(DuckLakeCopyBufferConfig { enabled: false, ..Default::default() })
            .await;
        let held = target.hold_next(FaultyOp::WriteTableRows).await;

        pipeline.start().await.unwrap();

        timeout(DEADLINE, held.wait_reached()).await.unwrap();
        timeout(DEADLINE, pipeline.shutdown_and_wait()).await.unwrap().unwrap();
        assert_eq!(
            store.get_table_state(fixture.items).await.unwrap().unwrap().as_type(),
            TableStateType::DataSync
        );
    }
    assert_eq!(fixture.items(), [(1, 10), (2, 20), (3, 30)]);
    assert_eq!(fixture.copy_epochs(), (2, 1));

    fixture.change_items().await;
    let (mut pipeline, store, target) = fixture.writer().await;

    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert!(target.was_table_dropped_for_copy(fixture.items).await);
    assert_eq!(fixture.items(), [(1, 11), (3, 30), (4, 40), (5, 50)]);
    assert_eq!(fixture.copy_epochs(), (3, 1));
}

/// Older versions could purge the mapping before the upgrade. A first
/// attempt and a subsequent retry must both refuse to
/// append to, adopt, or delete an object already occupying that path.
#[tokio::test(flavor = "multi_thread")]
async fn missing_mapping_cannot_claim_an_existing_table_on_copy_or_retry() {
    let fixture = Resync::replicated().await;
    let store = PostgresStore::new(fixture.id.as_str(), fixture.db.config.clone()).await.unwrap();
    store.delete_table_state(fixture.items).await.unwrap();
    fixture.change_items().await;

    for retry in [false, true] {
        if retry {
            fixture.reset(&[fixture.items]).await;
        }
        let (mut pipeline, store, target) = fixture.writer().await;
        pipeline.start().await.unwrap();

        wait_for_table_state_type(&store, fixture.items, TableStateType::Errored, DEADLINE)
            .await
            .unwrap();
        pipeline.shutdown_and_wait().await.unwrap();

        let Some(TableState::Errored { reason, .. }) =
            store.get_table_state(fixture.items).await.unwrap()
        else {
            panic!("Expected an unmapped table error");
        };
        assert!(reason.contains("already exists without a destination mapping"));
        assert!(store.get_destination_table_metadata(fixture.items).await.unwrap().is_none());
        assert!(!target.was_table_dropped_for_copy(fixture.items).await);
        assert!(!target.get_table_rows().await.contains_key(&fixture.items));
        assert_eq!(fixture.items(), [(1, 10), (2, 20), (3, 30)]);
    }
}

/// The persisted name remains usable after a restart without another copy.
#[tokio::test(flavor = "multi_thread")]
async fn restart_streams_from_the_existing_name_mapping() {
    let fixture = Resync::replicated().await;
    let (mut pipeline, store, target) = fixture.writer().await;
    let mapping = store.get_destination_table_metadata(fixture.items).await.unwrap().unwrap();
    let name = DuckLakeTableName::new("public", "items").to_metadata_id().unwrap();
    assert_eq!(mapping.table_id(), name);

    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert!(!target.was_table_dropped_for_copy(fixture.items).await);
    assert_eq!(store.get_destination_table_metadata(fixture.items).await.unwrap(), Some(mapping));
    assert_eq!(fixture.items(), [(1, 10), (2, 20), (3, 30), (5, 50)]);
    assert_eq!(fixture.copy_epochs(), (1, 1));
}

/// A committed drop can outlive its acknowledgement. Retrying with a missing
/// target must still rotate the epoch and take a fresh snapshot.
#[tokio::test(flavor = "multi_thread")]
async fn resync_recovers_a_missing_mapped_table() {
    let fixture = Resync::replicated().await;
    fixture.reset(&[fixture.items]).await;
    fixture.change_items().await;
    open_lake_conn(&fixture.lake.catalog_url, &fixture.lake.data_url)
        .execute_batch("drop table lake.public.items")
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    let (mut pipeline, store, target) = fixture.writer().await;
    pipeline.start().await.unwrap();
    fixture.finish(pipeline, &store, &target).await;

    assert_eq!(fixture.items(), [(1, 11), (3, 30), (4, 40), (5, 50)]);
    assert_eq!(fixture.copy_epochs(), (2, 1));
}
