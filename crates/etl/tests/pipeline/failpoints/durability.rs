//! Checkpoint and feedback boundaries while destination writes are pending.
//!
//! Controlled acknowledgments let these tests track which commits become
//! durable during catchup, idle barriers, retries, and shutdown.

use std::{
    num::NonZeroU64,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use etl::{
    activity,
    data::{Cell, TableRow},
    destination::{
        Destination, DestinationWriteStatus, DropTableForCopyResult, TableCopyBatchId,
        WriteEventsDurability, WriteEventsResult, WriteTableRowsResult,
    },
    error::{ErrorKind, EtlResult},
    event::Event,
    failpoints::{
        APPLY_LOOP_EXPIRE_DURABILITY_FP, APPLY_LOOP_FAIL_AFTER_BATCH_DISPATCH_FP,
        APPLY_LOOP_PAUSE_INTAKE_FP, APPLY_LOOP_SKIP_CHECKPOINT_FP,
        TABLE_SYNC_AFTER_FINISHED_COPY_FP,
    },
    pipeline::Pipeline,
    schema::{ReplicatedTableSchema, TableId, TableName},
    store::{StateStore, TableState, TableStateType, WorkerType},
    test_utils::{
        database::{
            replication_slot_state, spawn_source_database, test_table_name,
            wait_for_replication_slot_flush_lsn,
        },
        faults::{FaultAction, HoldGate},
        pipeline::{PipelineBuilder, create_pipeline, random_pipeline_id},
        store::TestStore,
        test_destination_wrapper::TestDestinationWrapper,
        test_schema::{
            TableSelection, assert_table_rows_equal_ignoring_size, insert_users_data,
            setup_test_database_schema,
        },
    },
};
use etl_config::shared::{BatchConfig, PipelineConfig, TableSyncCopyConfig};
use etl_postgres::{slots::EtlReplicationSlot, tokio::test_utils::PgDatabase};
use etl_telemetry::tracing::init_test_tracing;
use fail::FailScenario;
use tokio::sync::mpsc;
use tokio_postgres::{Client, types::PgLsn};

use crate::failpoints::support::{durability_age, pause_failpoint, wait_for_apply_worker_to_reach};

/// Longest wait for an idle durability test's next destination write.
///
/// Keepalives arrive every few seconds, so a missing write fails the test
/// instead of hanging it until the CI job times out.
const IDLE_DURABILITY_WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// Relevant streaming write observed by [`DeferredEventsDestination`].
enum DeferredEventsWrite {
    /// Target-table event batch held before reporting its write status,
    /// including a commit-only batch that completes a split target
    /// transaction.
    Batch { commit_end_lsn: PgLsn, durability: WriteEventsDurability, result: WriteEventsResult },
    /// Target-table changes sent before their transaction commit was decoded.
    PartialBatch { durability: WriteEventsDurability, result: WriteEventsResult },
    /// Empty required-durability write whose result remains held by the test.
    DurabilityBarrier { result: WriteEventsResult },
}

/// Destination test double that exposes target-table writes and empty barriers
/// so tests control their completion.
///
/// Other non-empty batches are acknowledged as durable at once. PostgreSQL 14
/// sends catalog-only transactions, such as autovacuum's `ANALYZE`, as empty
/// `Begin`/`Commit` pairs, so the apply checkpoint may move past a test's own
/// commit. Such an acknowledgement also settles any accepted write before it,
/// so tests using this destination analyze their database before producing
/// held writes to reduce catalog autoanalyze during that window.
#[derive(Clone)]
struct DeferredEventsDestination {
    /// Table whose insert batches should be held.
    table_id: TableId,
    /// Channel used to expose event batches and empty barriers to the test.
    writes_tx: mpsc::UnboundedSender<DeferredEventsWrite>,
    /// Highest commit end LSN received in any batch.
    received_end_lsn: Arc<Mutex<Option<PgLsn>>>,
    /// Commit LSN of a target transaction whose commit has not been written.
    ///
    /// A split transaction's final batch can hold only its commit, so the
    /// destination must recognize that batch without a target-table insert.
    open_target_commit_lsn: Arc<Mutex<Option<PgLsn>>>,
    /// Optional table-specific copy hold for mixed copy/CDC tests.
    copy_gate: Arc<Mutex<Option<(TableId, HoldGate)>>>,
}

impl DeferredEventsDestination {
    /// Creates a destination and its ordered streaming-write observer.
    fn new(table_id: TableId) -> (Self, mpsc::UnboundedReceiver<DeferredEventsWrite>) {
        let (writes_tx, writes_rx) = mpsc::unbounded_channel();

        (
            Self {
                table_id,
                writes_tx,
                received_end_lsn: Arc::default(),
                open_target_commit_lsn: Arc::default(),
                copy_gate: Arc::default(),
            },
            writes_rx,
        )
    }

    /// Returns the shared highest commit end LSN received so far.
    fn received_end_lsn(&self) -> Arc<Mutex<Option<PgLsn>>> {
        Arc::clone(&self.received_end_lsn)
    }
}

impl Destination for DeferredEventsDestination {
    fn name() -> &'static str {
        "deferred_events"
    }

    async fn drop_table_for_copy(
        &self,
        _replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> EtlResult<()> {
        async_result.send(Ok(()));

        Ok(())
    }

    async fn write_table_rows(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        _batch_id: Option<TableCopyBatchId>,
        _table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> EtlResult<()> {
        let gate = {
            let mut gate = self.copy_gate.lock().unwrap();
            if gate.as_ref().is_some_and(|(table_id, _)| *table_id == replicated_table_schema.id())
            {
                gate.take().map(|(_, gate)| gate)
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            gate.apply(Ok(())).await?;
        }
        async_result.send(Ok(DestinationWriteStatus::Durable));

        Ok(())
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> EtlResult<()> {
        let batch_end_lsn = events
            .iter()
            .filter_map(|event| match event {
                Event::Commit(commit) => Some(commit.end_lsn),
                _ => None,
            })
            .max();
        {
            let mut received_end_lsn = self.received_end_lsn.lock().unwrap();
            *received_end_lsn = (*received_end_lsn).max(batch_end_lsn);
        }

        let mut open_target_commit_lsn = self.open_target_commit_lsn.lock().unwrap();
        let target_commit_lsn = events
            .iter()
            .rev()
            .find_map(|event| match event {
                Event::Insert(insert) if insert.replicated_table_schema.id() == self.table_id => {
                    Some(insert.commit_lsn)
                }
                _ => None,
            })
            .or_else(|| {
                open_target_commit_lsn.filter(|open_commit_lsn| {
                    events.iter().any(|event| {
                        matches!(event, Event::Commit(commit) if commit.commit_lsn == *open_commit_lsn)
                    })
                })
            });

        if let Some(target_commit_lsn) = target_commit_lsn {
            // A batch may also hold unrelated transactions, so report the
            // target transaction's own commit.
            let commit_end_lsn = events.iter().find_map(|event| match event {
                Event::Commit(commit) if commit.commit_lsn == target_commit_lsn => {
                    Some(commit.end_lsn)
                }
                _ => None,
            });
            let write = match commit_end_lsn {
                Some(commit_end_lsn) => {
                    *open_target_commit_lsn = None;
                    DeferredEventsWrite::Batch { commit_end_lsn, durability, result: async_result }
                }
                None => {
                    *open_target_commit_lsn = Some(target_commit_lsn);
                    DeferredEventsWrite::PartialBatch { durability, result: async_result }
                }
            };
            assert!(self.writes_tx.send(write).is_ok());

            return Ok(());
        }
        drop(open_target_commit_lsn);

        if events.is_empty() {
            assert_eq!(durability, WriteEventsDurability::RequireDurable);
            // Hold the empty barrier so the test can prove completion waits for
            // it.
            assert!(
                self.writes_tx
                    .send(DeferredEventsWrite::DurabilityBarrier { result: async_result })
                    .is_ok(),
                "streaming write observer should remain available"
            );

            return Ok(());
        }

        async_result.send(Ok(DestinationWriteStatus::Durable));

        Ok(())
    }
}

/// Asserts the apply checkpoint covers `lsn` without passing any commit the
/// destination received.
///
/// The checkpoint may be later than `lsn` when the destination acknowledged an
/// unrelated transaction; see [`DeferredEventsDestination`].
async fn assert_checkpoint_reached(
    store: &TestStore,
    received_end_lsn: &Mutex<Option<PgLsn>>,
    lsn: PgLsn,
) {
    let checkpoint = store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
    let received = *received_end_lsn.lock().unwrap();
    assert!(checkpoint >= Some(lsn), "checkpoint {checkpoint:?} is before {lsn}");
    assert!(checkpoint <= received, "checkpoint {checkpoint:?} is past received {received:?}");
}

/// Running apply-worker pipeline with externally controlled destination
/// results.
struct IdleDurabilityTest {
    /// Isolated source database.
    database: PgDatabase<Client>,
    /// Published table receiving the test transactions.
    table_name: TableName,
    /// Pipeline whose initial copy was skipped to isolate apply-worker
    /// behavior.
    pipeline: Pipeline<TestStore, DeferredEventsDestination>,
    /// Store exposing the persisted apply checkpoint.
    store: TestStore,
    /// Main replication slot name.
    slot_name: String,
    /// Ordered destination calls awaiting test-controlled results.
    writes_rx: mpsc::UnboundedReceiver<DeferredEventsWrite>,
    /// Highest commit end LSN the destination received.
    received_end_lsn: Arc<Mutex<Option<PgLsn>>>,
}

impl IdleDurabilityTest {
    /// Starts an empty streaming table with controlled destination results.
    async fn start() -> Self {
        Self::start_with_settle_interval(None).await
    }

    /// Starts like [`Self::start`], with an optional idle durability window.
    async fn start_with_settle_interval(settle_durable_interval_ms: Option<u64>) -> Self {
        Self::start_with_batch(settle_durable_interval_ms, None).await
    }

    /// Starts the fixture with an optional batch size for split transactions.
    async fn start_with_batch(
        settle_durable_interval_ms: Option<u64>,
        batch: Option<BatchConfig>,
    ) -> Self {
        init_test_tracing();
        let database = spawn_source_database().await;
        let table_name = test_table_name("idle_durability");
        let table_id = database
            .create_table(table_name.clone(), true, &[("value", "int4 not null")])
            .await
            .unwrap();
        let publication_name = "idle_durability_publication";
        database
            .create_publication(publication_name, std::slice::from_ref(&table_name))
            .await
            .unwrap();
        let store = TestStore::new();
        let (destination, writes_rx) = DeferredEventsDestination::new(table_id);
        let received_end_lsn = destination.received_end_lsn();
        let pipeline_id = random_pipeline_id();
        let slot_name = EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
        let mut builder = PipelineBuilder::new(
            database.config.clone(),
            pipeline_id.as_str(),
            publication_name.to_owned(),
            store.clone(),
            destination,
        )
        .with_table_sync_copy_config(TableSyncCopyConfig::SkipAllTables)
        .with_settle_durable_interval_ms(settle_durable_interval_ms)
        .with_retry_config(PipelineConfig::MIN_TABLE_ERROR_RETRY_DELAY_MS, 1);
        if let Some(batch) = batch {
            builder = builder.with_batch_config(batch);
        }
        let mut pipeline = builder.build();
        let synced = store.notify_on_table_sync_complete(table_id).await;

        pipeline.start().await.unwrap();

        synced.notified().await;

        // Analyze now so autovacuum has nothing to analyze during the test. On
        // PostgreSQL 14 its catalog-only transaction would reach the
        // destination, settle the test's accepted write, and suppress the
        // barrier the test waits for. These empty transactions precede every
        // test insert, so no accepted write is pending yet.
        database.run_sql("analyze").await.unwrap();

        Self { database, table_name, pipeline, store, slot_name, writes_rx, received_end_lsn }
    }

    /// Inserts one row without producing any schema changes.
    async fn insert(&self, value: i32) {
        self.database.insert_values(self.table_name.clone(), &["value"], &[&value]).await.unwrap();
    }

    /// Receives the next event batch, failing if an unexpected barrier
    /// overtakes it.
    async fn next_batch(&mut self) -> (PgLsn, WriteEventsResult) {
        let write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, self.writes_rx.recv())
            .await
            .expect("timed out waiting for an event batch")
            .unwrap();
        let DeferredEventsWrite::Batch { commit_end_lsn, result, .. } = write else {
            panic!("expected an event batch");
        };

        (commit_end_lsn, result)
    }

    /// Receives an empty barrier driven by an incoming primary keepalive,
    /// including a reply requested by ETL's periodic feedback.
    async fn next_barrier(&mut self) -> WriteEventsResult {
        let write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, self.writes_rx.recv())
            .await
            .expect("timed out waiting for an idle durability barrier")
            .unwrap();
        let DeferredEventsWrite::DurabilityBarrier { result } = write else {
            panic!("expected an idle durability barrier");
        };

        result
    }

    /// Waits until source feedback proves a successor was decoded while its
    /// predecessor's destination result is still held.
    async fn wait_for_received(&self, target: PgLsn) {
        tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, async {
            loop {
                let row = self
                    .database
                    .client
                    .as_ref()
                    .unwrap()
                    .query_one(
                        "select r.write_lsn from pg_stat_replication r join pg_replication_slots \
                         s on s.active_pid = r.pid where s.slot_name = $1",
                        &[&self.slot_name],
                    )
                    .await
                    .unwrap();
                if row.get::<_, Option<PgLsn>>(0).is_some_and(|lsn| lsn > target) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }

    /// Reads the source slot's acknowledged durable position.
    async fn confirmed_lsn(&self) -> PgLsn {
        replication_slot_state(self.database.client.as_ref().unwrap(), &self.slot_name).await.0
    }

    /// Waits for feedback covering durable destination work.
    async fn wait_for_flush(&self, lsn: PgLsn) {
        wait_for_replication_slot_flush_lsn(
            self.database.client.as_ref().unwrap(),
            &self.slot_name,
            lsn,
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn table_sync_quiescent_handover_does_not_persist_received_progress() {
    let _scenario = FailScenario::setup();
    let finished_copy_pause = pause_failpoint(TABLE_SYNC_AFTER_FINISHED_COPY_FP);

    init_test_tracing();

    let mut database = spawn_source_database().await;
    let database_schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let users_schema = database_schema.users_schema();
    let table_id = users_schema.id;

    // Analyze fresh catalogs before the copy snapshot to reduce PostgreSQL 14
    // background transactions during the keepalive-only handover.
    database.run_sql("analyze").await.unwrap();

    let other_database = spawn_source_database().await;
    let other_database_table = test_table_name("table_sync_keepalive_wal");
    other_database
        .create_table(other_database_table.clone(), true, &[("value", "int4 not null")])
        .await
        .unwrap();

    let store = TestStore::new();
    let (destination, mut writes_rx) = DeferredEventsDestination::new(table_id);

    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        database_schema.publication_name(),
        store.clone(),
        destination.clone(),
    );

    let finished_copy_notify =
        store.notify_on_table_state_type(table_id, TableStateType::FinishedCopy).await;

    pipeline.start().await.unwrap();

    finished_copy_notify.notified().await;

    // Drop apply checkpoint writes before generating the WAL that will become
    // the handover boundary. The apply loop continues running, but the durable
    // checkpoint cannot reach that future boundary.
    fail::cfg(APPLY_LOOP_SKIP_CHECKPOINT_FP, "return(apply)").unwrap();

    insert_users_data(&mut database, &users_schema.name, 1..=1).await;

    other_database
        .insert_values(other_database_table.clone(), &["value"], &[&1_i32])
        .await
        .unwrap();

    // The sender's next idle keepalive must advertise at least this post-commit
    // cluster WAL frontier even though the transaction emitted no event batch.
    let target_lsn = database.current_wal_flush_lsn().await.unwrap();
    wait_for_apply_worker_to_reach(&database, pipeline_id.as_str().into(), target_lsn).await;

    let table_sync_done_notify =
        store.notify_on_table_state_type(table_id, TableStateType::SyncDone).await;

    drop(finished_copy_pause);

    // The keepalive advances the catchup target without an event batch, so
    // the accepted commit needs an empty barrier to become durable.
    let (accepted_commit_end_lsn, barrier_result) =
        tokio::time::timeout(Duration::from_secs(30), async {
            let Some(DeferredEventsWrite::Batch { commit_end_lsn, result, .. }) =
                writes_rx.recv().await
            else {
                panic!("expected accepted target-table event batch");
            };
            result.send(Ok(DestinationWriteStatus::Accepted));
            let Some(DeferredEventsWrite::DurabilityBarrier { result }) = writes_rx.recv().await
            else {
                panic!("expected empty required-durability barrier");
            };

            (commit_end_lsn, result)
        })
        .await
        .expect("timed out waiting for accepted batch and durability barrier");

    // This strict gap distinguishes keepalive-only completion from a terminal
    // event batch, which the existing RequireDurable path already covers.
    assert!(accepted_commit_end_lsn < target_lsn);

    // Catchup and SyncWait are in-memory states. The last persisted state must
    // remain FinishedCopy until the required barrier confirms durability.
    let table_states = store.table_states().await;
    assert_eq!(
        table_states.get(&table_id).map(TableState::as_type),
        Some(TableStateType::FinishedCopy)
    );

    barrier_result.send(Ok(DestinationWriteStatus::Durable));

    table_sync_done_notify.notified().await;

    let TableState::SyncDone { lsn: sync_done_lsn, table_decoding_state: Some(_) } =
        store.get_table_state(table_id).await.unwrap().unwrap()
    else {
        panic!("a durable terminal barrier must persist SyncDone with its decoder");
    };
    let checkpoint_before_unpause =
        store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
    assert!(checkpoint_before_unpause.is_none_or(|checkpoint| checkpoint < sync_done_lsn));

    fail::remove(APPLY_LOOP_SKIP_CHECKPOINT_FP);

    // Generate fresh unrelated WAL after restoring checkpoint writes and wait
    // until the apply worker reports that received progress to PostgreSQL.
    // Since no destination flush occurred, quiescent coordination must not
    // persist that received LSN as an apply checkpoint.
    other_database.insert_values(other_database_table, &["value"], &[&2_i32]).await.unwrap();
    let target_lsn = database.current_wal_flush_lsn().await.unwrap();
    wait_for_apply_worker_to_reach(&database, pipeline_id.as_str().into(), target_lsn).await;

    let persisted_checkpoint_lsn =
        store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
    assert_eq!(persisted_checkpoint_lsn, checkpoint_before_unpause);
    assert!(matches!(
        store.get_table_state(table_id).await.unwrap(),
        Some(TableState::SyncDone { .. })
    ));

    pipeline.shutdown_and_wait().await.unwrap();
}

/// Directly durable writes publish feedback while intake is suspended without
/// acknowledging a buffered successor whose destination result is unresolved.
#[tokio::test(flavor = "multi_thread")]
async fn durable_flush_updates_feedback_with_intake_suspended() {
    let _scenario = FailScenario::setup();
    let mut test = IdleDurabilityTest::start().await;

    test.insert(1).await;
    let (first_lsn, first_result) = test.next_batch().await;
    let received = test.database.current_wal_flush_lsn().await.unwrap();

    test.insert(2).await;
    test.wait_for_received(received).await;
    assert!(test.writes_rx.try_recv().is_err());
    assert!(test.confirmed_lsn().await < first_lsn);

    // The successor is buffered before intake stops. Completing the first
    // write must publish its own commit without another source keepalive.
    fail::cfg(APPLY_LOOP_PAUSE_INTAKE_FP, "return").unwrap();
    first_result.send(Ok(DestinationWriteStatus::Durable));

    let (second_lsn, second_result) = test.next_batch().await;
    assert!(second_lsn > first_lsn);
    let checkpoint = test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
    assert!(checkpoint >= Some(first_lsn));
    assert!(checkpoint < Some(second_lsn));

    tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.wait_for_flush(first_lsn))
        .await
        .unwrap();
    assert!(test.confirmed_lsn().await < second_lsn);

    second_result.send(Ok(DestinationWriteStatus::Durable));

    test.wait_for_flush(second_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, second_lsn).await;
    assert!(test.writes_rx.try_recv().is_err());
}

/// Only successful replay may checkpoint a batch dispatched by a failed
/// attempt, even when the original write completed durably.
#[tokio::test(flavor = "multi_thread")]
async fn apply_retry_replays_dispatched_write_without_checkpointing() {
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let _scenario = FailScenario::setup();
    let mut test = IdleDurabilityTest::start().await;

    // Failure is injected after dispatch and before completion handling, so
    // releasing the result cannot let the failed attempt checkpoint it.
    fail::cfg(APPLY_LOOP_FAIL_AFTER_BATCH_DISPATCH_FP, "1*return(apply)").unwrap();

    test.insert(1).await;

    let (commit_lsn, result) = test.next_batch().await;
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(commit_lsn)
    );
    assert!(test.confirmed_lsn().await < commit_lsn);

    tokio::time::timeout(Duration::from_secs(10), async {
        while durability_age(&metrics.render(), test.pipeline.id()) < 1.0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let pending_age = durability_age(&metrics.render(), test.pipeline.id());

    result.send(Ok(DestinationWriteStatus::Durable));

    let (replay_lsn, replay_result) = test.next_batch().await;
    assert_eq!(replay_lsn, commit_lsn);
    assert!(durability_age(&metrics.render(), test.pipeline.id()) >= pending_age);
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(commit_lsn)
    );

    replay_result.send(Ok(DestinationWriteStatus::Durable));

    test.wait_for_flush(commit_lsn).await;
    assert_eq!(durability_age(&metrics.render(), test.pipeline.id()), 0.0);
    test.pipeline.shutdown_and_wait().await.unwrap();

    assert_checkpoint_reached(&test.store, &test.received_end_lsn, commit_lsn).await;
}

/// A failed catchup attempt recopies from a fresh snapshot even when its
/// dispatched write completed durably.
#[tokio::test(flavor = "multi_thread")]
async fn catchup_retry_recopies_after_dispatched_write() {
    let _scenario = FailScenario::setup();
    let finished_copy_pause = pause_failpoint(TABLE_SYNC_AFTER_FINISHED_COPY_FP);
    init_test_tracing();

    let mut database = spawn_source_database().await;
    let schema = setup_test_database_schema(&database, TableSelection::UsersOnly).await;
    let table_id = schema.users_schema().id;

    // Refresh catalog statistics before the snapshot to reduce PostgreSQL 14
    // background transactions during the held catchup write.
    database.run_sql("analyze").await.unwrap();

    let store = TestStore::new();
    let (destination, mut writes_rx) = DeferredEventsDestination::new(table_id);
    let destination = TestDestinationWrapper::wrap(destination);
    let pipeline_id = random_pipeline_id();
    let mut pipeline = create_pipeline(
        &database.config,
        pipeline_id.as_str(),
        schema.publication_name(),
        store.clone(),
        destination.clone(),
    );
    let finished_copy =
        store.notify_on_table_state_type(table_id, TableStateType::FinishedCopy).await;

    pipeline.start().await.unwrap();

    finished_copy.notified().await;

    insert_users_data(&mut database, &schema.users_schema().name, 1..=1).await;

    // Move the catchup target beyond the held transaction so its write uses
    // MayDefer, independently of the terminal durability barrier.
    let other_database = spawn_source_database().await;
    let other_table = test_table_name("retry_catchup_wal");
    other_database.create_table(other_table.clone(), true, &[("value", "int4")]).await.unwrap();
    other_database.insert_values(other_table, &["value"], &[&1_i32]).await.unwrap();
    let target_lsn = database.current_wal_flush_lsn().await.unwrap();
    wait_for_apply_worker_to_reach(&database, pipeline_id.as_str().into(), target_lsn).await;
    let errored = store.notify_on_table_state_type(table_id, TableStateType::Errored).await;
    let copied_again =
        store.notify_on_table_state_type(table_id, TableStateType::FinishedCopy).await;
    let synced = store.notify_on_table_sync_complete(table_id).await;
    fail::cfg(APPLY_LOOP_FAIL_AFTER_BATCH_DISPATCH_FP, "1*return(table_sync)").unwrap();
    drop(finished_copy_pause);

    let write = writes_rx.recv().await.unwrap();
    let DeferredEventsWrite::Batch { result, .. } = write else {
        panic!("Expected a catchup batch");
    };
    result.send(Ok(DestinationWriteStatus::Durable));

    errored.notified().await;
    copied_again.notified().await;
    synced.notified().await;

    pipeline.shutdown_and_wait().await.unwrap();

    assert!(writes_rx.try_recv().is_err());
    let table_rows = destination.get_table_rows().await;
    assert_table_rows_equal_ignoring_size(
        table_rows.get(&table_id).unwrap(),
        &[TableRow::new(vec![Cell::I64(1), Cell::String("user_1".to_owned()), Cell::I32(1)])],
    );
}

/// Expired debt forces a busy successor to confirm durability, and its result
/// cannot acknowledge a later buffered transaction.
#[tokio::test(flavor = "multi_thread")]
async fn durability_deadline_flushes_busy_successor_without_acknowledging_later_work() {
    let _scenario = FailScenario::setup();
    // Idle keepalives cannot settle this debt during the test.
    let mut test = IdleDurabilityTest::start_with_settle_interval(Some(600_000)).await;
    test.insert(1).await;
    let (first_lsn, first_result) = test.next_batch().await;
    let received = test.database.current_wal_flush_lsn().await.unwrap();

    test.insert(2).await;
    test.wait_for_received(received).await;
    assert!(test.writes_rx.try_recv().is_err());
    fail::cfg(APPLY_LOOP_EXPIRE_DURABILITY_FP, "1*return(apply)").unwrap();
    first_result.send(Ok(DestinationWriteStatus::Accepted));

    let write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.writes_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let DeferredEventsWrite::Batch { commit_end_lsn: second_lsn, durability, result } = write
    else {
        panic!("expected buffered work in the required-durability write");
    };
    assert_eq!(durability, WriteEventsDurability::RequireDurable);
    assert!(second_lsn > first_lsn);
    assert!(test.confirmed_lsn().await < first_lsn);
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(first_lsn)
    );

    let received = test.database.current_wal_flush_lsn().await.unwrap();
    test.insert(3).await;
    test.wait_for_received(received).await;
    // Cross the normal batch deadline so the nonterminal required write has
    // a queued successor when it completes.
    assert!(tokio::time::timeout(Duration::from_secs(2), test.writes_rx.recv()).await.is_err());
    result.send(Ok(DestinationWriteStatus::Durable));

    let (third_lsn, third_result) = test.next_batch().await;
    test.wait_for_flush(second_lsn).await;
    assert!(test.confirmed_lsn().await < third_lsn);
    assert_eq!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap(),
        Some(second_lsn)
    );

    third_result.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(third_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, third_lsn).await;
    assert!(test.writes_rx.try_recv().is_err());
}

/// Timer-driven confirmation and source feedback progress without polling
/// source messages, as required while intake is backpressured.
#[tokio::test(flavor = "multi_thread")]
async fn durability_deadline_settles_with_intake_suspended() {
    let _scenario = FailScenario::setup();
    let mut test = IdleDurabilityTest::start_with_settle_interval(Some(600_000)).await;
    test.insert(1).await;
    let (commit_lsn, result) = test.next_batch().await;
    fail::cfg(APPLY_LOOP_PAUSE_INTAKE_FP, "return").unwrap();
    fail::cfg(APPLY_LOOP_EXPIRE_DURABILITY_FP, "1*return(apply)").unwrap();
    result.send(Ok(DestinationWriteStatus::Accepted));

    let barrier = test.next_barrier().await;
    assert!(test.confirmed_lsn().await < commit_lsn);
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(commit_lsn)
    );
    barrier.send(Ok(DestinationWriteStatus::Durable));

    test.wait_for_flush(commit_lsn).await;
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, commit_lsn).await;
    // Closing the debt must disarm the timer, including while intake remains
    // suspended and no new source message can change the state.
    assert!(tokio::time::timeout(Duration::from_millis(200), test.writes_rx.recv()).await.is_err());
    test.pipeline.shutdown_and_wait().await.unwrap();
}

/// A failed deadline barrier cannot acknowledge its accepted predecessor;
/// restart must replay that commit before it can advance progress.
#[tokio::test(flavor = "multi_thread")]
async fn durability_deadline_failure_replays_unconfirmed_work() {
    let _scenario = FailScenario::setup();
    let mut test = IdleDurabilityTest::start_with_settle_interval(Some(600_000)).await;
    test.insert(1).await;
    let (commit_lsn, result) = test.next_batch().await;
    fail::cfg(APPLY_LOOP_EXPIRE_DURABILITY_FP, "1*return(apply)").unwrap();
    result.send(Ok(DestinationWriteStatus::Accepted));
    let barrier = test.next_barrier().await;
    barrier.send(Err(etl::etl_error!(
        ErrorKind::WithTimedRetry,
        "Test deadline confirmation failure"
    )));

    let (replayed_lsn, replayed_result) = test.next_batch().await;
    assert_eq!(replayed_lsn, commit_lsn);
    assert!(test.confirmed_lsn().await < commit_lsn);
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(commit_lsn)
    );
    replayed_result.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(commit_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
}

/// A deadline can confirm part of a large transaction but cannot checkpoint
/// that transaction until its commit has been sent and confirmed.
#[tokio::test(flavor = "multi_thread")]
async fn durability_deadline_during_split_transaction_keeps_commit_boundary() {
    let _scenario = FailScenario::setup();
    let mut test = IdleDurabilityTest::start_with_batch(
        Some(600_000),
        Some(BatchConfig {
            max_fill_ms: 100,
            max_bytes: NonZeroU64::new(16_384).unwrap(),
            memory_budget_ratio: 0.2,
        }),
    )
    .await;
    test.insert(1).await;
    let (first_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));

    test.database
        .run_sql(&format!(
            "insert into {} (value) select generate_series(2, 2000)",
            test.table_name
        ))
        .await
        .unwrap();
    let write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.writes_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let DeferredEventsWrite::PartialBatch { durability, result } = write else {
        panic!("expected a split transaction");
    };
    assert_eq!(durability, WriteEventsDurability::MayDefer);
    fail::cfg(APPLY_LOOP_EXPIRE_DURABILITY_FP, "1*return(apply)").unwrap();
    result.send(Ok(DestinationWriteStatus::Accepted));

    let write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.writes_rx.recv())
        .await
        .unwrap()
        .unwrap();
    // The deadline may fire before the next fragment is buffered. Both an
    // empty barrier and a buffered fragment must confirm only earlier commits.
    let result = match write {
        DeferredEventsWrite::PartialBatch { durability, result } => {
            assert_eq!(durability, WriteEventsDurability::RequireDurable);
            result
        }
        DeferredEventsWrite::DurabilityBarrier { result } => result,
        DeferredEventsWrite::Batch { .. } => {
            panic!("expected durability confirmation before the transaction commit");
        }
    };
    assert!(test.confirmed_lsn().await < first_lsn);
    result.send(Ok(DestinationWriteStatus::Durable));

    let mut write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.writes_rx.recv())
        .await
        .unwrap()
        .unwrap();
    test.wait_for_flush(first_lsn).await;
    assert_eq!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap(),
        Some(first_lsn)
    );
    let transaction_lsn = loop {
        match write {
            DeferredEventsWrite::PartialBatch { result, .. } => {
                result.send(Ok(DestinationWriteStatus::Durable));
            }
            DeferredEventsWrite::Batch { commit_end_lsn, result, .. } => {
                assert!(test.confirmed_lsn().await < commit_end_lsn);
                assert_eq!(
                    test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap(),
                    Some(first_lsn)
                );
                result.send(Ok(DestinationWriteStatus::Durable));
                break commit_end_lsn;
            }
            DeferredEventsWrite::DurabilityBarrier { .. } => panic!("unexpected extra barrier"),
        }
        write = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.writes_rx.recv())
            .await
            .unwrap()
            .unwrap();
    };
    test.wait_for_flush(transaction_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, transaction_lsn).await;
}

/// Main apply-worker durability remains visible while another table is copying.
#[tokio::test(flavor = "multi_thread")]
async fn durability_age_observes_cdc_while_another_table_is_copying() {
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let database = spawn_source_database().await;
    let streaming_name = test_table_name("durability_streaming");
    let copying_name = test_table_name("durability_copying");
    let streaming_id = database
        .create_table(streaming_name.clone(), true, &[("value", "int4 not null")])
        .await
        .unwrap();
    let copying_id = database
        .create_table(copying_name.clone(), true, &[("value", "int4 not null")])
        .await
        .unwrap();
    database.insert_values(copying_name.clone(), &["value"], &[&1_i32]).await.unwrap();
    let publication = "durability_mixed_publication";
    database
        .create_publication(publication, &[streaming_name.clone(), copying_name])
        .await
        .unwrap();
    let store = TestStore::new();
    let (destination, mut writes) = DeferredEventsDestination::new(streaming_id);
    let (fault, copy_hold) = FaultAction::hold();
    let FaultAction::HoldResponse(copy_gate) = fault else {
        panic!("FaultAction::hold must produce a hold gate");
    };
    *destination.copy_gate.lock().unwrap() = Some((copying_id, copy_gate));
    let pipeline_id = random_pipeline_id();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id.as_str(),
        publication.to_owned(),
        store.clone(),
        destination,
    )
    .with_table_sync_copy_config(TableSyncCopyConfig::SkipTables {
        table_ids: vec![streaming_id.0],
    })
    .with_max_table_sync_workers(2)
    .build();
    let synced = store.notify_on_table_sync_complete(streaming_id).await;

    pipeline.start().await.unwrap();

    synced.wait_for(Duration::from_secs(30)).notified().await;
    copy_hold.wait_reached().await;
    database.run_sql("analyze").await.unwrap();
    database.insert_values(streaming_name, &["value"], &[&1_i32]).await.unwrap();
    let write =
        tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, writes.recv()).await.unwrap().unwrap();
    let DeferredEventsWrite::Batch { result, .. } = write else {
        panic!("The first target-table write must be a nonempty batch");
    };

    tokio::time::timeout(Duration::from_secs(10), async {
        while durability_age(&metrics.render(), pipeline_id.as_str().into()) < 1.0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(store.get_table_state(copying_id).await.unwrap(), Some(TableState::DataSync)));

    result.send(Ok(DestinationWriteStatus::Durable));
    copy_hold.release_ok();
    pipeline.shutdown_and_wait().await.unwrap();
    assert_eq!(durability_age(&metrics.render(), pipeline_id.as_str().into()), -1.0);
}

/// A single accepted batch settles without another source write.
#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_settles_on_primary_keepalive() {
    let mut test = IdleDurabilityTest::start().await;
    test.insert(1).await;
    let (commit_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));
    let barrier = test.next_barrier().await;
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(commit_lsn)
    );
    assert!(test.confirmed_lsn().await < commit_lsn);

    barrier.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(commit_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, commit_lsn).await;
    assert!(test.writes_rx.try_recv().is_err());
}

/// An idle barrier must confirm durability before ETL acknowledges the commit.
#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_barrier_rejects_accepted() {
    let mut test = IdleDurabilityTest::start().await;
    test.insert(1).await;
    let (commit_end_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));

    let barrier = test.next_barrier().await;
    barrier.send(Ok(DestinationWriteStatus::Accepted));

    let error = tokio::time::timeout(IDLE_DURABILITY_WRITE_TIMEOUT, test.pipeline.wait())
        .await
        .expect("pipeline should stop after the invalid barrier reply")
        .expect_err("pipeline should reject Accepted for a durability barrier");
    assert_eq!(error.kind(), ErrorKind::DestinationError);
    assert_eq!(
        error.description(),
        Some("Destination was expected to durably persist last batch but it didn't do it")
    );
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap()
            < Some(commit_end_lsn)
    );
    assert!(test.confirmed_lsn().await < commit_end_lsn);
}

/// Later inserts are accepted during the settle window and remain undurable
/// together with the earlier write. Exported age grows from the first dispatch
/// through acceptance and keepalives until durable confirmation.
#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_allows_multiple_writes_during_settle_interval() {
    const SETTLE_AFTER_MS: u64 = 3_000;
    let metrics = etl_telemetry::metrics::init_metrics_handle().unwrap();
    let mut test = IdleDurabilityTest::start_with_settle_interval(Some(SETTLE_AFTER_MS)).await;
    let pipeline_id = test.pipeline.id();

    test.insert(1).await;
    let (first_lsn, first_result) = test.next_batch().await;

    // Hold the first result until sampling observes its age before acceptance.
    tokio::time::timeout(Duration::from_secs(10), async {
        while durability_age(&metrics.render(), pipeline_id.clone()) < 1.0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let pending_age = durability_age(&metrics.render(), pipeline_id.clone());
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(first_lsn)
    );
    let accepted_at = Instant::now();
    first_result.send(Ok(DestinationWriteStatus::Accepted));

    let mut previous_lsn = first_lsn;
    for value in [2, 3] {
        test.insert(value).await;
        let (lsn, result) = test.next_batch().await;
        assert!(lsn > previous_lsn);
        assert!(accepted_at.elapsed() < Duration::from_millis(SETTLE_AFTER_MS));
        assert!(durability_age(&metrics.render(), pipeline_id.clone()) >= pending_age);
        result.send(Ok(DestinationWriteStatus::Accepted));
        previous_lsn = lsn;
    }
    assert!(test.confirmed_lsn().await < first_lsn);

    let barrier = test.next_barrier().await;
    assert!(accepted_at.elapsed() >= Duration::from_millis(SETTLE_AFTER_MS));
    assert!(durability_age(&metrics.render(), pipeline_id.clone()) >= pending_age + 2.0);
    assert!(test.confirmed_lsn().await < first_lsn);
    barrier.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(previous_lsn).await;
    assert_eq!(durability_age(&metrics.render(), pipeline_id.clone()), 0.0);
    test.pipeline.shutdown_and_wait().await.unwrap();
    assert_eq!(durability_age(&metrics.render(), pipeline_id), -1.0);
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, previous_lsn).await;
}

/// Without a settle window, a keepalive can start a barrier immediately; a
/// later insert must wait for that already-dispatched barrier to complete.
#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_serializes_writes_after_immediate_idle_barrier() {
    let mut test = IdleDurabilityTest::start().await;
    test.insert(1).await;
    let (_commit_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));
    let barrier = test.next_barrier().await;

    test.insert(2).await;
    assert!(tokio::time::timeout(Duration::from_secs(2), test.writes_rx.recv()).await.is_err());
    barrier.send(Ok(DestinationWriteStatus::Durable));
    let (commit_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(commit_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_buffers_resumed_traffic_without_acknowledging_it() {
    let mut test = IdleDurabilityTest::start().await;
    test.insert(1).await;
    let (first_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));
    let barrier = test.next_barrier().await;
    let activities = activity::snapshot();
    assert_eq!(activities.len(), 1);
    let observed_at = activities[0].last_observed_at();

    let received_target = test.database.current_wal_flush_lsn().await.unwrap();
    test.insert(2).await;
    // Feedback proves the new transaction was decoded while the barrier was
    // held. Waiting beyond the batch deadline also exercises queued flushing.
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let row = test
                .database
                .client
                .as_ref()
                .unwrap()
                .query_one(
                    "select r.write_lsn from pg_stat_replication r join pg_replication_slots s on \
                     s.active_pid = r.pid where s.slot_name = $1",
                    &[&test.slot_name],
                )
                .await
                .unwrap();
            if row.get::<_, Option<PgLsn>>(0).is_some_and(|lsn| lsn > received_target) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), test.writes_rx.recv()).await.is_err());
    assert!(test.confirmed_lsn().await < first_lsn);
    // The loop remains active while it can process source messages, even with
    // a pending destination barrier.
    assert!(activity::snapshot()[0].last_observed_at() > observed_at);

    barrier.send(Ok(DestinationWriteStatus::Durable));
    let (second_lsn, second_result) = test.next_batch().await;
    assert!(second_lsn > first_lsn);
    test.wait_for_flush(first_lsn).await;
    let confirmed_lsn = test.confirmed_lsn().await;
    assert!(confirmed_lsn >= first_lsn && confirmed_lsn < second_lsn);
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, first_lsn).await;
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(second_lsn)
    );

    second_result.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(second_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, second_lsn).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_failure_replays_the_unconfirmed_commit() {
    let mut test = IdleDurabilityTest::start().await;
    test.insert(1).await;
    let (commit_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));
    let barrier = test.next_barrier().await;
    barrier.send(Err(etl::etl_error!(ErrorKind::WithTimedRetry, "Test durability failure")));

    let (replayed_lsn, replayed_result) = test.next_batch().await;
    assert_eq!(replayed_lsn, commit_lsn);
    assert!(
        test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap() < Some(commit_lsn)
    );
    assert!(test.confirmed_lsn().await < commit_lsn);
    replayed_result.send(Ok(DestinationWriteStatus::Durable));
    test.wait_for_flush(commit_lsn).await;
    test.pipeline.shutdown_and_wait().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_shutdown_drains_the_existing_barrier() {
    let mut test = IdleDurabilityTest::start().await;
    test.insert(1).await;
    let (commit_lsn, result) = test.next_batch().await;
    result.send(Ok(DestinationWriteStatus::Accepted));
    let barrier = test.next_barrier().await;

    test.pipeline.shutdown();
    let shutdown = test.pipeline.wait();
    tokio::pin!(shutdown);
    assert!(tokio::time::timeout(Duration::from_millis(100), &mut shutdown).await.is_err());
    barrier.send(Ok(DestinationWriteStatus::Durable));
    tokio::time::timeout(Duration::from_secs(30), shutdown).await.unwrap().unwrap();
    assert_checkpoint_reached(&test.store, &test.received_end_lsn, commit_lsn).await;
    assert!(test.writes_rx.try_recv().is_err());
}

/// Failed draining barriers preserve replay progress and the worker's error
/// policy: cancellation ends a retry wait, while non-retriable errors
/// propagate.
#[tokio::test(flavor = "multi_thread")]
async fn idle_durability_shutdown_preserves_error_policy_and_checkpoint() {
    for kind in [ErrorKind::WithTimedRetry, ErrorKind::WithNoRetry] {
        let mut test = IdleDurabilityTest::start().await;
        test.insert(1).await;
        let (commit_lsn, result) = test.next_batch().await;
        result.send(Ok(DestinationWriteStatus::Accepted));
        let barrier = test.next_barrier().await;

        test.pipeline.shutdown();
        barrier.send(Err(etl::etl_error!(kind, "Test shutdown write failure")));
        let result = test.pipeline.wait().await;

        if kind == ErrorKind::WithTimedRetry {
            result.unwrap();
        } else {
            assert!(result.unwrap_err().kinds().contains(&kind));
        }
        assert!(
            test.store.get_replication_checkpoint(WorkerType::Apply).await.unwrap()
                < Some(commit_lsn)
        );
        assert!(test.writes_rx.try_recv().is_err());
    }
}
