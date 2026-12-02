use std::{
    collections::HashSet,
    sync::Arc,
    time::{Duration, Instant},
};

use futures::FutureExt;
use tokio_postgres::types::{PgLsn, Type};
use tokio_util::sync::CancellationToken;

use crate::{
    activity::{ActivityKind, ActivityRegistration},
    data::SizeHint,
    destination::{
        ApplyLoopAsyncResultMetadata, DestinationWriteStatus, PendingWriteEventsResult,
        WriteEventsDurability, WriteEventsResult,
    },
    error::ErrorKind,
    etl_error,
    event::{BeginEvent, Event},
    replication::{
        ReplicationLagMetrics, TableDecodingState,
        apply::{
            ApplyLoop, ApplyLoopResult, ApplyLoopState, EventBatch, ExitIntent, OpenTransaction,
            ReplicationProgress, schema_cleanup_retention_snapshot_id,
        },
        state::{StoredTableDecodingState, TableState},
    },
    runtime::build_error_handling_policy,
    schema::{
        ColumnSchema, IdentityMask, ReplicatedTableSchema, ReplicationMask, SnapshotId, TableId,
        TableName, TableSchema,
    },
    source_payload_metadata::StreamingPayloadMetadata,
    store::MemoryStore,
    test_utils::memory_destination::MemoryDestination,
};

/// Apply loop type used to test retry handling independently of a pipeline.
type TestApplyLoop = ApplyLoop<MemoryStore, MemoryDestination<MemoryStore>>;

/// Creates a synthetic composite snapshot ID for tests.
fn test_snapshot_id(commit_lsn: u64, message_lsn: u64) -> SnapshotId {
    SnapshotId::new(PgLsn::from(commit_lsn), PgLsn::from(message_lsn))
}

/// Creates completion metadata for a pending batch in retry tests.
fn flush_metadata(durability: WriteEventsDurability) -> ApplyLoopAsyncResultMetadata {
    ApplyLoopAsyncResultMetadata {
        commit_end_lsn: Some(100.into()),
        durability,
        event_count: 1,
        relation_table_ids: HashSet::new(),
        streaming_payload_metadata: StreamingPayloadMetadata::default(),
        dispatched_at: Instant::now(),
    }
}

/// A failed attempt waits for completion in either durability mode.
/// Accepted results need no extra barrier because the attempt cannot
/// checkpoint them.
#[test]
fn retry_waits_for_dispatched_completion() {
    for durability in [WriteEventsDurability::MayDefer, WriteEventsDurability::RequireDurable] {
        for status in [DestinationWriteStatus::Durable, DestinationWriteStatus::Accepted] {
            let token = CancellationToken::new();
            let (result, pending) = WriteEventsResult::new(flush_metadata(durability));

            let settled = TestApplyLoop::settle_pending_flush_on_error(
                etl_error!(ErrorKind::SourceConnectionFailed, "Source disconnected"),
                Some(pending),
                &token,
            );
            tokio::pin!(settled);
            assert!(settled.as_mut().now_or_never().is_none());

            result.send(Ok(status));

            assert_eq!(settled.now_or_never().unwrap().kind(), ErrorKind::SourceConnectionFailed);
        }
    }
}

/// A late terminal write error must override the source's retry policy.
#[test]
fn retry_preserves_destination_error_policy() {
    let token = CancellationToken::new();
    let (result, pending) = WriteEventsResult::new(flush_metadata(WriteEventsDurability::MayDefer));

    result.send(Err(etl_error!(
        ErrorKind::DestinationAuthenticationError,
        "Destination authentication failed"
    )));

    let error = TestApplyLoop::settle_pending_flush_on_error(
        etl_error!(ErrorKind::SourceConnectionFailed, "Source disconnected"),
        Some(pending),
        &token,
    )
    .now_or_never()
    .unwrap();

    assert_eq!(
        error.kinds(),
        vec![ErrorKind::DestinationAuthenticationError, ErrorKind::SourceConnectionFailed]
    );
    assert!(!build_error_handling_policy(&error).should_retry());
}

/// Shutdown stops retrying, so it can interrupt a failed attempt's wait.
#[test]
fn shutdown_interrupts_retry_completion_wait() {
    let token = CancellationToken::new();
    let (_result, pending) =
        WriteEventsResult::new(flush_metadata(WriteEventsDurability::MayDefer));

    let settled = TestApplyLoop::settle_pending_flush_on_error(
        etl_error!(ErrorKind::SourceConnectionFailed, "Source disconnected"),
        Some(pending),
        &token,
    );
    tokio::pin!(settled);
    assert!(settled.as_mut().now_or_never().is_none());

    token.cancel();

    assert_eq!(settled.now_or_never().unwrap().kind(), ErrorKind::SourceConnectionFailed);
}

/// Terminal failures still return immediately rather than draining work.
#[test]
fn terminal_error_does_not_wait_for_dispatched_completion() {
    let token = CancellationToken::new();
    let (_result, pending) =
        WriteEventsResult::new(flush_metadata(WriteEventsDurability::MayDefer));

    let error = TestApplyLoop::settle_pending_flush_on_error(
        etl_error!(ErrorKind::SourceSchemaError, "Invalid source schema"),
        Some(pending),
        &token,
    );

    assert_eq!(error.now_or_never().unwrap().kind(), ErrorKind::SourceSchemaError);
}

fn replicated_schema(snapshot_id: SnapshotId) -> ReplicatedTableSchema {
    let table_schema = TableSchema::with_snapshot_id(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1)],
        snapshot_id,
    );

    ReplicatedTableSchema::from_masks(
        Arc::new(table_schema),
        ReplicationMask::from_bytes(vec![1]),
        IdentityMask::from_bytes(vec![1]),
    )
}

/// Builds a table-independent event for batch bookkeeping tests.
fn begin_event() -> Event {
    Event::Begin(BeginEvent { commit_lsn: PgLsn::from(1), tx_ordinal: 0, timestamp: 0, xid: 1 })
}

#[test]
fn event_batch_sums_event_size_hints() {
    let mut batch = EventBatch::with_capacity(8);

    let event = begin_event();
    let event_size_hint_bytes = event.size_hint();
    batch.push(event, StreamingPayloadMetadata::default());
    batch.push(begin_event(), StreamingPayloadMetadata::default());

    assert_eq!(batch.size_hint_bytes(), 2 * event_size_hint_bytes);
}

/// Returns the complete decoder captured by a test `SyncDone` state.
fn sync_done_decoding_state(table_state: &TableState) -> (PgLsn, &StoredTableDecodingState) {
    let TableState::SyncDone { lsn, table_decoding_state: Some(table_decoding_state) } =
        table_state
    else {
        panic!("test table state should contain SyncDone decoding state");
    };

    (*lsn, table_decoding_state)
}

#[test]
fn schema_cleanup_excludes_replayable_transaction_at_checkpoint() {
    let destination_snapshot_id = SnapshotId::new(PgLsn::from(300), PgLsn::from(100));

    assert_eq!(
        schema_cleanup_retention_snapshot_id(PgLsn::from(200), destination_snapshot_id),
        test_snapshot_id(199, u64::MAX)
    );
    assert_eq!(
        schema_cleanup_retention_snapshot_id(PgLsn::from(300), destination_snapshot_id),
        test_snapshot_id(299, u64::MAX)
    );
    assert_eq!(
        schema_cleanup_retention_snapshot_id(PgLsn::from(400), destination_snapshot_id),
        destination_snapshot_id
    );
    assert_eq!(
        schema_cleanup_retention_snapshot_id(PgLsn::from(0), SnapshotId::initial()),
        SnapshotId::initial()
    );

    let max_commit_first_message = SnapshotId::new(PgLsn::from(u64::MAX), PgLsn::from(0));
    assert_eq!(
        schema_cleanup_retention_snapshot_id(PgLsn::from(u64::MAX - 1), max_commit_first_message),
        test_snapshot_id(u64::MAX - 2, u64::MAX)
    );
    assert_eq!(
        schema_cleanup_retention_snapshot_id(PgLsn::from(u64::MAX), max_commit_first_message),
        test_snapshot_id(u64::MAX - 1, u64::MAX)
    );
    assert_eq!(
        schema_cleanup_retention_snapshot_id(PgLsn::from(u64::MAX), SnapshotId::max()),
        test_snapshot_id(u64::MAX - 1, u64::MAX)
    );
}

#[test]
fn stored_sync_done_decoder_materializes_schema_and_masks() {
    let snapshot_id = test_snapshot_id(20_u64, 20_u64);
    let replicated_table_schema = replicated_schema(snapshot_id);
    let table_state = TableState::sync_done(21.into(), &replicated_table_schema);
    let (sync_done_lsn, table_decoding_state) = sync_done_decoding_state(&table_state);

    let loaded_schema = table_decoding_state
        .materialize(Arc::new(replicated_table_schema.inner().clone()), sync_done_lsn)
        .unwrap();
    assert_eq!(loaded_schema.inner().snapshot_id, snapshot_id);
    assert_eq!(loaded_schema.replication_mask(), replicated_table_schema.replication_mask());
    assert_eq!(loaded_schema.identity_mask(), replicated_table_schema.identity_mask());
}

#[test]
fn repeated_pending_relations_retain_previous_masks_for_the_latest_schema() {
    let previous_snapshot_id = test_snapshot_id(10, 10);
    let first_pending_snapshot_id = test_snapshot_id(20, 20);
    let second_pending_snapshot_id = test_snapshot_id(30, 30);
    let previous_schema = replicated_schema(previous_snapshot_id);
    let previous_replication_mask = previous_schema.replication_mask().clone();
    let previous_identity_mask = previous_schema.identity_mask().clone();
    let second_table_schema =
        Arc::new(replicated_schema(second_pending_snapshot_id).inner().clone());

    let first_pending = TableDecodingState::pending_relation(
        first_pending_snapshot_id,
        Some(TableDecodingState::WithSchema(previous_schema)),
    );
    let second_pending =
        TableDecodingState::pending_relation(second_pending_snapshot_id, Some(first_pending));

    let TableDecodingState::PendingRelation {
        snapshot_id,
        previous_relation_masks: Some(previous_relation_masks),
    } = second_pending
    else {
        panic!("expected pending relation state");
    };
    assert_eq!(snapshot_id, second_pending_snapshot_id);
    let pending_schema = previous_relation_masks.materialize(second_table_schema);
    assert_eq!(pending_schema.inner().snapshot_id, second_pending_snapshot_id);
    assert_eq!(pending_schema.replication_mask(), &previous_replication_mask);
    assert_eq!(pending_schema.identity_mask(), &previous_identity_mask);
}

#[test]
fn pending_relation_without_previous_state_has_no_local_fallback_masks() {
    let snapshot_id = test_snapshot_id(20, 20);
    let pending = TableDecodingState::pending_relation(snapshot_id, None);

    assert!(matches!(
        pending,
        TableDecodingState::PendingRelation { previous_relation_masks: None, .. }
    ));
}

fn state_with_progress_at(lsn: u64) -> ApplyLoopState {
    let activity_registration = ActivityRegistration::register(ActivityKind::WalApply {
        wal_sender_timeout: std::time::Duration::from_secs(60),
    });

    ApplyLoopState::new(
        activity_registration.handle(),
        ReplicationProgress::new(lsn.into()),
        ReplicationLagMetrics::create(lsn.into(), false),
        SnapshotId::initial(),
    )
}

fn pending_write_result() -> (WriteEventsResult, PendingWriteEventsResult) {
    WriteEventsResult::new(ApplyLoopAsyncResultMetadata {
        commit_end_lsn: Some(200.into()),
        durability: WriteEventsDurability::MayDefer,
        event_count: 1,
        relation_table_ids: HashSet::new(),
        streaming_payload_metadata: StreamingPayloadMetadata::default(),
        dispatched_at: Instant::now(),
    })
}

/// Repeated accepted results retain the earliest deadline, even when a
/// newer completed commit is already buffered for the next dispatch.
#[test]
fn durability_deadline_does_not_slide_on_accepted_results() {
    let mut state = state_with_progress_at(100);
    assert!(state.durability_deadline().is_none());
    assert!(!state.durability_overdue());
    let first_accepted_at = Instant::now() - Duration::from_secs(61);
    let mut metadata = flush_metadata(WriteEventsDurability::MayDefer);
    metadata.dispatched_at = first_accepted_at - Duration::from_secs(1);
    metadata.commit_end_lsn = Some(200.into());
    state.record_accepted_write(&metadata, first_accepted_at);
    let deadline = state.durability_deadline();
    assert_eq!(deadline, Some(first_accepted_at + Duration::from_secs(60)));

    state.update_last_commit_end_lsn(Some(400.into()));
    metadata.dispatched_at = Instant::now();
    for commit in [None, Some(300.into())] {
        metadata.commit_end_lsn = commit;
        state.record_accepted_write(&metadata, Instant::now());
        assert_eq!(state.durability_deadline(), deadline);
        assert!(state.durability_overdue());
        assert_eq!(state.last_commit_end_lsn, Some(400.into()));
        assert_eq!(state.checkpoint_lsn(), PgLsn::from(100));
    }
}

#[test]
fn idle_durability_requires_idle_accepted_work() {
    let mut state = state_with_progress_at(100);

    // Only accepted work at an idle boundary may start a durability
    // barrier.
    assert!(!state.can_settle_idle_durability());
    state.update_last_commit_end_lsn(Some(200.into()));
    assert!(state.can_settle_idle_durability());

    state.open_transaction = Some(OpenTransaction::new(300.into()));
    assert!(!state.can_settle_idle_durability());
    state.open_transaction = None;

    state.event_batch.push(begin_event(), StreamingPayloadMetadata::default());
    assert!(!state.can_settle_idle_durability());
    state.event_batch.take();

    let (_result, pending) = WriteEventsResult::new(ApplyLoopAsyncResultMetadata {
        commit_end_lsn: Some(200.into()),
        durability: WriteEventsDurability::RequireDurable,
        event_count: 0,
        relation_table_ids: HashSet::new(),
        streaming_payload_metadata: StreamingPayloadMetadata::default(),
        dispatched_at: Instant::now(),
    });
    state.record_dispatched_flush(pending);
    assert!(!state.can_settle_idle_durability());

    for exit_intent in [ExitIntent::Pause, ExitIntent::Complete] {
        let mut state = state_with_progress_at(100);
        state.update_last_commit_end_lsn(Some(200.into()));
        state.record_exit_intent(Some(exit_intent));
        assert!(!state.can_settle_idle_durability());
    }

    let mut state = state_with_progress_at(100);
    state.update_last_commit_end_lsn(Some(200.into()));
    state.start_draining_for_shutdown();
    assert!(!state.can_settle_idle_durability());
}

#[test]
fn abandoning_work_for_shutdown_pauses_and_keeps_the_flush_checkpoint() {
    let mut state = state_with_progress_at(100);
    state.update_last_received_lsn(300.into());
    let (_result, pending) = pending_write_result();
    state.record_dispatched_flush(pending);
    state.event_batch.push(begin_event(), StreamingPayloadMetadata::default());
    state.queue_batch_behind_flush();
    state.set_flush_deadline_if_needed(std::time::Duration::from_secs(60));
    // The in-flight write may be the terminal catch-up batch of a table
    // sync, whose completion was requested at its commit.
    state.record_exit_intent(Some(ExitIntent::Complete));

    assert_eq!(state.abandon_work_for_shutdown(), 1);

    assert!(!state.has_unresolved_batch_work());
    assert!(state.flush_deadline().is_none());
    // Nothing abandoned became durable, so the sync is not complete.
    assert!(matches!(state.exit_result(), Some(ApplyLoopResult::Paused)));
    // Nothing abandoned is confirmed to PostgreSQL: feedback reports the
    // last flush, not the last received LSN.
    assert_eq!(state.checkpoint_lsn(), PgLsn::from(100));
}

#[test]
fn abandoning_an_in_flight_write_without_a_buffered_batch() {
    let mut state = state_with_progress_at(100);
    state.update_last_received_lsn(300.into());
    let (_result, pending) = pending_write_result();
    state.record_dispatched_flush(pending);

    assert_eq!(state.abandon_work_for_shutdown(), 0);

    assert!(!state.has_unresolved_batch_work());
    assert!(matches!(state.exit_result(), Some(ApplyLoopResult::Paused)));
    assert_eq!(state.checkpoint_lsn(), PgLsn::from(100));
}

#[test]
fn abandoning_nothing_keeps_a_completed_handoff() {
    let mut state = state_with_progress_at(100);
    state.update_last_received_lsn(300.into());
    state.record_exit_intent(Some(ExitIntent::Complete));

    assert_eq!(state.abandon_work_for_shutdown(), 0);

    assert!(matches!(state.exit_result(), Some(ApplyLoopResult::Completed)));
    // With nothing received but unwritten, the received LSN stays a safe
    // frontier.
    assert_eq!(state.checkpoint_lsn(), PgLsn::from(300));
}

/// Generative checks that relation metadata materializes into a decoder
/// whose positional columns are the relation's columns.
///
/// Tuple data is decoded positionally against the replicated schema that
/// [`ApplyLoop::materialize_relation_schema`] builds, so whenever that
/// materialization succeeds, its columns must be the relation's columns in
/// relation order with the relation's types. Any disagreement lands source
/// values in the wrong destination columns or decodes them with the wrong
/// type.
#[cfg(feature = "test-utils")]
mod relation_agreement_properties {
    use std::sync::Arc;

    use bytes::{BufMut, Bytes, BytesMut};
    use postgres_replication::protocol::{
        LogicalReplicationMessage, RelationBody, ReplicaIdentity,
    };
    use proptest::{
        bool::weighted,
        collection::vec,
        prop_assert_eq, prop_oneof,
        strategy::{Just, Strategy},
        test_runner::TestCaseError,
    };
    use tokio_postgres::types::{Kind, Type};

    use crate::{
        postgres::codec::{RelationSchemaMismatchKind, replicated_table_schema_from_relation},
        schema::{ColumnSchema, TableId, TableName, TableSchema},
        test_utils::property::run_property,
    };

    /// Relation OID used by every generated relation.
    const RELATION_ID: u32 = 16_384;

    /// Upper bound on the number of source columns.
    const MAX_COLUMNS: usize = 8;

    /// Exact column names the generator draws from.
    const NAME_POOL: [&str; 10] = ["id", "a", "b", "c", "d", "e", "f", "g", "h", "i"];

    /// Column types the generator assigns.
    const COLUMN_TYPES: [Type; 6] =
        [Type::INT4, Type::INT8, Type::TEXT, Type::NUMERIC, Type::TIMESTAMP, Type::TIMESTAMPTZ];

    /// How the stored snapshot differs from the table that produced the
    /// relation message.
    #[derive(Debug, Clone)]
    enum StaleSnapshot {
        /// The stored snapshot is current.
        Current,
        /// The source added the column at this index after the snapshot.
        ColumnAdded(usize),
        /// The source dropped a column that the snapshot still has, at
        /// this index and with this type.
        ColumnDropped(usize, usize),
        /// The source renamed columns so that these swaps of the current
        /// names produce the snapshot's names.
        NamesPermuted(Vec<(usize, usize)>),
        /// The source changed the type of the column at this index; the
        /// snapshot holds this older type.
        TypeChanged(usize, usize),
    }

    /// One relation message and the stored snapshot it is applied to.
    #[derive(Debug, Clone)]
    struct RelationCase {
        /// Replica identity byte as pgoutput sends it.
        replica_identity: u8,
        /// Relation columns as name, type, and identity flag.
        relation_columns: Vec<(String, Type, bool)>,
        /// Stored snapshot columns in `attnum` order.
        stored_columns: Vec<(String, Type)>,
        /// Stored primary-key column names in key order.
        stored_primary_key: Vec<String>,
    }

    /// Generates the current source table and how the stored snapshot is
    /// stale relative to it.
    fn relation_case(
        stale_snapshot: impl Strategy<Value = StaleSnapshot>,
    ) -> impl Strategy<Value = RelationCase> {
        (
            1..=MAX_COLUMNS,
            Just(NAME_POOL.to_vec()).prop_shuffle(),
            vec(0..COLUMN_TYPES.len(), MAX_COLUMNS),
            vec(weighted(0.8), MAX_COLUMNS),
            vec(weighted(0.4), MAX_COLUMNS),
            prop_oneof![Just(b'd'), Just(b'i'), Just(b'f'), Just(b'n')],
            stale_snapshot,
        )
            .prop_map(
                |(column_count, names, types, published, identity, replica_identity, stale)| {
                    let current: Vec<(String, Type)> = (0..column_count)
                        .map(|index| (names[index].to_owned(), COLUMN_TYPES[types[index]].clone()))
                        .collect();

                    // pgoutput sends only published columns, flags every
                    // sent column under `FULL`, and flags none under
                    // `NOTHING`.
                    let relation_columns: Vec<(String, Type, bool)> = current
                        .iter()
                        .enumerate()
                        .filter(|(index, _)| published[*index])
                        .map(|(index, (name, typ))| {
                            let flagged = match replica_identity {
                                b'f' => true,
                                b'n' => false,
                                _ => identity[index],
                            };
                            (name.clone(), typ.clone(), flagged)
                        })
                        .collect();

                    let mut stored_columns = current;
                    match stale {
                        StaleSnapshot::Current => {}
                        StaleSnapshot::ColumnAdded(index) => {
                            stored_columns.remove(index % column_count);
                        }
                        StaleSnapshot::ColumnDropped(index, type_index) => {
                            // Pool names past `column_count` are unused by
                            // the current table, so the dropped name is
                            // unique; a full pool has no spare name.
                            if let Some(name) = names.get(column_count) {
                                stored_columns.insert(
                                    index % (column_count + 1),
                                    ((*name).to_owned(), COLUMN_TYPES[type_index].clone()),
                                );
                            }
                        }
                        StaleSnapshot::NamesPermuted(swaps) => {
                            for (left, right) in swaps {
                                let left = left % column_count;
                                let right = right % column_count;
                                let left_name = stored_columns[left].0.clone();
                                let right_name =
                                    std::mem::replace(&mut stored_columns[right].0, left_name);
                                stored_columns[left].0 = right_name;
                            }
                        }
                        StaleSnapshot::TypeChanged(index, type_index) => {
                            stored_columns[index % column_count].1 =
                                COLUMN_TYPES[type_index].clone();
                        }
                    }

                    // A current snapshot records the key pgoutput flags
                    // under default identity.
                    let stored_primary_key = if replica_identity == b'd' {
                        relation_columns
                            .iter()
                            .filter(|(_, _, flagged)| *flagged)
                            .map(|(name, _, _)| name.clone())
                            .collect()
                    } else {
                        Vec::new()
                    };

                    RelationCase {
                        replica_identity,
                        relation_columns,
                        stored_columns,
                        stored_primary_key,
                    }
                },
            )
    }

    /// Generates current snapshots and stale names, types, and columns.
    fn snapshot_staleness() -> impl Strategy<Value = StaleSnapshot> {
        prop_oneof![
            Just(StaleSnapshot::Current),
            (0..MAX_COLUMNS).prop_map(StaleSnapshot::ColumnAdded),
            (0..=MAX_COLUMNS, 0..COLUMN_TYPES.len()).prop_map(|(index, type_index)| {
                StaleSnapshot::ColumnDropped(index, type_index)
            }),
            vec((0..MAX_COLUMNS, 0..MAX_COLUMNS), 1..=3).prop_map(StaleSnapshot::NamesPermuted),
            (0..MAX_COLUMNS, 0..COLUMN_TYPES.len())
                .prop_map(|(index, type_index)| { StaleSnapshot::TypeChanged(index, type_index) }),
        ]
    }

    /// Encodes a pgoutput `RELATION` message.
    fn encode_relation(case: &RelationCase) -> Bytes {
        let mut bytes = BytesMut::new();
        bytes.put_u8(b'R');
        bytes.put_u32(RELATION_ID);
        bytes.put_slice(b"public\0");
        bytes.put_slice(b"t\0");
        bytes.put_u8(case.replica_identity);
        bytes.put_i16(i16::try_from(case.relation_columns.len()).unwrap());
        for (name, typ, flagged) in &case.relation_columns {
            bytes.put_i8(i8::from(*flagged));
            bytes.put_slice(name.as_bytes());
            bytes.put_u8(0);
            bytes.put_u32(typ.oid());
            bytes.put_i32(-1);
        }
        bytes.freeze()
    }

    /// Parses relation bytes with the same parser the replication stream
    /// uses.
    fn parse_relation(bytes: &Bytes) -> RelationBody {
        let LogicalReplicationMessage::Relation(body) =
            LogicalReplicationMessage::parse(bytes).unwrap()
        else {
            panic!("encoded relation should parse as a relation message");
        };
        body
    }

    /// Builds the stored snapshot a relation is materialized against.
    fn stored_schema(case: &RelationCase) -> Arc<TableSchema> {
        Arc::new(TableSchema::new(
            TableId::new(RELATION_ID),
            TableName::new("public".to_owned(), "t".to_owned()),
            case.stored_columns
                .iter()
                .enumerate()
                .map(|(index, (name, typ))| {
                    let attnum = i32::try_from(index + 1).unwrap();
                    let key_position = case
                        .stored_primary_key
                        .iter()
                        .position(|key| key == name)
                        .map(|position| i32::try_from(position + 1).unwrap());
                    ColumnSchema::new(name.clone(), typ.clone(), -1, attnum, true)
                        .with_primary_key_ordinal_position(key_position)
                })
                .collect(),
        ))
    }

    /// Returns how a case's relation disagrees with its materialized
    /// decoder.
    fn mismatch_kind(case: &RelationCase) -> Option<RelationSchemaMismatchKind> {
        let relation = parse_relation(&encode_relation(case));
        let (_, mismatch) =
            replicated_table_schema_from_relation(stored_schema(case), &relation).unwrap();
        mismatch.map(|mismatch| mismatch.kind())
    }

    /// Checks that a successful materialization is reported as a mismatch
    /// exactly when it disagrees with the relation position by position.
    fn check_relation_agreement(case: &RelationCase) -> Result<(), TestCaseError> {
        let relation = parse_relation(&encode_relation(case));
        let Ok((replicated_table_schema, mismatch)) =
            replicated_table_schema_from_relation(stored_schema(case), &relation)
        else {
            return Ok(());
        };

        // Generated cases always use modifier -1; the dedicated
        // `relation_with_changed_type_modifier_is_detected` test covers
        // modifier mismatches.
        let decoder_columns: Vec<(String, u32)> = replicated_table_schema
            .column_schemas()
            .map(|column| (column.name.clone(), column.typ.oid()))
            .collect();
        let relation_columns: Vec<(String, u32)> = relation
            .columns()
            .iter()
            .map(|column| (column.name().unwrap().to_owned(), column.type_id().cast_unsigned()))
            .collect();
        prop_assert_eq!(mismatch.is_some(), decoder_columns != relation_columns);
        if mismatch.is_some() {
            return Ok(());
        }

        let decoder_identity: Vec<&str> = replicated_table_schema
            .identity_column_schemas()
            .map(|column| column.name.as_str())
            .collect();
        let relation_identity: Vec<&str> = relation
            .columns()
            .iter()
            .filter(|column| {
                matches!(relation.replica_identity(), ReplicaIdentity::Full)
                    || column.flags() & 1 == 1
            })
            .map(|column| column.name().unwrap())
            .collect();
        prop_assert_eq!(decoder_identity, relation_identity);

        Ok(())
    }

    /// Builds a fully published default-identity case.
    fn published_case(
        relation_columns: &[(&str, Type)],
        stored_columns: &[(&str, Type)],
    ) -> RelationCase {
        RelationCase {
            replica_identity: b'd',
            relation_columns: relation_columns
                .iter()
                .map(|(name, typ)| ((*name).to_owned(), typ.clone(), false))
                .collect(),
            stored_columns: stored_columns
                .iter()
                .map(|(name, typ)| ((*name).to_owned(), typ.clone()))
                .collect(),
            stored_primary_key: Vec::new(),
        }
    }

    /// Current and stale snapshots are reported exactly when they misalign
    /// tuple columns, and otherwise keep identity columns aligned.
    #[test]
    fn relation_materialization_agrees_with_relation_columns() {
        run_property(
            "relation materialization agreement",
            &relation_case(snapshot_staleness()),
            check_relation_agreement,
        );
    }

    /// A stale snapshot after a name swap would exchange the row's values.
    #[test]
    fn relation_with_swapped_column_names_is_detected() {
        let case = published_case(
            &[("b", Type::INT4), ("a", Type::INT4)],
            &[("a", Type::INT4), ("b", Type::INT4)],
        );

        assert_eq!(mismatch_kind(&case), Some(RelationSchemaMismatchKind::NameOrder));
    }

    /// A harmless difference in an earlier column must not hide a later
    /// swap that would exchange the row's values.
    #[test]
    fn swap_after_text_compatible_type_change_is_detected() {
        let case = published_case(
            &[("label", Type::TEXT), ("b", Type::INT4), ("a", Type::INT4)],
            &[("label", Type::VARCHAR), ("a", Type::INT4), ("b", Type::INT4)],
        );

        assert_eq!(mismatch_kind(&case), Some(RelationSchemaMismatchKind::NameOrder));
    }

    /// A primary key changed without a captured snapshot would leave
    /// key-based destinations deduplicating on the old key.
    #[test]
    fn relation_with_changed_primary_key_is_detected() {
        // GIVEN: a stored snapshot keyed on `id` alone.
        let mut case = published_case(
            &[("id", Type::INT4), ("region", Type::TEXT)],
            &[("id", Type::INT4), ("region", Type::TEXT)],
        );
        case.stored_primary_key = vec!["id".to_owned()];

        // WHEN: the relation flags `(id, region)` as its default identity.
        for column in &mut case.relation_columns {
            column.2 = true;
        }

        // THEN: the key change is reported as misaligning.
        assert_eq!(mismatch_kind(&case), Some(RelationSchemaMismatchKind::PrimaryKey));
    }

    /// Default identity flags agree with the stored key; a relation that
    /// flags no key, as for a deferrable or invalid key, and the flags of
    /// explicit-index or full identity never imply a key change.
    #[test]
    fn relation_key_flags_match_only_default_identity_primary_keys() {
        // GIVEN: matching columns where only `id` is the stored key.
        let mut case = published_case(
            &[("id", Type::INT4), ("region", Type::TEXT)],
            &[("id", Type::INT4), ("region", Type::TEXT)],
        );
        case.stored_primary_key = vec!["id".to_owned()];

        // WHEN/THEN: no flags, as for a deferrable or invalid key, agree.
        assert_eq!(mismatch_kind(&case), None);

        // WHEN/THEN: default identity flagging the stored key agrees.
        case.relation_columns[0].2 = true;
        assert_eq!(mismatch_kind(&case), None);

        // WHEN/THEN: explicit-index identity flags its own index, not
        // necessarily the primary key, without a mismatch.
        case.replica_identity = b'i';
        case.relation_columns[0].2 = false;
        case.relation_columns[1].2 = true;
        assert_eq!(mismatch_kind(&case), None);

        // WHEN/THEN: full identity flags every column without a mismatch.
        case.replica_identity = b'f';
        for column in &mut case.relation_columns {
            column.2 = true;
        }
        assert_eq!(mismatch_kind(&case), None);
    }

    /// A stale integer type would reject or misrepresent later row values.
    #[test]
    fn relation_with_changed_column_type_is_detected() {
        let case = published_case(&[("a", Type::INT8)], &[("a", Type::INT4)]);

        assert_eq!(mismatch_kind(&case), Some(RelationSchemaMismatchKind::Type));
    }

    // `alter column a type text` on a `varchar` column changes the type but
    // not how ETL decodes its values.
    #[test]
    fn relation_with_string_type_change_is_text_compatible() {
        let case = published_case(&[("a", Type::TEXT)], &[("a", Type::VARCHAR)]);

        assert_eq!(mismatch_kind(&case), Some(RelationSchemaMismatchKind::TextCompatibleType));
    }

    /// A type the stored schema saved as text, for example one an older
    /// client library did not know, keeps decoding losslessly when the
    /// relation now maps it to a native type.
    #[test]
    fn relation_with_native_type_for_stored_text_keeps_decoding() {
        // GIVEN: a stored snapshot that decodes `a` as text.
        // WHEN: the relation maps `a` to a native type.
        let case = published_case(&[("a", Type::INT8)], &[("a", Type::TEXT)]);

        // THEN: the difference is harmless, so replication continues.
        assert_eq!(mismatch_kind(&case), Some(RelationSchemaMismatchKind::TextCompatibleType));

        // GIVEN/WHEN: the reverse, a native stored type receiving text.
        let reverse = published_case(&[("a", Type::TEXT)], &[("a", Type::INT8)]);

        // THEN: native decoding of arbitrary text still stops replication.
        assert_eq!(mismatch_kind(&reverse), Some(RelationSchemaMismatchKind::Type));
    }

    // A precision or length change keeps the type but leaves destination
    // metadata stale.
    #[test]
    fn relation_with_changed_type_modifier_is_detected() {
        // GIVEN: a relation whose varchar modifier (14) differs from the
        // stored schema (-1).
        let case = published_case(&[("a", Type::VARCHAR)], &[("a", Type::VARCHAR)]);
        let mut bytes = encode_relation(&case).to_vec();
        *bytes.last_chunk_mut::<4>().unwrap() = 14_i32.to_be_bytes();
        let relation = parse_relation(&Bytes::from(bytes));

        // WHEN: the relation is materialized against the stored schema.
        let (_, mismatch) =
            replicated_table_schema_from_relation(stored_schema(&case), &relation).unwrap();

        // THEN: a TypeModifier mismatch is reported.
        assert_eq!(
            mismatch.map(|mismatch| mismatch.kind()),
            Some(RelationSchemaMismatchKind::TypeModifier)
        );
    }

    // pgoutput sends a domain's own OID, while the stored snapshot maps
    // that unknown OID to `text`. A raw OID comparison would report every
    // table with a domain, enum, or extension type column.
    #[test]
    fn relation_with_user_defined_type_matches() {
        let domain =
            Type::new("price".to_owned(), 16_500, Kind::Domain(Type::NUMERIC), "public".to_owned());
        let case = published_case(
            &[("id", Type::INT8), ("p", domain)],
            &[("id", Type::INT8), ("p", Type::TEXT)],
        );

        assert_eq!(mismatch_kind(&case), None);
    }

    // OIDs wrap past `i32::MAX`, where the protocol's signed type ID is
    // negative. Such a user-defined type must still map to `text`.
    #[test]
    fn relation_with_high_user_defined_type_oid_matches() {
        let custom_type =
            Type::new("custom".to_owned(), u32::MAX, Kind::Simple, "public".to_owned());
        let case = published_case(&[("a", custom_type)], &[("a", Type::TEXT)]);

        assert_eq!(mismatch_kind(&case), None);
    }
}
