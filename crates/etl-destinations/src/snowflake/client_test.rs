use std::{
    future::{Future, pending},
    num::NonZeroU64,
    pin::Pin,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    task::{Context, Poll, Waker},
};

use etl::{
    data::{Cell, OldTableRow, TableRow, UpdatedTableRow},
    destination::{
        Destination as _, DestinationTableMetadata, DestinationWriteStatus, WriteEventsDurability,
    },
    error::ErrorKind,
    event::{DeleteEvent, Event, InsertEvent, RelationEvent, TruncateEvent, UpdateEvent},
    schema::{IdentityMask, ReplicatedTableSchema, ReplicationMask, TableName, TableSchema, Type},
    store::StateStore,
    test_utils::{destination::write_events, notifying_store::NotifyingStore},
};
use serde_json::{Value, json};

use super::*;
use crate::snowflake::{
    ChannelStatusResponse, Destination, InsertRowsResponse, OpenChannelResponse,
};

/// Polls a future once to check a deliberately blocked operation.
fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

/// Pauses each SQL request at authentication without making a network call.
#[derive(Default)]
struct PendingTokenProvider {
    calls: AtomicUsize,
}

impl TokenProvider for PendingTokenProvider {
    async fn get_token(&self) -> Result<String> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        pending().await
    }

    async fn invalidate_token(&self) {}
}

struct UnusedTokenProvider;

impl TokenProvider for UnusedTokenProvider {
    async fn get_token(&self) -> Result<String> {
        Err(Error::Auth("Unused test token provider.".to_owned()))
    }

    async fn invalidate_token(&self) {}
}

fn accepted_batch(lsn: u64, ordinal: u64, rows: u64, bytes: usize) -> AcceptedRowBatch {
    AcceptedRowBatch {
        target_offset: OffsetToken::new(lsn.into(), ordinal),
        rows,
        bytes,
        baseline_rows_inserted: 100,
        channel_created_on_ms: 1,
    }
}

fn test_client<T: TokenProvider + 'static>(auth: Arc<T>) -> Client<T> {
    let config = Config::new("example-account", "test-user", "test-db", "test-schema").unwrap();
    let http = reqwest::Client::new();
    let sql_client =
        SqlClient::new(config.clone_without_credentials(), Arc::clone(&auth), http.clone());
    let stream_client =
        Arc::new(RestStreamClient::new(config.account_url().to_owned(), auth, http));

    Client::with_clients(
        sql_client,
        stream_client,
        config.database().to_owned(),
        config.schema().to_owned(),
        "1".into(),
    )
}

/// One complete request observed at the transport boundary.
struct RecordedRequest {
    /// Destination table receiving the request.
    table: String,
    /// First encoded source offset.
    start: OffsetToken,
    /// Last encoded source offset.
    end: OffsetToken,
    /// Decoded rows in wire order.
    rows: Vec<Value>,
}

/// In-memory Snowpipe transport that commits accepted requests immediately.
#[derive(Default)]
struct RecordingStreamClient {
    /// Accepted requests in transport order.
    requests: std::sync::Mutex<Vec<RecordedRequest>>,
    /// Committed progress for each destination table.
    statuses: std::sync::Mutex<HashMap<String, ChannelStatusResponse>>,
    /// Current server continuation, changed by both Open and append.
    continuations: std::sync::Mutex<HashMap<String, String>>,
    /// Holds one Open response after its remote continuation changes.
    hold_next_open_response: AtomicBool,
    /// Signals that Open applied remotely but its response is still
    /// pending.
    open_response_ready: tokio::sync::Notify,
    /// Rejects every append before recording any accepted rows.
    fail_append: bool,
    /// Counts attempted appends, including failures.
    append_attempts: AtomicUsize,
    /// Counts durability polls independently of accepted appends.
    status_reads: AtomicUsize,
    /// Fails one status request after the rows have committed remotely.
    fail_next_status: AtomicBool,
    /// Remaining status failures after the transport's own retries.
    status_failures_remaining: AtomicUsize,
    /// Remaining Open failures after the transport's own retries.
    open_failures_remaining: AtomicUsize,
    /// Signals a returned transient error before recovery enters backoff.
    recovery_failed: tokio::sync::Notify,
    /// Loses one append response after committing its rows.
    lose_next_append_response: AtomicBool,
    /// Counts opens, including recovery before replay encoding.
    open_reads: AtomicUsize,
    /// Table whose status is held at an observable recovery boundary.
    blocked_status_table: std::sync::Mutex<Option<String>>,
    /// Holds one status response before applying its injected outcome.
    hold_next_status: AtomicBool,
    /// Signals that the held status request started.
    status_entered: tokio::sync::Notify,
    /// Releases the held status response.
    release_status: tokio::sync::Notify,
    /// Signals that another append has committed in the transport model.
    appended: tokio::sync::Notify,
}

impl RecordingStreamClient {
    /// Consumes and signals one synthetic exhausted HTTP retry burst.
    fn fail_recovery_request(&self, failures: &AtomicUsize) -> bool {
        if failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
            .is_ok()
        {
            self.recovery_failed.notify_one();
            true
        } else {
            false
        }
    }
}

impl StreamClient for RecordingStreamClient {
    async fn discover_ingest_host(&self) -> Result<String> {
        unreachable!("destination tests use pre-opened channels")
    }

    async fn open_channel(
        &self,
        _database: &str,
        _schema: &str,
        table: &str,
        channel: &str,
        offset_token: Option<&OffsetToken>,
    ) -> Result<OpenChannelResponse> {
        let open_id = self.open_reads.fetch_add(1, Ordering::SeqCst);
        if self.fail_recovery_request(&self.open_failures_remaining) {
            return Err(Error::HttpStatus {
                status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                body: String::new(),
            });
        }
        let status = {
            let mut statuses = self.statuses.lock().unwrap();
            let status =
                statuses.entry(table.to_owned()).or_insert_with(|| ChannelStatusResponse {
                    channel: channel.to_owned(),
                    status_code: "SUCCESS".to_owned(),
                    offset_token: None,
                    created_on_ms: Some(1),
                    rows_inserted: 0,
                    rows_parsed: 0,
                    rows_error_count: 0,
                    last_error_offset_upper_bound: None,
                    last_error_message: None,
                });
            if let Some(offset) = offset_token {
                status.offset_token = Some(offset.clone());
            }
            status.clone()
        };
        let continuation_token = format!("open-{open_id}");
        self.continuations.lock().unwrap().insert(table.to_owned(), continuation_token.clone());
        if self.hold_next_open_response.swap(false, Ordering::SeqCst) {
            self.open_response_ready.notify_one();
            pending::<()>().await;
        }
        Ok(OpenChannelResponse {
            continuation_token,
            offset_token: status.offset_token.clone(),
            status,
        })
    }

    async fn drop_channel(
        &self,
        _database: &str,
        _schema: &str,
        _table: &str,
        _channel: &str,
    ) -> Result<()> {
        unreachable!("destination tests do not drop channels")
    }

    async fn insert_rows(
        &self,
        _database: &str,
        _schema: &str,
        table: &str,
        _channel: &str,
        batch: &RowBatch,
        continuation_token: &str,
    ) -> Result<InsertRowsResponse> {
        let append_id = self.append_attempts.fetch_add(1, Ordering::SeqCst);
        if self.fail_append {
            return Err(Error::Channel("Synthetic append failure.".to_owned()));
        }
        let decoded = zstd::stream::decode_all(batch.bytes().as_ref()).unwrap();
        let rows: Vec<Value> = serde_json::Deserializer::from_slice(&decoded)
            .into_iter::<Value>()
            .map(|row| row.unwrap())
            .collect();
        assert_eq!(rows.len(), batch.row_count());
        self.requests.lock().unwrap().push(RecordedRequest {
            table: table.to_owned(),
            start: batch.start_offset().clone(),
            end: batch.end_offset().clone(),
            rows,
        });
        let mut statuses = self.statuses.lock().unwrap();
        let status = statuses.get_mut(table).unwrap();
        let mut continuations = self.continuations.lock().unwrap();
        assert_eq!(Some(continuation_token), continuations.get(table).map(String::as_str));
        let continuation_token = format!("append-{append_id}");
        continuations.insert(table.to_owned(), continuation_token.clone());
        status.rows_inserted += u64::try_from(batch.row_count()).unwrap();
        status.rows_parsed = status.rows_inserted;
        status.offset_token = Some(batch.end_offset().clone());
        self.appended.notify_one();
        if self.lose_next_append_response.swap(false, Ordering::SeqCst) {
            return Err(Error::HttpStatus {
                status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                body: String::new(),
            });
        }
        Ok(InsertRowsResponse { continuation_token })
    }

    async fn channel_status(
        &self,
        _database: &str,
        _schema: &str,
        table: &str,
        _channel: &str,
    ) -> Result<ChannelStatusResponse> {
        self.status_reads.fetch_add(1, Ordering::SeqCst);
        let blocked = self.blocked_status_table.lock().unwrap().as_deref() == Some(table);
        if self.hold_next_status.swap(false, Ordering::SeqCst) || blocked {
            self.status_entered.notify_one();
            self.release_status.notified().await;
        }
        if self.fail_next_status.swap(false, Ordering::SeqCst)
            || self.fail_recovery_request(&self.status_failures_remaining)
        {
            return Err(Error::HttpStatus {
                status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                body: String::new(),
            });
        }
        Ok(self.statuses.lock().unwrap().get(table).unwrap().clone())
    }
}

/// Creates a destination client whose streaming operations use the model.
fn recording_client(
    stream: Arc<RecordingStreamClient>,
) -> Client<UnusedTokenProvider, RecordingStreamClient> {
    let config = Config::new("example-account", "test-user", "test-db", "test-schema").unwrap();
    let sql = SqlClient::new(config, Arc::new(UnusedTokenProvider), reqwest::Client::new());
    Client::with_clients(sql, stream, "test-db".to_owned(), "test-schema".to_owned(), "1".into())
}

/// Replaces only SQL setup with applied metadata and an empty open channel.
async fn prepare_recording_table(
    client: &Client<UnusedTokenProvider, RecordingStreamClient>,
    store: &NotifyingStore,
    schema: &ReplicatedTableSchema,
    name: String,
) {
    let metadata = DestinationTableMetadata::new_applied(
        name.clone(),
        schema.inner().snapshot_id,
        schema.replication_mask().clone(),
    );
    store.store_destination_table_metadata(schema.id(), metadata).await.unwrap();
    let mut channel = ChannelHandle::new(
        Arc::clone(&client.stream_client),
        client.pipeline_id.clone(),
        client.database.clone(),
        client.schema.clone(),
        name,
    );
    channel.open().await.unwrap();
    client.channels.write().await.insert(schema.id(), Arc::new(Mutex::new(channel)));
    client.prepared_views.write().await.insert(schema.id());
}

/// Builds applied table metadata and warmed channels without SQL or
/// credentials.
async fn recording_destination(
    tables: u32,
    fail_append: bool,
) -> (
    Destination<NotifyingStore, UnusedTokenProvider, RecordingStreamClient>,
    Arc<RecordingStreamClient>,
    Vec<ReplicatedTableSchema>,
    Client<UnusedTokenProvider, RecordingStreamClient>,
) {
    let stream = Arc::new(RecordingStreamClient { fail_append, ..Default::default() });
    let client = recording_client(Arc::clone(&stream));
    let store = NotifyingStore::new();
    let mut schemas = Vec::new();
    for id in 1..=tables {
        let name = format!("table_{id}");
        let table = Arc::new(TableSchema::new(
            TableId::new(id),
            TableName::new("public".to_owned(), name.clone()),
            vec![
                ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
                ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
            ],
        ));
        let schema = ReplicatedTableSchema::from_masks(
            Arc::clone(&table),
            ReplicationMask::all(&table),
            IdentityMask::from_bytes(vec![1, 0]),
        );
        prepare_recording_table(&client, &store, &schema, name).await;
        schemas.push(schema);
    }
    (Destination::new(client.clone(), store), stream, schemas, client)
}

/// Creates a small row that leaves its table's compressor open until
/// finished.
fn insert_event(schema: &ReplicatedTableSchema, ordinal: u64) -> Event {
    Event::Insert(InsertEvent {
        commit_lsn: 10.into(),
        tx_ordinal: ordinal,
        replicated_table_schema: schema.clone(),
        table_row: TableRow::new(vec![Cell::I32(1), Cell::String("initial".to_owned())]),
    })
}

/// Replaying accepted rows must refresh remote progress before building a
/// differently sized batch, for every CDC encoder and every retry cause.
#[tokio::test]
async fn cdc_replay_reconciles_before_encoding() {
    for fail_status in [false, true] {
        for operation in ["insert", "update", "delete"] {
            let (destination, stream, schemas, _) = recording_destination(1, false).await;
            let schema = &schemas[0];
            let events: Vec<_> = (1..=3)
                .map(|ordinal| match operation {
                    "insert" => insert_event(schema, ordinal),
                    "update" => Event::Update(UpdateEvent {
                        commit_lsn: 10.into(),
                        tx_ordinal: ordinal,
                        replicated_table_schema: schema.clone(),
                        old_table_row: None,
                        updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                            Cell::I32(1),
                            Cell::String("updated".to_owned()),
                        ])),
                    }),
                    _ => Event::Delete(DeleteEvent {
                        commit_lsn: 10.into(),
                        tx_ordinal: ordinal,
                        replicated_table_schema: schema.clone(),
                        old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(1)]))),
                    }),
                })
                .collect();
            for event in &events[..2] {
                assert_eq!(
                    write_events(
                        &destination,
                        WriteEventsDurability::MayDefer,
                        vec![event.clone()]
                    )
                    .await
                    .unwrap(),
                    DestinationWriteStatus::Accepted,
                );
            }
            assert_eq!(stream.open_reads.load(Ordering::SeqCst), 1);
            if fail_status {
                stream.fail_next_status.store(true, Ordering::SeqCst);
                write_events(&destination, WriteEventsDurability::RequireDurable, vec![])
                    .await
                    .unwrap_err();
            }

            let status = write_events(&destination, WriteEventsDurability::RequireDurable, events)
                .await
                .unwrap();
            assert_eq!(status, DestinationWriteStatus::Durable);
            destination.shutdown().await.unwrap();

            let requests = stream.requests.lock().unwrap();
            let offsets: Vec<_> = requests
                .iter()
                .flat_map(|request| &request.rows)
                .map(|row| row["_cdc_sequence_number"].as_str().unwrap().to_owned())
                .collect();
            let expected: Vec<_> =
                (1..=3).map(|ordinal| OffsetToken::new(10.into(), ordinal).to_string()).collect();
            assert_eq!(offsets, expected);
            assert_eq!(stream.open_reads.load(Ordering::SeqCst), 1);
        }
    }
}

/// Recovery clears only its proven channel and does not lock unrelated
/// writers while another channel's status request is blocked or fails.
#[tokio::test]
async fn replay_recovery_is_per_channel() {
    let (destination, stream, schemas, client) = recording_destination(2, false).await;
    for schema in &schemas {
        write_events(&destination, WriteEventsDurability::MayDefer, vec![insert_event(schema, 1)])
            .await
            .unwrap();
    }
    assert_eq!(client.pending_durability.lock().await.row_batches, 2);
    assert!(
        client
            .reconcile_replay_offset(
                &client.table_channel(schemas[0].id()).await.unwrap(),
                &OffsetToken::new(10.into(), 1)
            )
            .await
            .unwrap()
    );
    assert_eq!(client.pending_durability.lock().await.row_batches, 1);

    *stream.blocked_status_table.lock().unwrap() = Some("table_2".to_owned());
    let entered = stream.status_entered.notified();
    let mut replay = std::pin::pin!(write_events(
        &destination,
        WriteEventsDurability::MayDefer,
        vec![insert_event(&schemas[1], 1)]
    ));

    assert!(poll_once(replay.as_mut()).is_pending());
    entered.await;

    let status = write_events(
        &destination,
        WriteEventsDurability::MayDefer,
        vec![insert_event(&schemas[0], 2)],
    )
    .await
    .unwrap();
    assert_eq!(status, DestinationWriteStatus::Accepted);
    assert_eq!(client.pending_durability.lock().await.row_batches, 2);
    stream.fail_next_status.store(true, Ordering::SeqCst);
    let retry_entered = stream.status_entered.notified();

    stream.release_status.notify_one();

    retry_entered.await;
    assert_eq!(client.pending_durability.lock().await.row_batches, 2);
    assert!(poll_once(replay.as_mut()).is_pending());
    *stream.blocked_status_table.lock().unwrap() = None;

    stream.release_status.notify_one();

    assert_eq!(replay.await.unwrap(), DestinationWriteStatus::Accepted);
    let pending = client.pending_durability.lock().await;
    assert_eq!(pending.row_batches, 1);
    assert!(pending.has_target(schemas[0].id()));
    assert!(!pending.has_target(schemas[1].id()));
    drop(pending);
    assert_eq!(
        write_events(&destination, WriteEventsDurability::RequireDurable, vec![]).await.unwrap(),
        DestinationWriteStatus::Durable
    );
    destination.shutdown().await.unwrap();
    assert_eq!(stream.requests.lock().unwrap().len(), 3);
}

/// Shutdown joins a blocked status or an Open whose remote side effect
/// already happened. A fresh client then replays without duplicates.
#[tokio::test]
async fn shutdown_joins_replay_recovery() {
    for opening in [false, true] {
        let (destination, stream, schemas, client) = recording_destination(1, false).await;
        let schema = &schemas[0];
        write_events(&destination, WriteEventsDurability::MayDefer, vec![insert_event(schema, 1)])
            .await
            .unwrap();
        if opening {
            stream.lose_next_append_response.store(true, Ordering::SeqCst);
            write_events(
                &destination,
                WriteEventsDurability::MayDefer,
                vec![insert_event(schema, 2)],
            )
            .await
            .unwrap_err();
            stream.hold_next_open_response.store(true, Ordering::SeqCst);
        } else {
            *stream.blocked_status_table.lock().unwrap() = Some("table_1".to_owned());
        }
        let continuation = stream.continuations.lock().unwrap()["table_1"].clone();
        let entered = if opening {
            stream.open_response_ready.notified()
        } else {
            stream.status_entered.notified()
        };
        let mut replay = std::pin::pin!(write_events(
            &destination,
            WriteEventsDurability::RequireDurable,
            vec![insert_event(schema, 1)],
        ));

        assert!(poll_once(replay.as_mut()).is_pending());
        entered.await;

        assert_eq!(stream.continuations.lock().unwrap()["table_1"] != continuation, opening);
        tokio::time::timeout(std::time::Duration::from_secs(5), destination.shutdown())
            .await
            .unwrap()
            .unwrap();
        replay.await.unwrap_err();
        assert_eq!(client.pending_durability.lock().await.row_batches, 1);
        assert!(client.get_channel(schema.id()).await.unwrap().try_lock().is_ok());
        assert_eq!(stream.requests.lock().unwrap().len(), if opening { 2 } else { 1 });

        // Keep only remote state. No cached channel or pending target is
        // copied into the restarted destination.
        *stream.blocked_status_table.lock().unwrap() = None;
        let restarted_client = recording_client(Arc::clone(&stream));
        let store = NotifyingStore::new();
        prepare_recording_table(&restarted_client, &store, schema, "table_1".to_owned()).await;
        let restarted = Destination::new(restarted_client.clone(), store);
        assert_eq!(
            write_events(
                &restarted,
                WriteEventsDurability::RequireDurable,
                (1..=3).map(|ordinal| insert_event(schema, ordinal)).collect(),
            )
            .await
            .unwrap(),
            DestinationWriteStatus::Durable,
        );
        restarted.shutdown().await.unwrap();
        assert!(restarted_client.pending_durability_is_empty().await);
        assert_eq!(stream.open_reads.load(Ordering::SeqCst), if opening { 3 } else { 2 });
        let requests = stream.requests.lock().unwrap();
        let offsets: Vec<_> = requests
            .iter()
            .flat_map(|request| &request.rows)
            .map(|row| row["_cdc_sequence_number"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            offsets,
            (1..=3)
                .map(|ordinal| OffsetToken::new(10.into(), ordinal).to_string())
                .collect::<Vec<_>>()
        );
    }
}

/// Shutdown aborts and joins recovery during status or Open backoff,
/// preserving accepted debt and admitting no replayed append.
#[tokio::test(start_paused = true)]
async fn shutdown_joins_replay_backoff() {
    for opening in [false, true] {
        let (destination, stream, schemas, client) = recording_destination(1, false).await;
        let schema = &schemas[0];
        write_events(&destination, WriteEventsDurability::MayDefer, vec![insert_event(schema, 1)])
            .await
            .unwrap();
        if opening {
            stream.lose_next_append_response.store(true, Ordering::SeqCst);
            write_events(
                &destination,
                WriteEventsDurability::MayDefer,
                vec![insert_event(schema, 2)],
            )
            .await
            .unwrap_err();
            stream.open_failures_remaining.store(10, Ordering::SeqCst);
        } else {
            stream.status_failures_remaining.store(10, Ordering::SeqCst);
        }
        let failed = stream.recovery_failed.notified();
        let mut replay = std::pin::pin!(write_events(
            &destination,
            WriteEventsDurability::RequireDurable,
            vec![insert_event(schema, 1)]
        ));

        assert!(poll_once(replay.as_mut()).is_pending());

        failed.await;
        assert!(poll_once(replay.as_mut()).is_pending());
        let failures = if opening {
            &stream.open_failures_remaining
        } else {
            &stream.status_failures_remaining
        };
        assert_eq!(failures.load(Ordering::SeqCst), 9);

        tokio::time::timeout(std::time::Duration::from_secs(1), destination.shutdown())
            .await
            .unwrap()
            .unwrap();

        replay.await.unwrap_err();
        assert_eq!(failures.load(Ordering::SeqCst), 9);
        assert_eq!(client.pending_durability.lock().await.row_batches, 1);
        assert!(client.get_channel(schema.id()).await.unwrap().try_lock().is_ok());
        assert_eq!(stream.requests.lock().unwrap().len(), if opening { 2 } else { 1 });
    }
}

/// Real apply workers use this adapter only to bypass empty-copy SQL setup.
/// All CDC dispatch, encoding, channel recovery, and shutdown remain real.
#[derive(Clone)]
struct ReplayPipelineDestination {
    /// Production Snowflake destination using the controlled transport.
    destination: Destination<NotifyingStore, UnusedTokenProvider, RecordingStreamClient>,
    /// Shared channel state for empty-copy setup.
    client: Client<UnusedTokenProvider, RecordingStreamClient>,
    /// Pipeline metadata store.
    store: NotifyingStore,
}

impl etl::destination::Destination for ReplayPipelineDestination {
    fn name() -> &'static str {
        "snowflake-replay-test"
    }

    async fn shutdown(&self) -> etl::error::EtlResult<()> {
        self.destination.shutdown().await
    }

    async fn drop_table_for_copy(
        &self,
        _: &ReplicatedTableSchema,
        result: etl::destination::DropTableForCopyResult,
    ) -> etl::error::EtlResult<()> {
        result.send(Ok(()));
        Ok(())
    }

    async fn write_table_rows(
        &self,
        schema: &ReplicatedTableSchema,
        _: Option<etl::destination::TableCopyBatchId>,
        rows: Vec<TableRow>,
        result: etl::destination::WriteTableRowsResult,
    ) -> etl::error::EtlResult<()> {
        assert!(rows.is_empty());
        prepare_recording_table(
            &self.client,
            &self.store,
            schema,
            format!("table_{}", schema.id()),
        )
        .await;
        result.send(Ok(DestinationWriteStatus::Durable));
        Ok(())
    }

    async fn write_events(
        &self,
        events: Vec<Event>,
        durability: WriteEventsDurability,
        result: etl::destination::WriteEventsResult,
    ) -> etl::error::EtlResult<()> {
        self.destination.write_events(events, durability, result).await
    }
}

/// Runs real apply-worker replay or shutdown after 63 accepted requests.
async fn assert_postgres_replay(
    source_failure: bool,
    shutdown_drain: Option<bool>,
    recovery_failures: usize,
) {
    use std::time::Duration;

    use etl::{
        config::BatchConfig,
        store::WorkerType,
        test_utils::{
            database::{
                replication_slot_state, spawn_source_database, terminate_walsender,
                test_table_name, wait_for_new_walsender, wait_for_replication_slot_flush_lsn,
            },
            pipeline::{PipelineBuilder, random_pipeline_id},
        },
    };
    use etl_postgres::slots::EtlReplicationSlot;

    let database = spawn_source_database().await;
    let table_name = test_table_name("replay_recovery");
    let table_id = database
        .create_table(table_name.clone(), true, &[("value", "int4 not null")])
        .await
        .unwrap();
    let publication = "replay_recovery_publication";
    database.create_publication(publication, std::slice::from_ref(&table_name)).await.unwrap();
    let store = NotifyingStore::new();
    let stream = Arc::new(RecordingStreamClient::default());
    let client = recording_client(Arc::clone(&stream));
    let raw = Destination::new(client.clone(), store.clone());
    let destination = ReplayPipelineDestination {
        destination: raw,
        client: client.clone(),
        store: store.clone(),
    };
    let pipeline_id = random_pipeline_id();
    let slot: String = EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
    let mut pipeline = PipelineBuilder::new(
        database.config.clone(),
        pipeline_id,
        publication.to_owned(),
        store.clone(),
        destination.clone(),
    )
    .with_batch_config(BatchConfig {
        max_bytes: NonZeroU64::MIN,
        max_fill_ms: 100,
        memory_budget_ratio: 0.2,
    })
    .with_settle_durable_interval_ms(Some(if source_failure { 600_000 } else { 1 }))
    .with_drain_on_shutdown(shutdown_drain.unwrap_or(true))
    .with_shutdown_drain_timeout_ms(if shutdown_drain.is_some() { 100 } else { 5_000 })
    .build();
    let synced = store.notify_on_table_sync_complete(table_id).await;

    pipeline.start().await.unwrap();

    synced.notified().await;
    database.run_sql("analyze").await.unwrap();
    let (_, old_pid) = replication_slot_state(database.client.as_ref().unwrap(), &slot).await;
    let old_pid = old_pid.unwrap();
    if !source_failure {
        stream.hold_next_status.store(true, Ordering::SeqCst);
        stream.fail_next_status.store(true, Ordering::SeqCst);
    }
    let outcome = tokio::time::timeout(Duration::from_secs(45), async {
        database
            .run_sql(&format!(
                "insert into {} (value) select generate_series(1, 63)",
                table_name.as_quoted_identifier()
            ))
            .await
            .unwrap();
        loop {
            let appended = stream.appended.notified();
            if stream.requests.lock().unwrap().len() == 63 {
                break;
            }
            appended.await;
        }
        let first_lsn = stream.requests.lock().unwrap()[0].start.decode().unwrap().0;
        let checkpoint = store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
        assert!(checkpoint.is_none_or(|lsn| lsn < first_lsn));
        assert!(
            replication_slot_state(database.client.as_ref().unwrap(), &slot).await.0 < first_lsn
        );
        stream.status_failures_remaining.store(
            if shutdown_drain.is_some() { usize::MAX } else { recovery_failures },
            Ordering::SeqCst,
        );
        let recovery_failed = stream.recovery_failed.notified();

        if source_failure {
            assert!(terminate_walsender(database.client.as_ref().unwrap(), old_pid).await.unwrap());
        } else {
            stream.status_entered.notified().await;
            stream.release_status.notify_one();
        }
        let retry_pid = wait_for_new_walsender(
            database.client.as_ref().unwrap(),
            &slot,
            old_pid,
            Duration::from_secs(15),
        )
        .await
        .unwrap()
        .unwrap();
        if shutdown_drain.is_some() {
            recovery_failed.await;
            assert!(
                store
                    .get_replication_checkpoint(WorkerType::Apply)
                    .await
                    .unwrap()
                    .is_none_or(|lsn| lsn < first_lsn)
            );
            return first_lsn;
        }
        // Recovery must skip the accepted prefix before the existing
        // 64-request window could admit a duplicate and poll it.
        loop {
            if store
                .get_replication_checkpoint(WorkerType::Apply)
                .await
                .unwrap()
                .is_some_and(|lsn| lsn >= first_lsn)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        wait_for_replication_slot_flush_lsn(database.client.as_ref().unwrap(), &slot, first_lsn)
            .await;
        assert_eq!(stream.status_failures_remaining.load(Ordering::SeqCst), 0);
        assert_eq!(
            replication_slot_state(database.client.as_ref().unwrap(), &slot).await.1,
            Some(retry_pid),
        );
        first_lsn
    })
    .await;
    // Allow scheduler and PostgreSQL teardown overhead, but fail well
    // before recovery's 180-second budget if shutdown stops cancelling it.
    let shutdown = tokio::time::timeout(Duration::from_secs(5), pipeline.shutdown_and_wait()).await;
    let first_lsn = outcome.unwrap();
    shutdown.unwrap().unwrap();
    let checkpoint = store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
    if shutdown_drain.is_some() {
        assert!(checkpoint.is_none_or(|lsn| lsn < first_lsn));
        assert!(!client.pending_durability_is_empty().await);
        assert!(
            replication_slot_state(database.client.as_ref().unwrap(), &slot).await.0 < first_lsn
        );
    } else {
        assert!(checkpoint.unwrap() >= first_lsn);
        assert!(client.pending_durability_is_empty().await);
    }
    let requests = stream.requests.lock().unwrap();
    assert_eq!(requests.len(), 63);
    assert_eq!(requests.iter().map(|request| request.rows.len()).sum::<usize>(), 63);
    let offsets: HashSet<_> = requests.iter().map(|request| request.end.to_string()).collect();
    assert_eq!(offsets.len(), 63);
    assert_eq!(stream.open_reads.load(Ordering::SeqCst), 1);
}

/// A status failure must recover without resending committed rows.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires local PostgreSQL"]
async fn postgres_status_retry_reconciles_snowflake_replay() {
    assert_postgres_replay(false, None, 0).await;
}

/// A source disconnect after Accepted must take the same recovery path.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires local PostgreSQL"]
async fn postgres_source_retry_reconciles_snowflake_replay() {
    assert_postgres_replay(true, None, 0).await;
}

/// Several exhausted status retry bursts recover in the same apply
/// attempt, without reconnecting to PostgreSQL or duplicating CDC rows.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires local PostgreSQL"]
async fn postgres_transient_recovery_keeps_apply_worker() {
    assert_postgres_replay(true, None, 3).await;
}

/// Expiring apply drain cancels recovery without acknowledging its rows.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires local PostgreSQL"]
async fn postgres_shutdown_during_replay_drain_deadline() {
    assert_postgres_replay(true, Some(true), 0).await;
}

/// Disabling apply drain still joins the destination's recovery task.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires local PostgreSQL"]
async fn postgres_shutdown_during_replay_without_drain() {
    assert_postgres_replay(true, Some(false), 0).await;
}

/// Internal window drains can repeatedly leave an accepted tail even
/// though the transport has committed every request. The apply loop needs
/// a later cumulative confirmation to checkpoint these calls.
#[tokio::test]
async fn cdc_window_drains_can_keep_returning_accepted() {
    let (destination, stream, schemas, _) = recording_destination(65, false).await;
    let mut ordinal = 0;
    for (iteration, count) in [65, 64, 64].into_iter().enumerate() {
        let events = schemas[..count]
            .iter()
            .map(|schema| {
                let event = insert_event(schema, ordinal);
                ordinal += 1;
                event
            })
            .collect();
        let status =
            write_events(&destination, WriteEventsDurability::MayDefer, events).await.unwrap();
        assert_eq!(status, DestinationWriteStatus::Accepted);
        // Each call confirmed a full window internally, then accepted a
        // new tail without returning a cumulative Durable result to ETL.
        assert_eq!(stream.status_reads.load(Ordering::SeqCst), (iteration + 1) * 64);
        let requests = stream.requests.lock().unwrap();
        let statuses = stream.statuses.lock().unwrap();
        assert_eq!(requests.len(), 65 + iteration * 64);
        for request in requests.iter() {
            assert!(statuses[&request.table].offset_token.as_ref().unwrap() >= &request.end);
        }
    }
    let status =
        write_events(&destination, WriteEventsDurability::RequireDurable, vec![]).await.unwrap();
    assert_eq!(status, DestinationWriteStatus::Durable);
    assert_eq!(stream.status_reads.load(Ordering::SeqCst), 193);
    destination.shutdown().await.unwrap();
}

#[tokio::test]
async fn cdc_many_interleaved_tables_preserve_packing_order_and_replay() {
    let (destination, stream, schemas, _) = recording_destination(512, false).await;
    let mut events = Vec::new();
    for phase in 0..3 {
        for (index, schema) in schemas.iter().enumerate() {
            let ordinal = u64::try_from(phase * schemas.len() + index).unwrap();
            events.push(match phase {
                0 => insert_event(schema, ordinal),
                1 => Event::Update(UpdateEvent {
                    commit_lsn: 10.into(),
                    tx_ordinal: ordinal,
                    replicated_table_schema: schema.clone(),
                    old_table_row: None,
                    updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                        Cell::I32(1),
                        Cell::String("updated".to_owned()),
                    ])),
                }),
                _ => Event::Delete(DeleteEvent {
                    commit_lsn: 10.into(),
                    tx_ordinal: ordinal,
                    replicated_table_schema: schema.clone(),
                    old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(1)]))),
                }),
            });
        }
    }
    let replay = events.clone();
    let status =
        write_events(&destination, WriteEventsDurability::RequireDurable, events).await.unwrap();
    assert_eq!(status, DestinationWriteStatus::Durable);
    let status =
        write_events(&destination, WriteEventsDurability::RequireDurable, replay).await.unwrap();
    assert_eq!(status, DestinationWriteStatus::Durable);
    destination.shutdown().await.unwrap();

    let mut requests = stream.requests.lock().unwrap();
    requests.sort_by(|left, right| left.start.cmp(&right.start));
    assert_eq!(requests.len(), schemas.len());
    for (index, request) in requests.iter().enumerate() {
        assert_eq!(request.table, format!("table_{}", index + 1));
        assert_eq!(request.start, OffsetToken::new(10.into(), u64::try_from(index).unwrap()));
        assert_eq!(
            request.end,
            OffsetToken::new(10.into(), u64::try_from(2 * schemas.len() + index).unwrap())
        );
        let expected: Vec<_> = ["insert", "update", "delete"]
            .into_iter()
            .enumerate()
            .map(|(phase, operation)| {
                let ordinal = u64::try_from(phase * schemas.len() + index).unwrap();
                let mut row = json!({
                    "id": 1, "_cdc_operation": operation,
                    "_cdc_sequence_number": OffsetToken::new(10.into(), ordinal).to_string(),
                    "_cdc_missing_columns": [],
                });
                if phase != 2 {
                    row["name"] = json!(if phase == 0 { "initial" } else { "updated" });
                } else {
                    row["name"] = json!(null);
                    row["_cdc_missing_columns"] = json!([2]);
                }
                row
            })
            .collect();
        assert_eq!(request.rows, expected);
    }
}

#[tokio::test]
async fn cdc_finishes_first_table_before_encoding_later_tables() {
    for fail_append in [false, true] {
        let (destination, stream, schemas, _) = recording_destination(2, fail_append).await;
        // The later table must not be encoded until the first request was
        // sent.
        let invalid_delete = Event::Delete(DeleteEvent {
            commit_lsn: 10.into(),
            tx_ordinal: 1,
            replicated_table_schema: schemas[1].clone(),
            old_table_row: None,
        });
        let error = write_events(
            &destination,
            WriteEventsDurability::RequireDurable,
            vec![insert_event(&schemas[0], 0), invalid_delete],
        )
        .await
        .unwrap_err();
        assert_eq!(
            error.kind(),
            if fail_append {
                ErrorKind::DestinationError
            } else {
                ErrorKind::SourceReplicaIdentityError
            }
        );
        destination.shutdown().await.unwrap();
        assert_eq!(stream.append_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(stream.requests.lock().unwrap().len(), usize::from(!fail_append));
    }
}

#[tokio::test]
async fn cdc_relation_and_truncate_remain_write_barriers() {
    for truncate in [false, true] {
        let (destination, stream, schemas, _) = recording_destination(1, false).await;
        let schema = &schemas[0];
        let barrier = if truncate {
            Event::Truncate(TruncateEvent {
                commit_lsn: 10.into(),
                tx_ordinal: 1,
                options: 0,
                truncated_tables: vec![schema.clone()],
            })
        } else {
            Event::Relation(RelationEvent { replicated_table_schema: schema.clone() })
        };
        let result = write_events(
            &destination,
            WriteEventsDurability::MayDefer,
            vec![insert_event(schema, 0), barrier, insert_event(schema, 2)],
        )
        .await;
        if truncate {
            // SQL deliberately fails; the post-truncate row must never be
            // sent.
            assert_eq!(result.unwrap_err().kind(), ErrorKind::DestinationAuthenticationError);
        } else {
            assert_eq!(result.unwrap(), DestinationWriteStatus::Accepted);
            let status = write_events(&destination, WriteEventsDurability::RequireDurable, vec![])
                .await
                .unwrap();
            assert_eq!(status, DestinationWriteStatus::Durable);
        }
        destination.shutdown().await.unwrap();
        let requests = stream.requests.lock().unwrap();
        assert_eq!(requests.len(), if truncate { 1 } else { 2 });
        assert_eq!(requests[0].rows.len(), 1);
        assert_eq!(requests[0].end, OffsetToken::new(10.into(), 0));
        if !truncate {
            assert_eq!(requests[1].rows.len(), 1);
            assert_eq!(requests[1].start, OffsetToken::new(10.into(), 2));
        }
    }
}

#[test]
fn pending_state_collapses_targets_per_channel() {
    let table_id = TableId::new(1);
    let mut state = PendingDurabilityState::default();

    state.record(table_id, accepted_batch(10, 1, 2, 20)).unwrap();
    state.record(table_id, accepted_batch(10, 2, 3, 30)).unwrap();

    let target = state.targets.get(&table_id).unwrap();
    assert_eq!(state.targets.len(), 1);
    assert_eq!(state.row_batches, 2);
    assert_eq!(state.bytes, 50);
    assert_eq!(target.target_offset, OffsetToken::new(10_u64.into(), 2));
    assert_eq!(target.rows, 5);
    assert_eq!(target.bytes, 50);
    assert_eq!(target.baseline_rows_inserted, 100);
}

#[test]
fn pending_state_clears_committed_channels_from_global_totals() {
    let first_table_id = TableId::new(1);
    let second_table_id = TableId::new(2);
    let mut state = PendingDurabilityState::default();

    state.record(first_table_id, accepted_batch(10, 1, 2, 20)).unwrap();
    state.record(second_table_id, accepted_batch(11, 1, 3, 30)).unwrap();
    state.clear_committed(&[(first_table_id, OffsetToken::new(10_u64.into(), 1))]).unwrap();

    assert_eq!(state.targets.len(), 1);
    assert!(state.targets.contains_key(&second_table_id));
    assert_eq!(state.row_batches, 1);
    assert_eq!(state.bytes, 30);
}

#[test]
fn pending_state_keeps_target_that_advanced_after_wait_snapshot() {
    let table_id = TableId::new(1);
    let mut state = PendingDurabilityState::default();

    state.record(table_id, accepted_batch(10, 1, 2, 20)).unwrap();
    let stale_committed_target = (table_id, OffsetToken::new(10_u64.into(), 1));
    state.record(table_id, accepted_batch(10, 2, 3, 30)).unwrap();
    state.clear_committed(&[stale_committed_target]).unwrap();

    let target = state.targets.get(&table_id).unwrap();
    assert_eq!(target.target_offset, OffsetToken::new(10_u64.into(), 2));
    assert_eq!(target.rows, 5);
    assert_eq!(target.bytes, 50);
    assert_eq!(state.row_batches, 2);
    assert_eq!(state.bytes, 50);
}

#[test]
fn pending_window_allows_single_oversized_batch_when_empty() {
    let table_id = TableId::new(1);
    let mut state = PendingDurabilityState::default();

    assert!(!state.would_exceed_limits(STREAMING_PENDING_MAX_BYTES + 1));

    state.record(table_id, accepted_batch(10, 1, 1, STREAMING_PENDING_MAX_BYTES + 1)).unwrap();

    assert!(state.limits_reached());
    assert!(state.would_exceed_limits(1));
}

#[test]
fn truncate_attempt_request_id_has_stable_encoding() {
    let truncate_offset = OffsetToken::new(0x1234_5678_9abc_def0_u64.into(), 42);
    let identity = TruncateAttemptIdentity {
        pipeline_id: &"17".into(),
        table_id: TableId::new(23),
        database: "TEST_DB",
        schema: "PUBLIC",
        table: "USERS",
        truncate_offset: &truncate_offset,
        channel_created_on_ms: 1_754_321_098_765,
        rows_inserted: 987_654,
    };

    assert_eq!(identity.request_id().to_string(), "f57cbf52-002a-5509-a5e7-670dd1ec603b");
}

#[test]
fn truncate_attempt_request_id_changes_with_each_identity_component() {
    let truncate_offset = OffsetToken::new(100_u64.into(), 3);
    let other_truncate_offset = OffsetToken::new(100_u64.into(), 4);
    let identity = TruncateAttemptIdentity {
        pipeline_id: &"17".into(),
        table_id: TableId::new(23),
        database: "TEST_DB",
        schema: "PUBLIC",
        table: "USERS",
        truncate_offset: &truncate_offset,
        channel_created_on_ms: 1_754_321_098_765,
        rows_inserted: 987_654,
    };
    let expected = identity.request_id();
    let variants = [
        TruncateAttemptIdentity { pipeline_id: &"18".into(), ..identity },
        TruncateAttemptIdentity { table_id: TableId::new(24), ..identity },
        TruncateAttemptIdentity { database: "OTHER_DB", ..identity },
        TruncateAttemptIdentity { schema: "PRIVATE", ..identity },
        TruncateAttemptIdentity { table: "users", ..identity },
        TruncateAttemptIdentity { truncate_offset: &other_truncate_offset, ..identity },
        TruncateAttemptIdentity { channel_created_on_ms: 1_754_321_098_766, ..identity },
        TruncateAttemptIdentity { rows_inserted: 987_655, ..identity },
    ];

    for variant in variants {
        assert_ne!(variant.request_id(), expected);
    }
}

#[test]
fn truncate_attempt_target_components_are_length_delimited() {
    let truncate_offset = OffsetToken::new(100_u64.into(), 3);
    let first = TruncateAttemptIdentity {
        pipeline_id: &"17".into(),
        table_id: TableId::new(23),
        database: "AB",
        schema: "C",
        table: "USERS",
        truncate_offset: &truncate_offset,
        channel_created_on_ms: 1_754_321_098_765,
        rows_inserted: 987_654,
    };
    let second = TruncateAttemptIdentity { database: "A", schema: "BC", ..first };

    assert_ne!(first.request_id(), second.request_id());
}

#[tokio::test]
async fn blocked_setup_does_not_block_other_table_setup() {
    let auth = Arc::new(PendingTokenProvider::default());
    let client = test_client(Arc::clone(&auth));
    let mut first = Box::pin(client.prepare_existing_table(TableId::new(1), "FIRST", &[]));
    assert!(poll_once(first.as_mut()).is_pending());
    assert_eq!(auth.calls.load(Ordering::SeqCst), 1);

    let mut second = Box::pin(client.prepare_existing_table(TableId::new(2), "SECOND", &[]));
    assert!(poll_once(second.as_mut()).is_pending());
    assert_eq!(auth.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn blocked_setup_does_not_block_ready_channel() {
    let client = test_client(Arc::new(PendingTokenProvider::default()));
    let ready_id = TableId::new(2);
    let channel = Arc::new(Mutex::new(ChannelHandle::new(
        Arc::clone(&client.stream_client),
        client.pipeline_id.clone(),
        client.database.clone(),
        client.schema.clone(),
        "READY".to_owned(),
    )));
    client.channels.write().await.insert(ready_id, channel);

    let mut setup = Box::pin(client.prepare_existing_table(TableId::new(1), "FIRST", &[]));
    assert!(poll_once(setup.as_mut()).is_pending());

    let offset = OffsetToken::new(10.into(), 1);
    let mut lookup = Box::pin(client.is_offset_committed(ready_id, &offset));
    assert!(matches!(poll_once(lookup.as_mut()), Poll::Ready(Ok(false))));
}

#[tokio::test]
async fn same_table_setup_waits_and_cancellation_releases_gate() {
    let auth = Arc::new(PendingTokenProvider::default());
    let client = test_client(Arc::clone(&auth));
    let table_id = TableId::new(1);
    let other = client.clone();
    let mut first = Box::pin(client.prepare_existing_table(table_id, "TABLE", &[]));
    let mut second = Box::pin(other.prepare_existing_table(table_id, "TABLE", &[]));
    assert!(poll_once(first.as_mut()).is_pending());
    assert!(poll_once(second.as_mut()).is_pending());
    assert_eq!(auth.calls.load(Ordering::SeqCst), 1);

    drop(first);
    assert!(poll_once(second.as_mut()).is_pending());
    assert_eq!(auth.calls.load(Ordering::SeqCst), 2);
    assert!(!client.has_channel(table_id).await);
}

#[tokio::test]
async fn failed_setup_remains_retryable() {
    let client = test_client(Arc::new(UnusedTokenProvider));
    let table_id = TableId::new(1);
    for _ in 0..2 {
        let error = client.prepare_existing_table(table_id, "TABLE", &[]).await.unwrap_err();
        assert!(matches!(error, Error::Auth(_)));
        assert!(!client.has_channel(table_id).await);
    }
}

#[tokio::test]
async fn waiting_setup_reuses_published_channel() {
    let client = test_client(Arc::new(UnusedTokenProvider));
    let table_id = TableId::new(1);
    let table = client.lock_table(table_id).await;
    let mut setup = Box::pin(client.prepare_existing_table(table_id, "TABLE", &[]));
    assert!(poll_once(setup.as_mut()).is_pending());

    // Model the first caller publishing while the second waits for its
    // gate.
    let channel = Arc::new(Mutex::new(ChannelHandle::new(
        Arc::clone(&client.stream_client),
        client.pipeline_id.clone(),
        client.database.clone(),
        client.schema.clone(),
        "TABLE".to_owned(),
    )));
    client.channels.write().await.insert(table_id, Arc::clone(&channel));
    drop(table);

    setup.await.unwrap();
    assert!(Arc::ptr_eq(&client.get_channel(table_id).await.unwrap(), &channel));
}

#[tokio::test]
async fn reset_waits_for_setup_and_blocks_reopening_during_remote_drop() {
    let auth = Arc::new(PendingTokenProvider::default());
    let client = test_client(Arc::clone(&auth));
    let table_id = TableId::new(1);
    let mut setup = Box::pin(client.prepare_existing_table(table_id, "TABLE", &[]));
    assert!(poll_once(setup.as_mut()).is_pending());
    let mut reset = Box::pin(client.detach_table_for_copy(table_id, "TABLE", false, false));
    assert!(poll_once(reset.as_mut()).is_pending());

    drop(setup);
    let detached = reset.await.unwrap();
    assert!(!client.has_channel(table_id).await);
    let mut reopen = Box::pin(client.prepare_existing_table(table_id, "TABLE", &[]));
    assert!(poll_once(reopen.as_mut()).is_pending());
    assert_eq!(auth.calls.load(Ordering::SeqCst), 1);

    let mut remote_drop = Box::pin(client.drop_detached_table_for_copy(detached));
    assert!(poll_once(remote_drop.as_mut()).is_pending());
    assert_eq!(auth.calls.load(Ordering::SeqCst), 2);
    assert!(poll_once(reopen.as_mut()).is_pending());
    assert_eq!(auth.calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn detach_table_for_copy_retires_channel_and_pending_target() {
    let table_id = TableId::new(1);
    let table_name = "TEST_TABLE";
    let client = test_client(Arc::new(UnusedTokenProvider));
    let channel = Arc::new(Mutex::new(ChannelHandle::new(
        Arc::clone(&client.stream_client),
        client.pipeline_id.clone(),
        client.database.clone(),
        client.schema.clone(),
        table_name.to_owned(),
    )));
    client.channels.write().await.insert(table_id, channel);
    client.prepared_views.write().await.insert(table_id);
    client.pending_durability.lock().await.record(table_id, accepted_batch(10, 1, 2, 20)).unwrap();

    let detached = client.detach_table_for_copy(table_id, table_name, false, false).await.unwrap();

    assert!(detached.channel.is_some());
    assert_eq!(detached.table_name, table_name);
    assert!(!client.channels.read().await.contains_key(&table_id));
    assert!(!client.prepared_views.read().await.contains(&table_id));
    let pending = client.pending_durability.lock().await;
    assert!(pending.is_empty());
    assert_eq!(pending.row_batches, 0);
    assert_eq!(pending.bytes, 0);
    drop(pending);

    let error = client.drop_detached_table_for_copy(detached).await.unwrap_err();
    assert!(matches!(error, Error::Auth(_)));
    let mut next_setup = Box::pin(client.lock_table(table_id));
    assert!(poll_once(next_setup.as_mut()).is_ready());
}
