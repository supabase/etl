//! Deterministic tests for Snowpipe Streaming channel state transitions.

use std::{
    collections::VecDeque,
    error::Error as _,
    sync::{Arc, Mutex},
};

use etl::{
    data::{Cell, TableRow},
    schema::{ColumnSchema, TableId, Type},
};

use super::*;
use crate::snowflake::{
    CdcMeta, CdcOperation,
    streaming::{InsertRowsResponse, OpenChannelResponse, RowBatchBuilder},
};

/// One expected interaction with a [`StreamClient`].
#[derive(Debug)]
enum ExpectedCall {
    /// Opens a channel at the expected offset.
    Open {
        /// Offset that the caller must request.
        offset: Option<OffsetToken>,
        /// Result returned to the caller.
        result: Result<OpenChannelResponse>,
    },
    /// Inserts a batch with the expected sequencer state.
    Insert {
        /// Continuation token that the caller must provide.
        continuation_token: String,
        /// Final batch offset that the caller must provide.
        end_offset: OffsetToken,
        /// Result returned to the caller.
        result: Result<InsertRowsResponse>,
    },
    /// Fetches channel status.
    Status {
        /// Result returned to the caller.
        result: Result<ChannelStatusResponse>,
    },
}

/// [`StreamClient`] that consumes a strict sequence of expected calls.
struct ScriptedStreamClient {
    /// Calls that have not yet been observed.
    calls: Mutex<VecDeque<ExpectedCall>>,
    /// Delays one Open response to exercise an already-started request.
    open_delay: Mutex<Option<Duration>>,
}

impl ScriptedStreamClient {
    /// Creates a client from calls in their required order.
    fn new(calls: impl IntoIterator<Item = ExpectedCall>) -> Self {
        Self { calls: Mutex::new(calls.into_iter().collect()), open_delay: Mutex::new(None) }
    }

    /// Asserts that every scripted call was observed.
    fn assert_finished(&self) {
        let calls = self.calls.lock().expect("scripted stream client lock poisoned");
        assert!(calls.is_empty(), "remaining calls: {calls:?}");
    }

    /// Removes the next expected call.
    fn take_call(&self, operation: &str) -> ExpectedCall {
        self.calls
            .lock()
            .expect("scripted stream client lock poisoned")
            .pop_front()
            .unwrap_or_else(|| panic!("unexpected Snowpipe Streaming {operation} call"))
    }
}

impl StreamClient for ScriptedStreamClient {
    async fn discover_ingest_host(&self) -> Result<String> {
        panic!("unexpected Snowpipe Streaming host-discovery call")
    }

    async fn open_channel(
        &self,
        _database: &str,
        _schema: &str,
        _table: &str,
        _channel: &str,
        offset_token: Option<&OffsetToken>,
    ) -> Result<OpenChannelResponse> {
        let delay = self.open_delay.lock().unwrap().take();
        if let Some(delay) = delay {
            sleep(delay).await;
        }
        let ExpectedCall::Open { offset, result } = self.take_call("Open") else {
            panic!("expected a different Snowpipe Streaming call before Open")
        };
        assert_eq!(offset_token, offset.as_ref());
        result
    }

    async fn drop_channel(
        &self,
        _database: &str,
        _schema: &str,
        _table: &str,
        _channel: &str,
    ) -> Result<()> {
        panic!("unexpected Snowpipe Streaming Drop call")
    }

    async fn insert_rows(
        &self,
        _database: &str,
        _schema: &str,
        _table: &str,
        _channel: &str,
        batch: &RowBatch,
        continuation_token: &str,
    ) -> Result<InsertRowsResponse> {
        let ExpectedCall::Insert { continuation_token: expected, end_offset, result } =
            self.take_call("Insert")
        else {
            panic!("expected a different Snowpipe Streaming call before Insert")
        };
        assert_eq!(continuation_token, expected);
        assert_eq!(batch.end_offset(), &end_offset);
        result
    }

    async fn channel_status(
        &self,
        _database: &str,
        _schema: &str,
        _table: &str,
        _channel: &str,
    ) -> Result<ChannelStatusResponse> {
        let ExpectedCall::Status { result } = self.take_call("Status") else {
            panic!("expected a different Snowpipe Streaming call before Status")
        };
        result
    }
}

const CHANNEL_CREATED_ON_MS: u64 = 100;

/// Keeps the existing channel formula for legacy and length-prefixed
/// tables.
#[test]
fn channel_names_preserve_table_identity() {
    let client = Arc::new(ScriptedStreamClient::new([]));
    for (pipeline, schema, table, expected) in [
        (42, "SCHEMA", "PUBLIC_USERS", "supabase_etl_42_SCHEMA_PUBLIC_USERS_ch0"),
        (42, "SCHEMA", "_0102_A__B", "supabase_etl_42_SCHEMA__0102_A__B_ch0"),
        (42, "SCHEMA", "_0201_A__B", "supabase_etl_42_SCHEMA__0201_A__B_ch0"),
        (43, "SCHEMA", "_0102_A__B", "supabase_etl_43_SCHEMA__0102_A__B_ch0"),
        (42, "OTHER", "_0102_A__B", "supabase_etl_42_OTHER__0102_A__B_ch0"),
        (u64::MAX, "S", "_0101____", "supabase_etl_18446744073709551615_S__0101_____ch0"),
    ] {
        let handle = ChannelHandle::new(
            Arc::clone(&client),
            pipeline.to_string().into(),
            "DB".to_owned(),
            schema.to_owned(),
            table.to_owned(),
        );
        assert_eq!(handle.channel, expected);
    }
}

/// Creates a successful channel status at `offset`.
fn channel_status(offset: Option<OffsetToken>, rows_inserted: u64) -> ChannelStatusResponse {
    ChannelStatusResponse {
        channel: "test-channel".to_owned(),
        status_code: "SUCCESS".to_owned(),
        offset_token: offset,
        created_on_ms: Some(CHANNEL_CREATED_ON_MS),
        rows_inserted,
        rows_parsed: rows_inserted,
        rows_error_count: 0,
        last_error_offset_upper_bound: None,
        last_error_message: None,
    }
}

/// Creates an expected normal Open call and its successful response.
fn normal_open_call(
    continuation_token: impl Into<String>,
    committed_offset: Option<OffsetToken>,
    rows_inserted: u64,
) -> ExpectedCall {
    let status = channel_status(committed_offset.clone(), rows_inserted);
    ExpectedCall::Open {
        offset: None,
        result: Ok(OpenChannelResponse {
            continuation_token: continuation_token.into(),
            offset_token: committed_offset,
            status,
        }),
    }
}

/// Creates an expected Insert call.
fn insert_call(
    continuation_token: impl Into<String>,
    end_offset: OffsetToken,
    result: Result<InsertRowsResponse>,
) -> ExpectedCall {
    ExpectedCall::Insert { continuation_token: continuation_token.into(), end_offset, result }
}

/// Creates one encoded row batch at `offset`.
fn one_row_batch(offset: &OffsetToken) -> RowBatch {
    let columns = [ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false)];
    let mut builder = RowBatchBuilder::new(TableId::new(1));
    let completed = builder
        .push_row(
            &columns,
            &TableRow::new(vec![Cell::I32(1)]),
            CdcMeta::new(CdcOperation::Insert, offset.as_ref()),
            offset,
        )
        .unwrap();
    assert!(completed.is_empty());
    builder.finish().unwrap().into_iter().next().unwrap()
}

/// Creates a channel backed by `client`.
fn test_channel(client: Arc<ScriptedStreamClient>) -> ChannelHandle<ScriptedStreamClient> {
    ChannelHandle::new(client, "1".into(), "db".to_owned(), "schema".to_owned(), "table".to_owned())
}

/// Creates the standard pending durability target.
fn durability_target() -> PendingDurabilityTarget {
    PendingDurabilityTarget::new(AcceptedRowBatch {
        target_offset: OffsetToken::new(PgLsn::from(10_u64), 2),
        rows: 3,
        bytes: 30,
        baseline_rows_inserted: 7,
        channel_created_on_ms: CHANNEL_CREATED_ON_MS,
    })
}

/// Creates a provider error without a response payload.
fn http_error(status: reqwest::StatusCode) -> Error {
    Error::HttpStatus { status, body: String::new() }
}

/// Opens a channel with an optional accepted prefix and unknown append,
/// then leaves the supplied recovery interactions for the test to exercise.
async fn replay_channel(
    accepted: Option<&OffsetToken>,
    unknown: Option<&OffsetToken>,
    recovery: impl IntoIterator<Item = ExpectedCall>,
) -> (ChannelHandle<ScriptedStreamClient>, Option<PendingDurabilityTarget>) {
    let mut calls = vec![normal_open_call("initial", None, 0)];
    if let Some(offset) = accepted {
        calls.push(insert_call(
            "initial",
            offset.clone(),
            Ok(InsertRowsResponse { continuation_token: "accepted".to_owned() }),
        ));
    }
    if let Some(offset) = unknown {
        calls.push(insert_call(
            if accepted.is_some() { "accepted" } else { "initial" },
            offset.clone(),
            Err(http_error(reqwest::StatusCode::INTERNAL_SERVER_ERROR)),
        ));
    }
    calls.extend(recovery);
    let mut channel = test_channel(Arc::new(ScriptedStreamClient::new(calls)));
    channel.open().await.unwrap();
    let target = if let Some(offset) = accepted {
        Some(PendingDurabilityTarget::new(
            channel.accept_streaming_batch(&one_row_batch(offset)).await.unwrap().unwrap(),
        ))
    } else {
        None
    };
    if let Some(offset) = unknown {
        channel.accept_streaming_batch(&one_row_batch(offset)).await.unwrap_err();
    }
    (channel, target)
}

/// Unknown append outcomes must trigger recovery even without a recorded
/// target. Only the safe Open result decides whether replay resends rows.
#[tokio::test(start_paused = true)]
async fn replay_recovers_unknown_append_outcomes() {
    for prior_accepted in [false, true] {
        for committed in [false, true] {
            let first = OffsetToken::new(10.into(), 1);
            let second = OffsetToken::new(10.into(), 2);
            let mut calls = Vec::new();
            let offset = if committed {
                Some(second.clone())
            } else if prior_accepted {
                Some(first.clone())
            } else {
                None
            };
            if prior_accepted {
                calls.push(ExpectedCall::Status {
                    result: Ok(channel_status(Some(first.clone()), 1)),
                });
            }
            if committed {
                calls.push(ExpectedCall::Open {
                    offset: None,
                    result: Err(Error::Snowpipe(SnowpipeError::ChannelHasUncommittedRows)),
                });
            }
            calls.push(normal_open_call(
                "recovered",
                offset.clone(),
                u64::from(prior_accepted) + u64::from(committed),
            ));
            if !committed {
                calls.push(insert_call(
                    "recovered",
                    second.clone(),
                    Ok(InsertRowsResponse { continuation_token: "resent".to_owned() }),
                ));
            }
            let (mut channel, target) =
                replay_channel(prior_accepted.then_some(&first), Some(&second), calls).await;
            assert!(channel.needs_replay_recovery(&second));

            channel.recover_streaming_replay(target.as_ref()).await.unwrap();

            assert_eq!(channel.progress.committed_offset, offset);
            assert!(!channel.needs_replay_recovery(&second));
            assert_eq!(channel.is_offset_committed(&second), committed);
            if !committed {
                assert!(
                    channel
                        .accept_streaming_batch(&one_row_batch(&second))
                        .await
                        .unwrap()
                        .is_some()
                );
                assert!(channel.needs_replay_recovery(&second));
            }
            channel.client.assert_finished();
        }
    }
}

/// Exhausted HTTP retry bursts stay inside recovery, including after the
/// accepted prefix is proven and an unknown suffix needs safe Open.
#[tokio::test(start_paused = true)]
async fn replay_retries_transient_status_and_open_failures() {
    let first = OffsetToken::new(10.into(), 1);
    let second = OffsetToken::new(10.into(), 2);
    let unavailable = || http_error(reqwest::StatusCode::SERVICE_UNAVAILABLE);
    let (mut channel, target) = replay_channel(
        Some(&first),
        Some(&second),
        [
            ExpectedCall::Status { result: Err(unavailable()) },
            ExpectedCall::Status { result: Err(unavailable()) },
            ExpectedCall::Status { result: Ok(channel_status(Some(first.clone()), 1)) },
            ExpectedCall::Open { offset: None, result: Err(unavailable()) },
            ExpectedCall::Open { offset: None, result: Err(unavailable()) },
            normal_open_call("recovered", Some(second.clone()), 2),
        ],
    )
    .await;
    let started = Instant::now();

    channel.recover_streaming_replay(target.as_ref()).await.unwrap();

    assert!(started.elapsed() >= Duration::from_secs(3));
    assert!(channel.is_offset_committed(&second));
    assert_eq!(channel.continuation_token.as_deref(), Some("recovered"));
    assert!(!channel.needs_replay_recovery(&second));
    channel.client.assert_finished();
}

/// Both recovery phases share one deadline, including safe Open's wait
/// for uncommitted rows. A later attempt can resume with the same target.
#[tokio::test(start_paused = true)]
async fn replay_deadline_spans_status_and_open() {
    let first = OffsetToken::new(10.into(), 1);
    let second = OffsetToken::new(10.into(), 2);
    let unavailable = || http_error(reqwest::StatusCode::SERVICE_UNAVAILABLE);
    let (mut channel, target) = replay_channel(
        Some(&first),
        Some(&second),
        [
            ExpectedCall::Status { result: Err(unavailable()) },
            ExpectedCall::Status { result: Ok(channel_status(None, 0)) },
            ExpectedCall::Status { result: Ok(channel_status(Some(first.clone()), 1)) },
            ExpectedCall::Open { offset: None, result: Err(unavailable()) },
            ExpectedCall::Open {
                offset: None,
                result: Err(Error::Snowpipe(SnowpipeError::ChannelHasUncommittedRows)),
            },
            ExpectedCall::Status { result: Ok(channel_status(Some(first.clone()), 1)) },
            normal_open_call("recovered", Some(second.clone()), 2),
        ],
    )
    .await;
    channel.wait_timeout = Duration::from_secs(2);
    let started = Instant::now();

    let error = channel.recover_streaming_replay(target.as_ref()).await.unwrap_err();

    assert_eq!(started.elapsed(), Duration::from_secs(2));
    assert!(matches!(
        error.source().unwrap().downcast_ref::<ChannelWaitError>(),
        Some(ChannelWaitError::Timeout(_))
    ));
    assert_eq!(error.retryability(), Retryability::Retryable);
    assert_eq!(channel.max_submitted_cdc_offset, Some(second.clone()));
    assert!(channel.needs_replay_recovery(&second));

    channel.recover_streaming_replay(target.as_ref()).await.unwrap();

    assert!(channel.is_offset_committed(&second));
    assert_eq!(channel.continuation_token.as_deref(), Some("recovered"));
    channel.client.assert_finished();
}

/// An Open already in flight may finish past the deadline: retain its
/// continuation on success and never mask its permanent error as timeout.
#[tokio::test(start_paused = true)]
async fn replay_observes_open_response_after_deadline() {
    for permanent_failure in [false, true] {
        let offset = OffsetToken::new(10.into(), 1);
        let (mut channel, _) = replay_channel(
            None,
            Some(&offset),
            [if permanent_failure {
                ExpectedCall::Open {
                    offset: None,
                    result: Err(http_error(reqwest::StatusCode::FORBIDDEN)),
                }
            } else {
                normal_open_call("recovered", Some(offset.clone()), 1)
            }],
        )
        .await;
        channel.wait_timeout = Duration::from_secs(1);
        *channel.client.open_delay.lock().unwrap() = Some(Duration::from_secs(2));
        let started = Instant::now();

        let result = channel.recover_streaming_replay(None).await;

        assert_eq!(started.elapsed(), Duration::from_secs(2));
        if permanent_failure {
            assert_eq!(result.unwrap_err().retryability(), Retryability::Permanent);
            assert_eq!(channel.continuation_token.as_deref(), Some("initial"));
        } else {
            result.unwrap();
            assert_eq!(channel.continuation_token.as_deref(), Some("recovered"));
            assert!(channel.is_offset_committed(&offset));
        }
        channel.client.assert_finished();
    }
}

/// Persistent service failures keep their source and become retryable
/// exhaustion, without starting an extra request after the deadline.
#[tokio::test(start_paused = true)]
async fn replay_outage_exhaustion_preserves_target_and_error() {
    let offset = OffsetToken::new(10.into(), 1);
    let mut calls = Vec::new();
    calls.extend((0..3).map(|_| ExpectedCall::Status {
        result: Err(http_error(reqwest::StatusCode::INTERNAL_SERVER_ERROR)),
    }));
    calls.push(ExpectedCall::Status { result: Ok(channel_status(Some(offset.clone()), 1)) });
    let (mut channel, target) = replay_channel(Some(&offset), None, calls).await;
    channel.wait_timeout = Duration::from_secs(2);
    let started = Instant::now();

    let error = channel.recover_streaming_replay(target.as_ref()).await.unwrap_err();

    assert_eq!(started.elapsed(), Duration::from_secs(2));
    assert_eq!(error.retryability(), Retryability::Retryable);
    assert!(matches!(
        error.source().unwrap().downcast_ref::<ChannelWaitError>(),
        Some(ChannelWaitError::Timeout(Error::HttpStatus {
            status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
            ..
        }))
    ));
    assert!(channel.needs_replay_recovery(&offset));
    assert_eq!(channel.continuation_token.as_deref(), Some("accepted"));

    channel.recover_streaming_replay(target.as_ref()).await.unwrap();

    assert!(channel.is_offset_committed(&offset));
    channel.client.assert_finished();
}

/// Repeated failures use exponential backoff capped at the shared HTTP
/// policy's maximum, rather than polling a failing endpoint tightly.
#[tokio::test(start_paused = true)]
async fn replay_transient_backoff_is_capped() {
    let offset = OffsetToken::new(10.into(), 1);
    let mut calls = Vec::new();
    calls.extend((0..6).map(|_| ExpectedCall::Status {
        result: Err(http_error(reqwest::StatusCode::TOO_MANY_REQUESTS)),
    }));
    calls.push(ExpectedCall::Status { result: Ok(channel_status(Some(offset.clone()), 1)) });
    let (mut channel, target) = replay_channel(Some(&offset), None, calls).await;
    let started = Instant::now();

    channel.recover_streaming_replay(target.as_ref()).await.unwrap();

    assert_eq!(started.elapsed(), Duration::from_millis(25_500));
    channel.client.assert_finished();
}

/// Service retries never hide rejected rows, lineage changes, backward
/// offsets or counters, or permanent request and response errors.
#[tokio::test(start_paused = true)]
async fn replay_preserves_permanent_failures() {
    let first = OffsetToken::new(10.into(), 1);
    let second = OffsetToken::new(10.into(), 2);
    let valid = channel_status(Some(second.clone()), 2);
    let mut backward_offset = valid.clone();
    backward_offset.offset_token = None;
    let mut backward_rows = valid.clone();
    backward_rows.rows_inserted = 0;
    let mut changed_lineage = valid.clone();
    changed_lineage.created_on_ms = Some(CHANNEL_CREATED_ON_MS + 1);
    let mut rejected = valid;
    rejected.rows_error_count = 1;
    for opening in [false, true] {
        let statuses = [
            Err(http_error(reqwest::StatusCode::UNAUTHORIZED)),
            Err(Error::Encoding("Invalid response.".to_owned())),
            Ok(backward_offset.clone()),
            Ok(backward_rows.clone()),
            Ok(changed_lineage.clone()),
            Ok(rejected.clone()),
        ];
        for status in statuses {
            let failure = if opening {
                ExpectedCall::Open {
                    offset: None,
                    result: status.map(|status| OpenChannelResponse {
                        continuation_token: "invalid".to_owned(),
                        offset_token: status.offset_token.clone(),
                        status,
                    }),
                }
            } else {
                ExpectedCall::Status { result: status }
            };
            let client = Arc::new(ScriptedStreamClient::new([
                normal_open_call("initial", Some(first.clone()), 1),
                insert_call(
                    "initial",
                    second.clone(),
                    if opening {
                        Err(http_error(reqwest::StatusCode::INTERNAL_SERVER_ERROR))
                    } else {
                        Ok(InsertRowsResponse { continuation_token: "accepted".to_owned() })
                    },
                ),
                failure,
            ]));
            let mut channel = test_channel(Arc::clone(&client));
            channel.open().await.unwrap();
            let accepted = channel.accept_streaming_batch(&one_row_batch(&second)).await;
            let target = if opening {
                accepted.unwrap_err();
                None
            } else {
                Some(PendingDurabilityTarget::new(accepted.unwrap().unwrap()))
            };
            let started = Instant::now();

            let error = channel.recover_streaming_replay(target.as_ref()).await.unwrap_err();

            assert_eq!(error.retryability(), Retryability::Permanent);
            assert_eq!(started.elapsed(), Duration::ZERO);
            assert_eq!(channel.max_submitted_cdc_offset, Some(second.clone()));
            client.assert_finished();
        }
    }
}

/// A committed prefix cannot release replay while accepted suffix rows or
/// their cumulative row counters are still unconfirmed.
#[tokio::test(start_paused = true)]
async fn replay_waits_for_pending_rows_and_row_count_proof() {
    let first = OffsetToken::new(10.into(), 1);
    let second = OffsetToken::new(10.into(), 2);
    let client = Arc::new(ScriptedStreamClient::new([
        normal_open_call("initial", None, 0),
        insert_call(
            "initial",
            first.clone(),
            Ok(InsertRowsResponse { continuation_token: "first".to_owned() }),
        ),
        insert_call(
            "first",
            second.clone(),
            Ok(InsertRowsResponse { continuation_token: "second".to_owned() }),
        ),
        ExpectedCall::Status { result: Ok(channel_status(Some(first.clone()), 1)) },
        ExpectedCall::Status { result: Ok(channel_status(Some(second.clone()), 1)) },
        ExpectedCall::Status { result: Ok(channel_status(Some(second.clone()), 2)) },
    ]));
    let mut channel = test_channel(Arc::clone(&client));
    channel.open().await.unwrap();
    let mut target = PendingDurabilityTarget::new(
        channel.accept_streaming_batch(&one_row_batch(&first)).await.unwrap().unwrap(),
    );
    target
        .record(channel.accept_streaming_batch(&one_row_batch(&second)).await.unwrap().unwrap())
        .unwrap();
    let started = Instant::now();

    channel.recover_streaming_replay(Some(&target)).await.unwrap();

    assert!(started.elapsed() >= 2 * DEFAULT_COMMIT_POLL_INTERVAL);
    assert_eq!(channel.progress.rows_inserted, 2);
    assert_eq!(channel.continuation_token.as_deref(), Some("second"));
    assert!(!channel.needs_replay_recovery(&first));
    client.assert_finished();
}

/// Missing row-count proof times out without retiring the submitted marker.
#[tokio::test(start_paused = true)]
async fn replay_timeout_preserves_unproven_work() {
    let offset = OffsetToken::new(10.into(), 1);
    let (mut channel, target) = replay_channel(
        Some(&offset),
        None,
        [ExpectedCall::Status { result: Ok(channel_status(Some(offset.clone()), 0)) }],
    )
    .await;
    channel.wait_timeout = DEFAULT_COMMIT_POLL_INTERVAL;

    let error = channel.recover_streaming_replay(target.as_ref()).await.unwrap_err();

    assert!(matches!(
        error.source().unwrap().downcast_ref::<ChannelWaitError>(),
        Some(ChannelWaitError::Timeout(_))
    ));
    assert_eq!(error.retryability(), Retryability::Retryable);
    assert_eq!(channel.max_submitted_cdc_offset, Some(offset));
    channel.client.assert_finished();
}

/// Timeout handling outside replay preserves the original public error
/// and permanent classification for startup and ordinary status waits.
#[tokio::test]
async fn ordinary_channel_timeouts_remain_permanent() {
    let client = Arc::new(ScriptedStreamClient::new([]));
    let mut channel = test_channel(Arc::clone(&client));
    channel.wait_timeout = Duration::ZERO;
    for error in
        [channel.open().await.unwrap_err(), channel.fetch_committed_offset().await.unwrap_err()]
    {
        assert!(matches!(&error, Error::Channel(message) if message.starts_with("Timed out")));
        assert_eq!(error.retryability(), Retryability::Permanent);
    }
    client.assert_finished();
}

/// Synthetic copy requests do not enter CDC recovery tracking.
#[tokio::test]
async fn copy_does_not_mark_cdc_replay() {
    let offset = OffsetToken::new(0.into(), 1);
    let client = Arc::new(ScriptedStreamClient::new([
        normal_open_call("initial", None, 0),
        insert_call(
            "initial",
            offset.clone(),
            Ok(InsertRowsResponse { continuation_token: "copy".to_owned() }),
        ),
        ExpectedCall::Status { result: Ok(channel_status(Some(offset.clone()), 1)) },
    ]));
    let mut channel = test_channel(Arc::clone(&client));
    channel.open().await.unwrap();
    channel.accept_table_copy_batch(one_row_batch(&offset)).await.unwrap();
    channel.wait_for_table_copy_durability().await.unwrap();
    assert_eq!(channel.max_submitted_cdc_offset, None);
    client.assert_finished();
}

#[tokio::test]
async fn open_at_forwards_offset_and_adopts_response() {
    let initial_offset = OffsetToken::new(PgLsn::from(9_u64), 1);
    let explicit_offset = OffsetToken::new(PgLsn::from(10_u64), 1);
    let explicit_status = channel_status(Some(explicit_offset.clone()), 5);
    let client = Arc::new(ScriptedStreamClient::new([
        normal_open_call("continuation-0", Some(initial_offset), 5),
        ExpectedCall::Open {
            offset: Some(explicit_offset.clone()),
            result: Ok(OpenChannelResponse {
                continuation_token: "continuation-1".to_owned(),
                offset_token: Some(explicit_offset.clone()),
                status: explicit_status.clone(),
            }),
        },
    ]));
    let mut channel = test_channel(Arc::clone(&client));
    channel.open().await.unwrap();

    let status = channel.open_at(&explicit_offset).await.unwrap();

    assert_eq!(status.offset_token, Some(explicit_offset.clone()));
    assert_eq!(status.rows_inserted, 5);
    assert_eq!(channel.progress.committed_offset, Some(explicit_offset));
    assert_eq!(channel.continuation_token.as_deref(), Some("continuation-1"));
    client.assert_finished();
}

#[tokio::test]
async fn reopenable_append_errors_recover_within_bound() {
    let offset = OffsetToken::new(PgLsn::from(10_u64), 1);
    let first_recovery_offset = OffsetToken::new(PgLsn::from(9_u64), 1);
    let second_recovery_offset = OffsetToken::new(PgLsn::from(9_u64), 2);
    let client = Arc::new(ScriptedStreamClient::new([
        normal_open_call("continuation-0", None, 0),
        insert_call("continuation-0", offset.clone(), Err(SnowpipeError::StaleContinuation.into())),
        normal_open_call("continuation-1", Some(first_recovery_offset), 5),
        insert_call(
            "continuation-1",
            offset.clone(),
            Err(SnowpipeError::ChannelInvalidated.into()),
        ),
        normal_open_call("continuation-2", Some(second_recovery_offset), 7),
        insert_call(
            "continuation-2",
            offset.clone(),
            Ok(InsertRowsResponse { continuation_token: "continuation-3".to_owned() }),
        ),
    ]));
    let mut channel = test_channel(Arc::clone(&client));
    channel.open().await.unwrap();

    let accepted = channel.accept_streaming_batch(&one_row_batch(&offset)).await.unwrap().unwrap();

    assert_eq!(accepted.baseline_rows_inserted, 7);
    client.assert_finished();
}

#[tokio::test]
async fn repeated_channel_invalidations_stop_at_recovery_bound() {
    let offset = OffsetToken::new(PgLsn::from(10_u64), 1);
    let mut calls = vec![normal_open_call("continuation-0", None, 0)];
    for attempt in 0..=MAX_CHANNEL_RECOVERY_ATTEMPTS {
        calls.push(insert_call(
            format!("continuation-{attempt}"),
            offset.clone(),
            Err(SnowpipeError::ChannelInvalidated.into()),
        ));
        if attempt < MAX_CHANNEL_RECOVERY_ATTEMPTS {
            calls.push(normal_open_call(format!("continuation-{}", attempt + 1), None, 0));
        }
    }
    let client = Arc::new(ScriptedStreamClient::new(calls));
    let mut channel = test_channel(Arc::clone(&client));
    channel.open().await.unwrap();

    let error = channel
        .accept_streaming_batch(&one_row_batch(&offset))
        .await
        .expect_err("recovery exhaustion should not accept the batch");

    assert!(matches!(
        error,
        Error::Channel(message)
            if message.contains("remained invalid after 3 recovery attempts")
    ));
    client.assert_finished();
}

#[tokio::test]
async fn status_recovery_reopens_an_invalidated_channel() {
    let offset = OffsetToken::new(PgLsn::from(10_u64), 1);
    let initial_offset = OffsetToken::new(PgLsn::from(9_u64), 1);
    let client = Arc::new(ScriptedStreamClient::new([
        normal_open_call("continuation-0", Some(initial_offset), 5),
        ExpectedCall::Status { result: Err(SnowpipeError::ChannelInvalidated.into()) },
        normal_open_call("continuation-1", Some(offset.clone()), 6),
    ]));
    let mut channel = test_channel(Arc::clone(&client));
    channel.open().await.unwrap();

    let committed = channel.fetch_committed_offset().await.unwrap();

    assert_eq!(committed, Some(offset));
    client.assert_finished();
}

#[tokio::test]
async fn recovered_append_remains_pending_until_row_counters_converge() {
    let offset = OffsetToken::new(PgLsn::from(10_u64), 2);
    let client = Arc::new(ScriptedStreamClient::new([
        normal_open_call("continuation-0", None, 0),
        insert_call("continuation-0", offset.clone(), Err(SnowpipeError::StaleContinuation.into())),
        normal_open_call("continuation-1", Some(offset.clone()), 0),
        ExpectedCall::Status { result: Ok(channel_status(Some(offset.clone()), 0)) },
        ExpectedCall::Status { result: Ok(channel_status(Some(offset.clone()), 1)) },
    ]));
    let mut channel = test_channel(Arc::clone(&client));
    channel.open().await.unwrap();

    let accepted = channel.accept_streaming_batch(&one_row_batch(&offset)).await.unwrap().unwrap();

    assert_eq!(accepted.target_offset, offset);
    assert_eq!(accepted.baseline_rows_inserted, 0);
    assert_eq!(accepted.rows, 1);
    let target = PendingDurabilityTarget::new(accepted.clone());
    assert!(
        !channel.check_durability(&target, Instant::now() + Duration::from_secs(1)).await.unwrap()
    );
    assert!(
        channel.check_durability(&target, Instant::now() + Duration::from_secs(1)).await.unwrap()
    );
    client.assert_finished();
}

#[test]
fn durability_proof_requires_complete_matching_status() {
    let target = durability_target();

    let mut without_creation_timestamp = channel_status(Some(target.target_offset.clone()), 10);
    without_creation_timestamp.created_on_ms = None;
    let cases = [
        ("offset absent", channel_status(None, 10), false),
        (
            "offset behind",
            channel_status(Some(OffsetToken::new(PgLsn::from(10_u64), 1)), 10),
            false,
        ),
        ("rows behind", channel_status(Some(target.target_offset.clone()), 9), false),
        ("complete status", channel_status(Some(target.target_offset.clone()), 10), true),
        ("status without creation timestamp", without_creation_timestamp, true),
    ];

    for (case, status, expected) in cases {
        assert_eq!(status_proves_durability(&status, &target).unwrap(), expected, "case: {case}");
    }

    let mut rejected = channel_status(Some(target.target_offset.clone()), 10);
    rejected.rows_error_count = 1;
    let error = status_proves_durability(&rejected, &target).unwrap_err();
    assert!(error.to_string().contains("rejected rows"));

    let mut replaced = channel_status(Some(target.target_offset.clone()), 10);
    replaced.created_on_ms = Some(CHANNEL_CREATED_ON_MS + 1);
    let error = status_proves_durability(&replaced, &target).unwrap_err();
    assert!(error.to_string().contains("changed lineage"));
}

#[test]
fn normal_observations_preserve_lineage_and_reject_invalid_progress() {
    let target = durability_target();
    let mut progress = ChannelProgress::default();
    progress
        .observe(
            &channel_status(Some(target.target_offset.clone()), 7),
            ProgressObservation::Monotonic,
        )
        .unwrap();

    let mut bulk_status = channel_status(Some(target.target_offset.clone()), 10);
    bulk_status.created_on_ms = None;

    progress.observe(&bulk_status, ProgressObservation::Monotonic).unwrap();

    assert_eq!(progress.created_on_ms, Some(CHANNEL_CREATED_ON_MS));
    let mut parsed_regressed = channel_status(Some(target.target_offset.clone()), 10);
    parsed_regressed.rows_parsed = 9;
    let regressions = [
        (
            channel_status(Some(OffsetToken::new(PgLsn::from(10_u64), 1)), 10),
            "offset moved backward",
        ),
        (
            channel_status(Some(target.target_offset.clone()), 9),
            "inserted-row counter moved backward",
        ),
        (parsed_regressed, "parsed-row counter moved backward"),
    ];
    for (status, expected_error) in regressions {
        let error = progress
            .clone()
            .observe(&status, ProgressObservation::Monotonic)
            .expect_err("regressing channel progress must fail");
        assert!(
            error.to_string().contains(expected_error),
            "expected fragment: {expected_error:?}; error: {error}"
        );
    }

    let mut rejected_progress = progress.clone();
    let cases = [
        ("first rejection", 1),
        ("unchanged rejection count", 1),
        ("increased rejection count", 3),
    ];
    for (case, error_count) in cases {
        let mut rejected = channel_status(Some(target.target_offset.clone()), 10);
        rejected.rows_error_count = error_count;

        let error =
            rejected_progress.observe(&rejected, ProgressObservation::Monotonic).unwrap_err();
        assert!(
            error.to_string().contains("reset or resync is required"),
            "case: {case}; error: {error}"
        );
        assert_eq!(rejected_progress.rows_error_count, Some(error_count), "case: {case}");
    }
}

#[test]
fn explicit_offset_rejects_concurrent_rows() {
    let target = durability_target();
    let mut progress = ChannelProgress::default();
    progress
        .observe(&channel_status(Some(target.target_offset), 10), ProgressObservation::Monotonic)
        .unwrap();

    let explicit_offset = OffsetToken::new(PgLsn::from(10_u64), 1);
    let same_lineage = channel_status(Some(explicit_offset.clone()), 11);
    let unexpected_offset = OffsetToken::new(PgLsn::from(10_u64), 0);
    let error = progress
        .clone()
        .observe(&same_lineage, ProgressObservation::ExplicitOffset(&unexpected_offset))
        .unwrap_err();
    assert!(error.to_string().contains("expected"));

    let error = progress
        .clone()
        .observe(&same_lineage, ProgressObservation::ExplicitOffset(&explicit_offset))
        .unwrap_err();
    assert!(error.to_string().contains("row counters changed"));

    let mut nonempty_replacement = same_lineage;
    nonempty_replacement.created_on_ms = Some(CHANNEL_CREATED_ON_MS + 1);
    let error = progress
        .clone()
        .observe(&nonempty_replacement, ProgressObservation::ExplicitOffset(&explicit_offset))
        .unwrap_err();
    assert!(error.to_string().contains("replacement lineage is not empty"));

    let mut explicit_replacement = nonempty_replacement;
    explicit_replacement.rows_inserted = 0;
    explicit_replacement.rows_parsed = 0;
    progress
        .observe(&explicit_replacement, ProgressObservation::ExplicitOffset(&explicit_offset))
        .unwrap();
    assert_eq!(progress.committed_offset, explicit_replacement.offset_token);
    assert_eq!(progress.rows_inserted, 0);
    assert_eq!(progress.rows_parsed, 0);
    assert_eq!(progress.created_on_ms, explicit_replacement.created_on_ms);
}
