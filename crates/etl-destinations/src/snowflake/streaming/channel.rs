use std::{sync::Arc, time::Duration};

use etl::{
    error::{ErrorKind, EtlResult, Retryability},
    pipeline::PipelineId,
    schema::PgLsn,
};
use metrics::{counter, histogram};
use tokio::time::{Instant, sleep};
use tracing::warn;

use crate::{
    retry::{ClassifiedError, classified_error},
    snowflake::{
        Error, OffsetToken, Result, RowBatch, SnowpipeError, StreamClient,
        metrics::{
            ETL_SNOWFLAKE_ACCEPTED_BATCHES_TOTAL, ETL_SNOWFLAKE_ACCEPTED_ROWS_TOTAL,
            ETL_SNOWFLAKE_APPEND_DURATION_SECONDS, ETL_SNOWFLAKE_BATCH_BYTES,
            ETL_SNOWFLAKE_BATCH_SIZE, ETL_SNOWFLAKE_CHANNEL_RECOVERIES_TOTAL,
            ETL_SNOWFLAKE_INSERT_ERRORS_TOTAL, ETL_SNOWFLAKE_REJECTED_ROWS_TOTAL,
            FAILURE_TYPE_LABEL,
        },
        streaming::{ChannelStatusResponse, SNOWPIPE_RETRY_POLICY},
    },
};

/// Interval between Snowflake channel commit-status checks.
///
/// Defines how often do we retry/check. Durability barriers use this between
/// status polls. Safe open/drop uses it between retries after Snowflake reports
/// uncommitted channel data.
pub(crate) const DEFAULT_COMMIT_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Local polling and recovery budget for waiting until accepted rows commit.
///
/// Once this deadline is reached, the destination starts no new channel
/// operation. An operation already in progress may finish its internal retries
/// so an Open response and its continuation token are not abandoned.
pub(crate) const DEFAULT_COMMIT_WAIT_TIMEOUT: Duration = Duration::from_secs(180);

/// Maximum pending table-copy row batches before a durability wait.
///
/// This matches streaming's 64-batch bound and forces periodic waits when small
/// batches do not reach the byte bound.
const COPY_PENDING_MAX_ROW_BATCHES: usize = 64;

/// Maximum pending compressed table-copy bytes before a durability wait.
///
/// This matches streaming's 256 MiB bound and limits unconfirmed data for large
/// batches. It is not a Snowflake service limit.
const COPY_PENDING_MAX_BYTES: usize = 256 * 1024 * 1024;

/// Maximum channel reopens attempted for one logical append.
///
/// Reopening refreshes transiently stale continuation state, but a competing
/// writer can invalidate every retry. Bound recovery so a persistent ownership
/// conflict fails closed instead of stalling replication indefinitely.
const MAX_CHANNEL_RECOVERY_ATTEMPTS: usize = 3;

/// Distinguishes elapsed waits from channel failures without changing the
/// public Snowflake error or ordinary callers' timeout policy.
#[derive(Debug, thiserror::Error)]
enum ChannelWaitError {
    /// The wait expired without proving that the channel state is invalid.
    #[error(transparent)]
    Timeout(Error),
    /// The operation or its progress validation failed.
    #[error(transparent)]
    Failed(#[from] Error),
}

impl From<ChannelWaitError> for Error {
    fn from(error: ChannelWaitError) -> Self {
        match error {
            ChannelWaitError::Timeout(error) | ChannelWaitError::Failed(error) => error,
        }
    }
}

impl ClassifiedError for ChannelWaitError {
    fn retryability(&self) -> Retryability {
        match self {
            Self::Timeout(_) => Retryability::Retryable,
            Self::Failed(error) => error.retryability(),
        }
    }
}

/// Row batch accepted by a Snowpipe channel.
#[derive(Debug, Clone)]
pub(crate) struct AcceptedRowBatch {
    /// Final offset accepted by Snowflake for this row batch.
    pub target_offset: OffsetToken,
    /// Number of rows accepted in this row batch.
    pub rows: u64,
    /// Compressed payload bytes accepted in this row batch.
    pub bytes: usize,
    /// Cumulative inserted rows before the pending range began.
    pub baseline_rows_inserted: u64,
    /// Snowflake's millisecond channel-creation timestamp captured when this
    /// row batch was accepted.
    pub channel_created_on_ms: u64,
}

impl AcceptedRowBatch {
    fn from_row_batch(
        batch: &RowBatch,
        baseline_rows_inserted: u64,
        channel_created_on_ms: u64,
    ) -> Result<Self> {
        Ok(Self {
            target_offset: batch.end_offset().clone(),
            rows: u64::try_from(batch.row_count()).map_err(|_| {
                Error::Channel("Snowflake row batch row count overflowed u64.".into())
            })?,
            bytes: batch.size(),
            baseline_rows_inserted,
            channel_created_on_ms,
        })
    }
}

/// Collapsed durability target for one Snowpipe channel.
///
/// Snowflake committed offsets are cumulative, so multiple accepted row batches
/// can be represented by the latest target offset plus aggregate row and byte
/// counts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PendingDurabilityTarget {
    /// Latest accepted offset for this channel.
    pub target_offset: OffsetToken,
    /// Accepted rows since the baseline status.
    pub rows: u64,
    /// Compressed bytes accepted since the baseline status.
    pub bytes: usize,
    /// Snowflake row batches accepted since the baseline status.
    pub row_batches: usize,
    /// Cumulative inserted rows before the pending range began.
    pub baseline_rows_inserted: u64,
    /// Channel-creation timestamp shared by all accepted batches in this
    /// target.
    pub channel_created_on_ms: u64,
}

impl PendingDurabilityTarget {
    /// Starts a pending durability target with its first accepted row batch.
    pub(crate) fn new(batch: AcceptedRowBatch) -> Self {
        Self {
            target_offset: batch.target_offset,
            rows: batch.rows,
            bytes: batch.bytes,
            row_batches: 1,
            baseline_rows_inserted: batch.baseline_rows_inserted,
            channel_created_on_ms: batch.channel_created_on_ms,
        }
    }

    /// Extends this target with a later batch from the same channel while
    /// preserving the original channel-status baseline.
    pub(crate) fn record(&mut self, batch: AcceptedRowBatch) -> Result<()> {
        if self.channel_created_on_ms != batch.channel_created_on_ms {
            return Err(Error::Channel(
                "Snowflake channel lineage changed while durability was pending.".into(),
            ));
        }

        let rows = self
            .rows
            .checked_add(batch.rows)
            .ok_or_else(|| Error::Channel("Snowflake pending row count overflowed.".into()))?;
        let bytes = self
            .bytes
            .checked_add(batch.bytes)
            .ok_or_else(|| Error::Channel("Snowflake pending byte count overflowed.".into()))?;
        let row_batches = self
            .row_batches
            .checked_add(1)
            .ok_or_else(|| Error::Channel("Snowflake pending batch count overflowed.".into()))?;

        self.target_offset = batch.target_offset;
        self.rows = rows;
        self.bytes = bytes;
        self.row_batches = row_batches;

        Ok(())
    }

    /// Returns whether accepting another batch of `batch_bytes` bytes requires
    /// waiting for this target to become durable first.
    fn would_exceed_limits(&self, batch_bytes: usize) -> bool {
        self.row_batches >= COPY_PENDING_MAX_ROW_BATCHES
            || self.bytes >= COPY_PENDING_MAX_BYTES
            || self.row_batches.saturating_add(1) > COPY_PENDING_MAX_ROW_BATCHES
            || self.bytes.saturating_add(batch_bytes) > COPY_PENDING_MAX_BYTES
    }
}

/// Validation policy and evidence for one channel-progress observation.
#[derive(Clone, Copy)]
enum ProgressObservation<'a> {
    /// Ordinary open or status refresh, which must advance monotonically.
    Monotonic,
    /// Open at an explicit caller-owned offset, which may reposition progress.
    ExplicitOffset(&'a OffsetToken),
}

/// Latest validated progress observed for a Snowflake channel.
#[derive(Debug, Clone, Default)]
struct ChannelProgress {
    /// Last committed offset reported by Snowflake.
    committed_offset: Option<OffsetToken>,
    /// Cumulative inserted rows reported by Snowflake.
    rows_inserted: u64,
    /// Cumulative parsed rows reported by Snowflake.
    rows_parsed: u64,
    /// Last cumulative row-error count observed in this process.
    rows_error_count: Option<u64>,
    /// Last known channel creation timestamp, in milliseconds.
    ///
    /// A different timestamp indicates that the named channel was recreated.
    /// Missing timestamps do not replace the last known value.
    created_on_ms: Option<u64>,
}

impl ChannelProgress {
    /// Validates and records a channel-status observation.
    ///
    /// Monotonic observations must remain in the same lineage and advance.
    ///
    /// An explicit-offset observation may reposition progress and replace the
    /// lineage. Counters may reset only when the lineage is known to have
    /// changed.
    ///
    /// Rejected-row observations update only the cumulative error baseline
    /// before returning an error so repeated polls do not recount the same
    /// rows.
    fn observe(
        &mut self,
        status: &ChannelStatusResponse,
        observation: ProgressObservation<'_>,
    ) -> Result<()> {
        if status.rows_error_count > 0
            && let Some(previous) = self.rows_error_count.replace(status.rows_error_count)
            && let Some(rejected_rows) = status.rows_error_count.checked_sub(previous)
            && rejected_rows > 0
        {
            counter!(ETL_SNOWFLAKE_REJECTED_ROWS_TOTAL).increment(rejected_rows);
        }

        // A later poll or reopen cannot erase a rejection already witnessed on
        // this handle. This also covers a lost append response with no
        // accepted target to record yet.
        if let Some(rejected) = self.rows_error_count.filter(|rows| *rows > 0) {
            let boundary = status
                .last_error_offset_upper_bound
                .as_ref()
                .map(|offset| format!(" at or before offset {offset}"))
                .unwrap_or_default();
            return Err(Error::Channel(format!(
                "Snowflake channel {} reports {} rejected rows{boundary}; reset or resync is \
                 required.",
                status.channel, rejected
            )));
        }

        // Snowflake does not document creation timestamps as unique. A changed
        // value proves replacement, equal values still require the offset and
        // counter checks below.
        let lineage_changed = matches!(
            (self.created_on_ms, status.created_on_ms),
            (Some(previous), Some(current)) if previous != current
        );

        match observation {
            ProgressObservation::Monotonic => {
                if lineage_changed {
                    return Err(Error::Channel(format!(
                        "Snowflake channel {} changed lineage while writes may require replay.",
                        status.channel
                    )));
                }
                if let Some(previous) = self.committed_offset.as_ref()
                    && status.offset_token.as_ref().is_none_or(|current| current < previous)
                {
                    return Err(Error::Channel(format!(
                        "Snowflake channel {} committed offset moved backward during normal \
                         recovery.",
                        status.channel
                    )));
                }
                if status.rows_inserted < self.rows_inserted {
                    return Err(Error::Channel(format!(
                        "Snowflake channel {} inserted-row counter moved backward.",
                        status.channel
                    )));
                }
                if status.rows_parsed < self.rows_parsed {
                    return Err(Error::Channel(format!(
                        "Snowflake channel {} parsed-row counter moved backward.",
                        status.channel
                    )));
                }
            }
            ProgressObservation::ExplicitOffset(expected_offset) => {
                if status.offset_token.as_ref() != Some(expected_offset) {
                    return Err(Error::Channel(format!(
                        "Snowflake reopened channel {} at offset {:?}, expected {expected_offset}.",
                        status.channel, status.offset_token
                    )));
                }
                if lineage_changed {
                    if status.rows_inserted != 0 || status.rows_parsed != 0 {
                        return Err(Error::Channel(format!(
                            "Snowflake channel {} replacement lineage is not empty after opening \
                             with an explicit offset.",
                            status.channel
                        )));
                    }
                } else if status.rows_inserted != self.rows_inserted
                    || status.rows_parsed != self.rows_parsed
                {
                    return Err(Error::Channel(format!(
                        "Snowflake channel {} row counters changed while opening with an explicit \
                         offset.",
                        status.channel
                    )));
                }
            }
        }

        self.committed_offset = status.offset_token.clone();
        self.rows_inserted = status.rows_inserted;
        self.rows_parsed = status.rows_parsed;
        self.rows_error_count = Some(status.rows_error_count);
        if status.created_on_ms.is_some() {
            self.created_on_ms = status.created_on_ms;
        }

        Ok(())
    }

    /// Returns whether `offset` has already committed.
    fn is_committed(&self, offset: &OffsetToken) -> bool {
        self.committed_offset.as_ref().is_some_and(|committed| committed >= offset)
    }

    /// Recovery can skip or resend a whole attempt, never a partial one.
    fn covers_batch(&self, start: &OffsetToken, end: &OffsetToken) -> Result<bool> {
        if self.is_committed(end) {
            return Ok(true);
        }
        if self.is_committed(start) {
            return Err(Error::Channel(format!(
                "Snowflake channel recovery found committed offset {:?} inside batch \
                 {start}..={end}; failing closed for upstream replay.",
                self.committed_offset
            )));
        }
        Ok(false)
    }
}

/// Result of sending one batch to Snowflake.
#[derive(Debug)]
enum BatchAcceptance {
    /// Snowflake accepted ownership of the batch.
    Accepted(AcceptedRowBatch),
    /// Channel recovery found the batch's end offset committed after an
    /// ambiguous append response.
    ///
    /// The batch must still participate in cumulative durability accounting:
    /// another pending batch can otherwise make its row counter appear
    /// satisfied before Snowflake has exposed all of this batch's rows.
    Recovered(AcceptedRowBatch),
    /// The batch was already committed before the retry path resent it.
    AlreadyCommitted,
}

impl BatchAcceptance {
    /// Returns metadata that must remain in pending durability accounting.
    fn into_pending_batch(self) -> Option<AcceptedRowBatch> {
        match self {
            Self::Accepted(batch) | Self::Recovered(batch) => Some(batch),
            Self::AlreadyCommitted => None,
        }
    }
}

/// Last CDC submission since replay reconciliation. Only the uncertain
/// outcome needs a row count here. The client tracks accepted batches.
#[derive(Debug)]
enum CdcSubmission {
    Idle,
    Accepted(OffsetToken),
    Unresolved { start: OffsetToken, target: PendingDurabilityTarget },
}

impl CdcSubmission {
    /// An uncertain attempt shares the accepted prefix's original baseline.
    fn unresolved(
        start: &OffsetToken,
        batch: AcceptedRowBatch,
        pending: Option<&PendingDurabilityTarget>,
    ) -> Result<Self> {
        let target = match pending.cloned() {
            Some(mut target) => {
                target.record(batch)?;
                target
            }
            None => PendingDurabilityTarget::new(batch),
        };
        Ok(Self::Unresolved { start: start.clone(), target })
    }

    /// Latest submitted position, regardless of acknowledgement.
    fn end_offset(&self) -> Option<&OffsetToken> {
        match self {
            Self::Idle => None,
            Self::Accepted(end) => Some(end),
            Self::Unresolved { target, .. } => Some(&target.target_offset),
        }
    }
}

/// A token from Open breaks the chain of append acknowledgements. Its
/// first CDC append must prove any earlier accepted work on this channel.
#[derive(Debug)]
enum Continuation {
    Closed,
    Opened(String),
    Appended(String),
}

impl Continuation {
    /// Returns the sequencer sent with the next request.
    fn token(&self) -> Option<&str> {
        match self {
            Self::Closed => None,
            Self::Opened(token) | Self::Appended(token) => Some(token),
        }
    }
}

/// Manages the state and lifecycle of a single Snowpipe Streaming channel.
///
/// Channel is a conduit via which we push data to Snowflake system.
#[derive(Debug)]
pub(crate) struct ChannelHandle<C> {
    /// Streaming API client.
    client: Arc<C>,

    /// Snowflake database name.
    database: String,

    /// Snowflake schema name.
    schema: String,

    /// Snowflake target table name.
    table: String,

    /// Derived channel name.
    channel: String,

    /// Latest validated progress observed for this channel.
    progress: ChannelProgress,

    /// Replay must reconcile submissions whose outcome is still uncertain.
    submission: CdcSubmission,

    /// Whether this handle has entered copy writes without completing the
    /// terminal copy durability barrier.
    ///
    /// This remains set across intermediate durability waits. While set,
    /// streaming writes are rejected; a failed copy must reset the channel.
    copy_barrier_pending: bool,

    /// Last synthetic table-copy offset reserved for the current live sequence.
    ///
    /// `None` means no live copy sequence is retained. This cursor is
    /// process-local and must never be used to resume a failed table copy.
    copy_offset_ordinal: Option<u64>,

    /// Cumulative durability target for copy batches accepted by Snowflake but
    /// not yet confirmed committed.
    ///
    /// `None` means there is no outstanding copy durability debt. The copy
    /// attempt may still be active.
    copy_durability_target: Option<PendingDurabilityTarget>,

    /// Sequencer for the next append and how it was obtained.
    continuation: Continuation,

    /// Interval between Snowflake channel commit-status checks.
    poll_interval: Duration,

    /// Maximum time to wait for Snowflake commit proof.
    wait_timeout: Duration,
}

impl<C: StreamClient> ChannelHandle<C> {
    /// New handle with no offset or continuation tokens.
    pub(crate) fn new(
        client: Arc<C>,
        pipeline_id: PipelineId,
        database: String,
        schema: String,
        table: String,
    ) -> Self {
        let channel = format!("supabase_etl_{pipeline_id}_{schema}_{table}_ch0");
        Self {
            client,
            database,
            schema,
            table,
            channel,
            progress: ChannelProgress::default(),
            submission: CdcSubmission::Idle,
            copy_offset_ordinal: None,
            copy_barrier_pending: false,
            copy_durability_target: None,
            continuation: Continuation::Closed,
            poll_interval: DEFAULT_COMMIT_POLL_INTERVAL,
            wait_timeout: DEFAULT_COMMIT_WAIT_TIMEOUT,
        }
    }

    /// Returns the Snowflake table owned by this channel.
    pub(in crate::snowflake) fn table_name(&self) -> &str {
        &self.table
    }

    /// Opens or reopens the channel while preserving Snowflake's stored offset.
    ///
    /// Opening fences older continuation tokens. If rows are still in flight,
    /// the request is retried rather than allowing Snowflake to discard them.
    pub(crate) async fn open(&mut self) -> Result<ChannelStatusResponse> {
        self.open_with_deadline(None, Instant::now() + self.wait_timeout).await.map_err(Error::from)
    }

    /// Opens or reopens the channel at an explicit caller-owned offset.
    ///
    /// Snowflake replaces its stored token with the `offset`, it does not
    /// compare token ordering, alter table rows, or prevent duplicate
    /// ingestion. Callers must therefore coordinate this operation with their
    /// source position and destination state. The returned offset is verified
    /// against the requested value.
    ///
    /// Opening fences older continuation tokens. If rows are still in flight,
    /// the request is retried rather than allowing Snowflake to discard them.
    pub(crate) async fn open_at(&mut self, offset: &OffsetToken) -> Result<ChannelStatusResponse> {
        let status =
            self.open_with_deadline(Some(offset), Instant::now() + self.wait_timeout).await?;

        // A replayed truncate replaces the previous append sequence.
        self.submission = CdcSubmission::Idle;
        Ok(status)
    }

    /// Opens the channel within an existing operation deadline.
    async fn open_with_deadline(
        &mut self,
        offset: Option<&OffsetToken>,
        deadline: Instant,
    ) -> std::result::Result<ChannelStatusResponse, ChannelWaitError> {
        let observation = match offset {
            Some(expected) => ProgressObservation::ExplicitOffset(expected),
            None => ProgressObservation::Monotonic,
        };

        loop {
            if Instant::now() >= deadline {
                return Err(ChannelWaitError::Timeout(Error::Channel(format!(
                    "Timed out waiting to open Snowflake channel {}.",
                    self.channel
                ))));
            }

            match self
                .client
                .open_channel(&self.database, &self.schema, &self.table, &self.channel, offset)
                .await
            {
                Ok(response) => {
                    if response.status.created_on_ms.is_none() {
                        return Err(Error::Channel(format!(
                            "Snowflake open response for channel {} omitted its creation \
                             timestamp.",
                            self.channel
                        ))
                        .into());
                    }
                    if response.status.rows_error_count == 0
                        && response.status.rows_parsed != response.status.rows_inserted
                    {
                        return Err(Error::Channel(format!(
                            "Snowflake channel {} returned inconsistent row counters after \
                             opening.",
                            self.channel
                        ))
                        .into());
                    }
                    self.progress.observe(&response.status, observation)?;
                    self.continuation = Continuation::Opened(response.continuation_token);
                    return Ok(response.status);
                }
                Err(error @ Error::Snowpipe(SnowpipeError::ChannelHasUncommittedRows)) => {
                    if Instant::now() >= deadline {
                        return Err(ChannelWaitError::Timeout(error));
                    }

                    warn!(
                        table = %self.table,
                        channel = %self.channel,
                        "waiting for snowflake channel rows to commit before reopening"
                    );
                    sleep(self.poll_interval).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Drop the channel without discarding uncommitted rows.
    pub(crate) async fn drop_channel(&mut self) -> Result<()> {
        let deadline = Instant::now() + self.wait_timeout;

        loop {
            match self
                .client
                .drop_channel(&self.database, &self.schema, &self.table, &self.channel)
                .await
            {
                Ok(()) => {
                    self.progress = ChannelProgress::default();
                    self.submission = CdcSubmission::Idle;
                    self.copy_offset_ordinal = None;
                    self.copy_barrier_pending = false;
                    self.copy_durability_target = None;
                    self.continuation = Continuation::Closed;
                    return Ok(());
                }
                Err(error @ Error::Snowpipe(SnowpipeError::ChannelHasUncommittedRows)) => {
                    if Instant::now() >= deadline {
                        return Err(error);
                    }

                    warn!(
                        table = %self.table,
                        channel = %self.channel,
                        "waiting for snowflake channel rows to commit before dropping"
                    );
                    sleep(self.poll_interval).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Returns whether `offset` has already been committed.
    pub(crate) fn is_offset_committed(&self, offset: &OffsetToken) -> bool {
        self.progress.is_committed(offset)
    }

    /// A cached offset cannot settle the row count of an interrupted append.
    pub(in crate::snowflake) fn needs_replay_recovery(&self, offset: &OffsetToken) -> bool {
        self.submission.end_offset().is_some_and(|end| offset <= end)
            && (!self.progress.is_committed(offset)
                || matches!(&self.submission, CdcSubmission::Unresolved { start, .. } if offset >= start))
    }

    /// Counting an attempt before its offset is covered would block replay
    /// forever when the request never reached Snowflake.
    fn recovered_target(&self) -> Result<Option<&PendingDurabilityTarget>> {
        let CdcSubmission::Unresolved { start, target } = &self.submission else {
            return Ok(None);
        };
        Ok(self.progress.covers_batch(start, &target.target_offset)?.then_some(target))
    }

    /// Reconciles replay with the remote channel before any rows are encoded.
    ///
    /// Known accepted rows retain their current channel instance until the
    /// existing offset and row-count proof succeeds. Only outcome-unknown
    /// append attempts require safe Open to refresh the continuation token and
    /// discover which remaining rows must be replayed. Transient errors retry
    /// in place with capped backoff under one deadline across both phases.
    /// Exhaustion leaves accepted work pending and permits upstream retry;
    /// validation and permanent provider failures still propagate immediately.
    pub(in crate::snowflake) async fn recover_streaming_replay(
        &mut self,
        target: Option<&PendingDurabilityTarget>,
    ) -> EtlResult<()> {
        let deadline = Instant::now() + self.wait_timeout;
        let mut needs_open =
            target.is_none() || matches!(self.submission, CdcSubmission::Unresolved { .. });
        let mut pending_target = target.cloned();
        let mut retry_delay = SNOWPIPE_RETRY_POLICY.initial_delay;
        let mut last_error = None;

        while pending_target.is_some() || needs_open {
            if Instant::now() >= deadline {
                let error = last_error.unwrap_or_else(|| {
                    Error::Channel(format!(
                        "Timed out waiting for Snowflake channel {} replay recovery.",
                        self.channel
                    ))
                });
                return Err(classified_error(
                    ErrorKind::DestinationError,
                    "Snowflake replay recovery timed out",
                    ChannelWaitError::Timeout(error),
                ));
            }

            let result = if let Some(target) = &pending_target {
                let result = self.check_durability_inner(target, deadline).await;
                if matches!(result, Ok(true)) {
                    pending_target = None;
                }
                result
            } else {
                counter!(ETL_SNOWFLAKE_CHANNEL_RECOVERIES_TOTAL).increment(1);
                self.open_with_deadline(None, deadline).await.and_then(|status| {
                    needs_open = false;
                    // The protected Open itself can be the first observation
                    // covering the interrupted attempt.
                    if let Some(target) = self.recovered_target()?
                        && !status_proves_durability(&status, target)?
                    {
                        pending_target = Some(target.clone());
                    }
                    Ok(true)
                })
            };

            let delay = match result {
                Ok(ready) => {
                    last_error = None;
                    retry_delay = SNOWPIPE_RETRY_POLICY.initial_delay;
                    if ready {
                        continue;
                    }
                    self.poll_interval
                }
                Err(error @ ChannelWaitError::Timeout(_)) => {
                    return Err(classified_error(
                        ErrorKind::DestinationError,
                        "Snowflake replay recovery timed out",
                        error,
                    ));
                }
                Err(ChannelWaitError::Failed(error))
                    if error.retryability() == Retryability::Retryable =>
                {
                    let delay = retry_delay;
                    retry_delay = (retry_delay * 2).min(SNOWPIPE_RETRY_POLICY.max_delay);
                    warn!(
                        channel = %self.channel,
                        delay_ms = delay.as_millis(),
                        error = %error,
                        "retrying snowflake replay recovery"
                    );
                    last_error = Some(error);
                    delay
                }
                Err(ChannelWaitError::Failed(error)) => return Err(error.into()),
            };
            sleep(delay.min(deadline.saturating_duration_since(Instant::now()))).await;
        }

        // Attempts beyond the reconciled offset were not committed. Let
        // replay submit those rows using the reconciled continuation token.
        self.submission = CdcSubmission::Idle;
        Ok(())
    }

    /// Refreshes channel status within `deadline`.
    async fn refresh_status(
        &mut self,
        deadline: Instant,
    ) -> std::result::Result<ChannelStatusResponse, ChannelWaitError> {
        self.check_rejection()?;
        if Instant::now() >= deadline {
            return Err(ChannelWaitError::Timeout(Error::Channel(format!(
                "Timed out waiting for Snowflake channel {} status.",
                self.channel
            ))));
        }

        let status = match self
            .client
            .channel_status(&self.database, &self.schema, &self.table, &self.channel)
            .await
        {
            Ok(status) => status,
            Err(Error::Snowpipe(error)) if error.is_reopenable_channel_error() => {
                counter!(ETL_SNOWFLAKE_CHANNEL_RECOVERIES_TOTAL).increment(1);
                warn!(
                    table = %self.table,
                    channel = %self.channel,
                    error = %error,
                    "channel status requires reopen"
                );
                return self.open_with_deadline(None, deadline).await;
            }
            Err(error) => return Err(error.into()),
        };
        self.progress.observe(&status, ProgressObservation::Monotonic)?;
        Ok(status)
    }

    /// A rejected channel cannot prove durability or accept more rows until
    /// reset, even if a later status would report zero errors.
    fn check_rejection(&self) -> Result<()> {
        if self.progress.rows_error_count.is_some_and(|rows| rows > 0) {
            return Err(Error::Channel(format!(
                "Snowflake channel {} has rejected rows; reset or resync is required.",
                self.channel
            )));
        }
        Ok(())
    }

    /// Confirms the previous owner's cumulative target while the caller
    /// holds the channel lock across the handoff.
    pub(in crate::snowflake) async fn wait_for_streaming_target(
        &mut self,
        target: &PendingDurabilityTarget,
    ) -> Result<()> {
        let deadline = Instant::now() + self.wait_timeout;
        loop {
            if self.check_durability(target, deadline).await? {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Error::Channel(
                    "Timed out waiting for Snowflake streaming rows to commit.".into(),
                ));
            }
            sleep(self.poll_interval).await;
        }
    }

    /// Checks whether the latest channel status proves that `target` is
    /// durable.
    ///
    /// An invalid channel is reopened for recovery before its status is
    /// checked.
    pub(crate) async fn check_durability(
        &mut self,
        target: &PendingDurabilityTarget,
        deadline: Instant,
    ) -> Result<bool> {
        let result = self.check_durability_inner(target, deadline).await;
        // Allow a status-triggered reopen the full wait. If it is still
        // behind at timeout, report how to recover the missing prefix.
        if matches!(self.continuation, Continuation::Opened(_))
            && !self.copy_barrier_pending
            && Instant::now() >= deadline
            && matches!(result, Ok(false) | Err(ChannelWaitError::Timeout(_)))
        {
            self.check_reopened_offset(target)?;
        }
        result.map_err(Error::from)
    }

    /// Preserves deadline exhaustion for replay recovery's local retry policy.
    async fn check_durability_inner(
        &mut self,
        target: &PendingDurabilityTarget,
        deadline: Instant,
    ) -> std::result::Result<bool, ChannelWaitError> {
        let status = self.refresh_status(deadline).await?;
        if self.copy_barrier_pending
            && let Some(committed) = status.offset_token.as_ref()
        {
            self.validate_copy_committed_offset(committed)?;
        }

        let target = self.recovered_target()?.unwrap_or(target);
        status_proves_durability(&status, target).map_err(ChannelWaitError::from)
    }

    /// Fetches the latest committed offset and updates cached channel progress.
    pub(crate) async fn fetch_committed_offset(&mut self) -> Result<Option<OffsetToken>> {
        let deadline = Instant::now() + self.wait_timeout;
        self.refresh_status(deadline).await.map(|status| status.offset_token).map_err(Error::from)
    }

    /// Accepts one table-copy batch into a bounded deferred-durability window.
    ///
    /// The encoded batch retains its zero CDC sequence and receives the next
    /// attempt-local `0/N` request offset. Before a batch would exceed the
    /// pending batch-count or byte limit, this method waits for the current
    /// cumulative target to become durable.
    pub(crate) async fn accept_table_copy_batch(&mut self, batch: RowBatch) -> Result<()> {
        if self
            .copy_durability_target
            .as_ref()
            .is_some_and(|target| target.would_exceed_limits(batch.size()))
        {
            self.wait_for_pending_copy_durability().await?;
        }

        let offset = self.reserve_copy_offset()?;
        let batch = batch.with_request_offset(offset);

        if let Some(accepted) = self.accept_batch(&batch, None).await?.into_pending_batch() {
            match &mut self.copy_durability_target {
                Some(target) => target.record(accepted)?,
                None => {
                    self.copy_durability_target = Some(PendingDurabilityTarget::new(accepted));
                }
            }
        }

        Ok(())
    }

    /// Waits until every table-copy row accepted by this handle is durable.
    ///
    /// Success completes the terminal copy barrier and permits streaming. The
    /// last synthetic offset remains cached until streaming begins, allowing
    /// repeated barrier calls to validate observed channel progress. Failed
    /// copies must reset the table and channel rather than resume from that
    /// offset.
    pub(crate) async fn wait_for_table_copy_durability(&mut self) -> Result<()> {
        match self.copy_offset_ordinal {
            Some(_) => {
                if let Some(committed) = self.progress.committed_offset.as_ref() {
                    self.validate_copy_committed_offset(committed)?;
                }
            }
            None if self.progress.committed_offset.is_some() => {
                return Err(Error::Channel(
                    "Snowflake table copy must start from a reset channel.".into(),
                ));
            }
            None => {}
        }

        self.wait_for_pending_copy_durability().await?;
        self.copy_barrier_pending = false;
        Ok(())
    }

    /// Accepts one streaming batch when no copy durability barrier is pending.
    ///
    /// `pending` is this channel's cumulative target for earlier accepted
    /// batches, captured under the channel lock. A reopened continuation
    /// cannot carry a later append until that prefix is proven durable.
    ///
    /// Returns metadata for a newly accepted batch that is not yet durable;
    /// an already committed batch yields `None`. Starting streaming retires
    /// the completed copy offset sequence.
    pub(crate) async fn accept_streaming_batch(
        &mut self,
        batch: &RowBatch,
        pending: Option<&PendingDurabilityTarget>,
    ) -> Result<Option<AcceptedRowBatch>> {
        if self.copy_barrier_pending || self.copy_durability_target.is_some() {
            return Err(Error::Channel(
                "Snowflake streaming cannot start before the table-copy durability barrier.".into(),
            ));
        }
        if matches!(self.submission, CdcSubmission::Unresolved { .. }) {
            return Err(Error::Channel(
                "Snowflake interrupted append requires replay before further writes.".into(),
            ));
        }
        self.copy_offset_ordinal = None;

        if matches!(self.continuation, Continuation::Opened(_))
            && let Some(target) = pending
        {
            self.wait_for_reopen_decision(target).await?;
        }

        let accepted = self.accept_batch(batch, pending).await?.into_pending_batch();
        if let Some(batch) = &accepted {
            self.submission = CdcSubmission::Accepted(batch.target_offset.clone());
        }
        Ok(accepted)
    }

    /// The acknowledged rows are no longer buffered. Only source replay
    /// can fill a gap before the next append.
    fn check_reopened_offset(&self, target: &PendingDurabilityTarget) -> Result<()> {
        if !self.progress.is_committed(&target.target_offset) {
            return Err(Error::Channel(format!(
                "Snowflake channel {} reopened at offset {} behind accepted offset {}. \
                 Replication stopped to avoid skipping pending rows. If replication does not \
                 resume automatically, restart the same pipeline to replay from its last \
                 checkpoint.",
                self.channel,
                self.progress.committed_offset.as_ref().map_or("none", AsRef::as_ref),
                target.target_offset
            )));
        }
        Ok(())
    }

    /// Wait for the accepted prefix unless the attempted batch is already
    /// covered. Hand a covered attempt back for immediate accounting before
    /// another fallible poll. Partial overlap fails in the durability check.
    async fn wait_for_reopen_decision(&mut self, target: &PendingDurabilityTarget) -> Result<()> {
        self.check_reopened_offset(target)?;

        let deadline = Instant::now() + self.wait_timeout;
        while !self.check_durability(target, deadline).await? {
            if self.recovered_target()?.is_some() {
                break;
            }

            sleep(self.poll_interval).await;
        }

        Ok(())
    }

    /// Reserves the next attempt-local `0/N` copy offset and marks the terminal
    /// copy barrier pending.
    fn reserve_copy_offset(&mut self) -> Result<OffsetToken> {
        let ordinal = match self.copy_offset_ordinal {
            Some(ordinal) => {
                if let Some(committed) = self.progress.committed_offset.as_ref() {
                    self.validate_copy_committed_offset(committed)?;
                }
                ordinal.checked_add(1).ok_or_else(|| {
                    Error::Channel("Snowflake table-copy offset ordinal overflowed.".into())
                })?
            }
            None => {
                if self.progress.committed_offset.is_some() {
                    return Err(Error::Channel(
                        "Snowflake table copy must start from a reset channel.".into(),
                    ));
                }
                1
            }
        };

        self.copy_offset_ordinal = Some(ordinal);
        self.copy_barrier_pending = true;
        Ok(OffsetToken::new(PgLsn::from(0_u64), ordinal))
    }

    /// Validates a committed offset against the synthetic range reserved
    /// locally for the current copy sequence.
    fn validate_copy_committed_offset(&self, offset: &OffsetToken) -> Result<()> {
        let last_reserved = self.copy_offset_ordinal.ok_or_else(|| {
            Error::Channel("Snowflake table copy has no live offset sequence.".into())
        })?;
        let (lsn, ordinal) = offset.decode()?;

        if u64::from(lsn) != 0 || ordinal == 0 || ordinal > last_reserved {
            return Err(Error::Channel(format!(
                "Snowflake committed offset {offset} does not belong to the current table-copy \
                 attempt."
            )));
        }

        Ok(())
    }

    /// Waits for valid commit proof for the pending copy target, then clears
    /// it.
    async fn wait_for_pending_copy_durability(&mut self) -> Result<()> {
        let Some(target) = self.copy_durability_target.clone() else {
            return Ok(());
        };
        let deadline = Instant::now() + self.wait_timeout;

        loop {
            if self.check_durability(&target, deadline).await? {
                self.copy_durability_target = None;
                return Ok(());
            }

            if Instant::now() >= deadline {
                return Err(Error::Channel(
                    "Timed out waiting for Snowflake table-copy rows to commit.".into(),
                ));
            }

            sleep(self.poll_interval).await;
        }
    }

    /// Sends one batch unless cached or refreshed channel progress covers it.
    ///
    /// A stale continuation token reopens the channel before deciding whether
    /// to retry the append.
    async fn accept_batch(
        &mut self,
        batch: &RowBatch,
        pending: Option<&PendingDurabilityTarget>,
    ) -> Result<BatchAcceptance> {
        self.check_rejection()?;
        if self.copy_barrier_pending
            && let Some(committed) = self.progress.committed_offset.as_ref()
        {
            self.validate_copy_committed_offset(committed)?;
        }

        if self.progress.is_committed(batch.end_offset()) {
            return Ok(BatchAcceptance::AlreadyCommitted);
        }

        let started_at = Instant::now();
        let result = self.accept_batch_inner(batch, pending).await;

        histogram!(ETL_SNOWFLAKE_APPEND_DURATION_SECONDS)
            .record(started_at.elapsed().as_secs_f64());

        match &result {
            Ok(BatchAcceptance::Accepted(accepted)) => {
                counter!(ETL_SNOWFLAKE_ACCEPTED_BATCHES_TOTAL).increment(1);
                counter!(ETL_SNOWFLAKE_ACCEPTED_ROWS_TOTAL).increment(accepted.rows);
            }
            Ok(BatchAcceptance::Recovered(_) | BatchAcceptance::AlreadyCommitted) => {}
            Err(error) => {
                counter!(
                    ETL_SNOWFLAKE_INSERT_ERRORS_TOTAL,
                    FAILURE_TYPE_LABEL => error.append_failure_type().as_str(),
                )
                .increment(1);
            }
        }

        result
    }

    /// Performs one logical append after cached replay filtering.
    async fn accept_batch_inner(
        &mut self,
        batch: &RowBatch,
        pending: Option<&PendingDurabilityTarget>,
    ) -> Result<BatchAcceptance> {
        if self.progress.is_committed(batch.start_offset()) {
            return Err(Error::Channel(format!(
                "Snowflake batch {}..={} overlaps committed offset {:?}; replay filtering should \
                 remove committed rows before batching.",
                batch.start_offset(),
                batch.end_offset(),
                self.progress.committed_offset
            )));
        }

        let original_copy = self
            .copy_barrier_pending
            .then(|| self.accepted_batch_from_progress(batch))
            .transpose()?;
        let mut recovery_attempts = 0;

        histogram!(ETL_SNOWFLAKE_BATCH_SIZE).record(batch.row_count() as f64);
        histogram!(ETL_SNOWFLAKE_BATCH_BYTES).record(batch.size() as f64);

        loop {
            let accepted = self.accepted_batch_from_progress(batch)?;
            // Capture the baseline before each send, including retries. The
            // response may be lost or the task cancelled at the first await.
            if !self.copy_barrier_pending {
                self.submission =
                    CdcSubmission::unresolved(batch.start_offset(), accepted.clone(), pending)?;
            }

            match self.append_batch(batch).await {
                Ok(()) => return Ok(BatchAcceptance::Accepted(accepted)),
                Err(Error::Snowpipe(error)) if error.is_reopenable_channel_error() => {
                    if recovery_attempts >= MAX_CHANNEL_RECOVERY_ATTEMPTS {
                        return Err(Error::Channel(format!(
                            "Snowflake channel {} remained invalid after {} recovery attempts; \
                             another writer may own the channel.",
                            self.channel, MAX_CHANNEL_RECOVERY_ATTEMPTS
                        )));
                    }
                    recovery_attempts += 1;
                    counter!(ETL_SNOWFLAKE_CHANNEL_RECOVERIES_TOTAL).increment(1);
                    warn!(
                        table = %self.table,
                        channel = %self.channel,
                        recovery_attempt = recovery_attempts,
                        error = %error,
                        "channel requires reopen before retrying insert"
                    );
                    let status = self.open().await?;

                    if self.copy_barrier_pending
                        && let Some(committed) = status.offset_token.as_ref()
                    {
                        self.validate_copy_committed_offset(committed)?;
                    }

                    // A covered or overlapping batch won't be resent. Only
                    // retry after proving the entire earlier accepted range.
                    if !self.progress.is_committed(batch.start_offset())
                        && let Some(target) = pending
                        && !status_proves_durability(&status, target)?
                    {
                        self.wait_for_reopen_decision(target).await?;
                    }

                    // A poll may have advanced the offset past the Open
                    // response. Recheck it before resending any rows.
                    let covered =
                        self.progress.covers_batch(batch.start_offset(), batch.end_offset())?;
                    if covered {
                        return Ok(BatchAcceptance::Recovered(original_copy.unwrap_or(accepted)));
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Builds durability metadata against the currently observed channel state.
    fn accepted_batch_from_progress(&self, batch: &RowBatch) -> Result<AcceptedRowBatch> {
        let channel_created_on_ms = self.progress.created_on_ms.ok_or_else(|| {
            Error::Channel(format!(
                "Snowflake channel {} has no observed creation timestamp.",
                self.channel
            ))
        })?;

        AcceptedRowBatch::from_row_batch(batch, self.progress.rows_inserted, channel_created_on_ms)
    }

    async fn append_batch(&mut self, batch: &RowBatch) -> Result<()> {
        let ct = self.continuation.token().ok_or_else(|| {
            Error::Channel("append_batch called on channel without continuation token".into())
        })?;

        let response = self
            .client
            .insert_rows(&self.database, &self.schema, &self.table, &self.channel, batch, ct)
            .await?;

        self.continuation = Continuation::Appended(response.continuation_token);

        Ok(())
    }
}

/// Returns whether channel status proves an accepted range is fully durable.
///
/// Snowflake may expose the committed offset before cumulative row counters
/// converge. That state remains pending until a later status observation.
fn status_proves_durability(
    status: &ChannelStatusResponse,
    target: &PendingDurabilityTarget,
) -> Result<bool> {
    if status.created_on_ms.is_some_and(|observed| target.channel_created_on_ms != observed) {
        return Err(Error::Channel(format!(
            "Snowflake channel {} changed lineage while rows were awaiting durability.",
            status.channel
        )));
    }

    if status.rows_error_count > 0 {
        return Err(Error::Channel(format!(
            "Snowflake channel {} rejected rows while committing offset {}.",
            status.channel, target.target_offset
        )));
    }

    if status.offset_token.as_ref().is_none_or(|committed| committed < &target.target_offset) {
        return Ok(false);
    }

    let expected_rows_inserted =
        target.baseline_rows_inserted.checked_add(target.rows).ok_or_else(|| {
            Error::Channel("Snowflake expected inserted row count overflowed.".into())
        })?;

    Ok(status.rows_inserted >= expected_rows_inserted)
}

#[cfg(test)]
mod tests {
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
        /// The request reached the server but its response never arrived.
        PendingInsert,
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
            let call = self.take_call("Insert");
            if matches!(call, ExpectedCall::PendingInsert) {
                return std::future::pending().await;
            }
            let ExpectedCall::Insert { continuation_token: expected, end_offset, result } = call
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
        row_batch(&[offset])
    }

    /// Encodes the supplied offsets in a single batch.
    fn row_batch(offsets: &[&OffsetToken]) -> RowBatch {
        let columns = [ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false)];
        let mut builder = RowBatchBuilder::new(TableId::new(1));
        for &offset in offsets {
            let completed = builder
                .push_row(
                    &columns,
                    &TableRow::new(vec![Cell::I32(1)]),
                    CdcMeta::new(CdcOperation::Insert, offset.as_ref()),
                    offset,
                )
                .unwrap();
            assert!(completed.is_empty());
        }
        builder.finish().unwrap().into_iter().next().unwrap()
    }

    /// Creates a channel backed by `client`.
    fn test_channel(client: Arc<ScriptedStreamClient>) -> ChannelHandle<ScriptedStreamClient> {
        ChannelHandle::new(
            client,
            "1".into(),
            "db".to_owned(),
            "schema".to_owned(),
            "table".to_owned(),
        )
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
                channel
                    .accept_streaming_batch(&one_row_batch(offset), None)
                    .await
                    .unwrap()
                    .unwrap(),
            ))
        } else {
            None
        };
        if let Some(offset) = unknown {
            channel
                .accept_streaming_batch(&one_row_batch(offset), target.as_ref())
                .await
                .unwrap_err();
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
                            .accept_streaming_batch(&one_row_batch(&second), None)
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
        assert_eq!(channel.continuation.token(), Some("recovered"));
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
        assert_eq!(channel.submission.end_offset(), Some(&second));
        assert!(channel.needs_replay_recovery(&second));

        channel.recover_streaming_replay(target.as_ref()).await.unwrap();

        assert!(channel.is_offset_committed(&second));
        assert_eq!(channel.continuation.token(), Some("recovered"));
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
                assert_eq!(channel.continuation.token(), Some("initial"));
            } else {
                result.unwrap();
                assert_eq!(channel.continuation.token(), Some("recovered"));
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
        assert_eq!(channel.continuation.token(), Some("accepted"));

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
                let accepted = channel.accept_streaming_batch(&one_row_batch(&second), None).await;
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
                assert_eq!(channel.submission.end_offset(), Some(&second));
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
            channel.accept_streaming_batch(&one_row_batch(&first), None).await.unwrap().unwrap(),
        );
        let accepted = channel
            .accept_streaming_batch(&one_row_batch(&second), Some(&target))
            .await
            .unwrap()
            .unwrap();
        target.record(accepted).unwrap();
        let started = Instant::now();

        channel.recover_streaming_replay(Some(&target)).await.unwrap();

        assert!(started.elapsed() >= 2 * DEFAULT_COMMIT_POLL_INTERVAL);
        assert_eq!(channel.progress.rows_inserted, 2);
        assert_eq!(channel.continuation.token(), Some("second"));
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
        assert_eq!(channel.submission.end_offset(), Some(&offset));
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
        assert_eq!(channel.submission.end_offset(), None);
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
        assert_eq!(channel.continuation.token(), Some("continuation-1"));
        client.assert_finished();
    }

    /// Replaying a truncate can reposition the channel before the failed
    /// attempt. Once the prefix is durable, the new sequence owns its rows.
    #[tokio::test]
    async fn reopened_append_is_retired_by_explicit_truncate_offset() {
        let truncate = OffsetToken::new(10.into(), 1);
        let first = OffsetToken::new(10.into(), 2);
        let second = OffsetToken::new(10.into(), 3);
        let (mut channel, target) = replay_channel(
            Some(&first),
            None,
            [
                insert_call(
                    "accepted",
                    second.clone(),
                    Err(SnowpipeError::StaleContinuation.into()),
                ),
                normal_open_call("reopened", Some(first.clone()), 0),
                ExpectedCall::Status {
                    result: Err(http_error(reqwest::StatusCode::SERVICE_UNAVAILABLE)),
                },
                ExpectedCall::Status { result: Ok(channel_status(Some(first.clone()), 1)) },
                ExpectedCall::Open {
                    offset: Some(truncate.clone()),
                    result: Ok(OpenChannelResponse {
                        continuation_token: "truncated".to_owned(),
                        offset_token: Some(truncate.clone()),
                        status: channel_status(Some(truncate.clone()), 1),
                    }),
                },
                insert_call(
                    "truncated",
                    first.clone(),
                    Ok(InsertRowsResponse { continuation_token: "next".to_owned() }),
                ),
            ],
        )
        .await;

        let target = target.unwrap();
        let batch = one_row_batch(&second);
        channel.accept_streaming_batch(&batch, Some(&target)).await.unwrap_err();
        channel.wait_for_streaming_target(&target).await.unwrap();
        channel.open_at(&truncate).await.unwrap();

        let accepted = channel.accept_streaming_batch(&one_row_batch(&first), None).await.unwrap();
        assert_eq!(accepted.unwrap().target_offset, first);
        channel.client.assert_finished();
    }

    /// Retry the current request only after the prior offset and inserted
    /// count agree. If the current request also committed, never resend it.
    #[tokio::test(start_paused = true)]
    async fn reopened_append_waits_for_the_accepted_prefix() {
        let first = OffsetToken::new(10.into(), 1);
        let second = OffsetToken::new(10.into(), 2);
        for (lag, recovered) in [(false, false), (true, false), (true, true)] {
            let mut calls = vec![
                insert_call(
                    "accepted",
                    second.clone(),
                    Err(SnowpipeError::StaleContinuation.into()),
                ),
                normal_open_call("reopened", Some(first.clone()), u64::from(!lag)),
            ];
            if lag {
                calls.push(ExpectedCall::Status {
                    result: Ok(channel_status(Some(first.clone()), 0)),
                });
                let offset = if recovered { &second } else { &first };
                calls.push(ExpectedCall::Status {
                    result: Ok(channel_status(Some(offset.clone()), 1)),
                });
            }
            if !recovered {
                calls.push(insert_call(
                    "reopened",
                    second.clone(),
                    Ok(InsertRowsResponse { continuation_token: "next".to_owned() }),
                ));
            }
            let (mut channel, target) = replay_channel(Some(&first), None, calls).await;

            let accepted = channel
                .accept_streaming_batch(&one_row_batch(&second), target.as_ref())
                .await
                .unwrap()
                .unwrap();

            assert_eq!(accepted.target_offset, second);
            assert_eq!(accepted.baseline_rows_inserted, u64::from(!recovered));
            channel.client.assert_finished();
        }
    }

    /// Once the offset covers the attempt, another poll could fail and leave
    /// replay filtering out a batch missing from the pending row count.
    #[tokio::test(start_paused = true)]
    async fn reopened_append_records_recovery_before_another_fallible_poll() {
        let first = OffsetToken::new(10.into(), 1);
        let second = OffsetToken::new(10.into(), 2);
        let (mut channel, target) = replay_channel(
            Some(&first),
            None,
            [
                insert_call(
                    "accepted",
                    second.clone(),
                    Err(SnowpipeError::StaleContinuation.into()),
                ),
                normal_open_call("reopened", Some(first.clone()), 0),
                ExpectedCall::Status { result: Ok(channel_status(Some(second.clone()), 0)) },
                ExpectedCall::Status {
                    result: Err(http_error(reqwest::StatusCode::SERVICE_UNAVAILABLE)),
                },
                ExpectedCall::Status { result: Ok(channel_status(Some(second.clone()), 1)) },
                ExpectedCall::Status { result: Ok(channel_status(Some(second.clone()), 2)) },
            ],
        )
        .await;
        let mut target = target.unwrap();

        let recovered = channel
            .accept_streaming_batch(&one_row_batch(&second), Some(&target))
            .await
            .unwrap()
            .unwrap();
        target.record(recovered).unwrap();
        assert_eq!(target.target_offset, second);
        assert_eq!(target.rows, 2);

        let deadline = Instant::now() + channel.wait_timeout;
        let error = channel.check_durability(&target, deadline).await.unwrap_err();
        assert!(matches!(
            error,
            Error::HttpStatus { status: reqwest::StatusCode::SERVICE_UNAVAILABLE, .. }
        ));
        assert!(!channel.check_durability(&target, deadline).await.unwrap());
        assert!(channel.check_durability(&target, deadline).await.unwrap());
        channel.client.assert_finished();
    }

    /// Cancellation while sending must preserve the same proof as a lost
    /// response, even without an earlier accepted batch.
    #[tokio::test(start_paused = true)]
    async fn cancelled_append_waits_for_its_row_count_on_replay() {
        let offset = OffsetToken::new(10.into(), 1);
        let (mut channel, _) = replay_channel(
            None,
            None,
            [
                ExpectedCall::PendingInsert,
                normal_open_call("replay", Some(offset.clone()), 0),
                ExpectedCall::Status { result: Ok(channel_status(Some(offset.clone()), 1)) },
            ],
        )
        .await;
        let batch = one_row_batch(&offset);
        {
            let mut append = std::pin::pin!(channel.accept_streaming_batch(&batch, None));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(append.as_mut().poll(&mut cx).is_pending());
        }

        assert!(channel.needs_replay_recovery(&offset));
        channel.recover_streaming_replay(None).await.unwrap();
        assert_eq!(channel.progress.rows_inserted, 1);
        channel.client.assert_finished();
    }

    /// Even the first CDC batch needs its own row-count proof if the
    /// worker is cancelled while waiting for the protected Open.
    #[tokio::test(start_paused = true)]
    async fn reopened_append_cancelled_during_open_without_pending_prefix() {
        let first = OffsetToken::new(10.into(), 1);
        let second = OffsetToken::new(10.into(), 2);
        let (mut channel, target) = replay_channel(
            None,
            None,
            [
                insert_call(
                    "initial",
                    second.clone(),
                    Err(SnowpipeError::StaleContinuation.into()),
                ),
                normal_open_call("replay", Some(second.clone()), 1),
                ExpectedCall::Status { result: Ok(channel_status(Some(second.clone()), 2)) },
            ],
        )
        .await;
        *channel.client.open_delay.lock().unwrap() = Some(Duration::from_secs(1));
        let batch = row_batch(&[&first, &second]);
        {
            let mut wait = std::pin::pin!(channel.accept_streaming_batch(&batch, target.as_ref()));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(wait.as_mut().poll(&mut cx).is_pending());
        }

        assert!(channel.client.open_delay.lock().unwrap().is_none());
        channel.recover_streaming_replay(None).await.unwrap();

        assert!(channel.is_offset_committed(&second));
        channel.client.assert_finished();
    }

    /// A cancelled poll leaves an unresolved attempt. Even if the prefix
    /// settles first, replay's final Open can reveal the attempt for the
    /// first time and must wait for its full row count.
    #[tokio::test(start_paused = true)]
    async fn reopened_append_cancelled_before_replay_open_covers_batch() {
        let first = OffsetToken::new(10.into(), 1);
        let second = OffsetToken::new(10.into(), 2);
        let third = OffsetToken::new(10.into(), 3);
        let (mut channel, target) = replay_channel(
            Some(&first),
            None,
            [
                insert_call(
                    "accepted",
                    third.clone(),
                    Err(SnowpipeError::StaleContinuation.into()),
                ),
                normal_open_call("reopened", Some(first.clone()), 0),
                ExpectedCall::Status { result: Ok(channel_status(Some(first.clone()), 0)) },
                ExpectedCall::Status { result: Ok(channel_status(Some(first.clone()), 1)) },
                normal_open_call("replay", Some(third.clone()), 2),
                ExpectedCall::Status { result: Ok(channel_status(Some(third.clone()), 3)) },
            ],
        )
        .await;

        let batch = row_batch(&[&second, &third]);
        {
            let mut wait = std::pin::pin!(channel.accept_streaming_batch(&batch, target.as_ref()));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(wait.as_mut().poll(&mut cx).is_pending());
        }

        let later = one_row_batch(&OffsetToken::new(10.into(), 4));
        channel.accept_streaming_batch(&later, target.as_ref()).await.unwrap_err();
        assert!(channel.needs_replay_recovery(&second));
        channel.recover_streaming_replay(target.as_ref()).await.unwrap();

        assert!(channel.is_offset_committed(&third));
        assert!(!channel.needs_replay_recovery(&second));
        channel.client.assert_finished();
    }

    /// An offset inside the attempted batch rules out both resending the
    /// whole batch and counting it as recovered, even with lagging counters.
    #[tokio::test(start_paused = true)]
    async fn reopened_append_rejects_partial_overlap_while_counters_lag() {
        let first = OffsetToken::new(10.into(), 1);
        let second = OffsetToken::new(10.into(), 2);
        let third = OffsetToken::new(10.into(), 3);
        let (mut channel, target) = replay_channel(
            Some(&first),
            None,
            [
                insert_call(
                    "accepted",
                    third.clone(),
                    Err(SnowpipeError::StaleContinuation.into()),
                ),
                normal_open_call("reopened", Some(first.clone()), 0),
                ExpectedCall::Status { result: Ok(channel_status(Some(second.clone()), 0)) },
            ],
        )
        .await;

        let batch = row_batch(&[&second, &third]);
        let error = channel.accept_streaming_batch(&batch, target.as_ref()).await.unwrap_err();

        assert!(matches!(error, Error::Channel(message) if message.contains("inside batch")));
        channel.client.assert_finished();
    }

    /// A status-triggered reopen can outlive its original wait. Even with
    /// the offset present, the continuation stays guarded after cancellation
    /// and after a timeout.
    #[tokio::test(start_paused = true)]
    async fn reopened_status_requires_counters_before_continuation_reuse() {
        let first = OffsetToken::new(10.into(), 1);
        let second = OffsetToken::new(10.into(), 2);
        let (mut channel, target) = replay_channel(
            Some(&first),
            None,
            [
                ExpectedCall::Status { result: Err(SnowpipeError::ChannelInvalidated.into()) },
                normal_open_call("reopened", Some(first.clone()), 0),
                ExpectedCall::Status { result: Ok(channel_status(Some(first.clone()), 0)) },
                ExpectedCall::Status { result: Ok(channel_status(Some(first.clone()), 0)) },
                ExpectedCall::Status { result: Ok(channel_status(Some(first.clone()), 1)) },
                insert_call(
                    "reopened",
                    second.clone(),
                    Ok(InsertRowsResponse { continuation_token: "next".to_owned() }),
                ),
            ],
        )
        .await;
        channel.wait_timeout = DEFAULT_COMMIT_POLL_INTERVAL;
        assert_eq!(channel.fetch_committed_offset().await.unwrap(), Some(first));

        let batch = one_row_batch(&second);
        {
            // Cancel during the sleep after the first lagging observation.
            let mut wait = std::pin::pin!(channel.accept_streaming_batch(&batch, target.as_ref()));
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(wait.as_mut().poll(&mut cx).is_pending());
        }

        let error = channel.accept_streaming_batch(&batch, target.as_ref()).await.unwrap_err();
        assert!(matches!(error, Error::Channel(message) if message.starts_with("Timed out")));

        let accepted =
            channel.accept_streaming_batch(&batch, target.as_ref()).await.unwrap().unwrap();
        assert_eq!(accepted.baseline_rows_inserted, 1);
        channel.client.assert_finished();
    }

    #[tokio::test]
    async fn reopenable_append_errors_recover_within_bound() {
        let offset = OffsetToken::new(PgLsn::from(10_u64), 1);
        let first_recovery_offset = OffsetToken::new(PgLsn::from(9_u64), 1);
        let second_recovery_offset = OffsetToken::new(PgLsn::from(9_u64), 2);
        let client = Arc::new(ScriptedStreamClient::new([
            normal_open_call("continuation-0", None, 0),
            insert_call(
                "continuation-0",
                offset.clone(),
                Err(SnowpipeError::StaleContinuation.into()),
            ),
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

        let accepted =
            channel.accept_streaming_batch(&one_row_batch(&offset), None).await.unwrap().unwrap();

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
            .accept_streaming_batch(&one_row_batch(&offset), None)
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
            insert_call(
                "continuation-0",
                offset.clone(),
                Err(SnowpipeError::StaleContinuation.into()),
            ),
            normal_open_call("continuation-1", Some(offset.clone()), 0),
            ExpectedCall::Status { result: Ok(channel_status(Some(offset.clone()), 0)) },
            ExpectedCall::Status { result: Ok(channel_status(Some(offset.clone()), 1)) },
        ]));
        let mut channel = test_channel(Arc::clone(&client));
        channel.open().await.unwrap();

        let accepted =
            channel.accept_streaming_batch(&one_row_batch(&offset), None).await.unwrap().unwrap();

        assert_eq!(accepted.target_offset, offset);
        assert_eq!(accepted.baseline_rows_inserted, 0);
        assert_eq!(accepted.rows, 1);
        let target = PendingDurabilityTarget::new(accepted.clone());
        assert!(
            !channel
                .check_durability(&target, Instant::now() + Duration::from_secs(1))
                .await
                .unwrap()
        );
        assert!(
            channel
                .check_durability(&target, Instant::now() + Duration::from_secs(1))
                .await
                .unwrap()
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
            assert_eq!(
                status_proves_durability(&status, &target).unwrap(),
                expected,
                "case: {case}"
            );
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

        let clean = channel_status(Some(target.target_offset), 10);
        let error = rejected_progress.observe(&clean, ProgressObservation::Monotonic).unwrap_err();
        assert!(error.to_string().contains("rejected rows"));
        assert_eq!(rejected_progress.rows_error_count, Some(3));
    }

    #[test]
    fn explicit_offset_rejects_concurrent_rows() {
        let target = durability_target();
        let mut progress = ChannelProgress::default();
        progress
            .observe(
                &channel_status(Some(target.target_offset), 10),
                ProgressObservation::Monotonic,
            )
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
}
