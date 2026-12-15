use std::future::Future;

use crate::{
    data::TableRow,
    destination::{
        DropTableForCopyResult, ReplicationSource, TableCopyBatchId, WriteEventsDurability,
        WriteEventsResult, WriteTableRowsResult,
    },
    error::EtlResult,
    event::Event,
    pipeline::PipelineId,
    schema::{ReplicatedTableSchema, TableId},
};

/// How a destination handles permanent apply slot feedback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplySlotPolicy {
    /// Allow idle feedback to advance independently of durable checkpoints.
    Independent,
    /// Prepare a trusted legacy deployment for strict checks. Accept its
    /// existing slot feedback on first connection only, then checkpoint idle
    /// progress before sending feedback. Never use for a bound deployment.
    Prepare,
    /// Require durable coverage on every connection and before idle feedback.
    Strict,
}

/// Whether a destination can apply updates whose new row omits values.
///
/// PostgreSQL leaves unchanged TOAST values out of an update's new row unless
/// the old row image supplies them. ETL emits such updates as
/// [`crate::data::UpdatedTableRow::Partial`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateRowRequirement {
    /// The destination applies partial update rows.
    AcceptsPartialRows,
    /// The destination rejects partial update rows, so tables that can emit
    /// them need `REPLICA IDENTITY FULL`.
    RequiresFullRows,
}

/// Trait for systems that can receive replicated data from ETL pipelines.
///
/// [`Destination`] implementations define how replicated data is written to
/// target systems. The trait supports both bulk operations for initial table
/// synchronization and streaming operations for real-time replication events.
///
/// The interface is intentionally small and generic. ETL provides ordered data
/// plus minimal coordination hooks, and each destination is free to choose its
/// own execution model, such as inline writes, actors, queues, or spawned
/// tasks.
///
/// ETL is at-least-once, so destinations must tolerate duplicate writes. ETL
/// may also call destination methods in parallel under some circumstances, so
/// implementations must be safe for concurrent use.
pub trait Destination {
    /// Returns the name of the destination.
    fn name() -> &'static str;

    /// Returns whether this destination can apply partial update rows.
    ///
    /// ETL uses this before copying a table to warn when the table's replica
    /// identity lets PostgreSQL emit updates the destination will reject.
    /// Callers that configure pipelines can use it to warn earlier. The default
    /// accepts partial rows.
    fn update_row_requirement() -> UpdateRowRequirement {
        UpdateRowRequirement::AcceptsPartialRows
    }

    /// Checks the connected source before ETL uses stored replication
    /// positions.
    ///
    /// Called after loading the store and before reconciling publication state,
    /// and on each new apply or table-sync connection before slot selection.
    /// Destinations that persist source-relative state outside the source can
    /// inspect the connection's history. The default makes no source queries.
    fn verify_source(
        &self,
        _pipeline_id: &PipelineId,
        _source: ReplicationSource<'_>,
    ) -> impl Future<Output = EtlResult<()>> + Send {
        async { Ok(()) }
    }

    /// Selects the durability policy for permanent apply slots.
    fn apply_slot_policy(&self) -> ApplySlotPolicy {
        ApplySlotPolicy::Independent
    }

    /// Finishes destination-owned work and releases resources during shutdown.
    ///
    /// Called after workers complete successfully or are cancelled and joined
    /// at the shutdown drain deadline. Stop writer loops, cancel abandoned
    /// writes, and join native work here. Worker failures skip this hook, so
    /// resources also need drop-based cancellation or explicit owner
    /// cleanup. Accept requested task cancellations; propagate panics and
    /// task errors without awaiting remaining tasks. The default
    /// implementation is a no-op.
    fn shutdown(&self) -> impl Future<Output = EtlResult<()>> + Send {
        async { Ok(()) }
    }

    /// Initializes destination state after pipeline startup state is prepared.
    ///
    /// ETL calls this hook during pipeline startup, after destination table
    /// metadata, table schemas, and table states have been loaded and tables
    /// removed from the publication have been purged from ETL-owned state. It
    /// runs before workers begin submitting table-specific writes. Destinations
    /// can use it to reconcile durable destination state with their physical
    /// objects after a process restart. The default implementation is a no-op.
    fn startup(&self) -> impl Future<Output = EtlResult<()>> + Send {
        async { Ok(()) }
    }

    /// Prepares the resolved target for exactly one fresh source snapshot.
    ///
    /// Called once before any partition or empty-copy barrier, including
    /// when the state store has no previous destination mapping.
    fn begin_table_copy(
        &self,
        _schema: &ReplicatedTableSchema,
    ) -> impl Future<Output = EtlResult<()>> + Send {
        async { Ok(()) }
    }

    /// Drops destination objects before restarting a table copy.
    ///
    /// This operation is called when table synchronization intentionally
    /// restarts from scratch. Implementations should remove the destination
    /// object and any destination-private replay markers for the table so the
    /// next copy can recreate it from the fresh source schema.
    ///
    /// Before reporting success, the destination must ensure that writes
    /// accepted during an earlier copy attempt can no longer modify the
    /// destination table. It may do this by waiting for them, cancelling them,
    /// or rejecting them as stale.
    ///
    /// The supplied schema describes the previously known destination table and
    /// exists only so the destination can locate what should be removed. ETL
    /// clears its own destination metadata and stored schemas only after this
    /// result completes successfully.
    fn drop_table_for_copy(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        async_result: DropTableForCopyResult<()>,
    ) -> impl Future<Output = EtlResult<()>> + Send;

    /// Releases resources retained by an abandoned initial table copy.
    ///
    /// ETL closes the attempt to further copy submissions before calling this
    /// hook. Discard volatile staging and preserve already committed data and
    /// replay markers for [`Destination::drop_table_for_copy`] to reset.
    /// Work still running after cancellation must retain its ordering and
    /// maintenance guards until it exits. This hook does not wait for that
    /// work. The default implementation is a no-op.
    fn abort_table_copy(&self, _table_id: TableId) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// Writes a batch of table rows to the destination.
    ///
    /// This method is used during initial table synchronization to bulk load
    /// existing data. Nonempty row batches carry a [`TableCopyBatchId`] as an
    /// opaque idempotency key. ETL may call this method multiple times with
    /// different batches, including in parallel with other destination work.
    ///
    /// This method is called with an empty row vector and no batch ID even if
    /// the source table has no data, so the destination can prepare its initial
    /// state before streaming begins. A nonempty row vector always has a batch
    /// ID, and an empty row vector never has one. ETL does not impose a
    /// meaningful ordering requirement on these row batches; it just provides
    /// the data that should be written for the initial snapshot.
    ///
    /// A retry of the same logical batch keeps its ID and payload, including
    /// row order. ETL assigns the ID before dispatch rather than letting each
    /// destination count calls. An error that abandons the copy starts a new
    /// attempt with fresh IDs; it does not resume an old batch counter.
    /// Destinations may instead deduplicate by stable row identity when their
    /// native write semantics make snapshot upserts idempotent.
    ///
    /// Implementations report asynchronous write status through `async_result`.
    /// The method return value is reserved for immediate dispatch/setup
    /// failures before the work has been accepted.
    ///
    /// Copy partitions run in separate tasks, so writes may run inline or be
    /// offloaded. Each partition awaits this method and its `async_result`
    /// before reading another batch, unless cancelled. Parallelism comes from
    /// other copy workers; `Accepted` permits progress without proving
    /// durability.
    ///
    /// [`crate::destination::DestinationWriteStatus::Durable`] means the batch
    /// and all earlier accepted writes it covers are durable.
    /// [`crate::destination::DestinationWriteStatus::Accepted`] transfers
    /// ownership of the batch to the destination and permits ETL to continue
    /// copying, but does not permit ETL to complete the table copy.
    ///
    /// If any row batch returns
    /// [`crate::destination::DestinationWriteStatus::Accepted`], ETL calls this
    /// method once more with an empty row vector and no batch ID after every
    /// copy worker has finished and the source copy transaction has committed.
    /// That call is a table-wide durability barrier: it must return
    /// [`crate::destination::DestinationWriteStatus::Durable`] and cumulatively
    /// cover every accepted write for the table copy. Returning
    /// [`crate::destination::DestinationWriteStatus::Accepted`] from the
    /// barrier fails the copy without advancing its durable state. Empty and
    /// skipped tables also receive a finish write so the destination can
    /// prepare their initial state.
    ///
    /// Initial copy may be interrupted at any await point in this method,
    /// including the final empty call. The incomplete copy restarts from
    /// scratch, so cancellation need not finish the current batch. Dropping
    /// the method future does not stop offloaded or native work; the
    /// destination remains responsible for that work and the reset
    /// guarantees of [`Destination::drop_table_for_copy`].
    ///
    /// Awaiting each result before requesting the next batch bounds ETL-owned
    /// row batches per copy partition. A deferred destination must separately
    /// bound its accepted-but-not-durable work and delay reporting
    /// [`crate::destination::DestinationWriteStatus::Accepted`] until it has
    /// reserved ownership and capacity for the batch.
    fn write_table_rows(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        batch_id: Option<TableCopyBatchId>,
        table_rows: Vec<TableRow>,
        async_result: WriteTableRowsResult,
    ) -> impl Future<Output = EtlResult<()>> + Send;

    /// Writes streaming replication events to the destination.
    ///
    /// This method handles real-time changes from the Postgres replication
    /// stream. Events include relation notifications, inserts, updates,
    /// deletes, truncates, and transaction boundaries. ETL may call this method
    /// multiple times with different streaming batches.
    ///
    /// Delivery batch boundaries may change on replay. Use source events'
    /// [`crate::event::EventPosition`] values for row ordering and replay
    /// identity, rather than assigning a copy-style batch ID or call counter.
    ///
    /// Streaming batches are built from size and time limits, not schema change
    /// boundaries. A single call may contain zero, one, or many
    /// [`Event::Relation`] events, including multiple schema changes for the
    /// same table or repeated notifications for an unchanged schema. Process
    /// them in order: compare the snapshot and replication mask with applied
    /// metadata before deciding whether destination DDL is needed. Replayed
    /// relations must not rewind destination DDL. See
    /// [`crate::event::RelationEvent`] for snapshot and replay semantics.
    ///
    /// The main ordering guarantee is per table: ETL preserves the required
    /// order for streaming operations on the same table.
    /// Before automatically retrying a failed apply attempt, ETL observes its
    /// pending write result without checkpointing it or dispatching buffered
    /// events. This also precedes a table-sync retry that restarts the copy.
    /// An allowed `Accepted` result preserves the usual dispatch boundary;
    /// it does not force deferred work to become durable before replay.
    ///
    /// The apply loop awaits this method directly, so implementations should
    /// dispatch long-running writes to owned tasks or queues and return
    /// promptly. The loop can then continue processing WAL and observing
    /// shutdown while it polls `async_result` separately. Performing the write
    /// inline stalls that loop until the method returns, even if the write
    /// yields to the async runtime. Shutdown waits for dispatch and pending
    /// results within
    /// [`crate::config::PipelineConfig::shutdown_drain_timeout_ms`].
    /// At expiry ETL cancels workers, including inline calls, without advancing
    /// the checkpoint for unacknowledged writes. Disabling
    /// [`crate::config::PipelineConfig::drain_on_shutdown`] skips draining the
    /// pending result. In either case [`Destination::shutdown`] must stop
    /// abandoned tasks and join native work within its own cleanup bounds.
    ///
    /// Implementations report asynchronous write status through `async_result`.
    /// The method return value is reserved for immediate dispatch/setup
    /// failures before the work has been accepted.
    ///
    /// [`crate::destination::DestinationWriteStatus::Durable`] means this write
    /// and all earlier accepted writes in the same ordered apply-loop stream
    /// are durable according to the destination contract. ETL may persist a
    /// checkpoint covering the write only after observing this status.
    ///
    /// [`crate::destination::DestinationWriteStatus::Accepted`] means the
    /// destination accepted ownership of the write, but ETL must not advance
    /// its flushed progress or persisted checkpoint for it yet.
    ///
    /// [`WriteEventsDurability::MayDefer`] permits either status, while
    /// [`WriteEventsDurability::RequireDurable`] requires `Durable` and its
    /// cumulative guarantee for all earlier accepted writes in the same
    /// apply-loop stream.
    ///
    /// ETL may call this method with an empty event vector and
    /// [`WriteEventsDurability::RequireDurable`]. The empty vector carries no
    /// new replication events, but the call may flush or wait for earlier
    /// accepted work and must not complete until all writes covered by its
    /// ordering state are durable. It may return `Durable` immediately if no
    /// such work remains, and it may prove durability over a stronger scope
    /// than the originating apply-loop stream. ETL does not issue empty
    /// [`WriteEventsDurability::MayDefer`] writes.
    ///
    /// ETL keeps at most one streaming write result pending while it continues
    /// building the next batch. If a result completes as
    /// [`crate::destination::DestinationWriteStatus::Accepted`], ETL carries
    /// that write's commit end LSN into the next streaming write instead of
    /// advancing the last flush LSN or persisted checkpoint. A later
    /// [`crate::destination::DestinationWriteStatus::Durable`] result is
    /// cumulative: it must mean that later write and all earlier `Accepted`
    /// writes in the same apply-loop stream are durable.
    ///
    /// When a keepalive observes an accepted commit with no open transaction,
    /// buffered events, or pending write result, ETL may issue an empty
    /// required-durability write. `None` for `settle_durable_interval_ms`
    /// allows forced durability at any keepalive. `Some` guarantees at least
    /// that window before a later keepalive can force durability. ETL may
    /// buffer subsequent events while that barrier is pending, but cannot
    /// dispatch them until the barrier completes.
    ///
    /// Independently, after 60 seconds from the first `Accepted` result, an
    /// active apply loop requires cumulative durability on its next dispatch.
    /// It sends buffered events or an empty barrier once the in-flight write
    /// completes, even with continuous traffic or backpressured intake. Later
    /// accepted results do not restart this deadline. This maximum overrides
    /// a longer idle minimum and does not bound destination completion time.
    ///
    /// If no later streaming write is dispatched before shutdown, ETL normally
    /// exits without checkpointing accepted-but-not-durable work. Restart then
    /// replays from the last persisted checkpoint. A terminal table-sync
    /// catchup may issue the empty required-durability barrier described above
    /// instead.
    ///
    /// Async implementations that offload work should coordinate `async_result`
    /// with [`Destination::shutdown`]. ETL calls [`Destination::shutdown`] at
    /// most once and only after it has stopped submitting new work. If the
    /// apply loop has already gone away, sending the result will fail and may
    /// be treated as an implicit cancellation.
    ///
    /// During the initial copy stage, transaction boundaries are not a stable
    /// global invariant across all tables. A source transaction may be split
    /// across multiple streaming deliveries as some tables are already ready
    /// for streaming and others are still being copied. In practice,
    /// destinations should rely on per-table event ordering and not assume that
    /// `begin`/`commit` boundaries always describe a complete all-tables
    /// transaction until initial copy has fully finished.
    ///
    /// Each data-bearing [`Event`] also carries its own
    /// [`ReplicatedTableSchema`], so destinations can react to the correct
    /// schema version for that specific change.
    fn write_events(
        &self,
        events: Vec<Event>,
        durability: WriteEventsDurability,
        async_result: WriteEventsResult,
    ) -> impl Future<Output = EtlResult<()>> + Send;
}
