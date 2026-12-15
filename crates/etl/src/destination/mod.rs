//! Data destination abstractions and implementations.
//!
//! Provides destination traits for sending replicated data to target systems.
//! Destinations handle both initial table synchronization data and streaming
//! replication events. Most destination authors implement [`Destination`]
//! directly. [`PipelineDestination`] is the blanket-implemented facade used by
//! the pipeline runtime when it needs cloneable, worker-safe destinations.
//! [`crate::task::TaskRegistry`] is available for destinations that complete
//! accepted writes in background tasks while keeping shutdown and panic
//! handling explicit.

mod async_result;
mod base;
mod capabilities;
mod metadata;
mod source;
mod table_copy;

pub(crate) use async_result::{
    ApplyLoopAsyncResultMetadata, CompletedWriteEventsResult, PendingWriteEventsResult,
};
pub use async_result::{
    DestinationWriteStatus, DropTableForCopyResult, WriteEventsDurability, WriteEventsResult,
    WriteTableRowsResult,
};
pub use base::{ApplySlotPolicy, Destination, UpdateRowRequirement};
pub use capabilities::PipelineDestination;
pub use metadata::{DestinationTableMetadata, DestinationTableSchema};
pub(crate) use source::verify_slot_progress;
pub use source::{ReplicationSource, SourceWalHistory};
pub use table_copy::{TableCopyAttemptId, TableCopyBatchId};
