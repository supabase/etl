//! Source-side PostgreSQL row payload metadata and accounting.
//!
//! Initial-copy metadata measures the body of each backend `CopyData` message:
//! the text-format row including delimiters, escaping, and its terminating
//! newline. Streaming metadata measures the text or binary value data inside
//! pgoutput tuples. PostgreSQL message framing, tuple framing, TCP/TLS
//! overhead, ETL metadata, and destination encoding are excluded.
//!
//! Streaming operation presence is tracked separately from byte count so a
//! zero-byte row event remains an observation instead of being treated as
//! absent.

use metrics::{Counter, Histogram, counter, histogram};

use crate::observability::{
    ETL_BYTES_PROCESSED_TOTAL, ETL_BYTES_RECEIVED_TOTAL, ETL_ROW_SIZE_BYTES, EVENT_TYPE_LABEL,
};

// These values are part of the existing egress and billing contract.
// `table_copy` maps to the copy replication path and `streaming` maps to the
// CDC replication path. Preserve the legacy names for compatibility even though
// Prometheus metrics use the current vocabulary.
const LEGACY_EGRESS_COPY_PROCESSING_TYPE: &str = "table_copy";
const LEGACY_EGRESS_CDC_PROCESSING_TYPE: &str = "streaming";

/// Event-type label value for initial-copy rows.
const COPY_EVENT_TYPE: &str = "copy";
/// Event-type label value for streamed inserts.
const INSERT_EVENT_TYPE: &str = "insert";
/// Event-type label value for streamed updates.
const UPDATE_EVENT_TYPE: &str = "update";
/// Event-type label value for streamed deletes.
const DELETE_EVENT_TYPE: &str = "delete";

/// Ingestion series for one source event type, registered on first use.
///
/// Resolving a labeled series costs an allocation, a key hash, and a registry
/// lookup: about 1,000 instructions. The four lookups per streamed insert cost
/// 3,834 instructions against 6,830 to decode the insert. These handles
/// resolve each series once, which leaves 409.
///
/// A handle is registered on its first observation, so a series is exported
/// only once it has data. Handles live in their owner and not in a static, so
/// they bind to the recorder that is current when the owner first records,
/// which keeps tests with a local recorder isolated.
#[derive(Debug)]
struct EventTypeIngestionMetrics {
    /// Event-type label value of both series.
    event_type: &'static str,
    /// Source bytes received.
    received_bytes: Option<Counter>,
    /// Size distribution of individual rows.
    row_size: Option<Histogram>,
}

impl EventTypeIngestionMetrics {
    /// Creates unregistered handles for `event_type`.
    fn new(event_type: &'static str) -> Self {
        Self { event_type, received_bytes: None, row_size: None }
    }

    /// Counts source bytes received from PostgreSQL.
    fn record_received(&mut self, bytes: u64) {
        self.received_bytes
            .get_or_insert_with(
                || counter!(ETL_BYTES_RECEIVED_TOTAL, EVENT_TYPE_LABEL => self.event_type),
            )
            .increment(bytes);
    }

    /// Observes the size of one row.
    fn record_row_size(&mut self, bytes: u64) {
        self.row_size
            .get_or_insert_with(
                || histogram!(ETL_ROW_SIZE_BYTES, EVENT_TYPE_LABEL => self.event_type),
            )
            .record(bytes as f64);
    }
}

/// Metadata for PostgreSQL COPY row-body bytes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TableCopyPayloadMetadata {
    /// Initial-copy row bytes.
    copy_bytes: u64,
}

impl TableCopyPayloadMetadata {
    /// Creates metadata for one PostgreSQL COPY `CopyData` row body.
    pub(crate) fn new(copy_bytes: u64) -> Self {
        Self { copy_bytes }
    }

    /// Records these source bytes as received from PostgreSQL.
    pub(crate) fn record_received(self) {
        counter!(ETL_BYTES_RECEIVED_TOTAL, EVENT_TYPE_LABEL => COPY_EVENT_TYPE)
            .increment(self.copy_bytes);
    }

    /// Records these source bytes after a successful destination write result.
    ///
    /// Egress metrics are logged only when `emit_egress_metrics` is `true`.
    pub(crate) fn record_processed(
        self,
        destination_type: &'static str,
        emit_egress_metrics: bool,
    ) {
        record_processed_metrics(
            [(COPY_EVENT_TYPE, self.copy_bytes)],
            destination_type,
            LEGACY_EGRESS_COPY_PROCESSING_TYPE,
            self.copy_bytes,
            emit_egress_metrics,
        );
    }

    /// Merges compatible source payload metadata into this metadata.
    pub(crate) fn merge(&mut self, other: Self) {
        self.copy_bytes = self.copy_bytes.saturating_add(other.copy_bytes);
    }
}

/// Row-size series for one table-copy stream, registered on first use.
#[derive(Debug)]
pub(crate) struct TableCopyIngestionMetrics {
    /// Series labeled as initial-copy rows.
    copy: EventTypeIngestionMetrics,
}

impl TableCopyIngestionMetrics {
    /// Creates unregistered handles.
    pub(crate) fn new() -> Self {
        Self { copy: EventTypeIngestionMetrics::new(COPY_EVENT_TYPE) }
    }

    /// Records the row-size distribution for an individual COPY row.
    ///
    /// This method must only be called before merging, when `metadata`
    /// represents one individual COPY row.
    pub(crate) fn record_row_size(&mut self, metadata: TableCopyPayloadMetadata) {
        self.copy.record_row_size(metadata.copy_bytes);
    }
}

/// Metadata for PostgreSQL logical-replication row-event tuple-value bytes.
///
/// `None` means that the operation is absent. `Some(0)` means that the
/// operation is present but its emitted tuple values contain zero bytes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamingPayloadMetadata {
    /// Insert new-tuple bytes, if an insert is represented.
    insert_bytes: Option<u64>,
    /// Update new- and old-identity-tuple bytes, if an update is represented.
    update_bytes: Option<u64>,
    /// Delete old-identity-tuple bytes, if a delete is represented.
    delete_bytes: Option<u64>,
}

impl StreamingPayloadMetadata {
    /// Creates metadata for logical-replication insert tuple-value bytes.
    pub(crate) fn insert(insert_bytes: u64) -> Self {
        Self { insert_bytes: Some(insert_bytes), ..Self::default() }
    }

    /// Creates metadata for logical-replication update tuple-value bytes.
    pub(crate) fn update(update_bytes: u64) -> Self {
        Self { update_bytes: Some(update_bytes), ..Self::default() }
    }

    /// Creates metadata for logical-replication delete tuple-value bytes.
    pub(crate) fn delete(delete_bytes: u64) -> Self {
        Self { delete_bytes: Some(delete_bytes), ..Self::default() }
    }

    /// Returns represented operation labels and byte counts.
    fn by_event_type(self) -> impl Iterator<Item = (&'static str, u64)> {
        [
            (INSERT_EVENT_TYPE, self.insert_bytes),
            (UPDATE_EVENT_TYPE, self.update_bytes),
            (DELETE_EVENT_TYPE, self.delete_bytes),
        ]
        .into_iter()
        .filter_map(|(event_type, bytes)| bytes.map(|bytes| (event_type, bytes)))
    }

    /// Returns the total bytes represented by this metadata.
    fn total_bytes(self) -> u64 {
        self.by_event_type().fold(0, |total, (_, bytes)| total.saturating_add(bytes))
    }

    /// Records represented source bytes after a successful destination write.
    ///
    /// Egress metrics are logged only when `emit_egress_metrics` is `true`.
    pub(crate) fn record_processed(
        self,
        destination_type: &'static str,
        emit_egress_metrics: bool,
    ) {
        record_processed_metrics(
            self.by_event_type(),
            destination_type,
            LEGACY_EGRESS_CDC_PROCESSING_TYPE,
            self.total_bytes(),
            emit_egress_metrics,
        );
    }

    /// Merges compatible source payload metadata into this metadata.
    pub(crate) fn merge(&mut self, other: Self) {
        merge_optional_bytes(&mut self.insert_bytes, other.insert_bytes);
        merge_optional_bytes(&mut self.update_bytes, other.update_bytes);
        merge_optional_bytes(&mut self.delete_bytes, other.delete_bytes);
    }
}

/// Ingestion series for one apply loop's row events, registered on first use.
#[derive(Debug)]
pub(crate) struct StreamingIngestionMetrics {
    /// Series labeled as inserts.
    insert: EventTypeIngestionMetrics,
    /// Series labeled as updates.
    update: EventTypeIngestionMetrics,
    /// Series labeled as deletes.
    delete: EventTypeIngestionMetrics,
}

impl StreamingIngestionMetrics {
    /// Creates unregistered handles.
    pub(crate) fn new() -> Self {
        Self {
            insert: EventTypeIngestionMetrics::new(INSERT_EVENT_TYPE),
            update: EventTypeIngestionMetrics::new(UPDATE_EVENT_TYPE),
            delete: EventTypeIngestionMetrics::new(DELETE_EVENT_TYPE),
        }
    }

    /// Records represented source bytes as received from PostgreSQL.
    pub(crate) fn record_received(&mut self, metadata: StreamingPayloadMetadata) {
        for (metrics, bytes) in self.represented(metadata) {
            metrics.record_received(bytes);
        }
    }

    /// Records the row-size distribution for an individual streaming event.
    ///
    /// This method must only be called before merging, when `metadata`
    /// represents one individual logical-replication row event.
    pub(crate) fn record_row_size(&mut self, metadata: StreamingPayloadMetadata) {
        for (metrics, bytes) in self.represented(metadata) {
            metrics.record_row_size(bytes);
        }
    }

    /// Returns the handles and byte count of each represented operation.
    fn represented(
        &mut self,
        metadata: StreamingPayloadMetadata,
    ) -> impl Iterator<Item = (&mut EventTypeIngestionMetrics, u64)> {
        [
            (&mut self.insert, metadata.insert_bytes),
            (&mut self.update, metadata.update_bytes),
            (&mut self.delete, metadata.delete_bytes),
        ]
        .into_iter()
        .filter_map(|(metrics, bytes)| bytes.map(|bytes| (metrics, bytes)))
    }
}

/// Merges an optional byte count while preserving whether it is represented.
fn merge_optional_bytes(current: &mut Option<u64>, other: Option<u64>) {
    let Some(other) = other else {
        return;
    };

    match current {
        Some(current) => *current = current.saturating_add(other),
        None => *current = Some(other),
    }
}

/// Records represented source-payload metrics and, when enabled, nonzero
/// billing after acknowledgement.
fn record_processed_metrics(
    event_bytes: impl IntoIterator<Item = (&'static str, u64)>,
    destination_type: &'static str,
    processing_type: &'static str,
    bytes_sent: u64,
    emit_egress_metrics: bool,
) {
    for (event_type, bytes) in event_bytes {
        counter!(ETL_BYTES_PROCESSED_TOTAL, EVENT_TYPE_LABEL => event_type).increment(bytes);
    }

    if !emit_egress_metrics || bytes_sent == 0 {
        return;
    }

    #[cfg(feature = "egress")]
    crate::egress::log_processed_bytes(destination_type, processing_type, bytes_sent);

    #[cfg(not(feature = "egress"))]
    let _ = (destination_type, processing_type, bytes_sent);
}

#[cfg(test)]
#[path = "source_payload_metadata_test.rs"]
mod tests;
