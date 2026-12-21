use std::{
    mem::size_of,
    pin::Pin,
    task::{Context, Poll},
};

use futures::Stream;
use pin_project_lite::pin_project;
use tokio_postgres::CopyOutStream;

use crate::{
    data::{SizeHint, TableRow, owned_heap_size_hint},
    error::EtlResult,
    postgres::codec::parse_table_row_from_postgres_copy_bytes,
    schema::ColumnSchema,
    source_payload_metadata::TableCopyPayloadMetadata,
};

/// A decoded table-copy row paired with its PostgreSQL source metadata.
#[derive(Debug)]
pub(crate) struct TableCopyRow {
    /// Decoded row sent to the destination.
    row: TableRow,
    /// Metadata for the text-format row received from PostgreSQL.
    metadata: TableCopyPayloadMetadata,
}

impl TableCopyRow {
    /// Consumes the row and returns its decoded value and source metadata.
    pub(crate) fn into_parts(self) -> (TableRow, TableCopyPayloadMetadata) {
        (self.row, self.metadata)
    }
}

impl SizeHint for TableCopyRow {
    /// Returns the decoded row estimate used to control batching.
    ///
    /// The PostgreSQL COPY source metadata is retained separately for metrics
    /// and usage accounting.
    fn size_hint(&self) -> usize {
        size_of::<Self>().saturating_add(owned_heap_size_hint(&self.row))
    }
}

pin_project! {
    /// A stream that yields rows from a Postgres COPY operation.
    ///
    /// This stream wraps a [`CopyOutStream`] and converts each row into a
    /// [`TableRow`] using the provided column schemas. The conversion process
    /// handles both text and binary format data.
    #[must_use = "streams do nothing unless polled"]
    pub(crate) struct TableCopyStream {
        #[pin]
        stream: CopyOutStream,
        column_schemas: Vec<ColumnSchema>,
        // Unescape scratch space reused for every row of the copy.
        field_buffer: String,
    }
}

impl TableCopyStream {
    /// Creates a new [`TableCopyStream`] from a [`CopyOutStream`] and column
    /// schemas.
    ///
    /// The column schemas are used to convert the raw Postgres data into
    /// [`TableRow`]s.
    pub(crate) fn wrap(stream: CopyOutStream, column_schemas: Vec<ColumnSchema>) -> Self {
        Self { stream, column_schemas, field_buffer: String::new() }
    }
}

impl Stream for TableCopyStream {
    type Item = EtlResult<TableCopyRow>;

    /// Polls the stream for the next converted table row with comprehensive
    /// error handling.
    ///
    /// This method handles the complex process of converting raw Postgres COPY
    /// data into structured [`TableRow`] objects, with detailed error reporting
    /// for various failure modes.
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();

        match this.stream.poll_next(cx) {
            Poll::Pending => Poll::Pending,
            // Row copy received.
            Poll::Ready(Some(Ok(row))) => {
                let metadata = TableCopyPayloadMetadata::new(row.len() as u64);

                // Conversion step: transform raw bytes into structured
                // TableRow. This is where most errors occur due to data format
                // or type issues.
                match parse_table_row_from_postgres_copy_bytes(
                    &row,
                    this.column_schemas.as_slice(),
                    this.field_buffer,
                ) {
                    Ok(row) => Poll::Ready(Some(Ok(TableCopyRow { row, metadata }))),
                    Err(err) => Poll::Ready(Some(Err(err))),
                }
            }
            // Postgres connection or protocol-level failure.
            Poll::Ready(Some(Err(err))) => Poll::Ready(Some(Err(err.into()))),
            // Normal completion, no more rows available.
            Poll::Ready(None) => Poll::Ready(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use etl_config::shared::BatchConfig;
    use futures::{FutureExt, StreamExt, stream};
    use tokio_postgres::types::Type;

    use super::*;
    use crate::runtime::{BatchMemoryGovernor, MemoryMonitor, concurrency::MemoryBatchStream};

    #[tokio::test]
    async fn repeated_json_rows_follow_the_batch_target_before_backpressure() {
        let config = BatchConfig { memory_budget_ratio: 0.25, ..BatchConfig::default() };
        let memory = MemoryMonitor::new_for_test();
        memory.set_total_memory_bytes_for_test(4 * 1024 * 1024);
        let governor = BatchMemoryGovernor::new(
            "1".into(),
            memory.clone(),
            config.memory_budget_ratio,
            NonZeroUsize::MAX,
        );
        let _copy_slot = governor.register_batch_slots(1);

        // Each source row is just over 1 MiB. Sharing repeated strings leaves
        // just over 512 KiB of decoded storage per row.
        let item = format!(r#""{}""#, "x".repeat(64 * 1024));
        let input = format!("[{}]\n", [item.as_str(); 16].join(","));
        let columns = [ColumnSchema::new("payload".to_owned(), Type::JSONB, -1, 1, false)];
        let rows = stream::iter((0..4).map(|_| {
            parse_table_row_from_postgres_copy_bytes(input.as_bytes(), &columns, &mut String::new())
                .map(|row| TableCopyRow {
                    row,
                    metadata: TableCopyPayloadMetadata::new(input.len() as u64),
                })
        }));
        let mut batches = Box::pin(MemoryBatchStream::wrap(
            rows,
            "json_copy",
            config,
            memory.subscribe(),
            governor.clone(),
        ));

        // A 1 MiB target fits two decoded rows. A second worker halves it,
        // so the next row crosses the target on its own.
        assert_eq!(batches.next().await.unwrap().unwrap().len(), 2);
        let _other_slot = governor.register_batch_slots(1);
        assert_eq!(batches.next().await.unwrap().unwrap().len(), 1);
        assert!(!memory.is_backpressure_active());

        memory.set_backpressure_active_for_test(true);
        assert!(batches.next().now_or_never().is_none());
        memory.set_backpressure_active_for_test(false);

        assert_eq!(batches.next().await.unwrap().unwrap().len(), 1);
        assert!(batches.next().await.is_none());
    }
}
