//! One-row zstd frames for rows too large to share the stream frame.
//!
//! A large row is compressed into its own complete frame before it is admitted
//! to a request, so its size is exact. The row streams from its cells through
//! the JSON serializer into the compressor; no serialized copy is allocated.
//! The row is compressed once at level 3 with a fixed 32 MiB window into a
//! buffer capped at the request limit. A row whose compressed frame exceeds
//! that limit is rejected.

use std::io::BufWriter;

use etl::{
    data::{ArrayCell, Cell, TableRow},
    schema::{ColumnSchema, TableId},
};
use metrics::counter;
use zstd::stream::Encoder;

use crate::snowflake::{
    Error, LargestColumn, Result,
    encoding::{CdcMeta, serialize_row, serialized_cell_len, serialized_row_len},
    metrics::{ETL_SNOWFLAKE_ROW_FRAMES_TOTAL, ROW_FRAME_OUTCOME_LABEL},
    streaming::batch::{
        buffer::BoundedBuffer,
        limits::{
            BASE_COMPRESSION_LEVEL, BatchLimits, ROW_FRAME_WINDOW_LOG, ROW_FRAME_WRITE_BUFFER_BYTES,
        },
    },
};

/// Metric outcome: the row frame fit the request limit.
const OUTCOME_FIT: &str = "fit";
/// Metric outcome: the row cannot fit a request.
const OUTCOME_REJECTED: &str = "rejected";

/// A complete zstd frame holding exactly one serialized row.
#[derive(Debug)]
pub(super) struct RowFrame {
    bytes: Vec<u8>,
}

impl RowFrame {
    /// Frame length in bytes.
    pub(super) fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Frame bytes.
    pub(super) fn as_slice(&self) -> &[u8] {
        &self.bytes
    }
}

/// Result of one compression attempt into a capped buffer.
enum Attempt {
    /// The frame is complete and within the attempt's output cap.
    Complete { bytes: Vec<u8> },
    /// Output exceeded the cap; `output_lower_bound` is the length the first
    /// rejected write would have produced.
    Overflow { output_lower_bound: usize },
}

/// Lower bound on a row's serialized length, from cell lengths alone.
///
/// Used to skip the small-row scratch attempt for rows that certainly exceed
/// it. Strings and byte values dominate large rows; everything else counts as
/// zero so the hint never overestimates.
pub(super) fn serialized_len_hint(row: &TableRow) -> usize {
    row.values().iter().map(cell_len_hint).sum()
}

fn cell_len_hint(cell: &Cell) -> usize {
    match cell {
        Cell::String(text) => text.len(),
        Cell::Bytes(bytes) => bytes.len() * 2,
        Cell::Array(ArrayCell::String(items)) => items.iter().flatten().map(String::len).sum(),
        Cell::Array(ArrayCell::Bytes(items)) => {
            items.iter().flatten().map(|bytes| bytes.len() * 2).sum()
        }
        _ => 0,
    }
}

/// Compresses one row into its own zstd frame no larger than the request limit.
///
/// Returns [`Error::RowTooLarge`] when the row's level-3 frame exceeds the
/// request limit, and the row's own serialization error when its values
/// cannot be encoded.
pub(super) fn compress_row_frame(
    limits: &BatchLimits,
    table_id: TableId,
    cols: &[ColumnSchema],
    row: &TableRow,
    cdc: CdcMeta<'_>,
) -> Result<RowFrame> {
    match attempt(limits.request_limit, cols, row, cdc)? {
        Attempt::Complete { bytes } => {
            record_outcome(OUTCOME_FIT);
            Ok(RowFrame { bytes })
        }
        Attempt::Overflow { output_lower_bound } => {
            record_outcome(OUTCOME_REJECTED);
            Err(row_too_large(limits, table_id, cols, row, cdc, output_lower_bound))
        }
    }
}

/// Serializes and compresses the row once into a capped level-3 frame with
/// the fixed row-frame window.
fn attempt(
    output_cap: usize,
    cols: &[ColumnSchema],
    row: &TableRow,
    cdc: CdcMeta<'_>,
) -> Result<Attempt> {
    let mut encoder = Encoder::new(BoundedBuffer::new(output_cap), BASE_COMPRESSION_LEVEL)
        .map_err(|error| Error::Encoding(format!("Row frame compressor start failed: {error}")))?;
    encoder.window_log(ROW_FRAME_WINDOW_LOG).map_err(|error| {
        Error::Encoding(format!("Row frame compressor window setup failed: {error}"))
    })?;
    let mut buffered = BufWriter::with_capacity(ROW_FRAME_WRITE_BUFFER_BYTES, &mut encoder);
    let serialized = match serialize_row(&mut buffered, cols, row, cdc) {
        // `into_inner` drains the buffer without flushing the compressor, which
        // would end a zstd block early.
        Ok(()) => buffered.into_inner().map(drop).map_err(|error| {
            Error::Encoding(format!("Row frame write buffer flush failed: {}", error.error()))
        }),
        Err(error) => {
            drop(buffered);
            Err(error)
        }
    };

    if let Err(error) = serialized {
        return match encoder.get_ref().overflow() {
            Some(output_lower_bound) => Ok(Attempt::Overflow { output_lower_bound }),
            None => Err(error),
        };
    }

    match encoder.try_finish() {
        Ok(buffer) => Ok(Attempt::Complete { bytes: buffer.into_bytes() }),
        Err((encoder, error)) => match encoder.get_ref().overflow() {
            Some(output_lower_bound) => Ok(Attempt::Overflow { output_lower_bound }),
            None => Err(Error::Encoding(format!("Row frame compression finish failed: {error}"))),
        },
    }
}

/// Builds the size error for a row that cannot fit a request.
///
/// Sizes come from counting passes that allocate nothing. A row whose values
/// cannot be serialized reports that error instead, since the size is moot.
fn row_too_large(
    limits: &BatchLimits,
    table_id: TableId,
    cols: &[ColumnSchema],
    row: &TableRow,
    cdc: CdcMeta<'_>,
    compressed_lower_bound: usize,
) -> Error {
    let serialized_bytes = match serialized_row_len(cols, row, cdc) {
        Ok(serialized_bytes) => serialized_bytes,
        Err(error) => return error,
    };
    let largest_column = cols
        .iter()
        .zip(row.values())
        .filter_map(|(col, cell)| {
            serialized_cell_len(cell)
                .ok()
                .map(|serialized_bytes| (col.name.as_str(), serialized_bytes))
        })
        .max_by_key(|(_, serialized_bytes)| *serialized_bytes)
        .map(|(name, serialized_bytes)| LargestColumn { name: name.to_owned(), serialized_bytes });

    Error::RowTooLarge {
        table_id,
        operation: cdc.operation,
        column_count: cols.len(),
        serialized_bytes,
        largest_column,
        compressed_lower_bound,
        request_limit: limits.request_limit,
    }
}

fn record_outcome(outcome: &'static str) {
    counter!(ETL_SNOWFLAKE_ROW_FRAMES_TOTAL, ROW_FRAME_OUTCOME_LABEL => outcome).increment(1);
}

#[cfg(test)]
#[path = "frame_test.rs"]
mod tests;
