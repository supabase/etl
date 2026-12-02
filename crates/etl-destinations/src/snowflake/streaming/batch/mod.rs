//! Snowpipe Streaming request bodies, built one row at a time.
//!
//! A request body is a sequence of zstd frames: one stream frame shared by
//! consecutive small rows, and one frame per large row. Every row is admitted
//! under the same rule, in arrival order: it joins the open request when the
//! body provably stays under the request limit, otherwise the open request
//! completes and the row starts the next one. Small rows are admitted under a
//! derived headroom (see [`limits`]); large rows are compressed first so their
//! exact size is known. The body buffer is capped at the limit, so no path can
//! produce an oversized request.

mod buffer;
mod frame;
mod limits;
mod request;

use std::mem;

use bytes::Bytes;
use etl::{
    data::TableRow,
    schema::{ColumnSchema, TableId},
};

use crate::snowflake::{
    Error, Result,
    encoding::{CdcMeta, serialize_row},
    streaming::{
        OffsetToken,
        batch::{
            buffer::BoundedBuffer,
            frame::{compress_row_frame, serialized_len_hint},
            limits::BatchLimits,
            request::OpenRequest,
        },
    },
};

/// Inclusive `[a, b]` offset range for a non-empty row batch.
#[derive(Debug)]
pub(super) struct OffsetRange {
    start: OffsetToken,
    end: OffsetToken,
}

/// Extension operations for an optional [`OffsetRange`].
pub(super) trait OffsetRangeExt {
    /// Extends the range with `offset`, creating it when empty.
    fn extend(&mut self, offset: &OffsetToken);
}

impl OffsetRangeExt for Option<OffsetRange> {
    fn extend(&mut self, offset: &OffsetToken) {
        match self {
            Some(range) => {
                debug_assert!(offset >= &range.end);
                range.end.clone_from(offset);
            }
            None => {
                *self = Some(OffsetRange { start: offset.clone(), end: offset.clone() });
            }
        }
    }
}

/// Batch of rows ready to be pushed to the Streaming API.
#[derive(Debug)]
pub struct RowBatch {
    data: Bytes,
    row_count: usize,
    offset_range: OffsetRange,
}

impl RowBatch {
    /// Wraps a complete request body.
    pub(super) fn new(data: Bytes, row_count: usize, offset_range: OffsetRange) -> Self {
        Self { data, row_count, offset_range }
    }

    /// Payload bytes.
    pub fn bytes(&self) -> &Bytes {
        &self.data
    }

    /// Byte length of the payload.
    pub fn size(&self) -> usize {
        self.data.len()
    }

    /// Number of rows in this batch.
    pub fn row_count(&self) -> usize {
        self.row_count
    }

    /// Offset token of the first row in this batch.
    pub fn start_offset(&self) -> &OffsetToken {
        &self.offset_range.start
    }

    /// Offset token of the last row in this batch.
    pub fn end_offset(&self) -> &OffsetToken {
        &self.offset_range.end
    }

    /// Assigns the single Snowpipe request offset for this encoded batch.
    ///
    /// Copy batches are encoded before the channel reserves their attempt-local
    /// offset. Both request-range endpoints are set to `offset` while the
    /// encoded `_cdc_sequence_number` remains unchanged.
    pub(crate) fn with_request_offset(mut self, offset: OffsetToken) -> Self {
        self.offset_range = OffsetRange { start: offset.clone(), end: offset };
        self
    }

    /// Appends a zstd skippable frame so the body is exactly `len` bytes.
    ///
    /// Decoders ignore skippable frames, so the rows are unchanged. Tests use
    /// this to probe Snowflake's request limit at an exact byte count.
    ///
    /// # Panics
    ///
    /// Panics when `len` leaves no room for the 8-byte skippable frame header.
    #[cfg(feature = "test-utils")]
    pub fn padded_to(self, len: usize) -> Self {
        const SKIPPABLE_FRAME_MAGIC: u32 = 0x184D_2A50;
        const SKIPPABLE_FRAME_HEADER_BYTES: usize = 8;

        let padding = len
            .checked_sub(self.data.len() + SKIPPABLE_FRAME_HEADER_BYTES)
            .expect("padding target must leave room for the skippable frame header");
        let padding_len = u32::try_from(padding).expect("padding must fit a skippable frame");
        let mut body = Vec::with_capacity(len);
        body.extend_from_slice(&self.data);
        body.extend_from_slice(&SKIPPABLE_FRAME_MAGIC.to_le_bytes());
        body.extend_from_slice(&padding_len.to_le_bytes());
        body.resize(len, 0);
        Self { data: Bytes::from(body), ..self }
    }
}

/// Zero or one request completed by a push.
///
/// A push completes at most the previous request; the pushed row is always in
/// the open one. Dropping a completed request would lose its rows silently,
/// because later requests advance the channel offset past them, so the type
/// must be consumed.
#[must_use = "a completed Snowflake request must be sent before encoding more rows"]
#[derive(Debug, Default)]
pub struct Completed(Option<RowBatch>);

impl Completed {
    /// Returns whether no request completed.
    pub fn is_empty(&self) -> bool {
        self.0.is_none()
    }
}

impl IntoIterator for Completed {
    type Item = RowBatch;
    type IntoIter = std::option::IntoIter<RowBatch>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

/// Allocation sizes and counters of a builder, for tests and benchmarks.
#[cfg(any(test, feature = "test-utils"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuilderFootprint {
    /// Capacity of the small-row scratch buffer.
    pub scratch_capacity: usize,
    /// Capacity of the open request body.
    pub body_capacity: usize,
    /// Rows compressed into their own frame so far.
    pub row_frames: usize,
}

/// Builds Snowpipe request bodies for one table, one row at a time.
///
/// Callers must send every request returned by [`Self::push_row`] before
/// pushing more rows, and the one returned by [`Self::finish`] at the end.
/// After an error the caller must not acknowledge the failed input; the
/// builder itself stays usable only when the error was the row's own
/// serialization failure, which leaves the open request untouched.
pub struct RowBatchBuilder {
    table_id: TableId,
    limits: BatchLimits,
    scratch: BoundedBuffer,
    open: OpenRequest,
    row_frames: usize,
}

impl RowBatchBuilder {
    /// Creates a builder with the measured Snowflake limits.
    pub fn new(table_id: TableId) -> Self {
        Self::with_limits(table_id, BatchLimits::SNOWFLAKE)
    }

    /// Creates a builder with custom limits.
    ///
    /// # Panics
    ///
    /// Panics when the limits cannot hold one small row per request.
    pub(crate) fn with_limits(table_id: TableId, limits: BatchLimits) -> Self {
        assert!(
            limits.is_consistent(),
            "batch limits must leave room for one small row per request"
        );
        Self {
            table_id,
            limits,
            scratch: BoundedBuffer::new(limits.small_row_limit),
            open: OpenRequest::new(limits),
            row_frames: 0,
        }
    }

    /// Encodes one row, returning the request it completed, if any.
    pub fn push_row(
        &mut self,
        cols: &[ColumnSchema],
        row: &TableRow,
        cdc: CdcMeta<'_>,
        offset: &OffsetToken,
    ) -> Result<Completed> {
        if serialized_len_hint(row) <= self.limits.small_row_limit {
            self.scratch.clear();
            match serialize_row(&mut self.scratch, cols, row, cdc) {
                Ok(()) => return self.admit_small(offset),
                Err(error) if self.scratch.overflow().is_none() => return Err(error),
                // The row overflowed scratch: it takes the frame path below.
                Err(_) => {}
            }
        }

        let frame = compress_row_frame(&self.limits, self.table_id, cols, row, cdc)?;
        self.row_frames += 1;
        self.open.close_stream_frame()?;
        let completed = if self.open.row_count() > 0
            && self.open.len() + frame.len() > self.limits.request_limit
        {
            Some(self.rotate()?)
        } else {
            None
        };
        self.open.append_frame(frame.as_slice(), offset)?;
        Ok(Completed(completed))
    }

    /// Completes the open request, if it holds any row.
    pub fn finish(self) -> Result<Completed> {
        Ok(Completed(self.open.finish()?))
    }

    /// Current allocation sizes and counters.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn footprint(&self) -> BuilderFootprint {
        BuilderFootprint {
            scratch_capacity: self.scratch.capacity(),
            body_capacity: self.open.body_capacity(),
            row_frames: self.row_frames,
        }
    }

    /// Admits the serialized row in scratch to the stream frame.
    ///
    /// The admission check runs whenever the body length is exact: after a due
    /// flush, or when no stream frame is open (fresh request, or right after a
    /// row frame). Between checks at most one flush interval of input is
    /// pending, which the admission headroom covers.
    fn admit_small(&mut self, offset: &OffsetToken) -> Result<Completed> {
        let serialized_len = self.scratch.len();
        let exact = self.open.flush_if_due(serialized_len)? || !self.open.has_open_stream_frame();
        let completed = if exact
            && self.open.row_count() > 0
            && self.open.len() + serialized_len > self.limits.stream_admission_limit()
        {
            Some(self.rotate()?)
        } else {
            None
        };
        self.open.write_small(self.scratch.as_slice(), offset)?;
        Ok(Completed(completed))
    }

    /// Completes the open request and starts a new one.
    fn rotate(&mut self) -> Result<RowBatch> {
        let finished = mem::replace(&mut self.open, OpenRequest::new(self.limits));
        finished
            .finish()?
            .ok_or_else(|| Error::Encoding("Rotated an empty Snowflake request.".into()))
    }
}

#[cfg(test)]
#[path = "batch_test.rs"]
mod tests;
