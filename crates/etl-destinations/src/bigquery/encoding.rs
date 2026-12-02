use std::{
    cell::RefCell,
    fmt::{Display, Write},
};

use etl::{
    data::{ArrayCell, Cell, TableRow, Timestamp, format_date, format_timestamp},
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
};
use prost::bytes;

use crate::retry::classified_error_with_detail;

/// Largest scratch buffer a thread keeps between rows.
///
/// A row or text value above this size is rare enough to allocate again, which
/// bounds what each runtime thread retains.
const MAX_RETAINED_SCRATCH_BYTES: usize = 1024 * 1024;

/// Buffers that every row encoded on a thread reuses.
///
/// Encoding a row into an empty `Vec` cost five to six reallocations, plus a
/// `String` per formatted cell, and left up to twice the encoded size
/// allocated in every buffered row. Encoding into these buffers and copying
/// the result out costs one allocation of exactly the encoded size.
struct EncodeScratch {
    /// Encoding of the row in progress.
    row: Vec<u8>,
    /// Display text of the formatted cell in progress.
    text: String,
}

impl EncodeScratch {
    /// Drops buffers that one oversized row grew past the retention limit.
    fn trim(&mut self) {
        if self.row.capacity() > MAX_RETAINED_SCRATCH_BYTES {
            self.row = Vec::new();
        }
        if self.text.capacity() > MAX_RETAINED_SCRATCH_BYTES {
            self.text = String::new();
        }
    }
}

thread_local! {
    /// Scratch buffers of the current thread.
    ///
    /// Rows are encoded synchronously, so a borrow never spans an await or
    /// another row.
    static ENCODE_SCRATCH: RefCell<EncodeScratch> =
        const { RefCell::new(EncodeScratch { row: Vec::new(), text: String::new() }) };
}

/// Encodes a value's display text as a string field.
///
/// The value is formatted into `text`, which is reused, instead of a new
/// `String` per cell.
fn encode_display(value: impl Display, tag: u32, text: &mut String, buf: &mut impl bytes::BufMut) {
    text.clear();
    write!(text, "{value}").expect("formatting into a String cannot fail");

    prost::encoding::string::encode(tag, text, buf);
}

/// Encodes a finite timestamp in BigQuery's integer wire representation.
fn timestamp_micros(value: &Timestamp<chrono::DateTime<chrono::Utc>>) -> EtlResult<i64> {
    match value {
        Timestamp::Value(value) => Ok(value.timestamp_micros()),
        Timestamp::PosInfinity | Timestamp::NegInfinity => Err(etl_error!(
            ErrorKind::ConversionError,
            "Cannot encode infinite timestamp",
            "BigQuery TIMESTAMP uses finite microseconds"
        )),
    }
}

/// Protocol buffer wrapper for a BigQuery table row, holding its Protocol
/// Buffer encoding rather than the source cells.
///
/// Formatting cells such as dates, numerics, UUIDs, and JSON into their
/// Protocol Buffer string representation is comparatively expensive, and
/// [`prost::Message::encoded_len`] and [`prost::Message::encode_raw`] are each
/// invoked at least once per row by callers that budget a batch by length
/// before encoding it. Encoding once up front, at row-construction time, and
/// keeping only the resulting bytes means formatting happens exactly once per
/// row and the source cells don't have to be kept alive alongside their
/// encoding.
#[derive(Debug)]
pub(super) struct BigQueryTableRow(Vec<u8>);

impl BigQueryTableRow {
    /// Encodes tagged cells into a row, preserving sparse field positions.
    pub(super) fn try_from_tagged_cells(
        tagged_cells: impl IntoIterator<Item = (usize, Cell)>,
    ) -> Result<Self, EtlError> {
        Self::try_from_cells_with_tail(tagged_cells, |_| {})
    }

    /// Encodes CDC metadata after the source cells at tags based on the full
    /// replicated schema width, including for sparse deletes.
    pub(super) fn try_from_cdc_cells(
        tagged_cells: impl IntoIterator<Item = (usize, Cell)>,
        source_column_count: usize,
        operation: &'static str,
        sequence_number: String,
    ) -> Result<Self, EtlError> {
        Self::try_from_cells_with_tail(tagged_cells, move |row| {
            let operation = bytes::Bytes::from_static(operation.as_bytes());
            prost::encoding::bytes::encode((source_column_count + 1) as u32, &operation, row);
            prost::encoding::string::encode(
                (source_column_count + 2) as u32,
                &sequence_number,
                row,
            );
        })
    }

    /// Reuses thread-local buffers for source cells and any trailing fields.
    fn try_from_cells_with_tail(
        tagged_cells: impl IntoIterator<Item = (usize, Cell)>,
        encode_tail: impl FnOnce(&mut Vec<u8>),
    ) -> Result<Self, EtlError> {
        ENCODE_SCRATCH.with_borrow_mut(|scratch| {
            let encoded = Self::encode(tagged_cells, scratch, encode_tail);
            scratch.trim();

            encoded
        })
    }

    /// Encodes tagged cells into `scratch` and copies out the exact bytes.
    fn encode(
        tagged_cells: impl IntoIterator<Item = (usize, Cell)>,
        scratch: &mut EncodeScratch,
        encode_tail: impl FnOnce(&mut Vec<u8>),
    ) -> Result<Self, EtlError> {
        let EncodeScratch { row, text } = scratch;
        row.clear();

        for (index, cell) in tagged_cells {
            cell_encode_prost(&cell, index as u32, text, row).map_err(|err| {
                classified_error_with_detail(
                    err.kind(),
                    "Cell encoding failed for BigQuery",
                    format!("Cell at index {} could not be encoded", index - 1),
                    err,
                )
            })?;
        }

        encode_tail(row);

        Ok(BigQueryTableRow(row.as_slice().to_vec()))
    }
}

impl TryFrom<TableRow> for BigQueryTableRow {
    type Error = EtlError;

    /// Converts a [`TableRow`] to its BigQuery Protocol Buffer encoding.
    ///
    /// Returns an error only when the Protocol Buffer row cannot represent a
    /// source value, such as an array containing a NULL element.
    fn try_from(value: TableRow) -> Result<Self, Self::Error> {
        BigQueryTableRow::try_from_tagged_cells(
            value.into_values().into_iter().enumerate().map(|(index, cell)| (index + 1, cell)),
        )
    }
}

impl prost::Message for BigQueryTableRow {
    /// Writes the table row's Protocol Buffer encoding into the provided
    /// buffer.
    fn encode_raw(&self, buf: &mut impl bytes::BufMut)
    where
        Self: Sized,
    {
        buf.put_slice(&self.0);
    }

    /// Merges a field from a Protocol Buffer message into this table row.
    ///
    /// Currently unimplemented as this functionality is not required for
    /// BigQuery streaming inserts, which only need encoding capabilities.
    fn merge_field(
        &mut self,
        _tag: u32,
        _wire_type: prost::encoding::WireType,
        _buf: &mut impl bytes::Buf,
        _ctx: prost::encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError>
    where
        Self: Sized,
    {
        unimplemented!("merge_field not implemented yet");
    }

    /// Returns the length of the table row's Protocol Buffer encoding.
    fn encoded_len(&self) -> usize {
        self.0.len()
    }

    /// Clears the table row's encoded bytes.
    fn clear(&mut self) {
        self.0.clear();
    }
}

/// Encodes a single [`Cell`] into Protocol Buffer format using the specified
/// tag.
///
/// Each cell type is encoded using the appropriate prost encoding method.
/// Temporal civil types and UUIDs are formatted as strings, while instant
/// timestamps and numeric types use their native encoding. Null cells produce
/// no encoded output.
///
/// Returns an error if encoding the value would change its meaning, such as
/// omitting a NULL element from a repeated field.
fn cell_encode_prost(
    cell: &Cell,
    tag: u32,
    text: &mut String,
    buf: &mut impl bytes::BufMut,
) -> Result<(), EtlError> {
    match cell {
        Cell::Null => {}
        Cell::Bool(b) => {
            prost::encoding::bool::encode(tag, b, buf);
        }
        Cell::String(s) => {
            prost::encoding::string::encode(tag, s, buf);
        }
        Cell::I16(i) => {
            let val = i32::from(*i);
            prost::encoding::int32::encode(tag, &val, buf);
        }
        Cell::I32(i) => {
            prost::encoding::int32::encode(tag, i, buf);
        }
        Cell::I64(i) => {
            prost::encoding::int64::encode(tag, i, buf);
        }
        Cell::F32(i) => {
            prost::encoding::float::encode(tag, i, buf);
        }
        Cell::F64(i) => {
            prost::encoding::double::encode(tag, i, buf);
        }
        Cell::Numeric(n) => encode_display(n, tag, text, buf),
        Cell::Date(t) => encode_display(format_date(t), tag, text, buf),
        Cell::Time(t) => encode_display(t, tag, text, buf),
        Cell::TimeTz(t) => encode_display(t, tag, text, buf),
        Cell::Timestamp(t) => encode_display(format_timestamp(t), tag, text, buf),
        Cell::TimestampTz(t) => {
            let micros = timestamp_micros(t)?;
            prost::encoding::int64::encode(tag, &micros, buf);
        }
        Cell::Uuid(u) => encode_display(u, tag, text, buf),
        Cell::Json(j) => encode_display(j, tag, text, buf),
        Cell::U32(i) => {
            prost::encoding::uint32::encode(tag, i, buf);
        }
        Cell::Bytes(b) => {
            prost::encoding::bytes::encode(tag, b, buf);
        }
        Cell::Array(a) => {
            array_cell_encode_prost(a, tag, text, buf)?;
        }
    }

    Ok(())
}

/// Encodes an [`ArrayCell`] into Protocol Buffer format using the specified
/// tag.
///
/// Array cells are encoded using either packed encoding for numeric/instant
/// timestamp types or repeated encoding for string-based types. Civil temporal
/// arrays are formatted as strings before encoding. Elements are encoded
/// directly from their `Option` slots rather than through an intermediate
/// non-nullable collection, so string- and byte-typed elements are encoded
/// without an extra clone.
///
/// Returns an error if an element is NULL because omitting it from a repeated
/// field would change the source array.
fn array_cell_encode_prost(
    array_cell: &ArrayCell,
    tag: u32,
    text: &mut String,
    buf: &mut impl bytes::BufMut,
) -> Result<(), EtlError> {
    /// Returns an array element or an encoding error for a NULL element.
    fn element<T>(value: &Option<T>, index: usize) -> Result<&T, EtlError> {
        value.as_ref().ok_or_else(|| {
            etl_error!(
                ErrorKind::NullValuesNotSupportedInArrayInDestination,
                "NULL values in arrays not supported in this destination",
                format!("Array element at index {index} is NULL and cannot be encoded")
            )
        })
    }

    match array_cell {
        ArrayCell::Bool(vec) => {
            let values = vec
                .iter()
                .enumerate()
                .map(|(index, value)| element(value, index).copied())
                .collect::<Result<Vec<_>, _>>()?;
            prost::encoding::bool::encode_packed(tag, &values, buf);
        }
        ArrayCell::String(vec) => {
            for (index, value) in vec.iter().enumerate() {
                prost::encoding::string::encode(tag, element(value, index)?, buf);
            }
        }
        ArrayCell::I16(vec) => {
            let values = vec
                .iter()
                .enumerate()
                .map(|(index, value)| element(value, index).map(|value| i32::from(*value)))
                .collect::<Result<Vec<_>, _>>()?;
            prost::encoding::int32::encode_packed(tag, &values, buf);
        }
        ArrayCell::I32(vec) => {
            let values = vec
                .iter()
                .enumerate()
                .map(|(index, value)| element(value, index).copied())
                .collect::<Result<Vec<_>, _>>()?;
            prost::encoding::int32::encode_packed(tag, &values, buf);
        }
        ArrayCell::U32(vec) => {
            let values = vec
                .iter()
                .enumerate()
                .map(|(index, value)| element(value, index).copied())
                .collect::<Result<Vec<_>, _>>()?;
            prost::encoding::uint32::encode_packed(tag, &values, buf);
        }
        ArrayCell::I64(vec) => {
            let values = vec
                .iter()
                .enumerate()
                .map(|(index, value)| element(value, index).copied())
                .collect::<Result<Vec<_>, _>>()?;
            prost::encoding::int64::encode_packed(tag, &values, buf);
        }
        ArrayCell::F32(vec) => {
            let values = vec
                .iter()
                .enumerate()
                .map(|(index, value)| element(value, index).copied())
                .collect::<Result<Vec<_>, _>>()?;
            prost::encoding::float::encode_packed(tag, &values, buf);
        }
        ArrayCell::F64(vec) => {
            let values = vec
                .iter()
                .enumerate()
                .map(|(index, value)| element(value, index).copied())
                .collect::<Result<Vec<_>, _>>()?;
            prost::encoding::double::encode_packed(tag, &values, buf);
        }
        ArrayCell::Numeric(vec) => {
            for (index, value) in vec.iter().enumerate() {
                encode_display(element(value, index)?, tag, text, buf);
            }
        }
        ArrayCell::Date(vec) => {
            for (index, value) in vec.iter().enumerate() {
                encode_display(format_date(element(value, index)?), tag, text, buf);
            }
        }
        ArrayCell::Time(vec) => {
            for (index, value) in vec.iter().enumerate() {
                encode_display(element(value, index)?, tag, text, buf);
            }
        }
        ArrayCell::TimeTz(vec) => {
            for (index, value) in vec.iter().enumerate() {
                encode_display(element(value, index)?, tag, text, buf);
            }
        }
        ArrayCell::Timestamp(vec) => {
            for (index, value) in vec.iter().enumerate() {
                encode_display(format_timestamp(element(value, index)?), tag, text, buf);
            }
        }
        ArrayCell::TimestampTz(vec) => {
            let values = vec
                .iter()
                .enumerate()
                .map(|(index, value)| element(value, index).and_then(timestamp_micros))
                .collect::<Result<Vec<_>, _>>()?;
            prost::encoding::int64::encode_packed(tag, &values, buf);
        }
        ArrayCell::Uuid(vec) => {
            for (index, value) in vec.iter().enumerate() {
                encode_display(element(value, index)?, tag, text, buf);
            }
        }
        ArrayCell::Json(vec) => {
            for (index, value) in vec.iter().enumerate() {
                encode_display(element(value, index)?, tag, text, buf);
            }
        }
        ArrayCell::Bytes(vec) => {
            for (index, value) in vec.iter().enumerate() {
                prost::encoding::bytes::encode(tag, element(value, index)?, buf);
            }
        }
    }

    Ok(())
}

#[cfg(test)]
#[path = "encoding_test.rs"]
mod tests;
