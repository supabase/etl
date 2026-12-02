use std::fmt::{self, Write};

use chrono::{DateTime, NaiveDate};
use etl::{
    data::{ArrayCell, Cell, Date, Timestamp},
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
};
use uuid::Uuid;

// RowBinary bytes are written directly via `Client::insert_formatted_with`,
// bypassing the typed `Inserter<T>` / serde path because:
// - `Insert::new` panics on empty `COLUMN_NAMES` (via `join_column_names`) even
//   with validation disabled.
// - The RowBinary serde serializer wraps `BufMut` with a fresh `&mut` on every
//   `serialize_some`, telescoping `&mut &mut ... BytesMut` on nullable array
//   elements and overflowing the compiler recursion limit.
//
// Direct byte-writing has no generics and no type-level recursion. Cells are
// encoded straight into the row buffer; text-formatted values go through one
// reused scratch string, so encoding a row allocates nothing.

/// Lowercase hex digits, indexed by nibble.
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// Trailing CDC column values of one row, by table engine.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CdcColumns {
    /// MergeTree: `cdc_operation` (String), `cdc_lsn` (UInt64 commit LSN), and
    /// `cdc_tx_ordinal` (UInt64 transaction ordinal).
    MergeTree {
        /// Operation name, such as `INSERT`.
        operation: &'static str,
        /// Commit LSN of the source transaction.
        commit_lsn: u64,
        /// Ordinal of the change within its transaction.
        tx_ordinal: u64,
    },
    /// ReplacingMergeTree: `_etl_version` (UInt128 packed `EventPosition`)
    /// and `_etl_deleted` (UInt8 tombstone flag).
    ReplacingMergeTree {
        /// Packed event position; later events have larger versions.
        version: u128,
        /// Whether the row is a delete tombstone.
        deleted: bool,
    },
}

impl CdcColumns {
    /// Returns the number of trailing CDC columns.
    fn len(self) -> usize {
        match self {
            Self::MergeTree { .. } => 3,
            Self::ReplacingMergeTree { .. } => 2,
        }
    }
}

/// One destination row: user cells in source column order, then the CDC
/// columns.
#[derive(Debug)]
pub(crate) struct ClickHouseRow {
    /// User column values in source column order.
    pub(crate) cells: Vec<Cell>,
    /// Trailing CDC column values.
    pub(crate) cdc: CdcColumns,
}

/// RowBinary encoding shape of one destination column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ColumnEncoding {
    /// `Nullable(T)`: a null-indicator byte precedes every value.
    Nullable,
    /// Non-nullable scalar `T`: NULL cannot be encoded.
    Required,
    /// Non-nullable `Array(...)`. ClickHouse rejects `Nullable(Array(...))`,
    /// so a top-level NULL is written as an empty array, matching BigQuery.
    Array,
}

impl ColumnEncoding {
    /// Classifies a ClickHouse column type as reported by `system.columns`.
    pub(crate) fn from_type_name(type_name: &str) -> Self {
        if type_name.starts_with("Nullable(") {
            Self::Nullable
        } else if type_name.starts_with("Array(") {
            Self::Array
        } else {
            Self::Required
        }
    }
}

/// Returns the error for an infinite date or timestamp, which ClickHouse's
/// finite wire integers cannot represent.
fn infinite_temporal_error() -> EtlError {
    etl_error!(
        ErrorKind::ConversionError,
        "Cannot encode infinite temporal value",
        "ClickHouse dates and timestamps use finite wire integers"
    )
}

/// Rejects infinite dates and timestamps, including array elements.
///
/// Callers run this over a whole batch before inserting it, so such a value
/// fails the batch before any INSERT statement is sent.
pub(crate) fn ensure_finite_temporals(cells: &[Cell]) -> EtlResult<()> {
    let finite = cells.iter().all(|cell| match cell {
        Cell::Date(date) => matches!(date, Date::Value(_)),
        Cell::Timestamp(timestamp) => matches!(timestamp, Timestamp::Value(_)),
        Cell::TimestampTz(timestamp) => matches!(timestamp, Timestamp::Value(_)),
        Cell::Array(ArrayCell::Date(values)) => {
            values.iter().flatten().all(|date| matches!(date, Date::Value(_)))
        }
        Cell::Array(ArrayCell::Timestamp(values)) => {
            values.iter().flatten().all(|timestamp| matches!(timestamp, Timestamp::Value(_)))
        }
        Cell::Array(ArrayCell::TimestampTz(values)) => {
            values.iter().flatten().all(|timestamp| matches!(timestamp, Timestamp::Value(_)))
        }
        _ => true,
    });

    if finite { Ok(()) } else { Err(infinite_temporal_error()) }
}

/// Encodes `v` as LEB128 for ClickHouse string/array lengths.
pub(crate) fn rb_varint(mut v: usize, buf: &mut Vec<u8>) {
    loop {
        // LEB128: bottom 7 bits per byte, MSB set on all but the last.
        let byte = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            buf.push(byte);
            return;
        }
        buf.push(byte | 0x80);
    }
}

/// Encodes a length-prefixed RowBinary string.
fn rb_string(value: &[u8], buf: &mut Vec<u8>) {
    rb_varint(value.len(), buf);
    buf.extend_from_slice(value);
}

/// Encodes a value's display text as a RowBinary string, formatting it into
/// `scratch` first because the length prefix comes before the text.
fn rb_display(value: impl fmt::Display, scratch: &mut String, buf: &mut Vec<u8>) {
    scratch.clear();
    write!(scratch, "{value}").expect("formatting into a String cannot fail");
    rb_string(scratch.as_bytes(), buf);
}

/// Encodes bytes as a RowBinary string of lowercase hex digits.
fn rb_hex(bytes: &[u8], buf: &mut Vec<u8>) {
    rb_varint(bytes.len() * 2, buf);
    buf.reserve(bytes.len() * 2);
    for &byte in bytes {
        buf.push(HEX_DIGITS[usize::from(byte >> 4)]);
        buf.push(HEX_DIGITS[usize::from(byte & 0x0f)]);
    }
}

/// Encodes a UUID as ClickHouse RowBinary: the high `u64`, then the low
/// `u64`, each little-endian.
fn rb_uuid(value: &Uuid, buf: &mut Vec<u8>) {
    let (high, low) = value.as_u64_pair();
    buf.extend_from_slice(&high.to_le_bytes());
    buf.extend_from_slice(&low.to_le_bytes());
}

/// Encodes a date as `Date32`: days from the Unix epoch, little-endian.
fn rb_date(value: &Date<NaiveDate>, buf: &mut Vec<u8>) -> EtlResult<()> {
    let Date::Value(date) = value else {
        return Err(infinite_temporal_error());
    };
    buf.extend_from_slice(&date.to_epoch_days().to_le_bytes());

    Ok(())
}

/// Encodes microseconds since the Unix epoch as `DateTime64(6)`.
fn rb_micros<T>(
    value: &Timestamp<T>,
    micros: impl FnOnce(&T) -> i64,
    buf: &mut Vec<u8>,
) -> EtlResult<()> {
    let Timestamp::Value(timestamp) = value else {
        return Err(infinite_temporal_error());
    };
    buf.extend_from_slice(&micros(timestamp).to_le_bytes());

    Ok(())
}

/// Encodes one `Nullable(T)` array element: a null byte, then the value.
fn rb_element<T>(
    value: &Option<T>,
    buf: &mut Vec<u8>,
    encode: impl FnOnce(&T, &mut Vec<u8>) -> EtlResult<()>,
) -> EtlResult<()> {
    match value {
        None => buf.push(1),
        Some(value) => {
            buf.push(0);
            encode(value, buf)?;
        }
    }

    Ok(())
}

/// Encodes array elements, which ClickHouse always stores as
/// `Array(Nullable(T))`.
fn rb_elements<T>(
    values: &[Option<T>],
    buf: &mut Vec<u8>,
    mut encode: impl FnMut(&T, &mut Vec<u8>) -> EtlResult<()>,
) -> EtlResult<()> {
    rb_varint(values.len(), buf);
    for value in values {
        rb_element(value, buf, &mut encode)?;
    }

    Ok(())
}

/// Encodes an array cell.
fn rb_array(array: &ArrayCell, scratch: &mut String, buf: &mut Vec<u8>) -> EtlResult<()> {
    /// Encodes a fixed-width little-endian element.
    fn le<const N: usize>(bytes: [u8; N], buf: &mut Vec<u8>) -> EtlResult<()> {
        buf.extend_from_slice(&bytes);
        Ok(())
    }

    match array {
        ArrayCell::Bool(values) => rb_elements(values, buf, |v, buf| le([u8::from(*v)], buf)),
        ArrayCell::String(values) => rb_elements(values, buf, |v, buf| {
            rb_string(v.as_bytes(), buf);
            Ok(())
        }),
        ArrayCell::I16(values) => rb_elements(values, buf, |v, buf| le(v.to_le_bytes(), buf)),
        ArrayCell::I32(values) => rb_elements(values, buf, |v, buf| le(v.to_le_bytes(), buf)),
        ArrayCell::I64(values) => rb_elements(values, buf, |v, buf| le(v.to_le_bytes(), buf)),
        ArrayCell::U32(values) => rb_elements(values, buf, |v, buf| le(v.to_le_bytes(), buf)),
        ArrayCell::F32(values) => rb_elements(values, buf, |v, buf| le(v.to_le_bytes(), buf)),
        ArrayCell::F64(values) => rb_elements(values, buf, |v, buf| le(v.to_le_bytes(), buf)),
        ArrayCell::Numeric(values) => rb_elements(values, buf, |v, buf| {
            rb_display(v, scratch, buf);
            Ok(())
        }),
        ArrayCell::Date(values) => rb_elements(values, buf, rb_date),
        ArrayCell::Time(values) => rb_elements(values, buf, |v, buf| {
            rb_display(v, scratch, buf);
            Ok(())
        }),
        ArrayCell::TimeTz(values) => rb_elements(values, buf, |v, buf| {
            rb_display(v, scratch, buf);
            Ok(())
        }),
        ArrayCell::Timestamp(values) => {
            rb_elements(values, buf, |v, buf| rb_micros(v, |t| t.and_utc().timestamp_micros(), buf))
        }
        ArrayCell::TimestampTz(values) => {
            rb_elements(values, buf, |v, buf| rb_micros(v, DateTime::timestamp_micros, buf))
        }
        ArrayCell::Uuid(values) => rb_elements(values, buf, |v, buf| {
            rb_uuid(v, buf);
            Ok(())
        }),
        ArrayCell::Json(values) => rb_elements(values, buf, |v, buf| {
            rb_display(v, scratch, buf);
            Ok(())
        }),
        ArrayCell::Bytes(values) => rb_elements(values, buf, |v, buf| {
            rb_hex(v, buf);
            Ok(())
        }),
    }
}

/// Encodes a non-null cell for a column without a null indicator byte.
///
/// TEXT, NUMERIC, TIME, TIMETZ, and JSON are written as strings, BYTEA as hex
/// text, dates as `Date32`, and timestamps as `DateTime64(6)`.
fn rb_value(cell: &Cell, scratch: &mut String, buf: &mut Vec<u8>) -> EtlResult<()> {
    match cell {
        Cell::Null => {
            // The physical ClickHouse column is non-nullable, so encoding NULL
            // would require a lossy fallback value.
            return Err(etl_error!(
                ErrorKind::ConversionError,
                "NULL value for non-nullable ClickHouse column"
            ));
        }
        Cell::Bool(value) => buf.push(u8::from(*value)),
        Cell::I16(value) => buf.extend_from_slice(&value.to_le_bytes()),
        Cell::I32(value) => buf.extend_from_slice(&value.to_le_bytes()),
        Cell::I64(value) => buf.extend_from_slice(&value.to_le_bytes()),
        Cell::U32(value) => buf.extend_from_slice(&value.to_le_bytes()),
        Cell::F32(value) => buf.extend_from_slice(&value.to_le_bytes()),
        Cell::F64(value) => buf.extend_from_slice(&value.to_le_bytes()),
        Cell::String(value) => rb_string(value.as_bytes(), buf),
        Cell::Numeric(value) => rb_display(value, scratch, buf),
        Cell::Date(value) => rb_date(value, buf)?,
        Cell::Time(value) => rb_display(value, scratch, buf),
        Cell::TimeTz(value) => rb_display(value, scratch, buf),
        Cell::Timestamp(value) => rb_micros(value, |t| t.and_utc().timestamp_micros(), buf)?,
        Cell::TimestampTz(value) => rb_micros(value, DateTime::timestamp_micros, buf)?,
        Cell::Uuid(value) => rb_uuid(value, buf),
        Cell::Json(value) => rb_display(value, scratch, buf),
        Cell::Bytes(value) => rb_hex(value, buf),
        Cell::Array(array) => rb_array(array, scratch, buf)?,
    }

    Ok(())
}

/// Encodes one cell with its column's encoding.
pub(crate) fn encode_cell(
    cell: &Cell,
    encoding: ColumnEncoding,
    scratch: &mut String,
    buf: &mut Vec<u8>,
) -> EtlResult<()> {
    match (encoding, cell) {
        (ColumnEncoding::Nullable, Cell::Null) => buf.push(1),
        (ColumnEncoding::Nullable, cell) => {
            buf.push(0);
            rb_value(cell, scratch, buf)?;
        }
        // An empty array is a single zero length varint.
        (ColumnEncoding::Array, Cell::Null) => rb_varint(0, buf),
        (ColumnEncoding::Array | ColumnEncoding::Required, cell) => rb_value(cell, scratch, buf)?,
    }

    Ok(())
}

/// Encodes one fixed-width CDC value, with a null indicator byte if its
/// column is nullable.
fn encode_cdc_value(bytes: &[u8], encoding: ColumnEncoding, buf: &mut Vec<u8>) {
    if encoding == ColumnEncoding::Nullable {
        buf.push(0);
    }
    buf.extend_from_slice(bytes);
}

/// Encodes the trailing CDC columns with their column encodings.
fn encode_cdc_columns(cdc: CdcColumns, encodings: &[ColumnEncoding], buf: &mut Vec<u8>) {
    match (cdc, encodings) {
        (
            CdcColumns::MergeTree { operation, commit_lsn, tx_ordinal },
            &[operation_encoding, lsn_encoding, ordinal_encoding],
        ) => {
            if operation_encoding == ColumnEncoding::Nullable {
                buf.push(0);
            }
            rb_string(operation.as_bytes(), buf);
            encode_cdc_value(&commit_lsn.to_le_bytes(), lsn_encoding, buf);
            encode_cdc_value(&tx_ordinal.to_le_bytes(), ordinal_encoding, buf);
        }
        (
            CdcColumns::ReplacingMergeTree { version, deleted },
            &[version_encoding, deleted_encoding],
        ) => {
            encode_cdc_value(&version.to_le_bytes(), version_encoding, buf);
            encode_cdc_value(&[u8::from(deleted)], deleted_encoding, buf);
        }
        _ => unreachable!("the caller checked that the encodings cover every CDC column"),
    }
}

/// Encodes a complete row into `buf`, selecting the encoding per column.
///
/// `scratch` holds formatted text between calls; pass the same string for
/// every row of a statement so formatting stops allocating once it has grown.
pub(crate) fn encode_row(
    row: &ClickHouseRow,
    column_encodings: &[ColumnEncoding],
    scratch: &mut String,
    buf: &mut Vec<u8>,
) -> EtlResult<()> {
    let value_count = row.cells.len() + row.cdc.len();
    if value_count != column_encodings.len() {
        return Err(etl_error!(
            ErrorKind::ConversionError,
            "ClickHouse RowBinary row width mismatch",
            format!(
                "values length {} does not match column encodings length {}",
                value_count,
                column_encodings.len()
            )
        ));
    }

    let (cell_encodings, cdc_encodings) = column_encodings.split_at(row.cells.len());
    for (cell, &encoding) in row.cells.iter().zip(cell_encodings) {
        encode_cell(cell, encoding, scratch, buf)?;
    }
    encode_cdc_columns(row.cdc, cdc_encodings, buf);

    Ok(())
}

#[cfg(kani)]
mod verification;

#[cfg(test)]
#[path = "encoding_test.rs"]
mod tests;
