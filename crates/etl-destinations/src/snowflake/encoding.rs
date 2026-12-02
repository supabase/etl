use std::{fmt, io::Write, str};

use etl::{
    data::{
        ArrayCell, Cell, OldTableRow, TableRow, UpdatedTableRow, format_date, format_timestamp,
        format_timestamptz,
    },
    schema::{ColumnSchema, ReplicatedTableSchema},
};
use serde::{
    Serialize,
    ser::{SerializeMap, SerializeSeq, Serializer},
};

use crate::snowflake::{
    Error, Result,
    schema::{CDC_MISSING_COLUMNS_COLUMN, CDC_OPERATION_COLUMN, CDC_SEQUENCE_COLUMN, is_json_type},
};

/// Lowercase digits for `bytea` hex text.
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

/// Hex characters batched on the stack before each formatter write.
const HEX_BUFFER_BYTES: usize = 256;

/// CDC operation type appended to every row sent via Snowpipe Streaming.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcOperation {
    Insert,
    Update,
    Delete,
}

impl CdcOperation {
    /// Returns string written into the `_cdc_operation` column.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Delete => "delete",
        }
    }
}

impl fmt::Display for CdcOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Byte sink that counts what is written and stores nothing.
struct CountingSink(usize);

impl Write for CountingSink {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0 += data.len();
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Serialized NDJSON length of one row, including the newline, without
/// allocating.
pub(crate) fn serialized_row_len(
    cols: &[ColumnSchema],
    row: &TableRow,
    cdc: CdcMeta<'_>,
) -> Result<usize> {
    let mut sink = CountingSink(0);
    serialize_row(&mut sink, cols, row, cdc)?;
    Ok(sink.0)
}

/// Serialized JSON length of one cell value, without allocating.
pub(crate) fn serialized_cell_len(cell: &Cell) -> Result<usize> {
    let mut sink = CountingSink(0);
    serde_json::to_writer(&mut sink, &CellSerializer(cell))
        .map_err(|e| Error::Encoding(e.to_string()))?;
    Ok(sink.0)
}

/// CDC metadata attached to every row in a batch.
#[derive(Debug, Clone, Copy)]
pub struct CdcMeta<'a> {
    /// Operation performed.
    pub(crate) operation: CdcOperation,
    /// WAL sequence identifier obtained from `OffsetToken`.
    pub(crate) sequence: &'a str,
    /// Missing replicated-column positions, empty for complete records.
    missing_columns: &'a [usize],
}

impl<'a> CdcMeta<'a> {
    /// Create new CDC meta.
    pub fn new(operation: CdcOperation, sequence: &'a str) -> Self {
        Self { operation, sequence, missing_columns: &[] }
    }

    /// Attach a missing-column mask whose positions have been validated against
    /// the row schema.
    pub(super) fn with_missing_columns(mut self, missing_columns: &'a [usize]) -> Self {
        self.missing_columns = missing_columns;
        self
    }
}

/// Serialize a single row as an NDJSON line into any `Write` sink.
pub(crate) fn serialize_row(
    writer: &mut impl Write,
    cols: &[ColumnSchema],
    row: &TableRow,
    cdc: CdcMeta<'_>,
) -> Result<()> {
    let cells = row.values();
    if cells.len() != cols.len() {
        return Err(Error::Encoding(format!(
            "Row value count ({}) does not match column count ({}).",
            cells.len(),
            cols.len()
        )));
    }

    // JSON has only one null token, so an array element cannot encode SQL NULL
    // separately from JSON null. Reject before writing any part of the row.
    for (column, cell) in cols.iter().zip(cells) {
        if let Cell::Array(ArrayCell::Json(elements)) = cell
            && let Some(element_index) = elements.iter().position(Option::is_none)
        {
            return Err(Error::NullJsonArrayElement {
                column_name: column.name.clone(),
                element_index,
            });
        }
    }

    let serializable = RowSerializer {
        cols,
        cells,
        operation: cdc.operation.as_str(),
        sequence: cdc.sequence,
        missing_columns: cdc.missing_columns,
    };
    serde_json::to_writer(&mut *writer, &serializable)
        .map_err(|e| Error::Encoding(e.to_string()))?;
    writer.write_all(b"\n").map_err(|e| Error::Encoding(e.to_string()))?;
    Ok(())
}

/// Serializes stable PostgreSQL attribute numbers without allocating a second
/// mask.
struct MissingColumns<'a> {
    /// Columns in replicated order.
    cols: &'a [ColumnSchema],
    /// Missing positions in that order.
    indexes: &'a [usize],
}

impl Serialize for MissingColumns<'_> {
    fn serialize<S: Serializer>(&self, ser: S) -> std::result::Result<S::Ok, S::Error> {
        let mut seq = ser.serialize_seq(Some(self.indexes.len()))?;
        for &index in self.indexes {
            let column = self.cols.get(index).ok_or_else(|| {
                serde::ser::Error::custom("Missing column position exceeds row width")
            })?;
            seq.serialize_element(&column.ordinal_position)?;
        }
        seq.end()
    }
}

struct RowSerializer<'a> {
    cols: &'a [ColumnSchema],
    cells: &'a [Cell],
    operation: &'a str,
    sequence: &'a str,
    missing_columns: &'a [usize],
}

impl Serialize for RowSerializer<'_> {
    fn serialize<S: Serializer>(&self, ser: S) -> std::result::Result<S::Ok, S::Error> {
        let mut map = ser.serialize_map(None)?;
        for (col, cell) in self.cols.iter().zip(self.cells) {
            // On the default pipe an omitted VARIANT field is SQL NULL, while
            // an explicit null token is JSON null. Channel setup removes the
            // column defaults that would otherwise override this omission.
            if is_json_type(&col.typ) && matches!(cell, Cell::Null) {
                continue;
            }
            map.serialize_entry(col.name.as_str(), &CellSerializer(cell))?;
        }
        map.serialize_entry(CDC_OPERATION_COLUMN, self.operation)?;
        map.serialize_entry(CDC_SEQUENCE_COLUMN, self.sequence)?;
        map.serialize_entry(
            CDC_MISSING_COLUMNS_COLUMN,
            &MissingColumns { cols: self.cols, indexes: self.missing_columns },
        )?;
        map.end()
    }
}

struct CellSerializer<'a>(&'a Cell);

impl Serialize for CellSerializer<'_> {
    fn serialize<S: Serializer>(&self, ser: S) -> std::result::Result<S::Ok, S::Error> {
        match self.0 {
            Cell::Null => ser.serialize_none(),
            Cell::Bool(b) => ser.serialize_bool(*b),
            Cell::String(s) => ser.serialize_str(s),
            Cell::I16(n) => ser.serialize_i16(*n),
            Cell::I32(n) => ser.serialize_i32(*n),
            Cell::U32(n) => ser.serialize_u32(*n),
            Cell::I64(n) => ser.serialize_i64(*n),
            Cell::F32(f) => {
                reject_non_finite(f64::from(*f))?;
                ser.serialize_f32(*f)
            }
            Cell::F64(f) => {
                reject_non_finite(*f)?;
                ser.serialize_f64(*f)
            }
            // Snowflake stores PostgreSQL NUMERIC as VARCHAR, so serialize as
            // strings to preserve values, including NaN and infinities.
            Cell::Numeric(n) => ser.collect_str(n),
            // collect_str: Display::fmt writes directly into the JSON serializer's output buffer,
            // avoiding an intermediate String allocation.
            Cell::Date(d) => ser.collect_str(&format_date(d)),
            Cell::Time(t) => ser.collect_str(t),
            Cell::TimeTz(t) => ser.collect_str(t),
            Cell::Timestamp(dt) => ser.collect_str(&format_timestamp(dt)),
            Cell::TimestampTz(dt) => ser.collect_str(&format_timestamptz(dt)),
            Cell::Uuid(u) => ser.collect_str(u),
            Cell::Json(v) => v.serialize(ser),
            Cell::Bytes(b) => ser.collect_str(&HexDisplay(b)),
            Cell::Array(arr) => ArrayCellSerializer(arr).serialize(ser),
        }
    }
}

fn reject_non_finite<E: serde::ser::Error>(f: f64) -> std::result::Result<(), E> {
    if f.is_nan() || f.is_infinite() {
        return Err(E::custom(
            "Snowflake JSON ingestion cannot encode non-finite float values without changing them",
        ));
    }
    Ok(())
}

/// Zero-allocation lowercase hex formatter for byte slices.
///
/// Implements `Display` so it can be used with `collect_str()` to write hex
/// directly into the JSON buffer, avoiding the `String` that `hex::encode`
/// would allocate. Digits are batched in a stack buffer so each formatter
/// write covers up to [`HEX_BUFFER_BYTES`] characters instead of two.
///
/// For arrays, wrap in `CollectStr(HexDisplay(b))`.
struct HexDisplay<'a>(&'a [u8]);

impl fmt::Display for HexDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut hex = [0; HEX_BUFFER_BYTES];
        for bytes in self.0.chunks(HEX_BUFFER_BYTES / 2) {
            for (digits, &byte) in hex.chunks_exact_mut(2).zip(bytes) {
                digits[0] = HEX_DIGITS[usize::from(byte >> 4)];
                digits[1] = HEX_DIGITS[usize::from(byte & 0x0f)];
            }
            let text = str::from_utf8(&hex[..bytes.len() * 2])
                .expect("hex digits are ASCII, which is valid UTF-8");
            f.write_str(text)?;
        }
        Ok(())
    }
}

/// Display to Serialize adapter.
///
/// Types that implement Display trait, get Serialize via this adapter.
///
/// For instance, `Uuid` only implements `Display`, so this wrapper bridges the
/// gap: its `Serialize` implementation calls `collect_str`, thus keeping the
/// same zero-allocation path.
struct CollectStr<T>(T);

impl<T: fmt::Display> Serialize for CollectStr<T> {
    fn serialize<S: Serializer>(&self, ser: S) -> std::result::Result<S::Ok, S::Error> {
        ser.collect_str(&self.0)
    }
}

struct ValidatedF32(f32);

impl Serialize for ValidatedF32 {
    fn serialize<S: Serializer>(&self, ser: S) -> std::result::Result<S::Ok, S::Error> {
        reject_non_finite(f64::from(self.0))?;
        ser.serialize_f32(self.0)
    }
}

struct ValidatedF64(f64);

impl Serialize for ValidatedF64 {
    fn serialize<S: Serializer>(&self, ser: S) -> std::result::Result<S::Ok, S::Error> {
        reject_non_finite(self.0)?;
        ser.serialize_f64(self.0)
    }
}

struct ArrayCellSerializer<'a>(&'a ArrayCell);

impl Serialize for ArrayCellSerializer<'_> {
    fn serialize<S: Serializer>(&self, ser: S) -> std::result::Result<S::Ok, S::Error> {
        match self.0 {
            // Primitives: Option<T> already implements Serialize correctly.
            ArrayCell::Bool(v) => v.serialize(ser),
            ArrayCell::String(v) => v.serialize(ser),
            ArrayCell::I16(v) => v.serialize(ser),
            ArrayCell::I32(v) => v.serialize(ser),
            ArrayCell::U32(v) => v.serialize(ser),
            ArrayCell::I64(v) => v.serialize(ser),
            ArrayCell::Json(v) => v.serialize(ser),
            // Validated floats: reject NaN/Infinity during serialization.
            ArrayCell::F32(v) => serialize_array_with(v, ser, |f| ValidatedF32(*f)),
            ArrayCell::F64(v) => serialize_array_with(v, ser, |f| ValidatedF64(*f)),
            // Custom formatting via collect_str wrappers.
            ArrayCell::Numeric(v) => serialize_array_with(v, ser, CollectStr),
            ArrayCell::Date(v) => serialize_array_with(v, ser, |d| CollectStr(format_date(d))),
            ArrayCell::Time(v) => serialize_array_with(v, ser, CollectStr),
            ArrayCell::TimeTz(v) => serialize_array_with(v, ser, CollectStr),
            ArrayCell::Timestamp(v) => {
                serialize_array_with(v, ser, |dt| CollectStr(format_timestamp(dt)))
            }
            ArrayCell::TimestampTz(v) => {
                serialize_array_with(v, ser, |dt| CollectStr(format_timestamptz(dt)))
            }
            ArrayCell::Uuid(v) => serialize_array_with(v, ser, CollectStr),
            ArrayCell::Bytes(v) => serialize_array_with(v, ser, |b| CollectStr(HexDisplay(b))),
        }
    }
}

/// Serialize a slice as a JSON array, wrapping each `Some` element via `wrap`.
///
/// Used for array variants needing custom serialization (dates, validated
/// floats, etc.).
fn serialize_array_with<'a, T: 'a, S, R>(
    items: &'a [Option<T>],
    ser: S,
    wrap: impl Fn(&'a T) -> R,
) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
    R: Serialize,
{
    let mut seq = ser.serialize_seq(Some(items.len()))?;
    for item in items {
        match item {
            Some(v) => seq.serialize_element(&wrap(v))?,
            None => seq.serialize_element(&None::<()>)?,
        }
    }
    seq.end()
}

/// Expands a dense partial tuple without cloning its present payloads.
fn expand_partial_row(
    schema: &ReplicatedTableSchema,
    row: TableRow,
    missing: &[usize],
) -> Result<TableRow> {
    let width = schema.column_schemas().len();
    if row.values().len().checked_add(missing.len()) != Some(width)
        || missing.last().is_some_and(|&index| index >= width)
        || missing.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(Error::UnsupportedLayout(
            "Partial row positions do not match the replicated layout".to_owned(),
        ));
    }
    let mut present = row.into_values().into_iter();
    let mut absent = missing.iter().copied().peekable();
    let mut values = Vec::with_capacity(width);
    for index in 0..width {
        if absent.peek() == Some(&index) {
            absent.next();
            values.push(Cell::Null);
        } else {
            // The validated width and ordered mask guarantee one present value.
            values.push(
                present
                    .next()
                    .expect("validated partial row has a value at every present position"),
            );
        }
    }
    let row = TableRow::new(values);
    Ok(row)
}

/// Returns the replicated positions a key-only old tuple omits under the
/// schema's replica identity, in replicated order.
pub(super) fn key_only_missing_columns(schema: &ReplicatedTableSchema) -> Vec<usize> {
    let mut identity = schema.identity_column_schemas().peekable();
    schema
        .column_schemas()
        .enumerate()
        .filter_map(|(index, column)| {
            if identity.peek().is_some_and(|key| key.ordinal_position == column.ordinal_position) {
                identity.next();
                None
            } else {
                Some(index)
            }
        })
        .collect()
}

/// Expands key-only deletes using the actual replica identity, including an
/// alternative unique index. Materialization queries never carry forward values
/// from deletes.
///
/// `key_only_missing` comes from [`key_only_missing_columns`] for `schema`, so
/// callers can build it once per table instead of once per event.
pub(super) fn normalize_delete_row<'a>(
    schema: &ReplicatedTableSchema,
    row: Option<OldTableRow>,
    key_only_missing: &'a [usize],
) -> Result<(TableRow, &'a [usize])> {
    let row =
        row.ok_or_else(|| Error::UnsupportedIdentity("Delete has no old tuple".to_owned()))?;
    match row {
        OldTableRow::Full(row) => {
            if row.values().len() != schema.column_schemas().len() {
                return Err(Error::UnsupportedLayout(
                    "Old row width does not match the replicated layout".to_owned(),
                ));
            }
            Ok((row, &[]))
        }
        OldTableRow::Key(row) => {
            Ok((expand_partial_row(schema, row, key_only_missing)?, key_only_missing))
        }
    }
}

/// Normalizes updates while preserving existing complete-row admission.
///
/// Partial rows require a supported, nondeferrable primary key with every key
/// column replicated. An old tuple is allowed when its key has the same wire
/// representation; no extra tombstone or event offset is introduced for a
/// changed key.
pub(super) fn normalize_update_row(
    schema: &ReplicatedTableSchema,
    row: UpdatedTableRow,
    old: Option<OldTableRow>,
) -> Result<(TableRow, Vec<usize>)> {
    match row {
        UpdatedTableRow::Full(row) => Ok((row, Vec::new())),
        UpdatedTableRow::Partial(row) => {
            crate::snowflake::schema::validate_primary_key_identity(schema)?;
            if row.total_columns() != schema.column_schemas().len() {
                return Err(Error::UnsupportedLayout(
                    "Partial row width does not match the replicated layout".to_owned(),
                ));
            }
            let (present, missing) = row.into_parts();
            let row = expand_partial_row(schema, present, &missing)?;
            if schema
                .column_schemas()
                .zip(row.values())
                .any(|(column, value)| column.primary_key() && matches!(value, Cell::Null))
            {
                return Err(Error::UnsupportedLayout(
                    "Every primary-key value must be present and nonnull".to_owned(),
                ));
            }
            if let Some(old) = old {
                let (old, _) =
                    normalize_delete_row(schema, Some(old), &key_only_missing_columns(schema))?;
                for ((column, before), after) in
                    schema.column_schemas().zip(old.values()).zip(row.values())
                {
                    if column.primary_key() {
                        let before = serde_json::to_vec(&CellSerializer(before))
                            .map_err(|error| Error::Encoding(error.to_string()))?;
                        let after = serde_json::to_vec(&CellSerializer(after))
                            .map_err(|error| Error::Encoding(error.to_string()))?;
                        if before != after {
                            return Err(Error::UnsupportedIdentity(
                                "Partial updates cannot change a primary-key value".to_owned(),
                            ));
                        }
                    }
                }
            }
            Ok((row, missing))
        }
    }
}

#[cfg(test)]
#[path = "encoding_test.rs"]
mod tests;
