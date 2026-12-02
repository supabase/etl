use std::sync::Arc;

use chrono::{NaiveTime, Timelike};
use duckdb::{
    arrow::{
        array::{
            ArrayRef, BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array,
            Int16Array, Int32Array, Int64Array, StringArray, Time64MicrosecondArray,
            TimestampMicrosecondArray, UInt64Array,
            builder::{
                BooleanBuilder, Float32Builder, Float64Builder, Int16Builder, Int32Builder,
                Int64Builder, ListBuilder, PrimitiveBuilder, UInt64Builder,
            },
        },
        datatypes::{ArrowPrimitiveType, DataType, Field, Schema, TimeUnit as ArrowTimeUnit},
        record_batch::RecordBatch,
    },
    types::{TimeUnit, Value},
};
use etl::{
    data::{
        ArrayCell, Cell, Date, PgTime, TableRow, Timestamp, format_date, format_timestamp,
        format_timestamptz,
    },
    error::{ErrorKind, EtlResult, Retryability},
    etl_error,
    schema::{ColumnSchema, ReplicatedTableSchema, Type, is_array_type},
};
use pg_escape::quote_literal;

use crate::{
    ducklake::DUCKLAKE_COLUMN_NAME_MAPPING,
    retry::{ClassifiedError, classified_error},
};

/// Uppercase digits for DuckDB hex literals and CDC fingerprints.
const HEX_DIGITS: &[u8; 16] = b"0123456789ABCDEF";

/// Arrow errors come from encoding rows and fail the same way for the same
/// rows.
impl ClassifiedError for duckdb::arrow::error::ArrowError {
    fn retryability(&self) -> Retryability {
        Retryability::Permanent
    }
}

/// Prepared row payload reused across retry attempts.
pub(super) enum PreparedRows {
    Appender(Vec<Vec<Value>>),
    ArrowRecordBatch(RecordBatch),
    SqlLiterals(Vec<String>),
}

/// Converts table-copy rows into a retryable payload for DuckDB writes.
pub(super) fn prepare_copy_rows(
    replicated_table_schema: &ReplicatedTableSchema,
    table_rows: Vec<TableRow>,
) -> EtlResult<PreparedRows> {
    let list_limit = usize::try_from(i32::MAX).expect("Arrow's list offset limit fits in usize");
    prepare_copy_rows_with_list_limit(replicated_table_schema, table_rows, list_limit)
}

/// Prepares COPY rows with a maximum child offset for each Arrow list column.
fn prepare_copy_rows_with_list_limit(
    replicated_table_schema: &ReplicatedTableSchema,
    table_rows: Vec<TableRow>,
    list_limit: usize,
) -> EtlResult<PreparedRows> {
    let Some(column_kinds) = arrow_column_kinds(replicated_table_schema) else {
        return Ok(prepare_rows(table_rows));
    };

    let mut child_capacities = if column_kinds.iter().any(|kind| kind.is_list()) {
        vec![0; column_kinds.len()]
    } else {
        Vec::new()
    };
    if !copy_rows_match_arrow_kinds(&column_kinds, &table_rows, &mut child_capacities, list_limit) {
        return Ok(prepare_rows(table_rows));
    }

    Ok(PreparedRows::ArrowRecordBatch(copy_rows_to_arrow_record_batch(
        replicated_table_schema,
        column_kinds,
        &child_capacities,
        table_rows,
    )?))
}

/// Converts table rows into a retryable payload for DuckDB writes.
pub(super) fn prepare_rows(table_rows: Vec<TableRow>) -> PreparedRows {
    if table_rows.iter().any(|row| row.values().iter().any(cell_requires_sql_literals)) {
        return PreparedRows::SqlLiterals(
            table_rows.into_iter().map(table_row_to_sql_literal).collect(),
        );
    }

    PreparedRows::Appender(
        table_rows
            .into_iter()
            .map(|row| row.into_values().into_iter().map(cell_to_value).collect())
            .collect(),
    )
}

/// Arrow column shape used for COPY staging.
#[derive(Clone, Copy)]
enum ArrowColumnKind {
    Bool,
    I16,
    I32,
    I64,
    U64,
    F32,
    F64,
    Utf8,
    Date32,
    Time64Microsecond,
    TimestampMicrosecond,
    TimestampTzMicrosecond,
    Binary,
    BoolArray,
    I16Array,
    I32Array,
    I64Array,
    U64Array,
    F32Array,
    F64Array,
}

/// Returns a list type with nullable elements, matching Arrow's list builder.
fn list_data_type(child_type: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", child_type, true)))
}

impl ArrowColumnKind {
    /// Returns whether this kind needs a child capacity.
    fn is_list(self) -> bool {
        matches!(
            self,
            Self::BoolArray
                | Self::I16Array
                | Self::I32Array
                | Self::I64Array
                | Self::U64Array
                | Self::F32Array
                | Self::F64Array
        )
    }

    /// Returns the Arrow type represented by this column kind.
    fn data_type(self) -> DataType {
        match self {
            Self::Bool => DataType::Boolean,
            Self::I16 => DataType::Int16,
            Self::I32 => DataType::Int32,
            Self::I64 => DataType::Int64,
            Self::U64 => DataType::UInt64,
            Self::F32 => DataType::Float32,
            Self::F64 => DataType::Float64,
            Self::Utf8 => DataType::Utf8,
            Self::Date32 => DataType::Date32,
            Self::Time64Microsecond => DataType::Time64(ArrowTimeUnit::Microsecond),
            Self::TimestampMicrosecond => DataType::Timestamp(ArrowTimeUnit::Microsecond, None),
            Self::TimestampTzMicrosecond => {
                DataType::Timestamp(ArrowTimeUnit::Microsecond, Some("+00:00".into()))
            }
            Self::Binary => DataType::Binary,
            Self::BoolArray => list_data_type(DataType::Boolean),
            Self::I16Array => list_data_type(DataType::Int16),
            Self::I32Array => list_data_type(DataType::Int32),
            Self::I64Array => list_data_type(DataType::Int64),
            Self::U64Array => list_data_type(DataType::UInt64),
            Self::F32Array => list_data_type(DataType::Float32),
            Self::F64Array => list_data_type(DataType::Float64),
        }
    }
}

/// Reserves the validated parent and child counts for a numeric list.
fn primitive_list<T: ArrowPrimitiveType>(
    capacity: usize,
    child_capacity: usize,
) -> ListBuilder<PrimitiveBuilder<T>> {
    ListBuilder::with_capacity(PrimitiveBuilder::with_capacity(child_capacity), capacity)
}

/// Mutable Arrow column data accumulated from copied rows.
enum ArrowColumnValues {
    Bool(Vec<Option<bool>>),
    I16(Vec<Option<i16>>),
    I32(Vec<Option<i32>>),
    I64(Vec<Option<i64>>),
    U64(Vec<Option<u64>>),
    F32(Vec<Option<f32>>),
    F64(Vec<Option<f64>>),
    Utf8(Vec<Option<String>>),
    Date32(Vec<Option<i32>>),
    Time64Microsecond(Vec<Option<i64>>),
    TimestampMicrosecond(Vec<Option<i64>>),
    TimestampTzMicrosecond(Vec<Option<i64>>),
    Binary(Vec<Option<Vec<u8>>>),
    BoolArray(ListBuilder<BooleanBuilder>),
    I16Array(ListBuilder<Int16Builder>),
    I32Array(ListBuilder<Int32Builder>),
    I64Array(ListBuilder<Int64Builder>),
    U64Array(ListBuilder<UInt64Builder>),
    F32Array(ListBuilder<Float32Builder>),
    F64Array(ListBuilder<Float64Builder>),
}

impl ArrowColumnValues {
    /// Creates an empty column value accumulator for one Arrow kind.
    fn with_capacity(kind: ArrowColumnKind, capacity: usize, child_capacity: usize) -> Self {
        match kind {
            ArrowColumnKind::Bool => Self::Bool(Vec::with_capacity(capacity)),
            ArrowColumnKind::I16 => Self::I16(Vec::with_capacity(capacity)),
            ArrowColumnKind::I32 => Self::I32(Vec::with_capacity(capacity)),
            ArrowColumnKind::I64 => Self::I64(Vec::with_capacity(capacity)),
            ArrowColumnKind::U64 => Self::U64(Vec::with_capacity(capacity)),
            ArrowColumnKind::F32 => Self::F32(Vec::with_capacity(capacity)),
            ArrowColumnKind::F64 => Self::F64(Vec::with_capacity(capacity)),
            ArrowColumnKind::Utf8 => Self::Utf8(Vec::with_capacity(capacity)),
            ArrowColumnKind::Date32 => Self::Date32(Vec::with_capacity(capacity)),
            ArrowColumnKind::Time64Microsecond => {
                Self::Time64Microsecond(Vec::with_capacity(capacity))
            }
            ArrowColumnKind::TimestampMicrosecond => {
                Self::TimestampMicrosecond(Vec::with_capacity(capacity))
            }
            ArrowColumnKind::TimestampTzMicrosecond => {
                Self::TimestampTzMicrosecond(Vec::with_capacity(capacity))
            }
            ArrowColumnKind::Binary => Self::Binary(Vec::with_capacity(capacity)),
            ArrowColumnKind::BoolArray => Self::BoolArray(ListBuilder::with_capacity(
                BooleanBuilder::with_capacity(child_capacity),
                capacity,
            )),
            ArrowColumnKind::I16Array => Self::I16Array(primitive_list(capacity, child_capacity)),
            ArrowColumnKind::I32Array => Self::I32Array(primitive_list(capacity, child_capacity)),
            ArrowColumnKind::I64Array => Self::I64Array(primitive_list(capacity, child_capacity)),
            ArrowColumnKind::U64Array => Self::U64Array(primitive_list(capacity, child_capacity)),
            ArrowColumnKind::F32Array => Self::F32Array(primitive_list(capacity, child_capacity)),
            ArrowColumnKind::F64Array => Self::F64Array(primitive_list(capacity, child_capacity)),
        }
    }

    /// Pushes one cell into the accumulator.
    fn push_cell(&mut self, column_name: &str, cell: Cell) -> EtlResult<()> {
        match (self, cell) {
            (Self::Bool(values), Cell::Null) => values.push(None),
            (Self::Bool(values), Cell::Bool(value)) => values.push(Some(value)),
            (Self::I16(values), Cell::Null) => values.push(None),
            (Self::I16(values), Cell::I16(value)) => values.push(Some(value)),
            (Self::I32(values), Cell::Null) => values.push(None),
            (Self::I32(values), Cell::I32(value)) => values.push(Some(value)),
            (Self::I64(values), Cell::Null) => values.push(None),
            (Self::I64(values), Cell::I64(value)) => values.push(Some(value)),
            (Self::U64(values), Cell::Null) => values.push(None),
            (Self::U64(values), Cell::U32(value)) => values.push(Some(u64::from(value))),
            (Self::F32(values), Cell::Null) => values.push(None),
            (Self::F32(values), Cell::F32(value)) => values.push(Some(value)),
            (Self::F64(values), Cell::Null) => values.push(None),
            (Self::F64(values), Cell::F64(value)) => values.push(Some(value)),
            (Self::Utf8(values), Cell::Null) => values.push(None),
            (Self::Utf8(values), Cell::String(value)) => values.push(Some(value)),
            (Self::Utf8(values), Cell::Numeric(value)) => values.push(Some(value.to_string())),
            (Self::Utf8(values), Cell::TimeTz(value)) => values.push(Some(value.to_string())),
            (Self::Utf8(values), Cell::Uuid(value)) => values.push(Some(value.to_string())),
            (Self::Utf8(values), Cell::Json(value)) => values.push(Some(value.to_string())),
            (Self::Date32(values), Cell::Null) => values.push(None),
            (Self::Date32(values), Cell::Date(Date::Value(value))) => {
                values.push(Some(value.to_epoch_days()));
            }
            (Self::Time64Microsecond(values), Cell::Null) => values.push(None),
            (Self::Time64Microsecond(values), Cell::Time(PgTime::Value(value))) => {
                values.push(Some(time_micros_since_midnight(value)));
            }
            (Self::TimestampMicrosecond(values), Cell::Null) => values.push(None),
            (Self::TimestampMicrosecond(values), Cell::Timestamp(Timestamp::Value(value))) => {
                values.push(Some(value.and_utc().timestamp_micros()));
            }
            (Self::TimestampTzMicrosecond(values), Cell::Null) => values.push(None),
            (Self::TimestampTzMicrosecond(values), Cell::TimestampTz(Timestamp::Value(value))) => {
                values.push(Some(value.timestamp_micros()));
            }
            (Self::Binary(values), Cell::Null) => values.push(None),
            (Self::Binary(values), Cell::Bytes(value)) => values.push(Some(value)),
            (Self::BoolArray(builder), Cell::Null) => builder.append_null(),
            (Self::BoolArray(builder), Cell::Array(ArrayCell::Bool(array))) => {
                // BooleanBuilder::extend builds a temporary array for every
                // list.
                let values = builder.values();
                for value in array {
                    values.append_option(value);
                }
                builder.append(true);
            }
            (Self::I16Array(builder), Cell::Null) => builder.append_null(),
            (Self::I16Array(builder), Cell::Array(ArrayCell::I16(array))) => {
                builder.values().extend_from_iter_option(array);
                builder.append(true);
            }
            (Self::I32Array(builder), Cell::Null) => builder.append_null(),
            (Self::I32Array(builder), Cell::Array(ArrayCell::I32(array))) => {
                builder.values().extend_from_iter_option(array);
                builder.append(true);
            }
            (Self::I64Array(builder), Cell::Null) => builder.append_null(),
            (Self::I64Array(builder), Cell::Array(ArrayCell::I64(array))) => {
                builder.values().extend_from_iter_option(array);
                builder.append(true);
            }
            (Self::U64Array(builder), Cell::Null) => builder.append_null(),
            (Self::U64Array(builder), Cell::Array(ArrayCell::U32(array))) => {
                builder
                    .values()
                    .extend_from_iter_option(array.into_iter().map(|value| value.map(u64::from)));
                builder.append(true);
            }
            (Self::F32Array(builder), Cell::Null) => builder.append_null(),
            (Self::F32Array(builder), Cell::Array(ArrayCell::F32(array))) => {
                builder.values().extend_from_iter_option(array);
                builder.append(true);
            }
            (Self::F64Array(builder), Cell::Null) => builder.append_null(),
            (Self::F64Array(builder), Cell::Array(ArrayCell::F64(array))) => {
                builder.values().extend_from_iter_option(array);
                builder.append(true);
            }
            _ => {
                return Err(etl_error!(
                    ErrorKind::ConversionError,
                    "DuckLake Arrow copy conversion failed",
                    format!("Column '{column_name}' has a value incompatible with its Arrow kind")
                ));
            }
        }
        Ok(())
    }

    /// Converts the accumulated data into an Arrow array.
    fn into_array(self) -> ArrayRef {
        match self {
            Self::Bool(values) => Arc::new(BooleanArray::from(values)),
            Self::I16(values) => Arc::new(Int16Array::from(values)),
            Self::I32(values) => Arc::new(Int32Array::from(values)),
            Self::I64(values) => Arc::new(Int64Array::from(values)),
            Self::U64(values) => Arc::new(UInt64Array::from(values)),
            Self::F32(values) => Arc::new(Float32Array::from(values)),
            Self::F64(values) => Arc::new(Float64Array::from(values)),
            Self::Utf8(values) => Arc::new(StringArray::from(values)),
            Self::Date32(values) => Arc::new(Date32Array::from(values)),
            Self::Time64Microsecond(values) => Arc::new(Time64MicrosecondArray::from(values)),
            Self::TimestampMicrosecond(values) => Arc::new(TimestampMicrosecondArray::from(values)),
            Self::TimestampTzMicrosecond(values) => {
                Arc::new(TimestampMicrosecondArray::from(values).with_timezone_utc())
            }
            Self::Binary(values) => {
                let values: Vec<Option<&[u8]>> = values.iter().map(Option::as_deref).collect();
                Arc::new(BinaryArray::from_opt_vec(values))
            }
            Self::BoolArray(mut builder) => Arc::new(builder.finish()),
            Self::I16Array(mut builder) => Arc::new(builder.finish()),
            Self::I32Array(mut builder) => Arc::new(builder.finish()),
            Self::I64Array(mut builder) => Arc::new(builder.finish()),
            Self::U64Array(mut builder) => Arc::new(builder.finish()),
            Self::F32Array(mut builder) => Arc::new(builder.finish()),
            Self::F64Array(mut builder) => Arc::new(builder.finish()),
        }
    }
}

/// Returns Arrow column kinds for schemas that can use Arrow COPY staging.
fn arrow_column_kinds(
    replicated_table_schema: &ReplicatedTableSchema,
) -> Option<Vec<ArrowColumnKind>> {
    replicated_table_schema.column_schemas().map(arrow_column_kind).collect()
}

/// Returns the Arrow column kind for one replicated column.
fn arrow_column_kind(column_schema: &ColumnSchema) -> Option<ArrowColumnKind> {
    if is_array_type(&column_schema.typ) {
        return match column_schema.typ {
            Type::BOOL_ARRAY => Some(ArrowColumnKind::BoolArray),
            Type::INT2_ARRAY => Some(ArrowColumnKind::I16Array),
            Type::INT4_ARRAY => Some(ArrowColumnKind::I32Array),
            Type::INT8_ARRAY => Some(ArrowColumnKind::I64Array),
            Type::OID_ARRAY => Some(ArrowColumnKind::U64Array),
            Type::FLOAT4_ARRAY => Some(ArrowColumnKind::F32Array),
            Type::FLOAT8_ARRAY => Some(ArrowColumnKind::F64Array),
            _ => None,
        };
    }

    match &column_schema.typ {
        &Type::BOOL => Some(ArrowColumnKind::Bool),
        &Type::INT2 => Some(ArrowColumnKind::I16),
        &Type::INT4 => Some(ArrowColumnKind::I32),
        &Type::INT8 => Some(ArrowColumnKind::I64),
        &Type::OID => Some(ArrowColumnKind::U64),
        &Type::FLOAT4 => Some(ArrowColumnKind::F32),
        &Type::FLOAT8 => Some(ArrowColumnKind::F64),
        &Type::DATE => Some(ArrowColumnKind::Date32),
        &Type::TIME => Some(ArrowColumnKind::Time64Microsecond),
        &Type::TIMESTAMP => Some(ArrowColumnKind::TimestampMicrosecond),
        &Type::TIMESTAMPTZ => Some(ArrowColumnKind::TimestampTzMicrosecond),
        &Type::BYTEA => Some(ArrowColumnKind::Binary),
        &Type::UUID | &Type::JSON | &Type::JSONB => None,
        _ => Some(ArrowColumnKind::Utf8),
    }
}

/// Returns the child count for a compatible, non-NULL list cell.
fn list_child_count(cell: &Cell, kind: ArrowColumnKind) -> Option<usize> {
    match (kind, cell) {
        (ArrowColumnKind::BoolArray, Cell::Array(ArrayCell::Bool(values))) => Some(values.len()),
        (ArrowColumnKind::I16Array, Cell::Array(ArrayCell::I16(values))) => Some(values.len()),
        (ArrowColumnKind::I32Array, Cell::Array(ArrayCell::I32(values))) => Some(values.len()),
        (ArrowColumnKind::I64Array, Cell::Array(ArrayCell::I64(values))) => Some(values.len()),
        (ArrowColumnKind::U64Array, Cell::Array(ArrayCell::U32(values))) => Some(values.len()),
        (ArrowColumnKind::F32Array, Cell::Array(ArrayCell::F32(values))) => Some(values.len()),
        (ArrowColumnKind::F64Array, Cell::Array(ArrayCell::F64(values))) => Some(values.len()),
        _ => None,
    }
}

/// Returns whether all copied rows can be represented by the Arrow kinds.
///
/// # Panics
///
/// In debug builds, panics unless `child_capacities` has one entry per column
/// for a schema with lists and is empty otherwise.
fn copy_rows_match_arrow_kinds(
    column_kinds: &[ArrowColumnKind],
    table_rows: &[TableRow],
    child_capacities: &mut [usize],
    list_limit: usize,
) -> bool {
    debug_assert_eq!(
        child_capacities.len(),
        if column_kinds.iter().any(|kind| kind.is_list()) { column_kinds.len() } else { 0 },
        "Arrow copy child capacities must match the column kinds"
    );

    table_rows.iter().all(|row| {
        if row.values().len() != column_kinds.len() {
            return false;
        }

        let mut cells = row.values().iter().zip(column_kinds);
        if child_capacities.is_empty() {
            return cells.all(|(cell, kind)| cell_matches_arrow_kind(cell, *kind));
        }

        cells.zip(child_capacities.iter_mut()).all(|((cell, kind), capacity)| {
            let Some(child_count) = list_child_count(cell, *kind) else {
                return cell_matches_arrow_kind(cell, *kind);
            };

            // Child lengths never decrease, so every prefix of a validated list
            // fits the signed 32-bit offset range used by ListBuilder.
            let Some(total) = capacity.checked_add(child_count) else {
                return false;
            };
            *capacity = total;
            total <= list_limit
        })
    })
}

/// Returns whether one cell can be pushed into an Arrow column kind.
fn cell_matches_arrow_kind(cell: &Cell, kind: ArrowColumnKind) -> bool {
    if matches!(cell, Cell::Null) {
        return true;
    }

    matches!(
        (kind, cell),
        (ArrowColumnKind::Bool, Cell::Bool(_))
            | (ArrowColumnKind::I16, Cell::I16(_))
            | (ArrowColumnKind::I32, Cell::I32(_))
            | (ArrowColumnKind::I64, Cell::I64(_))
            | (ArrowColumnKind::U64, Cell::U32(_))
            | (ArrowColumnKind::F32, Cell::F32(_))
            | (ArrowColumnKind::F64, Cell::F64(_))
            | (
                ArrowColumnKind::Utf8,
                Cell::String(_)
                    | Cell::Numeric(_)
                    | Cell::TimeTz(_)
                    | Cell::Uuid(_)
                    | Cell::Json(_)
            )
            | (ArrowColumnKind::Date32, Cell::Date(Date::Value(_)))
            | (ArrowColumnKind::Time64Microsecond, Cell::Time(PgTime::Value(_)))
            | (ArrowColumnKind::TimestampMicrosecond, Cell::Timestamp(Timestamp::Value(_)))
            | (ArrowColumnKind::TimestampTzMicrosecond, Cell::TimestampTz(Timestamp::Value(_)))
            | (ArrowColumnKind::Binary, Cell::Bytes(_))
    )
}

/// Converts rows into a DuckDB-compatible Arrow record batch.
fn copy_rows_to_arrow_record_batch(
    replicated_table_schema: &ReplicatedTableSchema,
    column_kinds: Vec<ArrowColumnKind>,
    child_capacities: &[usize],
    table_rows: Vec<TableRow>,
) -> EtlResult<RecordBatch> {
    let row_count = table_rows.len();
    let column_schemas = replicated_table_schema.column_schemas().collect::<Vec<_>>();
    let fields = column_schemas
        .iter()
        .zip(column_kinds.iter())
        .map(|(column_schema, kind)| {
            Field::new(
                DUCKLAKE_COLUMN_NAME_MAPPING.map_name(&column_schema.name),
                kind.data_type(),
                column_schema.nullable,
            )
        })
        .collect::<Vec<_>>();
    let mut column_values = column_kinds
        .iter()
        .copied()
        .enumerate()
        .map(|(index, kind)| {
            let child_capacity = child_capacities.get(index).copied().unwrap_or_default();
            ArrowColumnValues::with_capacity(kind, row_count, child_capacity)
        })
        .collect::<Vec<_>>();

    for row in table_rows {
        for ((column_value, field), cell) in
            column_values.iter_mut().zip(fields.iter()).zip(row.into_values())
        {
            column_value.push_cell(field.name(), cell)?;
        }
    }

    let arrays = column_values.into_iter().map(ArrowColumnValues::into_array).collect::<Vec<_>>();

    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|error| {
        classified_error(ErrorKind::ConversionError, "DuckLake Arrow copy conversion failed", error)
    })
}

/// Converts a time to DuckDB's microseconds-since-midnight representation.
fn time_micros_since_midnight(value: NaiveTime) -> i64 {
    i64::from(value.num_seconds_from_midnight()) * 1_000_000 + i64::from(value.nanosecond() / 1_000)
}

/// Serializes a borrowed row into a SQL `VALUES (...)` tuple.
pub(super) fn table_row_to_sql_literal_ref(row: &TableRow) -> String {
    format!("({})", row.values().iter().map(cell_to_sql_literal_ref).collect::<Vec<_>>().join(", "))
}

/// Serializes a borrowed cell into a DuckDB SQL literal expression.
pub(super) fn cell_to_sql_literal_ref(cell: &Cell) -> String {
    cell_to_sql_literal(cell.clone())
}

/// Returns whether a cell must bypass the DuckDB appender path.
fn cell_requires_sql_literals(cell: &Cell) -> bool {
    matches!(
        cell,
        Cell::Array(_)
            | Cell::Date(Date::PosInfinity | Date::NegInfinity)
            | Cell::Time(PgTime::EndOfDay)
            | Cell::Timestamp(Timestamp::PosInfinity | Timestamp::NegInfinity)
            | Cell::TimestampTz(Timestamp::PosInfinity | Timestamp::NegInfinity)
    )
}

/// Serializes a row into a SQL `VALUES (...)` tuple.
fn table_row_to_sql_literal(row: TableRow) -> String {
    table_row_to_sql_literal_ref(&row)
}

/// Converts a [`Cell`] into a DuckDB SQL literal expression.
fn cell_to_sql_literal(cell: Cell) -> String {
    match cell {
        Cell::Null => "NULL".to_owned(),
        Cell::Bool(b) => {
            if b {
                "TRUE".to_owned()
            } else {
                "FALSE".to_owned()
            }
        }
        Cell::String(s) => quote_literal(&s),
        Cell::I16(i) => i.to_string(),
        Cell::I32(i) => i.to_string(),
        Cell::U32(u) => u.to_string(),
        Cell::I64(i) => i.to_string(),
        Cell::F32(f) => float_literal(f64::from(f), false),
        Cell::F64(f) => float_literal(f, true),
        Cell::Numeric(n) => quote_literal(&n.to_string()),
        Cell::Date(d) => format!("DATE '{}'", format_date(&d)),
        Cell::Time(t) => format!("TIME '{t}'"),
        Cell::TimeTz(t) => quote_literal(&t.to_string()),
        Cell::Timestamp(dt) => {
            format!("TIMESTAMP '{}'", format_timestamp(&dt))
        }
        Cell::TimestampTz(dt) => {
            format!("TIMESTAMPTZ '{}'", format_timestamptz(&dt))
        }
        Cell::Uuid(u) => format!("CAST({} AS UUID)", quote_literal(&u.to_string())),
        Cell::Json(j) => format!("CAST({} AS JSON)", quote_literal(&j.to_string())),
        Cell::Bytes(b) => format!("from_hex('{}')", encode_hex(&b)),
        Cell::Array(arr) => array_cell_to_sql_literal(arr),
    }
}

/// Converts an [`ArrayCell`] into a DuckDB list literal expression.
fn array_cell_to_sql_literal(arr: ArrayCell) -> String {
    let values: Vec<String> = match arr {
        ArrayCell::Bool(v) => v
            .into_iter()
            .map(|o| {
                o.map_or_else(
                    || "NULL".to_owned(),
                    |value| if value { "TRUE" } else { "FALSE" }.to_owned(),
                )
            })
            .collect(),
        ArrayCell::String(v) => v
            .into_iter()
            .map(|o| o.map_or_else(|| "NULL".to_owned(), |value| quote_literal(&value)))
            .collect(),
        ArrayCell::I16(v) => v
            .into_iter()
            .map(|o| o.map_or_else(|| "NULL".to_owned(), |value| value.to_string()))
            .collect(),
        ArrayCell::I32(v) => v
            .into_iter()
            .map(|o| o.map_or_else(|| "NULL".to_owned(), |value| value.to_string()))
            .collect(),
        ArrayCell::U32(v) => v
            .into_iter()
            .map(|o| o.map_or_else(|| "NULL".to_owned(), |value| value.to_string()))
            .collect(),
        ArrayCell::I64(v) => v
            .into_iter()
            .map(|o| o.map_or_else(|| "NULL".to_owned(), |value| value.to_string()))
            .collect(),
        ArrayCell::F32(v) => v
            .into_iter()
            .map(|o| {
                o.map_or_else(|| "NULL".to_owned(), |value| float_literal(f64::from(value), false))
            })
            .collect(),
        ArrayCell::F64(v) => v
            .into_iter()
            .map(|o| o.map_or_else(|| "NULL".to_owned(), |value| float_literal(value, true)))
            .collect(),
        ArrayCell::Numeric(v) => v
            .into_iter()
            .map(|o| o.map_or_else(|| "NULL".to_owned(), |value| quote_literal(&value.to_string())))
            .collect(),
        ArrayCell::Date(v) => v
            .into_iter()
            .map(|o| {
                o.map_or_else(
                    || "NULL".to_owned(),
                    |value| format!("DATE '{}'", format_date(&value)),
                )
            })
            .collect(),
        ArrayCell::Time(v) => v
            .into_iter()
            .map(|o| o.map_or_else(|| "NULL".to_owned(), |value| format!("TIME '{value}'")))
            .collect(),
        ArrayCell::TimeTz(v) => v
            .into_iter()
            .map(|o| o.map_or_else(|| "NULL".to_owned(), |value| quote_literal(&value.to_string())))
            .collect(),
        ArrayCell::Timestamp(v) => v
            .into_iter()
            .map(|o| {
                o.map_or_else(
                    || "NULL".to_owned(),
                    |value| format!("TIMESTAMP '{}'", format_timestamp(&value)),
                )
            })
            .collect(),
        ArrayCell::TimestampTz(v) => v
            .into_iter()
            .map(|o| {
                o.map_or_else(
                    || "NULL".to_owned(),
                    |value| format!("TIMESTAMPTZ '{}'", format_timestamptz(&value)),
                )
            })
            .collect(),
        ArrayCell::Uuid(v) => v
            .into_iter()
            .map(|o| {
                o.map_or_else(
                    || "NULL".to_owned(),
                    |value| format!("CAST({} AS UUID)", quote_literal(&value.to_string())),
                )
            })
            .collect(),
        ArrayCell::Json(v) => v
            .into_iter()
            .map(|o| {
                o.map_or_else(
                    || "NULL".to_owned(),
                    |value| format!("CAST({} AS JSON)", quote_literal(&value.to_string())),
                )
            })
            .collect(),
        ArrayCell::Bytes(v) => v
            .into_iter()
            .map(|o| {
                o.map_or_else(
                    || "NULL".to_owned(),
                    |value| format!("from_hex('{}')", encode_hex(&value)),
                )
            })
            .collect(),
    };

    format!("[{}]", values.join(", "))
}

/// Returns a DuckDB SQL literal for a floating-point value.
///
/// DuckDB types a bare numeric literal by its text: a plain decimal becomes
/// DECIMAL, which rounds again on the way to the float column, `-0` becomes
/// integer zero, and a list literal takes a DECIMAL type from its elements
/// that later elements may not fit. Casting the shortest round-trip text
/// parses it directly as the target type, so the stored value keeps its bits.
/// `FLOAT` values arrive widened to `f64`, which represents them exactly.
fn float_literal(value: f64, is_double: bool) -> String {
    let sql_type = if is_double { "DOUBLE" } else { "FLOAT" };
    if value.is_nan() {
        format!("CAST('NaN' AS {sql_type})")
    } else if value.is_infinite() {
        let sign = if value.is_sign_negative() { "-" } else { "" };
        format!("CAST('{sign}Infinity' AS {sql_type})")
    } else {
        format!("CAST('{value:e}' AS {sql_type})")
    }
}

/// Encodes bytes as uppercase hexadecimal for DuckDB's `from_hex`.
fn encode_hex(bytes: &[u8]) -> String {
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for &byte in bytes {
        encoded.push(char::from(HEX_DIGITS[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX_DIGITS[usize::from(byte & 0x0f)]));
    }

    encoded
}

/// Converts a [`Cell`] to a [`duckdb::types::Value`] for use with parameterized
/// INSERT statements.
fn cell_to_value(cell: Cell) -> Value {
    match cell {
        Cell::Null => Value::Null,
        Cell::Bool(b) => Value::Boolean(b),
        Cell::String(s) => Value::Text(s),
        Cell::I16(i) => Value::SmallInt(i),
        Cell::I32(i) => Value::Int(i),
        Cell::U32(u) => Value::UInt(u),
        Cell::I64(i) => Value::BigInt(i),
        Cell::F32(f) => Value::Float(f),
        Cell::F64(f) => Value::Double(f),
        // NUMERIC stored as VARCHAR to avoid precision loss.
        Cell::Numeric(n) => Value::Text(n.to_string()),
        Cell::Date(Date::Value(d)) => Value::Date32(d.to_epoch_days()),
        Cell::Time(PgTime::Value(t)) => {
            Value::Time64(TimeUnit::Microsecond, time_micros_since_midnight(t))
        }
        Cell::TimeTz(t) => Value::Text(t.to_string()),
        Cell::Timestamp(Timestamp::Value(dt)) => {
            Value::Timestamp(TimeUnit::Microsecond, dt.and_utc().timestamp_micros())
        }
        Cell::TimestampTz(Timestamp::Value(dt)) => {
            Value::Timestamp(TimeUnit::Microsecond, dt.timestamp_micros())
        }
        Cell::Date(value) => Value::Text(format_date(&value).to_string()),
        Cell::Time(value) => Value::Text(value.to_string()),
        Cell::Timestamp(value) => Value::Text(format_timestamp(&value).to_string()),
        Cell::TimestampTz(value) => Value::Text(format_timestamptz(&value).to_string()),
        // UUID stored as text; DuckDB casts VARCHAR → UUID automatically.
        Cell::Uuid(u) => Value::Text(u.to_string()),
        // JSON serialised as text.
        Cell::Json(j) => Value::Text(j.to_string()),
        Cell::Bytes(b) => Value::Blob(b),
        Cell::Array(arr) => array_cell_to_value(arr),
    }
}

/// Converts an [`ArrayCell`] (with nullable elements) to a `Value::List`.
fn array_cell_to_value(arr: ArrayCell) -> Value {
    let values = match arr {
        ArrayCell::Bool(v) => {
            v.into_iter().map(|o| o.map_or(Value::Null, Value::Boolean)).collect()
        }
        ArrayCell::String(v) => v.into_iter().map(|o| o.map_or(Value::Null, Value::Text)).collect(),
        ArrayCell::I16(v) => {
            v.into_iter().map(|o| o.map_or(Value::Null, Value::SmallInt)).collect()
        }
        ArrayCell::I32(v) => v.into_iter().map(|o| o.map_or(Value::Null, Value::Int)).collect(),
        ArrayCell::U32(v) => v.into_iter().map(|o| o.map_or(Value::Null, Value::UInt)).collect(),
        ArrayCell::I64(v) => v.into_iter().map(|o| o.map_or(Value::Null, Value::BigInt)).collect(),
        ArrayCell::F32(v) => v.into_iter().map(|o| o.map_or(Value::Null, Value::Float)).collect(),
        ArrayCell::F64(v) => v.into_iter().map(|o| o.map_or(Value::Null, Value::Double)).collect(),
        ArrayCell::Numeric(v) => {
            v.into_iter().map(|o| o.map_or(Value::Null, |n| Value::Text(n.to_string()))).collect()
        }
        ArrayCell::Date(v) => {
            v.into_iter().map(|value| cell_to_value(value.map_or(Cell::Null, Cell::Date))).collect()
        }
        ArrayCell::Time(v) => {
            v.into_iter().map(|value| cell_to_value(value.map_or(Cell::Null, Cell::Time))).collect()
        }
        ArrayCell::TimeTz(v) => v
            .into_iter()
            .map(|value| cell_to_value(value.map_or(Cell::Null, Cell::TimeTz)))
            .collect(),
        ArrayCell::Timestamp(v) => v
            .into_iter()
            .map(|value| cell_to_value(value.map_or(Cell::Null, Cell::Timestamp)))
            .collect(),
        ArrayCell::TimestampTz(v) => v
            .into_iter()
            .map(|value| cell_to_value(value.map_or(Cell::Null, Cell::TimestampTz)))
            .collect(),
        ArrayCell::Uuid(v) => {
            v.into_iter().map(|o| o.map_or(Value::Null, |u| Value::Text(u.to_string()))).collect()
        }
        ArrayCell::Json(v) => {
            v.into_iter().map(|o| o.map_or(Value::Null, |j| Value::Text(j.to_string()))).collect()
        }
        ArrayCell::Bytes(v) => v.into_iter().map(|o| o.map_or(Value::Null, Value::Blob)).collect(),
    };
    Value::List(values)
}

#[cfg(test)]
#[path = "encoding_test.rs"]
pub(super) mod tests;
