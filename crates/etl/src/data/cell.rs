use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use uuid::Uuid;

use crate::data::{Date, Json, PgNumeric, PgTime, PgTimeTz, Timestamp};

/// Represents a single database cell value with support for Postgres types.
///
/// [`Cell`] is the primary data container for individual values during ETL
/// processing. It represents the ergonomic Rust value shape passed to
/// destinations, not the source database schema type. The original Postgres
/// type remains available on the corresponding [`crate::schema::ColumnSchema`],
/// so values without specialized Rust semantics can be preserved as
/// [`Cell::String`] while destinations still know the source column type.
///
/// Temporal values preserve infinities and the distinct `24:00:00` time.
/// Finite dates and timestamps remain limited to chrono's calendar range.
/// Destinations must report values their encoding cannot preserve.
///
/// The enum is designed to make destination conversion efficient while
/// maintaining data fidelity.
#[derive(Debug, PartialEq, Clone)]
pub enum Cell {
    /// Represents a NULL database value
    Null,
    /// Boolean value (true/false)
    Bool(bool),
    /// Text or character data
    String(String),
    /// 16-bit signed integer
    I16(i16),
    /// 32-bit signed integer
    I32(i32),
    /// 32-bit unsigned integer
    U32(u32),
    /// 64-bit signed integer
    I64(i64),
    /// 32-bit floating point number
    F32(f32),
    /// 64-bit floating point number
    F64(f64),
    /// Postgres NUMERIC/DECIMAL type with arbitrary precision
    Numeric(PgNumeric),
    /// Date without time information.
    Date(Date<NaiveDate>),
    /// Time of day without time zone information.
    Time(PgTime),
    /// Time of day with a fixed UTC offset.
    TimeTz(PgTimeTz),
    /// Timestamp without time zone information.
    Timestamp(Timestamp<NaiveDateTime>),
    /// Timestamp with time zone information normalized to UTC.
    TimestampTz(Timestamp<DateTime<Utc>>),
    /// UUID (Universally Unique Identifier)
    Uuid(Uuid),
    /// Parsed [`crate::data::Json`] document. SQL NULL is [`Cell::Null`].
    /// JSON null is `Cell::Json(Json::default())`.
    Json(Json),
    /// Raw byte data
    Bytes(Vec<u8>),
    /// Array of values with nullable elements
    Array(ArrayCell),
}

impl Cell {
    /// Clears the cell value to its default state.
    pub fn clear(&mut self) {
        match self {
            Cell::Null => {}
            Cell::Bool(b) => *b = false,
            Cell::String(s) => s.clear(),
            Cell::I16(i) => *i = 0,
            Cell::I32(i) => *i = 0,
            Cell::I64(i) => *i = 0,
            Cell::F32(i) => *i = 0.,
            Cell::F64(i) => *i = 0.,
            Cell::Numeric(n) => *n = PgNumeric::default(),
            Cell::Date(t) => *t = Date::Value(NaiveDate::default()),
            Cell::Time(t) => *t = PgTime::default(),
            Cell::TimeTz(t) => *t = PgTimeTz::default(),
            Cell::Timestamp(t) => *t = Timestamp::Value(NaiveDateTime::default()),
            Cell::TimestampTz(t) => *t = Timestamp::Value(DateTime::<Utc>::default()),
            Cell::Uuid(u) => *u = Uuid::default(),
            Cell::Json(j) => *j = Json::default(),
            Cell::U32(u) => *u = 0,
            Cell::Bytes(b) => b.clear(),
            Cell::Array(vec) => {
                vec.clear();
            }
        }
    }
}

/// Represents array data from Postgres with nullable elements.
///
/// [`ArrayCell`] handles Postgres array types where individual elements can be
/// NULL. Each variant corresponds to a Postgres array type and maintains the
/// nullable nature of array elements as they exist in the source database.
///
/// Destinations that do not support NULL values within arrays are responsible
/// for rejecting them at write time.
#[derive(Debug, PartialEq, Clone)]
pub enum ArrayCell {
    /// Array of nullable boolean values
    Bool(Vec<Option<bool>>),
    /// Array of nullable string values
    String(Vec<Option<String>>),
    /// Array of nullable 16-bit integers
    I16(Vec<Option<i16>>),
    /// Array of nullable 32-bit integers
    I32(Vec<Option<i32>>),
    /// Array of nullable 32-bit unsigned integers
    U32(Vec<Option<u32>>),
    /// Array of nullable 64-bit integers
    I64(Vec<Option<i64>>),
    /// Array of nullable 32-bit floats
    F32(Vec<Option<f32>>),
    /// Array of nullable 64-bit floats
    F64(Vec<Option<f64>>),
    /// Array of nullable Postgres numeric values
    Numeric(Vec<Option<PgNumeric>>),
    /// Array of nullable dates.
    Date(Vec<Option<Date<NaiveDate>>>),
    /// Array of nullable times of day without time zone information.
    Time(Vec<Option<PgTime>>),
    /// Array of nullable times of day with fixed UTC offsets.
    TimeTz(Vec<Option<PgTimeTz>>),
    /// Array of nullable timestamps without time zone information.
    Timestamp(Vec<Option<Timestamp<NaiveDateTime>>>),
    /// Array of nullable timestamps with time zone information normalized to
    /// UTC.
    TimestampTz(Vec<Option<Timestamp<DateTime<Utc>>>>),
    /// Array of nullable UUIDs
    Uuid(Vec<Option<Uuid>>),
    /// Parsed [`crate::data::Json`] documents. A SQL NULL element is `None`.
    /// A JSON null element is `Some(Json::default())`.
    Json(Vec<Option<Json>>),
    /// Array of nullable byte arrays
    Bytes(Vec<Option<Vec<u8>>>),
}

impl ArrayCell {
    /// Clears all elements from the array while preserving the variant type.
    fn clear(&mut self) {
        match self {
            ArrayCell::Bool(vec) => vec.clear(),
            ArrayCell::String(vec) => vec.clear(),
            ArrayCell::I16(vec) => vec.clear(),
            ArrayCell::I32(vec) => vec.clear(),
            ArrayCell::U32(vec) => vec.clear(),
            ArrayCell::I64(vec) => vec.clear(),
            ArrayCell::F32(vec) => vec.clear(),
            ArrayCell::F64(vec) => vec.clear(),
            ArrayCell::Numeric(vec) => vec.clear(),
            ArrayCell::Date(vec) => vec.clear(),
            ArrayCell::Time(vec) => vec.clear(),
            ArrayCell::TimeTz(vec) => vec.clear(),
            ArrayCell::Timestamp(vec) => vec.clear(),
            ArrayCell::TimestampTz(vec) => vec.clear(),
            ArrayCell::Uuid(vec) => vec.clear(),
            ArrayCell::Json(vec) => vec.clear(),
            ArrayCell::Bytes(vec) => vec.clear(),
        }
    }
}
