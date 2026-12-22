//! ETL value and row data model.
//!
//! [`Cell::Json`] and [`ArrayCell::Json`] carry owned [`Json`] documents for
//! both Postgres `json` and `jsonb`. Use [`Json::write_compact`] to append a
//! document to a byte buffer, [`std::fmt::Display`] for text or
//! [`serde_json::to_writer`] to embed it in a JSON payload.

mod cell;
mod size;
mod table_row;

pub use cell::{ArrayCell, Cell};
pub use etl_json::Json;
pub use etl_postgres::{
    numeric::PgNumeric,
    time::{
        DATE_FORMAT, Date, PgTime, PgTimeTz, TIME_FORMAT, TIMESTAMP_FORMAT,
        TIMESTAMPTZ_FORMAT_HH_MM, Timestamp, format_date, format_timestamp, format_timestamptz,
    },
};
pub use size::SizeHint;
pub(crate) use size::owned_heap_size_hint;
pub use table_row::{OldTableRow, PartialTableRow, TableRow, UpdatedTableRow};
