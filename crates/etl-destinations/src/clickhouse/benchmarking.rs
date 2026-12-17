//! Benchmark-only entrypoints for ClickHouse hot paths.

use etl::{data::TableRow, error::EtlResult};
use etl_config::shared::ClickHouseEngine;

use crate::clickhouse::{
    core::copy_cdc_columns,
    encoding::{ClickHouseRow, ColumnEncoding, encode_row, ensure_finite_temporals},
};

/// Encodes copied rows into RowBinary and appends the bytes to `output`.
///
/// This is the per-row work of one table-copy INSERT statement: each row is
/// converted, encoded into a reused row buffer, and appended to the statement
/// body. `column_types` are the ClickHouse types of every column, the
/// trailing CDC columns included.
pub fn encode_copy_rows(
    table_rows: impl IntoIterator<Item = TableRow>,
    column_types: &[&str],
    engine: ClickHouseEngine,
    output: &mut Vec<u8>,
) -> EtlResult<()> {
    let column_encodings: Vec<ColumnEncoding> =
        column_types.iter().map(|type_name| ColumnEncoding::from_type_name(type_name)).collect();
    let mut row_buf = Vec::new();
    let mut scratch = String::new();

    let cdc = copy_cdc_columns(engine);
    for table_row in table_rows {
        ensure_finite_temporals(table_row.values())?;
        let row = ClickHouseRow { cells: table_row.into_values(), cdc };
        row_buf.clear();
        encode_row(&row, &column_encodings, &mut scratch, &mut row_buf)?;
        output.extend_from_slice(&row_buf);
    }

    Ok(())
}
