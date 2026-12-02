use std::io::Read;

use etl::{
    data::{Cell, TableRow},
    schema::{ColumnSchema, TableId, Type},
};

use super::*;
use crate::snowflake::{
    Error,
    encoding::{CdcMeta, CdcOperation, serialize_row},
    test_utils::random_text,
};

fn table() -> TableId {
    TableId::new(7)
}

fn cols() -> [ColumnSchema; 2] {
    [
        ColumnSchema::new("id".into(), Type::INT4, -1, 1, true),
        ColumnSchema::new("payload".into(), Type::TEXT, -1, 2, true),
    ]
}

fn row(payload: String) -> TableRow {
    TableRow::new(vec![Cell::I32(1), Cell::String(payload)])
}

fn cdc() -> CdcMeta<'static> {
    CdcMeta::new(CdcOperation::Insert, "0")
}

fn limits(request_limit: usize) -> BatchLimits {
    BatchLimits { request_limit, small_row_limit: 1024, flush_interval: 512 }
}

fn serialized(payload: &str) -> Vec<u8> {
    let mut line = Vec::new();
    serialize_row(&mut line, &cols(), &row(payload.to_owned()), cdc()).unwrap();
    line
}

#[test]
fn compressible_row_fits_in_one_frame() {
    let payload = "a".repeat(100 * 1024);
    let frame =
        compress_row_frame(&limits(16 * 1024), table(), &cols(), &row(payload.clone()), cdc())
            .unwrap();

    assert!(frame.len() <= 16 * 1024);
    assert_eq!(zstd::decode_all(frame.as_slice()).unwrap(), serialized(&payload));
}

#[test]
fn incompressible_row_over_the_cap_is_rejected() {
    let payload = random_text(64 * 1024, 1);
    let limits = limits(16 * 1024);
    let error =
        compress_row_frame(&limits, table(), &cols(), &row(payload.clone()), cdc()).unwrap_err();

    let Error::RowTooLarge {
        table_id,
        operation,
        column_count,
        serialized_bytes,
        largest_column,
        compressed_lower_bound,
        request_limit,
    } = error
    else {
        panic!("expected RowTooLarge, got {error:?}");
    };
    assert_eq!(table_id, table());
    assert_eq!(operation, CdcOperation::Insert);
    assert_eq!(column_count, 2);
    assert_eq!(serialized_bytes, serialized(&payload).len());
    let largest = largest_column.unwrap();
    assert_eq!(largest.name, "payload");
    // The JSON string includes its quotes.
    assert_eq!(largest.serialized_bytes, payload.len() + 2);
    assert!(compressed_lower_bound > limits.request_limit);
    assert_eq!(request_limit, limits.request_limit);
}

#[test]
fn row_frame_accepts_the_exact_limit_and_rejects_one_byte_less() {
    let payload = random_text(64 * 1024, 3);
    let row = row(payload.clone());
    let frame = compress_row_frame(&limits(128 * 1024), table(), &cols(), &row, cdc()).unwrap();
    let frame_bytes = frame.len();

    let exact = compress_row_frame(&limits(frame_bytes), table(), &cols(), &row, cdc()).unwrap();
    assert_eq!(exact.as_slice(), frame.as_slice());
    assert_eq!(zstd::decode_all(exact.as_slice()).unwrap(), serialized(&payload));

    let error =
        compress_row_frame(&limits(frame_bytes - 1), table(), &cols(), &row, cdc()).unwrap_err();
    assert!(matches!(
        error,
        Error::RowTooLarge { compressed_lower_bound, request_limit, .. }
            if compressed_lower_bound == frame_bytes && request_limit == frame_bytes - 1
    ));
}

#[test]
fn row_frames_declare_the_fixed_window_regardless_of_row_size() {
    let payload = "a".repeat(4 * 1024);
    let frame =
        compress_row_frame(&limits(16 * 1024), table(), &cols(), &row(payload.clone()), cdc())
            .unwrap();

    // Inspect the declared window through the decoder's memory limit
    // rather than assuming the frame header layout: one bit below the
    // fixed window must be refused, the fixed window must decode.
    let mut decoder = zstd::stream::read::Decoder::new(frame.as_slice()).unwrap();
    decoder.window_log_max(ROW_FRAME_WINDOW_LOG - 1).unwrap();
    assert!(decoder.read_to_end(&mut Vec::new()).is_err());

    let mut decoder = zstd::stream::read::Decoder::new(frame.as_slice()).unwrap();
    decoder.window_log_max(ROW_FRAME_WINDOW_LOG).unwrap();
    let mut decoded = Vec::new();
    decoder.read_to_end(&mut decoded).unwrap();
    assert_eq!(decoded, serialized(&payload));
}

#[test]
fn row_frames_roundtrip_json_escaping_and_binary_beyond_the_default_window() {
    let cases = [
        (Type::JSONB, Cell::Json(serde_json::json!({"text": "\0".repeat(512 * 1024)}))),
        (Type::TEXT, Cell::String("\0".repeat(512 * 1024))),
        (Type::BYTEA, Cell::Bytes(vec![0xab; 3 * 1024 * 1024 / 2])),
    ];
    for (ty, cell) in cases {
        let cols = [ColumnSchema::new("payload".into(), ty, -1, 1, false)];
        let row = TableRow::new(vec![cell]);
        let mut line = Vec::new();
        serialize_row(&mut line, &cols, &row, cdc()).unwrap();
        // JSON nesting, escaping, or hex encoding alone push these rows
        // past level 3's default 2 MiB window.
        assert!(line.len() > 2 * 1024 * 1024);
        assert!(line.len() < 4 * 1024 * 1024);

        let frame =
            compress_row_frame(&BatchLimits::SNOWFLAKE, table(), &cols, &row, cdc()).unwrap();
        assert_eq!(zstd::decode_all(frame.as_slice()).unwrap(), line);
    }
}

#[test]
fn serialized_len_hint_is_a_lower_bound() {
    let text = row("hello world".repeat(100));
    let bytes = TableRow::new(vec![Cell::Bytes(vec![0xab; 500])]);
    let numbers = TableRow::new(vec![Cell::I64(1), Cell::Bool(true)]);

    assert!(serialized_len_hint(&text) <= serialized("hello world".repeat(100).as_str()).len());
    assert_eq!(serialized_len_hint(&text), 1100);
    assert_eq!(serialized_len_hint(&bytes), 1000);
    assert_eq!(serialized_len_hint(&numbers), 0);
}
