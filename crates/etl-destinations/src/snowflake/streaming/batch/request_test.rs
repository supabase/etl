use super::*;
use crate::snowflake::Error;

fn limits() -> BatchLimits {
    BatchLimits { request_limit: 64 * 1024, small_row_limit: 1024, flush_interval: 128 }
}

fn offset(ordinal: u64) -> OffsetToken {
    format!("{:016x}/{:016x}", 1u64, ordinal).parse().unwrap()
}

fn frame(line: &[u8]) -> Vec<u8> {
    zstd::stream::encode_all(line, 3).unwrap()
}

#[test]
fn flush_is_due_once_a_flush_interval_of_input_is_pending() {
    let mut request = OpenRequest::new(limits());
    request.write_small(&[b'a'; 100], &offset(1)).unwrap();

    assert!(!request.flush_if_due(20).unwrap());
    assert!(request.flush_if_due(28).unwrap());
    // A flush emits the pending block, so the body now has real bytes.
    let flushed_len = request.len();
    assert!(flushed_len > 0);

    request.write_small(&[b'b'; 10], &offset(2)).unwrap();
    assert!(!request.flush_if_due(10).unwrap());
    assert_eq!(request.len(), flushed_len);
}

#[test]
fn frames_append_after_the_stream_frame_is_closed_and_rows_stay_in_order() {
    let mut request = OpenRequest::new(limits());
    request.write_small(b"small 1\n", &offset(1)).unwrap();

    request.close_stream_frame().unwrap();
    let closed_len = request.len();
    assert!(closed_len > 0);

    let large = frame(b"large 2\n");
    request.append_frame(&large, &offset(2)).unwrap();
    assert_eq!(request.len(), closed_len + large.len());

    request.write_small(b"small 3\n", &offset(3)).unwrap();
    let batch = request.finish().unwrap().unwrap();

    assert_eq!(batch.row_count(), 3);
    assert_eq!(batch.end_offset(), &offset(3));
    assert_eq!(zstd::decode_all(batch.bytes().as_ref()).unwrap(), b"small 1\nlarge 2\nsmall 3\n");
}

#[test]
fn body_overflow_is_reported_as_an_invariant_violation() {
    let mut limits = limits();
    limits.request_limit = 32;
    let mut request = OpenRequest::new(limits);
    request.write_small(&[b'x'; 10], &offset(1)).unwrap();

    // Incompressible input past the body cap cannot be flushed.
    let incompressible: Vec<u8> = (1..=40).collect();
    let error = request
        .write_small(&incompressible, &offset(2))
        .and_then(|()| request.close_stream_frame())
        .unwrap_err();

    assert!(
        matches!(&error, Error::Encoding(message) if message.contains("invariant")),
        "{error:?}"
    );
}
