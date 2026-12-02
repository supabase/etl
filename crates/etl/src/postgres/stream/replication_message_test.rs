use std::error::Error;

use bytes::Bytes;

use crate::{error::ErrorKind, postgres::stream::replication_message::decode_message};

/// Invalid transport frames and logical payloads retain their parse errors
/// instead of being classified as retryable connection failures.
#[test]
fn malformed_messages_preserve_deserialization_errors() {
    let invalid_transport_frame = Bytes::from_static(b"w");
    // A valid XLogData header reaches the logical parser with a truncated
    // Begin.
    let mut invalid_logical_frame = vec![b'w'];
    invalid_logical_frame.extend_from_slice(&[0; 24]);
    invalid_logical_frame.push(b'B');

    for frame in [invalid_transport_frame, Bytes::from(invalid_logical_frame)] {
        let error = decode_message(frame).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DeserializationError);
        assert!(error.source().is_some());
    }
}
