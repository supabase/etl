use std::io::Write;

use super::*;

#[test]
fn accepts_writes_up_to_the_limit() {
    let mut buffer = BoundedBuffer::new(8);
    buffer.write_all(&[1; 5]).unwrap();
    buffer.write_all(&[2; 3]).unwrap();
    assert_eq!(buffer.len(), 8);
    assert_eq!(buffer.overflow(), None);
    assert_eq!(buffer.as_slice(), &[1, 1, 1, 1, 1, 2, 2, 2]);
}

#[test]
fn rejects_the_write_that_would_exceed_the_limit_without_growing() {
    let mut buffer = BoundedBuffer::new(8);
    buffer.write_all(&[1; 7]).unwrap();
    let capacity = buffer.capacity();

    assert!(buffer.write_all(&[2; 2]).is_err());

    assert_eq!(buffer.len(), 7);
    assert_eq!(buffer.capacity(), capacity);
    assert_eq!(buffer.overflow(), Some(9));
}

#[test]
fn overflow_records_the_first_attempt_only() {
    let mut buffer = BoundedBuffer::new(4);
    assert!(buffer.write_all(&[0; 10]).is_err());
    assert!(buffer.write_all(&[0; 20]).is_err());
    assert_eq!(buffer.overflow(), Some(10));
}

#[test]
fn capacity_never_exceeds_the_limit() {
    let mut buffer = BoundedBuffer::new(10_000);
    for _ in 0..100 {
        buffer.write_all(&[7; 100]).unwrap();
    }
    assert_eq!(buffer.len(), 10_000);
    assert!(buffer.capacity() <= 10_000);
}

#[test]
fn clear_keeps_the_allocation_and_resets_overflow() {
    let mut buffer = BoundedBuffer::new(4);
    buffer.write_all(&[1; 4]).unwrap();
    assert!(buffer.write_all(&[1]).is_err());
    let capacity = buffer.capacity();

    buffer.clear();

    assert_eq!(buffer.len(), 0);
    assert_eq!(buffer.overflow(), None);
    assert_eq!(buffer.capacity(), capacity);
}

#[test]
fn into_bytes_returns_the_written_bytes() {
    let mut buffer = BoundedBuffer::new(16);
    buffer.write_all(b"frame").unwrap();
    assert_eq!(buffer.into_bytes(), b"frame");
}
