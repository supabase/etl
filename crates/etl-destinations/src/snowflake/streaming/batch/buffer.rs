//! Byte sink with a hard cap.

use std::io;

/// Initial allocation for a bounded buffer.
///
/// One memory page covers most rows; the buffer doubles as needed and never
/// grows past its limit.
const INITIAL_CAPACITY: usize = 4096;

/// Error returned by [`BoundedBuffer`] when a write would exceed its limit.
#[derive(Debug, thiserror::Error)]
#[error("bounded buffer limit exceeded")]
pub(super) struct LimitExceeded;

/// Growable byte sink that refuses to exceed a fixed limit.
///
/// A write that would cross the limit is rejected before anything is copied
/// or allocated, and the attempted length is recorded so callers can tell a
/// size rejection from any other I/O failure. This is the single enforcement
/// point for request body and row frame sizes.
pub(super) struct BoundedBuffer {
    bytes: Vec<u8>,
    limit: usize,
    overflow: Option<usize>,
}

impl BoundedBuffer {
    /// Creates an empty buffer that holds at most `limit` bytes.
    pub(super) fn new(limit: usize) -> Self {
        Self { bytes: Vec::with_capacity(INITIAL_CAPACITY.min(limit)), limit, overflow: None }
    }

    /// Number of bytes written.
    pub(super) fn len(&self) -> usize {
        self.bytes.len()
    }

    /// Allocated capacity, never above the limit.
    #[cfg(any(test, feature = "test-utils"))]
    pub(super) fn capacity(&self) -> usize {
        self.bytes.capacity()
    }

    /// Length the first rejected write would have produced, if any.
    pub(super) fn overflow(&self) -> Option<usize> {
        self.overflow
    }

    /// Written bytes.
    pub(super) fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    /// Forgets the written bytes and any recorded overflow, keeping the
    /// allocation for reuse.
    pub(super) fn clear(&mut self) {
        self.bytes.clear();
        self.overflow = None;
    }

    /// Returns the written bytes.
    pub(super) fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

impl BoundedBuffer {
    /// Grows the allocation for a write that does not fit it, or rejects the
    /// write when it would cross the limit.
    fn write_growing(&mut self, data: &[u8], required: usize) -> io::Result<usize> {
        if required > self.limit {
            self.overflow.get_or_insert(required);
            return Err(io::Error::other(LimitExceeded));
        }
        let target = required.max(self.bytes.capacity().saturating_mul(2)).min(self.limit);
        self.bytes.reserve_exact(target - self.bytes.len());
        self.bytes.extend_from_slice(data);
        Ok(data.len())
    }
}

impl io::Write for BoundedBuffer {
    #[inline]
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.write_all(data)?;
        Ok(data.len())
    }

    /// Single checked append. JSON serialization issues many small writes per
    /// row through `write_all`; the default implementation loops over
    /// [`std::io::Write::write`], so this override keeps the hot path as cheap
    /// as a plain `Vec`: one capacity compare and a copy.
    #[inline]
    fn write_all(&mut self, data: &[u8]) -> io::Result<()> {
        let required = self.bytes.len().saturating_add(data.len());
        // The allocation never exceeds the limit, so a write that fits it needs
        // no limit check.
        if required <= self.bytes.capacity() {
            self.bytes.extend_from_slice(data);
            return Ok(());
        }
        self.write_growing(data, required).map(drop)
    }

    #[inline]
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "buffer_test.rs"]
mod tests;
