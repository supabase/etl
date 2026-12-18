//! Stack-buffered ASCII output for formatting Postgres values.

use std::{
    fmt::{self, Write},
    str,
};

/// Bytes of formatted output batched before each formatter write.
///
/// Large enough that a value of up to 64 characters, which covers ordinary
/// numerics and every temporal value, reaches the formatter in one write.
const ASCII_OUTPUT_BUFFER_BYTES: usize = 64;

/// The two ASCII digits of every value below 100, so a decimal is written two
/// digits per division instead of one.
const DIGIT_PAIRS: [[u8; 2]; 100] = {
    let mut pairs = [[0; 2]; 100];
    let mut value = 0;
    while value < 100 {
        // Both quotient and remainder are below ten, so the casts cannot
        // truncate.
        pairs[value] = [b'0' + (value / 10) as u8, b'0' + (value % 10) as u8];
        value += 1;
    }
    pairs
};

/// Batches ASCII output on the stack, so a value reaches the formatter in a
/// few writes instead of one formatting call per digit.
pub(crate) struct AsciiOutput<'a, 'b> {
    /// Destination of flushed output.
    f: &'a mut fmt::Formatter<'b>,
    /// Pending output.
    bytes: [u8; ASCII_OUTPUT_BUFFER_BYTES],
    /// Number of pending bytes.
    len: usize,
}

impl<'a, 'b> AsciiOutput<'a, 'b> {
    /// Creates an empty buffer that writes to `f`.
    pub(crate) fn new(f: &'a mut fmt::Formatter<'b>) -> Self {
        Self { f, bytes: [0; ASCII_OUTPUT_BUFFER_BYTES], len: 0 }
    }

    /// Appends one ASCII byte, flushing first when the buffer is full.
    pub(crate) fn push(&mut self, byte: u8) -> fmt::Result {
        debug_assert!(byte.is_ascii());

        if self.len == self.bytes.len() {
            self.flush()?;
        }
        self.bytes[self.len] = byte;
        self.len += 1;

        Ok(())
    }

    /// Appends ASCII bytes in order.
    ///
    /// Values are appended a few bytes at a time, where a loop of inlined
    /// single-byte stores measured 14% fewer instructions per numeric than a
    /// `memcpy` call per group of digits (573 against 667).
    pub(crate) fn push_bytes(&mut self, bytes: &[u8]) -> fmt::Result {
        for byte in bytes {
            self.push(*byte)?;
        }

        Ok(())
    }

    /// Appends the low `WIDTH` decimal digits of `value`, zero-padded.
    pub(crate) fn push_decimal<const WIDTH: usize>(&mut self, mut value: u32) -> fmt::Result {
        let mut digits = [b'0'; WIDTH];
        let mut end = WIDTH;
        while end >= 2 {
            end -= 2;
            // The remainder is below 100, so it indexes the table directly.
            let [tens, ones] = DIGIT_PAIRS[(value % 100) as usize];
            digits[end] = tens;
            digits[end + 1] = ones;
            value /= 100;
        }
        if end == 1 {
            // The remainder is below ten, so the cast cannot truncate.
            digits[0] = b'0' + (value % 10) as u8;
        }

        self.push_bytes(&digits)
    }

    /// Writes all pending output to the formatter.
    pub(crate) fn finish(mut self) -> fmt::Result {
        self.flush()
    }

    /// Writes pending output to the formatter and empties the buffer.
    fn flush(&mut self) -> fmt::Result {
        let text = str::from_utf8(&self.bytes[..self.len])
            .expect("callers append only ASCII bytes, which are valid UTF-8");
        self.f.write_str(text)?;
        self.len = 0;

        Ok(())
    }
}

impl Write for AsciiOutput<'_, '_> {
    /// Writes text that need not be ASCII, after the pending output so order
    /// is kept.
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.flush()?;
        self.f.write_str(text)
    }
}

#[cfg(test)]
mod tests {
    use std::fmt;

    use super::AsciiOutput;

    /// Values on both sides of every decimal digit-count boundary of a `u32`.
    const BOUNDARY_VALUES: [u32; 20] = [
        0,
        1,
        9,
        10,
        99,
        100,
        999,
        1_000,
        9_999,
        10_000,
        99_999,
        100_000,
        999_999,
        1_000_000,
        9_999_999,
        10_000_000,
        99_999_999,
        100_000_000,
        999_999_999,
        u32::MAX,
    ];

    /// Renders `value` through [`AsciiOutput::push_decimal`].
    fn decimal<const WIDTH: usize>(value: u32) -> String {
        fmt::from_fn(|f| {
            let mut output = AsciiOutput::new(f);
            output.push_decimal::<WIDTH>(value)?;

            output.finish()
        })
        .to_string()
    }

    /// Asserts that `push_decimal::<WIDTH>` writes the low `WIDTH` digits of a
    /// value, zero-padded, as `std` formatting does.
    fn assert_matches_std<const WIDTH: usize>() {
        let modulus = 10_u64.pow(WIDTH as u32);
        // Every pair of low digits, a stride through the full range for varied
        // high digits, and each digit-count boundary.
        let values = (0..=10_000).chain((0..=u32::MAX).step_by(104_729)).chain(BOUNDARY_VALUES);
        for value in values {
            let expected = format!("{:0width$}", u64::from(value) % modulus, width = WIDTH);
            assert_eq!(decimal::<WIDTH>(value), expected, "value {value}");
        }
    }

    #[test]
    fn push_decimal_writes_low_digits_zero_padded() {
        assert_matches_std::<2>();
        assert_matches_std::<3>();
        assert_matches_std::<4>();
        assert_matches_std::<6>();
        assert_matches_std::<9>();
    }
}
