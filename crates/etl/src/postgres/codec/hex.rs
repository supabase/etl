use crate::{
    bail,
    error::{ErrorKind, EtlResult},
};

/// Marks input bytes outside the ASCII hexadecimal alphabet.
const INVALID_DIGIT: u8 = u8::MAX;

/// Maps each input byte to a nibble or [`INVALID_DIGIT`].
const HEX_DIGITS: [u8; 256] = {
    let mut digits = [INVALID_DIGIT; 256];
    let mut nibble = 0_u8;
    while nibble < 16 {
        let lower = b"0123456789abcdef"[nibble as usize];
        digits[lower as usize] = nibble;
        digits[lower.to_ascii_uppercase() as usize] = nibble;
        nibble += 1;
    }
    digits
};

/// Converts a Postgres bytea hex string to a byte array.
///
/// This function parses Postgres's hex-encoded bytea format, which uses the
/// `\x` prefix followed by hexadecimal digits. Each pair of hex digits
/// represents one byte in the output array.
pub(crate) fn parse_bytea_hex_string(value: &str) -> EtlResult<Vec<u8>> {
    let Some(value) = value.as_bytes().strip_prefix(b"\\x") else {
        bail!(
            ErrorKind::ConversionError,
            "Bytea hex string conversion failed",
            "Missing '\\x' prefix"
        );
    };

    if !value.len().is_multiple_of(2) {
        bail!(
            ErrorKind::ConversionError,
            "Bytea hex string conversion failed",
            "Odd number of hexadecimal digits"
        );
    }

    let mut result = Vec::with_capacity(value.len() / 2);
    for digits in value.chunks_exact(2) {
        let high = HEX_DIGITS[usize::from(digits[0])];
        let low = HEX_DIGITS[usize::from(digits[1])];
        if (high | low) == INVALID_DIGIT {
            bail!(
                ErrorKind::ConversionError,
                "Bytea hex string conversion failed",
                "Invalid hexadecimal digit"
            );
        }

        result.push((high << 4) | low);
    }

    Ok(result)
}

#[cfg(kani)]
mod verification;

#[cfg(test)]
#[path = "hex_test.rs"]
mod tests;
