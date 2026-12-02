use super::*;
use crate::error::ErrorKind;

#[test]
fn parse_bytea_hex_accepts_valid_values() {
    let cases: &[(&str, &[u8])] = &[
        ("\\x", &[]),
        ("\\x41", &[0x41]),
        ("\\x48656c6c6f", b"Hello"),
        ("\\x0000", &[0x00, 0x00]),
        ("\\xffff", &[0xff, 0xff]),
        ("\\xaBcD", &[0xab, 0xcd]),
        ("\\x0123456789abcdef", &[0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef]),
        ("\\x00010203040506070809", &[0, 1, 2, 3, 4, 5, 6, 7, 8, 9]),
    ];

    for (value, expected) in cases {
        assert_eq!(parse_bytea_hex_string(value).unwrap(), *expected, "value: {value:?}");
    }
}

#[test]
fn hex_digits_match_the_ascii_hex_alphabet() {
    for byte in u8::MIN..=u8::MAX {
        let expected = char::from(byte).to_digit(16);
        let digit = HEX_DIGITS[usize::from(byte)];

        assert_eq!((digit != INVALID_DIGIT).then_some(u32::from(digit)), expected);
    }
}

#[test]
fn parse_bytea_hex_rejects_malformed_values() {
    let cases = [
        ("", "Missing '\\x' prefix"),
        ("0x41", "Missing '\\x' prefix"),
        ("\\", "Missing '\\x' prefix"),
        ("aé", "Missing '\\x' prefix"),
        ("\\x4", "Odd number of hexadecimal digits"),
        ("\\x4g", "Invalid hexadecimal digit"),
        ("\\x 1", "Invalid hexadecimal digit"),
        ("\\xaéa", "Invalid hexadecimal digit"),
        ("\\x🤔🤔", "Invalid hexadecimal digit"),
    ];

    for (value, expected_detail) in cases {
        let err = parse_bytea_hex_string(value).unwrap_err();

        assert_eq!(err.kind(), ErrorKind::ConversionError, "value: {value:?}");
        assert_eq!(err.detail(), Some(expected_detail), "value: {value:?}");
    }
}
