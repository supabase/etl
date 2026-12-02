//! Postgres `NUMERIC` value support.

use std::{fmt, io::Cursor, str::FromStr};

use byteorder::{BigEndian, ReadBytesExt};
use thiserror::Error;
use tokio_postgres::types::{FromSql, IsNull, ToSql, Type};

use crate::ascii::AsciiOutput;

/// Postgres positive numeric sign marker.
const POSITIVE_SIGN: u16 = 0x0000;
/// Postgres negative numeric sign marker.
const NEGATIVE_SIGN: u16 = 0x4000;
/// Postgres `NUMERIC_NAN` sign marker.
const NAN_SIGN: u16 = 0xC000;
/// Postgres `NUMERIC_PINF` sign marker.
const POSITIVE_INFINITY_SIGN: u16 = 0xD000;
/// Postgres `NUMERIC_NINF` sign marker.
const NEGATIVE_INFINITY_SIGN: u16 = 0xF000;
/// Maximum display scale accepted by Postgres `NUMERIC`.
const POSTGRES_NUMERIC_MAX_SCALE: u32 = 16_383;
/// Minimum base-10000 weight representable by Postgres `NUMERIC`.
const POSTGRES_NUMERIC_MIN_WEIGHT: i32 = i16::MIN as i32;
/// Maximum base-10000 weight representable by Postgres `NUMERIC`.
const POSTGRES_NUMERIC_MAX_WEIGHT: i32 = i16::MAX as i32;
/// Mantissa digits parsed on the stack before spilling to the heap.
///
/// Covers every numeric of up to 64 digits, so ordinary values parse without
/// a temporary allocation.
const INLINE_DECIMAL_DIGITS: usize = 64;
/// ASCII decimal digits, indexed by value.
const DECIMAL_DIGITS: &[u8; 10] = b"0123456789";

/// Sign indicator for Postgres numeric values.
///
/// [`Sign`] represents whether a numeric value is positive or negative, used
/// internally in the Postgres numeric wire format representation.
#[derive(Debug, Ord, PartialOrd, Eq, PartialEq, Clone)]
pub enum Sign {
    /// Positive numeric value.
    Positive,
    /// Negative numeric value.
    Negative,
}

/// Error indicating an invalid sign value in Postgres numeric format.
///
/// [`InvalidSign`] wraps the invalid sign value encountered when parsing
/// numeric data from Postgres's wire format.
pub struct InvalidSign(u16);

impl TryFrom<u16> for Sign {
    type Error = InvalidSign;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        Ok(match value {
            0x0000 => Sign::Positive,
            0x4000 => Sign::Negative,
            sign => return Err(InvalidSign(sign)),
        })
    }
}

impl From<Sign> for u16 {
    fn from(value: Sign) -> Self {
        match value {
            Sign::Positive => POSITIVE_SIGN,
            Sign::Negative => NEGATIVE_SIGN,
        }
    }
}

/// Postgres NUMERIC/DECIMAL type with arbitrary precision.
///
/// [`PgNumeric`] represents Postgres's NUMERIC and DECIMAL types, which support
/// arbitrary precision arithmetic. This enum closely matches Postgres's
/// internal wire format and can represent special values like NaN and infinity.
///
/// The numeric format uses base-10000 digits internally for efficient storage
/// and calculation while maintaining exact decimal precision.
#[derive(Debug, Ord, PartialOrd, Eq, PartialEq, Clone)]
pub enum PgNumeric {
    /// Not a number, produced by invalid numeric operations.
    NaN,
    /// Positive infinity, produced by overflow in a positive direction.
    PositiveInfinity,
    /// Negative infinity, produced by overflow in a negative direction.
    NegativeInfinity,
    /// Regular numeric value with arbitrary precision.
    Value {
        /// Sign of the numeric value.
        sign: Sign,
        /// Weight represents the power of 10000 for the first digit. For
        /// example, if weight=2, the first digit represents multiples of
        /// 10000^2.
        weight: i16,
        /// Number of decimal digits after the decimal point for display
        /// purposes.
        scale: u16,
        /// Actual numeric digits stored in base-10000 format for efficiency.
        digits: Vec<i16>,
    },
}

/// Canonical zero value.
const ZERO: PgNumeric =
    PgNumeric::Value { sign: Sign::Positive, weight: 0, scale: 0, digits: vec![] };

impl Default for PgNumeric {
    fn default() -> Self {
        ZERO
    }
}

impl FromStr for PgNumeric {
    type Err = ParseNumericError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let trimmed = input.trim();

        if trimmed.is_empty() {
            return Err(ParseNumericError::InvalidSyntax);
        }

        // Handle sign.
        let (sign, rest, has_explicit_sign) = if let Some(rest) = trimmed.strip_prefix('+') {
            (Sign::Positive, rest, true)
        } else if let Some(rest) = trimmed.strip_prefix('-') {
            (Sign::Negative, rest, true)
        } else {
            (Sign::Positive, trimmed, false)
        };

        // Check for special values (NaN, infinity).
        if !matches!(rest.as_bytes().first(), Some(b'0'..=b'9' | b'.')) {
            return parse_special_value(rest, &sign, has_explicit_sign);
        }

        // Parse regular numeric value.
        parse_numeric_value(rest.as_bytes(), sign)
    }
}

impl<'a> FromSql<'a> for PgNumeric {
    fn from_sql(
        _: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + 'static + Sync + Send>> {
        let mut rdr = Cursor::new(raw);

        let num_digits = rdr.read_u16::<BigEndian>()?;

        let weight = rdr.read_i16::<BigEndian>()?;

        let sign = rdr.read_u16::<BigEndian>()?;
        let sign: Sign = match sign.try_into() {
            Ok(sign) => sign,
            Err(InvalidSign(0xC000)) => return Ok(PgNumeric::NaN),
            Err(InvalidSign(0xD000)) => return Ok(PgNumeric::PositiveInfinity),
            Err(InvalidSign(0xF000)) => return Ok(PgNumeric::NegativeInfinity),
            Err(InvalidSign(v)) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Invalid sign {v:#04x}"),
                )
                .into());
            }
        };

        let scale = rdr.read_u16::<BigEndian>()?;

        let mut digits = Vec::with_capacity(num_digits as usize);
        for _ in 0..num_digits {
            digits.push(rdr.read_i16::<BigEndian>()?);
        }

        Ok(PgNumeric::Value { sign, weight, scale, digits })
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::NUMERIC)
    }
}

impl ToSql for PgNumeric {
    fn to_sql(
        &self,
        _: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<IsNull, Box<dyn std::error::Error + Sync + Send>> {
        let (sign, weight, scale, digits) = match self {
            PgNumeric::NaN => (NAN_SIGN, &0i16, &0u16, &vec![]),
            PgNumeric::PositiveInfinity => (POSITIVE_INFINITY_SIGN, &0i16, &0u16, &vec![]),
            PgNumeric::NegativeInfinity => (NEGATIVE_INFINITY_SIGN, &0i16, &0u16, &vec![]),
            PgNumeric::Value { sign: Sign::Positive, weight, scale, digits } => {
                (POSITIVE_SIGN, weight, scale, digits)
            }
            PgNumeric::Value { sign: Sign::Negative, weight, scale, digits } => {
                (NEGATIVE_SIGN, weight, scale, digits)
            }
        };

        let num_digits: u16 = digits.len().try_into()?;
        out.extend_from_slice(&num_digits.to_be_bytes());
        out.extend_from_slice(&weight.to_be_bytes());
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&scale.to_be_bytes());

        for digit in digits {
            out.extend_from_slice(&digit.to_be_bytes());
        }

        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(*ty, Type::NUMERIC)
    }

    tokio_postgres::types::to_sql_checked!();
}

/// Error types that can occur when parsing numeric strings.
///
/// [`ParseNumericError`] provides specific error categories for numeric parsing
/// failures, enabling appropriate error handling and user feedback.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum ParseNumericError {
    /// The input string has invalid numeric syntax.
    #[error("Invalid syntax")]
    InvalidSyntax,
    /// The numeric value is outside the representable range.
    #[error("Value out of range")]
    ValueOutOfRange,
}

/// Parses special numeric values like NaN, Infinity, and -Infinity.
///
/// This function handles Postgres's special numeric values when they appear in
/// string format. NaN cannot have a negative sign, while infinity values
/// respect the sign parameter. The candidates are ASCII, so case-insensitive
/// ASCII comparison accepts and rejects the same inputs the previous
/// Unicode-lowercasing comparison did, without allocating.
fn parse_special_value(
    rest: &str,
    sign: &Sign,
    has_explicit_sign: bool,
) -> Result<PgNumeric, ParseNumericError> {
    let rest = rest.trim_end();

    if rest.eq_ignore_ascii_case("nan") {
        // NaN must not have a sign.
        if has_explicit_sign {
            return Err(ParseNumericError::InvalidSyntax);
        }
        Ok(PgNumeric::NaN)
    } else if rest.eq_ignore_ascii_case("infinity") || rest.eq_ignore_ascii_case("inf") {
        match sign {
            Sign::Positive => Ok(PgNumeric::PositiveInfinity),
            Sign::Negative => Ok(PgNumeric::NegativeInfinity),
        }
    } else {
        Err(ParseNumericError::InvalidSyntax)
    }
}

/// Decimal digits of a mantissa being parsed, most significant first.
enum DecimalDigits {
    /// Digits held on the stack.
    Inline {
        /// Digit storage; only the first `len` entries are meaningful.
        digits: [u8; INLINE_DECIMAL_DIGITS],
        /// Number of digits pushed.
        len: usize,
    },
    /// Digits of a mantissa too long for the stack.
    Heap(Vec<u8>),
}

impl DecimalDigits {
    /// Creates empty storage on the stack.
    fn new() -> Self {
        Self::Inline { digits: [0; INLINE_DECIMAL_DIGITS], len: 0 }
    }

    /// Appends one digit, spilling to the heap once the stack storage is full.
    fn push(&mut self, digit: u8) {
        match self {
            Self::Inline { digits, len } => match digits.get_mut(*len) {
                Some(slot) => {
                    *slot = digit;
                    *len += 1;
                }
                None => {
                    let mut spilled = Vec::with_capacity(INLINE_DECIMAL_DIGITS * 2);
                    spilled.extend_from_slice(digits);
                    spilled.push(digit);
                    *self = Self::Heap(spilled);
                }
            },
            Self::Heap(digits) => digits.push(digit),
        }
    }

    /// Returns the digits pushed so far.
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { digits, len } => &digits[..*len],
            Self::Heap(digits) => digits,
        }
    }
}

/// Parses a regular numeric value from trimmed byte input.
///
/// This function processes decimal digits, decimal points, underscores (digit
/// separators), and scientific notation to construct a numeric value. It
/// handles both integer and fractional parts with arbitrary precision. All
/// accepted syntax is ASCII, so a non-ASCII byte simply fails to match and
/// rejects the input, exactly as the previous char-based parser did.
fn parse_numeric_value(bytes: &[u8], sign: Sign) -> Result<PgNumeric, ParseNumericError> {
    let mut decimal_digits = DecimalDigits::new();
    let mut have_decimal_point = false;
    // Decimal weight is the number of digits before the decimal point minus
    // one.
    let mut dweight = -1i32;
    // Decimal scale is the number of digits after the decimal point.
    let mut dscale = 0u32;
    let mut pos = 0;

    // Check for initial decimal point.
    if bytes.first() == Some(&b'.') {
        have_decimal_point = true;
        pos += 1;
    }

    // The mantissa must contain at least one digit.
    if !matches!(bytes.get(pos), Some(b'0'..=b'9')) {
        return Err(ParseNumericError::InvalidSyntax);
    }

    // Parse digits and decimal point.
    while let Some(&byte) = bytes.get(pos) {
        match byte {
            b'0'..=b'9' => {
                pos += 1;
                decimal_digits.push(byte - b'0');
                if !have_decimal_point {
                    dweight += 1;
                } else {
                    dscale += 1;
                }
            }
            b'.' => {
                if have_decimal_point {
                    return Err(ParseNumericError::InvalidSyntax);
                }
                have_decimal_point = true;
                pos += 1;
                // A decimal point must not be followed by an underscore.
                if bytes.get(pos) == Some(&b'_') {
                    return Err(ParseNumericError::InvalidSyntax);
                }
            }
            b'_' => {
                pos += 1;
                // An underscore must be followed by more digits.
                if !matches!(bytes.get(pos), Some(b'0'..=b'9')) {
                    return Err(ParseNumericError::InvalidSyntax);
                }
            }
            _ => break,
        }
    }

    // Handle scientific notation.
    if matches!(bytes.get(pos), Some(b'e' | b'E')) {
        pos += 1;
        let mut exponent = 0i64;
        let mut exp_negative = false;

        // Handle exponent sign.
        match bytes.get(pos) {
            Some(b'+') => {
                pos += 1;
            }
            Some(b'-') => {
                exp_negative = true;
                pos += 1;
            }
            _ => {}
        }

        // Parse exponent digits.
        if !matches!(bytes.get(pos), Some(b'0'..=b'9')) {
            return Err(ParseNumericError::InvalidSyntax);
        }

        while let Some(&byte) = bytes.get(pos) {
            match byte {
                b'0'..=b'9' => {
                    pos += 1;
                    exponent = exponent * 10 + i64::from(byte - b'0');
                    // This is an arithmetic overflow guard, not the Postgres
                    // numeric range check. Weight and scale bounds are enforced
                    // below after the exponent is applied to the parsed decimal
                    // shape.
                    if exponent > i64::from(i32::MAX) / 2 {
                        return Err(ParseNumericError::ValueOutOfRange);
                    }
                }
                b'_' => {
                    pos += 1;
                    if !matches!(bytes.get(pos), Some(b'0'..=b'9')) {
                        return Err(ParseNumericError::InvalidSyntax);
                    }
                }
                _ => break,
            }
        }

        if exp_negative {
            exponent = -exponent;
        }

        dweight += exponent as i32;
        dscale = if (i64::from(dscale) - exponent) < 0 {
            0
        } else {
            (i64::from(dscale) - exponent) as u32
        };
    }

    // The caller trims surrounding whitespace, so any remaining byte is junk.
    if pos != bytes.len() {
        return Err(ParseNumericError::InvalidSyntax);
    }

    if dscale > POSTGRES_NUMERIC_MAX_SCALE {
        return Err(ParseNumericError::ValueOutOfRange);
    }

    // Convert to base-10000 representation.
    convert_to_base_10000(decimal_digits.as_slice(), dweight, dscale, sign)
}

/// Converts decimal digits to Postgres's base-10000 internal format.
///
/// This function transforms a sequence of decimal digits into Postgres's
/// efficient base-10000 representation, where each internal digit represents up
/// to 10000 in decimal. This format balances storage efficiency with
/// calculation performance.
fn convert_to_base_10000(
    decimal_digits: &[u8],
    dweight: i32,
    dscale: u32,
    sign: Sign,
) -> Result<PgNumeric, ParseNumericError> {
    let scale = u16::try_from(dscale).map_err(|_| ParseNumericError::ValueOutOfRange)?;

    if decimal_digits.is_empty() {
        return Ok(PgNumeric::Value { sign: Sign::Positive, weight: 0, scale, digits: vec![] });
    }

    // Floor division keeps negative weights aligned to four-digit groups.
    let weight = dweight.div_euclid(4);
    let offset = 3 - dweight.rem_euclid(4);

    let Some(first_nonzero_decimal_index) = decimal_digits.iter().position(|&digit| digit != 0)
    else {
        return Ok(PgNumeric::Value { sign: Sign::Positive, weight: 0, scale, digits: vec![] });
    };
    let last_nonzero_decimal_index = decimal_digits
        .iter()
        .rposition(|&digit| digit != 0)
        .expect("nonzero decimal digit should have a last position");

    let first_nonzero_group = (offset + first_nonzero_decimal_index as i32) / 4;
    let last_nonzero_group = (offset + last_nonzero_decimal_index as i32) / 4;
    let final_weight = weight - first_nonzero_group;
    if !(POSTGRES_NUMERIC_MIN_WEIGHT..=POSTGRES_NUMERIC_MAX_WEIGHT).contains(&final_weight) {
        return Err(ParseNumericError::ValueOutOfRange);
    }

    // Convert groups of 4 decimal digits to base-10000 digits, reading each
    // decimal digit at its aligned position and treating positions outside the
    // input as zero padding. Leading and trailing zero groups are skipped up
    // front, so obviously out-of-range exponents are rejected before allocating
    // a vector sized by the exponent.
    let retained_groups = last_nonzero_group - first_nonzero_group + 1;
    let mut base_10000_digits = Vec::with_capacity(retained_groups as usize);
    for group in first_nonzero_group..=last_nonzero_group {
        let mut digit = 0i16;
        for position in group * 4..group * 4 + 4 {
            let decimal_digit = usize::try_from(position - offset)
                .ok()
                .and_then(|index| decimal_digits.get(index).copied())
                .unwrap_or(0);
            digit = digit * 10 + i16::from(decimal_digit);
        }
        base_10000_digits.push(digit);
    }

    Ok(PgNumeric::Value { sign, weight: final_weight as i16, scale, digits: base_10000_digits })
}

/// Decimal characters of one base-10000 digit.
enum DigitGroup {
    /// Four zero-padded characters of a digit in `0..=9999`.
    Padded([u8; 4]),
    /// Text of a digit outside that range, at least four characters long.
    OutOfRange(String),
}

impl DigitGroup {
    /// Returns the decimal characters of `digit`, zero-padded to four.
    fn new(digit: i16) -> Self {
        match u16::try_from(digit) {
            Ok(digit) if digit < 10_000 => Self::Padded([
                DECIMAL_DIGITS[usize::from(digit / 1000)],
                DECIMAL_DIGITS[usize::from(digit / 100 % 10)],
                DECIMAL_DIGITS[usize::from(digit / 10 % 10)],
                DECIMAL_DIGITS[usize::from(digit % 10)],
            ]),
            _ => Self::out_of_range(digit),
        }
    }

    /// Formats a digit Postgres never sends.
    ///
    /// The binary decoder does not validate digits, so a corrupt value keeps
    /// its plain integer rendering instead of aliasing a valid number.
    #[cold]
    fn out_of_range(digit: i16) -> Self {
        Self::OutOfRange(format!("{digit:04}"))
    }

    /// Returns the characters as ASCII bytes.
    fn as_bytes(&self) -> &[u8] {
        match self {
            Self::Padded(characters) => characters,
            Self::OutOfRange(text) => text.as_bytes(),
        }
    }
}

impl fmt::Display for PgNumeric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PgNumeric::NaN => f.write_str("NaN"),
            PgNumeric::PositiveInfinity => f.write_str("Infinity"),
            PgNumeric::NegativeInfinity => f.write_str("-Infinity"),
            PgNumeric::Value { sign, weight, scale, digits } => {
                format_numeric_value(f, sign, *weight, *scale, digits)
            }
        }
    }
}

/// Formats a numeric value for display as a decimal string.
///
/// This function converts a [`PgNumeric::Value`] back into human-readable
/// decimal format, handling the base-10000 to decimal conversion, proper
/// decimal point placement, and scale formatting.
fn format_numeric_value(
    f: &mut fmt::Formatter<'_>,
    sign: &Sign,
    weight: i16,
    scale: u16,
    digits: &[i16],
) -> fmt::Result {
    let mut output = AsciiOutput::new(f);

    // Handle zero case. Postgres preserves the display scale of zero values, so
    // `0.000` keeps its three fractional zeros.
    if digits.is_empty() {
        output.push(b'0')?;
        if scale > 0 {
            output.push(b'.')?;
            for _ in 0..scale {
                output.push(b'0')?;
            }
        }

        return output.finish();
    }

    // Output negative sign if needed.
    if matches!(sign, Sign::Negative) {
        output.push(b'-')?;
    }

    if weight < 0 {
        // Number is less than 1, start with zero before the decimal point.
        output.push(b'0')?;
    } else {
        // Output digits before the decimal point.
        for d in 0..=weight {
            let base_10000_digit =
                usize::try_from(d).ok().and_then(|index| digits.get(index)).copied().unwrap_or(0);
            let group = DigitGroup::new(base_10000_digit);
            let characters = group.as_bytes();

            if d == 0 {
                // For the first digit, suppress leading zeros.
                match characters.iter().position(|character| *character != b'0') {
                    Some(first_nonzero) => output.push_bytes(&characters[first_nonzero..])?,
                    None => output.push(b'0')?,
                }
            } else {
                // For subsequent digits, always output all 4 digits.
                output.push_bytes(characters)?;
            }
        }
    }

    // Output decimal point and fractional digits if scale is positive.
    if scale > 0 {
        output.push(b'.')?;

        let mut remaining_scale = usize::from(scale);
        // Widen before adding one: the maximum Postgres weight is `i16::MAX`.
        let mut d = i32::from(weight) + 1;

        while remaining_scale > 0 {
            let base_10000_digit =
                usize::try_from(d).ok().and_then(|index| digits.get(index)).copied().unwrap_or(0);
            let group = DigitGroup::new(base_10000_digit);
            let characters = group.as_bytes();

            // Output up to remaining scale digits.
            let digits_to_output = remaining_scale.min(4);
            output.push_bytes(characters.get(..digits_to_output).unwrap_or(characters))?;

            remaining_scale -= digits_to_output;
            d += 1;
        }
    }

    output.finish()
}

#[cfg(test)]
#[path = "numeric_test.rs"]
mod tests;
