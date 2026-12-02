use core::str;

use etl_postgres::type_utils::is_array_type;
use tokio_postgres::types::Type;
use uuid::Uuid;

use crate::{
    bail,
    data::{ArrayCell, Cell},
    error::{ErrorKind, EtlResult},
    etl_error,
    postgres::codec::{
        bool::parse_bool,
        hex,
        time::{
            parse_postgres_date, parse_postgres_time, parse_postgres_timestamp,
            parse_postgres_timestamptz, parse_postgres_timetz,
        },
    },
};

/// Deepest container nesting [`serde_json`] decodes.
///
/// serde_json stops with a recursion error at 128 nested arrays or objects.
/// Postgres accepts deeper `json` and `jsonb` values.
const MAX_JSON_NESTING_DEPTH: usize = 127;

/// Returns whether JSON `bytes` nest arrays and objects more than `limit`
/// levels deep.
///
/// Brackets inside strings do not count. Every structural JSON byte is ASCII
/// and UTF-8 continuation bytes never are, so scanning bytes is exact.
fn json_nesting_exceeds(bytes: &[u8], limit: usize) -> bool {
    let mut depth = 0usize;
    let mut in_string = false;
    let mut escaped = false;
    for &byte in bytes {
        if in_string {
            match byte {
                _ if escaped => escaped = false,
                b'\\' => escaped = true,
                b'"' => in_string = false,
                _ => {}
            }
            continue;
        }

        match byte {
            b'"' => in_string = true,
            b'[' | b'{' => {
                depth += 1;
                if depth > limit {
                    return true;
                }
            }
            b']' | b'}' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }

    false
}

/// Parses Postgres `json` or `jsonb` output text.
///
/// # Errors
///
/// Returns [`ErrorKind::UnsupportedSourceValue`] when the value nests deeper
/// than [`MAX_JSON_NESTING_DEPTH`]. Postgres accepts such values, so the row
/// fails the same way on every retry until the value changes.
fn parse_json(str: &str) -> EtlResult<serde_json::Value> {
    serde_json::from_str(str).map_err(|error| {
        // Classify only failed parses, so valid values are scanned once.
        if json_nesting_exceeds(str.as_bytes(), MAX_JSON_NESTING_DEPTH) {
            etl_error!(
                ErrorKind::UnsupportedSourceValue,
                "JSON value is nested too deeply",
                format!("ETL decodes JSON nested at most {MAX_JSON_NESTING_DEPTH} levels deep")
            )
            .with_source(error)
        } else {
            error.into()
        }
    })
}

/// Converts a Postgres text-format string to a typed [`Cell`] value.
///
/// This method parses Postgres's text representation of various data types into
/// strongly-typed [`Cell`] variants. It handles all major Postgres types
/// including arrays, and provides comprehensive error handling for malformed
/// input.
///
/// For array types, it delegates to [`parse_cell_from_postgres_text_array`]
/// which handles Postgres's array literal syntax with proper escaping and null
/// value support.
pub(crate) fn parse_cell_from_postgres_text(typ: &Type, str: &str) -> EtlResult<Cell> {
    match *typ {
        Type::BOOL => Ok(Cell::Bool(parse_bool(str)?)),
        Type::BOOL_ARRAY => parse_cell_from_postgres_text_array(str, parse_bool, ArrayCell::Bool),
        Type::INT2 => Ok(Cell::I16(str.parse()?)),
        Type::INT2_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::I16)
        }
        Type::INT4 => Ok(Cell::I32(str.parse()?)),
        Type::INT4_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::I32)
        }
        Type::INT8 => Ok(Cell::I64(str.parse()?)),
        Type::INT8_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::I64)
        }
        Type::FLOAT4 => Ok(Cell::F32(str.parse()?)),
        Type::FLOAT4_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::F32)
        }
        Type::FLOAT8 => Ok(Cell::F64(str.parse()?)),
        Type::FLOAT8_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::F64)
        }
        Type::NUMERIC => Ok(Cell::Numeric(str.parse()?)),
        Type::NUMERIC_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::Numeric)
        }
        Type::BYTEA => Ok(Cell::Bytes(hex::parse_bytea_hex_string(str)?)),
        Type::BYTEA_ARRAY => {
            parse_cell_from_postgres_text_array(str, hex::parse_bytea_hex_string, ArrayCell::Bytes)
        }
        Type::DATE => {
            let val = parse_postgres_date(str)?;
            Ok(Cell::Date(val))
        }
        Type::DATE_ARRAY => parse_cell_from_postgres_text_array(
            str,
            |str| Ok(parse_postgres_date(str)?),
            ArrayCell::Date,
        ),
        Type::TIME => {
            let val = parse_postgres_time(str)?;
            Ok(Cell::Time(val))
        }
        Type::TIME_ARRAY => parse_cell_from_postgres_text_array(
            str,
            |str| Ok(parse_postgres_time(str)?),
            ArrayCell::Time,
        ),
        Type::TIMETZ => {
            let val = parse_postgres_timetz(str)?;
            Ok(Cell::TimeTz(val))
        }
        Type::TIMETZ_ARRAY => parse_cell_from_postgres_text_array(
            str,
            |str| Ok(parse_postgres_timetz(str)?),
            ArrayCell::TimeTz,
        ),
        Type::TIMESTAMP => {
            let val = parse_postgres_timestamp(str)?;
            Ok(Cell::Timestamp(val))
        }
        Type::TIMESTAMP_ARRAY => parse_cell_from_postgres_text_array(
            str,
            |str| Ok(parse_postgres_timestamp(str)?),
            ArrayCell::Timestamp,
        ),
        Type::TIMESTAMPTZ => {
            let val = parse_postgres_timestamptz(str)?;
            Ok(Cell::TimestampTz(val))
        }
        Type::TIMESTAMPTZ_ARRAY => parse_cell_from_postgres_text_array(
            str,
            |str| Ok(parse_postgres_timestamptz(str)?),
            ArrayCell::TimestampTz,
        ),
        Type::UUID => {
            let val = Uuid::parse_str(str)?;
            Ok(Cell::Uuid(val))
        }
        Type::UUID_ARRAY => parse_cell_from_postgres_text_array(
            str,
            |str| Ok(Uuid::parse_str(str)?),
            ArrayCell::Uuid,
        ),
        Type::JSON | Type::JSONB => Ok(Cell::Json(parse_json(str)?)),
        Type::JSON_ARRAY | Type::JSONB_ARRAY => {
            parse_cell_from_postgres_text_array(str, parse_json, ArrayCell::Json)
        }
        Type::OID => {
            let val: u32 = str.parse()?;
            Ok(Cell::U32(val))
        }
        Type::OID_ARRAY => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.parse()?), ArrayCell::U32)
        }
        // `box` is the only built-in type whose array elements are separated by
        // `;` instead of `,`, because its text output itself contains commas.
        Type::BOX_ARRAY => parse_cell_from_postgres_text_array_with_delimiter(
            str,
            b';',
            |str| Ok(str.to_owned()),
            ArrayCell::String,
        ),
        // [`Cell`] is only the internal Rust value representation. The source Postgres type is
        // still available from the corresponding [`ColumnSchema`], so values that do not need a
        // specialized Rust type preserve their Postgres text output here.
        _ if is_array_type(typ) => {
            parse_cell_from_postgres_text_array(str, |str| Ok(str.to_owned()), ArrayCell::String)
        }
        _ => Ok(Cell::String(str.to_owned())),
    }
}

/// Strips the explicit dimensions prefix from an array literal, if present.
///
/// Postgres prefixes array output with dimensions whenever a lower bound is not
/// 1, e.g. `[0:1]={7,8}`. [`ArrayCell`] stores one-dimensional arrays as
/// ordered elements without subscript bounds, so the prefix syntax is validated
/// and its bounds are intentionally discarded. More than one dimension group
/// means a multidimensional value, which [`ArrayCell`] cannot represent and the
/// codec rejects.
fn strip_array_dimensions_prefix(input: &str) -> EtlResult<&str> {
    // Skips an optionally negative ASCII integer, returning the index just past
    // it, or `None` when no digits are present.
    fn skip_integer(bytes: &[u8], mut index: usize) -> Option<usize> {
        if bytes.get(index) == Some(&b'-') {
            index += 1;
        }

        let digits_start = index;
        while matches!(bytes.get(index), Some(b'0'..=b'9')) {
            index += 1;
        }

        (index > digits_start).then_some(index)
    }

    let bytes = input.as_bytes();
    if bytes.first() != Some(&b'[') {
        return Ok(input);
    }

    let malformed =
        || etl_error!(ErrorKind::ConversionError, "Array input has a malformed dimensions prefix");

    let mut groups = 0usize;
    let mut index = 0usize;
    while bytes.get(index) == Some(&b'[') {
        let after_lower = skip_integer(bytes, index + 1).ok_or_else(malformed)?;
        if bytes.get(after_lower) != Some(&b':') {
            return Err(malformed());
        }

        let after_upper = skip_integer(bytes, after_lower + 1).ok_or_else(malformed)?;
        if bytes.get(after_upper) != Some(&b']') {
            return Err(malformed());
        }

        index = after_upper + 1;
        groups += 1;
    }

    if bytes.get(index) != Some(&b'=') {
        return Err(malformed());
    }

    if groups > 1 {
        bail!(ErrorKind::ConversionError, "Multidimensional array input is not supported");
    }

    // The prefix is all ASCII, so `index + 1` is a character boundary.
    input.get(index + 1..).ok_or_else(malformed)
}

/// Parses Postgres array literal syntax into a typed [`ArrayCell`].
///
/// This function handles Postgres's array format with curly braces, comma
/// separation, and proper quoting. It supports null values (unquoted "null"),
/// escaped characters within quoted strings, an explicit dimensions prefix
/// (e.g. `[0:1]={7,8}`), and passes non-null elements to the provided parser.
///
/// The parser correctly handles quote escaping, comma separation within quotes,
/// and distinguishes between null values and the string "null".
/// Multidimensional values are rejected because [`ArrayCell`] is
/// one-dimensional.
fn parse_cell_from_postgres_text_array<P, M, T>(str: &str, parse: P, m: M) -> EtlResult<Cell>
where
    P: FnMut(&str) -> EtlResult<T>,
    M: FnOnce(Vec<Option<T>>) -> ArrayCell,
{
    parse_cell_from_postgres_text_array_with_delimiter(str, b',', parse, m)
}

/// Parses Postgres array literal syntax whose elements are separated by
/// `delimiter`.
///
/// Postgres separates array elements with the element type's
/// `pg_type.typdelim`, which is `,` for every built-in type except `box`.
///
/// Elements without quotes or escapes are passed to `parse` as slices of
/// `str`; only quoted or escaped elements are decoded into a scratch buffer.
fn parse_cell_from_postgres_text_array_with_delimiter<P, M, T>(
    str: &str,
    delimiter: u8,
    mut parse: P,
    m: M,
) -> EtlResult<Cell>
where
    P: FnMut(&str) -> EtlResult<T>,
    M: FnOnce(Vec<Option<T>>) -> ArrayCell,
{
    let str = strip_array_dimensions_prefix(str)?;

    if str.len() < 2 {
        bail!(ErrorKind::ConversionError, "Array input too short");
    }

    if !str.starts_with('{') || !str.ends_with('}') {
        bail!(ErrorKind::ConversionError, "Array input missing braces");
    }

    let body = &str[1..(str.len() - 1)];
    let bytes = body.as_bytes();
    let mut res = vec![];

    if body.is_empty() {
        return Ok(Cell::Array(m(res)));
    }

    // Scratch value for quoted or escaped elements; plain elements borrow from
    // `body`.
    let mut element_buffer = String::new();
    let mut pos = 0;

    loop {
        let element_start = pos;
        // First unbuffered byte after the last quote or escape. Quotes,
        // escapes, and delimiters are ASCII, so these offsets stay on
        // UTF-8 boundaries.
        let mut literal_start = element_start;
        let mut buffered = false;
        let mut in_quotes = false;
        let mut quoted = false;
        let mut unterminated_escape = false;

        let element_end = loop {
            let Some(&byte) = bytes.get(pos) else {
                break pos;
            };

            match byte {
                b'"' | b'\\' => {
                    if !buffered {
                        element_buffer.clear();
                        buffered = true;
                    }
                    element_buffer.push_str(&body[literal_start..pos]);
                    pos += 1;

                    if byte == b'"' {
                        quoted |= !in_quotes;
                        in_quotes = !in_quotes;
                    } else {
                        // The escaped character is kept as is, even when it is
                        // a quote, a delimiter, or a
                        // non-ASCII character.
                        let Some(escaped) = body[pos..].chars().next() else {
                            unterminated_escape = true;
                            break pos;
                        };
                        element_buffer.push(escaped);
                        pos += escaped.len_utf8();
                    }

                    literal_start = pos;
                }
                // The outer braces are stripped before the loop, so an unquoted brace in the
                // body can only come from a nested array, which `ArrayCell` cannot represent.
                b'{' | b'}' if !in_quotes => {
                    bail!(
                        ErrorKind::ConversionError,
                        "Multidimensional array input is not supported"
                    );
                }
                byte if byte == delimiter && !in_quotes => break pos,
                _ => pos += 1,
            }
        };

        if in_quotes {
            bail!(ErrorKind::ConversionError, "Array input contains an unterminated quote");
        }

        if unterminated_escape {
            bail!(ErrorKind::ConversionError, "Array input contains an unterminated escape");
        }

        let element = if buffered {
            element_buffer.push_str(&body[literal_start..element_end]);
            element_buffer.as_str()
        } else {
            &body[element_start..element_end]
        };

        // PostgreSQL treats unquoted `NULL` as a null array element, while
        // quoted `"NULL"` is just the literal string. Keep that distinction.
        let val = if !quoted && element.eq_ignore_ascii_case("null") {
            None
        } else {
            Some(parse(element)?)
        };
        res.push(val);

        if element_end == bytes.len() {
            break;
        }
        pos = element_end + 1;
    }

    Ok(Cell::Array(m(res)))
}

#[cfg(kani)]
mod verification;

#[cfg(test)]
#[path = "text_test.rs"]
mod tests;
