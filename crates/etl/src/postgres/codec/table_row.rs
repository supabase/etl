use core::str;

use tracing::error;

use crate::{
    bail,
    data::{Cell, TableRow},
    error::{ErrorKind, EtlResult},
    postgres::codec::text::parse_cell_from_postgres_text,
    schema::ColumnSchema,
};

/// Below this length, a plain byte-by-byte scan outperforms `memchr3`: for
/// short slices, `memchr3`'s setup cost (splatting each needle byte into a SIMD
/// register and checking length preconditions) is not repaid by scanning fewer
/// bytes. Chosen empirically: fields with a delimiter, newline, or backslash
/// roughly every 5 bytes or more see a net speedup from routing through
/// `memchr3` at this threshold; only pathological fields with one of those
/// bytes every 1-2 bytes, which Postgres COPY output does not produce, are
/// slower than scanning byte by byte throughout.
const MEMCHR_MIN_LEN: usize = 32;

/// Largest unescape buffer kept between rows.
///
/// Reusing the buffer saves two allocations for every row with a `bytea`
/// value or another escaped field. A field above this size is rare enough to
/// allocate again, which bounds what each copy stream retains.
const MAX_RETAINED_FIELD_BUFFER_BYTES: usize = 1024 * 1024;

/// Returns the offset of the next tab, newline, or backslash in `haystack`,
/// using a vectorized search for longer haystacks and a plain scan for short
/// ones where that search's setup cost would dominate.
fn find_next_special(haystack: &[u8]) -> Option<usize> {
    if haystack.len() < MEMCHR_MIN_LEN {
        return haystack.iter().position(|&b| matches!(b, b'\t' | b'\n' | b'\\'));
    }

    memchr::memchr3(b'\t', b'\n', b'\\', haystack)
}

/// Converts raw Postgres COPY format data into a typed table row.
///
/// This method parses the text format data produced by Postgres's COPY command
/// and converts it into strongly-typed [`Cell`] values according to the
/// provided column schemas. It handles Postgres's specific escaping rules and
/// type formats.
///
/// `field_buffer` is scratch space for unescaping fields. Its contents on
/// entry are discarded. Pass the same buffer for every row of a copy so
/// escaped fields stop allocating once it has grown.
///
/// # Errors
///
/// Returns an error if the row data is not valid UTF-8, the column count
/// doesn't match the schema, the row is not properly terminated, or a cell
/// value cannot be parsed according to its column type.
#[inline]
pub(crate) fn parse_table_row_from_postgres_copy_bytes(
    row: &[u8],
    column_schemas: &[ColumnSchema],
    field_buffer: &mut String,
) -> EtlResult<TableRow> {
    let row_str = simdutf8::basic::from_utf8(row)?;
    parse_table_row_from_postgres_copy_str(row_str, column_schemas, field_buffer)
}

/// Parses a Postgres COPY row whose UTF-8 validity has already been
/// established.
fn parse_table_row_from_postgres_copy_str(
    row_str: &str,
    column_schemas: &[ColumnSchema],
    field_buffer: &mut String,
) -> EtlResult<TableRow> {
    let expected_column_count = column_schemas.len();
    let bytes = row_str.as_bytes();

    // Parsed cells in schema order.
    let mut values = Vec::with_capacity(expected_column_count);
    // Escaped fields are unescaped into `field_buffer`; unescaped fields borrow
    // from `row_str`. A previous row that failed mid-field leaves its partial
    // value behind, so start empty.
    field_buffer.clear();

    // Row-level cursor and termination state.
    let mut pos = 0;
    let mut column_index = 0;
    let mut row_terminated = false;
    let mut done = false;

    // Main parsing loop - continues until the whole row has been consumed.
    while !done {
        // Field bounds and escape state for the current column.
        let field_start = pos;
        // First unbuffered byte after the previous escape. COPY escapes are
        // ASCII, so these offsets stay on UTF-8 boundaries.
        let mut literal_start = field_start;
        let mut field_end = field_start;
        let mut field_escaped = false;

        // Inner loop parses a single field value until tab, newline, or end of
        // input. `find_next_special` uses vectorized search for long literal
        // runs.
        loop {
            let Some(offset) = find_next_special(&bytes[pos..]) else {
                // No delimiter, terminator, or escape anywhere in the rest of
                // the row. A properly terminated row always has an unescaped
                // newline remaining at this point, so this means the row is
                // incomplete.
                if field_escaped && bytes.len() > literal_start {
                    field_buffer.push_str(&row_str[literal_start..]);
                }

                if !row_terminated {
                    bail!(ErrorKind::ConversionError, "Row data not properly terminated");
                }

                done = true;

                break;
            };
            let special_pos = pos + offset;

            // Escapes packed only a byte or two apart (or consecutive
            // delimiters, like an empty field) make this run empty most of the
            // time; skip the slice and its UTF-8 boundary check rather than
            // appending nothing.
            if field_escaped && special_pos > literal_start {
                field_buffer.push_str(&row_str[literal_start..special_pos]);
            }

            match bytes[special_pos] {
                // Field separator - end current field parsing.
                b'\t' => {
                    field_end = special_pos;
                    pos = special_pos + 1;
                    break;
                }
                // Row terminator - end current field and mark row complete.
                b'\n' => {
                    field_end = special_pos;
                    pos = special_pos + 1;
                    row_terminated = true;
                    break;
                }
                // Escape character - decode the following character and keep scanning this same
                // field.
                _ => {
                    if !field_escaped {
                        field_buffer.push_str(&row_str[field_start..special_pos]);
                        field_escaped = true;
                    }

                    pos = special_pos + 1;

                    match bytes.get(pos) {
                        // Postgres COPY TO emits ASCII escape sequences for delimiters,
                        // backslashes, and supported control bytes. This fast path handles those
                        // without `chars()` decoding.
                        Some(&escaped) if escaped.is_ascii() => {
                            match escaped {
                                // Standard Postgres escape sequences.
                                b'b' => field_buffer.push(8 as char), // backspace
                                b'f' => field_buffer.push(12 as char), // form feed
                                b'n' => field_buffer.push('\n'),
                                b'r' => field_buffer.push('\r'),
                                b't' => field_buffer.push('\t'),
                                b'v' => field_buffer.push(11 as char), // vertical tab
                                // Any other byte strips the backslash and keeps the byte.
                                other => field_buffer.push(other as char),
                            }
                            pos += 1;
                        }
                        // A non-ASCII byte following a backslash. Postgres never actually emits
                        // this, but decode it correctly rather than reading only its first byte,
                        // which would corrupt the value.
                        Some(_) => {
                            let escaped = row_str[pos..]
                                .chars()
                                .next()
                                .expect("validated UTF-8 has a char at a valid boundary");
                            field_buffer.push(escaped);
                            pos += escaped.len_utf8();
                        }
                        // Trailing backslash with no following byte at all. The row cannot be
                        // validly terminated after this, so the missing terminator check below will
                        // reject it; keep the dangling backslash out of the value rather than
                        // guessing its meaning.
                        None => {}
                    }

                    literal_start = pos;
                }
            }
        }

        if done {
            break;
        }

        // Get the next column schema - error if we have more fields than
        // expected.
        let Some(column_schema) = column_schemas.get(column_index) else {
            let actual_column_count = column_index + 1;
            bail!(
                ErrorKind::ConversionError,
                "Postgres COPY row contains more columns than the table schema",
                format!(
                    "The table schema expects {} replicated columns, but the COPY row contains at \
                     least {}. The first extra field is at position {}.",
                    expected_column_count, actual_column_count, actual_column_count
                )
            );
        };
        column_index += 1;

        let raw_field_value = &row_str[field_start..field_end];

        // Postgres matches the null marker before removing backslashes, so
        // `\\N` remains a literal `\N`.
        let value = if raw_field_value == "\\N" {
            Cell::Null
        } else {
            let field_value = if field_escaped { field_buffer.as_str() } else { raw_field_value };

            // Convert non-null field value to the appropriate Cell type based
            // on the column's Postgres type, covering all supported data types
            // (integers, floats, strings, booleans, etc.).
            match parse_cell_from_postgres_text(&column_schema.typ, field_value) {
                Ok(value) => value,
                Err(e) => {
                    error!(
                        column_name = %column_schema.name,
                        column_type = %column_schema.typ,
                        value_length = field_value.len(),
                        "error parsing column from postgres text",
                    );

                    return Err(e);
                }
            }
        };

        // Add the converted value to the row.
        values.push(value);

        // Reset the buffer for the next field.
        if field_escaped {
            field_buffer.clear();
        }
    }

    // Validate that all expected columns were present in the row.
    //
    // If there are still columns left in the schema slice, it means the row had
    // fewer fields than expected, which is an error.
    if let Some(missing_column_schema) = column_schemas.get(column_index) {
        let actual_column_count = column_index;
        bail!(
            ErrorKind::ConversionError,
            "Postgres COPY row contains fewer columns than the table schema",
            format!(
                "The table schema expects {} replicated columns, but the COPY row contains {}. \
                 The next missing column is '{}' at position {}.",
                expected_column_count,
                actual_column_count,
                missing_column_schema.name,
                actual_column_count + 1
            )
        );
    }

    // One oversized field must not pin its capacity for the rest of the copy.
    if field_buffer.capacity() > MAX_RETAINED_FIELD_BUFFER_BYTES {
        *field_buffer = String::new();
    }

    Ok(TableRow::new(values))
}

#[cfg(test)]
#[path = "table_row_test.rs"]
mod tests;
