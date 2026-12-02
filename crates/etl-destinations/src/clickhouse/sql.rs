/// Quotes `value` between `delimiter` characters using ClickHouse escapes.
///
/// ClickHouse applies the same backslash escapes to double-quoted identifiers
/// and single-quoted string literals, so only the delimiter differs.
fn quote_with(delimiter: char, value: &str) -> String {
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push(delimiter);

    for ch in value.chars() {
        match ch {
            '\\' => quoted.push_str("\\\\"),
            '\0' => quoted.push_str("\\0"),
            '\n' => quoted.push_str("\\n"),
            '\r' => quoted.push_str("\\r"),
            '\t' => quoted.push_str("\\t"),
            ch if ch == delimiter => {
                quoted.push('\\');
                quoted.push(ch);
            }
            _ => quoted.push(ch),
        }
    }

    quoted.push(delimiter);
    quoted
}

/// Quotes a ClickHouse SQL identifier.
///
/// Embedded double quotes and backslashes are backslash-escaped instead of
/// doubled.
pub(super) fn quote_identifier(identifier: &str) -> String {
    quote_with('"', identifier)
}

/// Quotes a ClickHouse SQL string literal.
///
/// Takes a decoded value, not a SQL literal from another dialect.
pub(super) fn quote_string_literal(value: &str) -> String {
    quote_with('\'', value)
}

#[cfg(test)]
#[path = "sql_test.rs"]
mod tests;
