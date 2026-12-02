//! Parsing and representation of portable Postgres default expressions.

use tokio_postgres::types::{Kind, Type};
use tracing::warn;

use crate::schema::numeric_modifiers;

/// A conservative, portable representation of a Postgres column default.
#[derive(Debug, Clone, Eq, PartialEq)]
pub enum DefaultExpression {
    /// A SQL string literal.
    StringLiteral(String),
    /// A SQL numeric literal.
    NumericLiteral(String),
    /// A SQL boolean literal.
    BooleanLiteral(String),
    /// A SQL date literal.
    DateLiteral(String),
    /// A SQL time literal.
    TimeLiteral(String),
    /// A SQL time with time zone literal.
    TimeTzLiteral(String),
    /// A SQL timestamp literal.
    TimestampLiteral(String),
    /// A SQL timestamp with time zone literal.
    TimestampTzLiteral(String),
    /// A SQL interval literal.
    IntervalLiteral(String),
    /// A SQL JSON literal.
    JsonLiteral(String),
}

/// Parses a Postgres default expression into a portable representation.
///
/// The parser is intentionally conservative. It recognizes values whose meaning
/// is stable across destinations and returns `None` for expressions that need a
/// fuller Postgres evaluator or have destination-specific behavior. That
/// includes casts and column type modifiers that would change the literal's
/// value, since destinations receive the literal as the unmodified type.
pub fn parse_default_expression(
    expression: &str,
    typ: &Type,
    modifier: i32,
) -> Option<DefaultExpression> {
    let expression = normalize_postgres_expression(expression, typ);
    if expression.is_empty() || expression.eq_ignore_ascii_case("null") {
        return None;
    }

    // A lone string literal's contents are data, not SQL, so text such as
    // `'select ::'` must not trip the expression checks.
    if !is_string_literal(expression) && is_unsupported_portability_boundary(expression) {
        return None;
    }

    let parsed = if is_string_literal(expression) {
        parse_string_literal(expression, typ)?
    } else if is_numeric_literal(expression) {
        parse_numeric_literal(expression, typ)
    } else if is_bool_literal(expression) {
        parse_bool_literal(expression, typ)
    } else {
        return None;
    };

    keeps_value_in_column(&parsed, typ, modifier).then_some(parsed)
}

/// Returns whether Postgres stores `expression` unchanged in a column of `typ`
/// with type modifier `modifier`.
fn keeps_value_in_column(expression: &DefaultExpression, typ: &Type, modifier: i32) -> bool {
    // Integer columns round fractional values.
    if is_integer_type(typ)
        && let DefaultExpression::NumericLiteral(literal) = expression
    {
        return !literal.contains('.');
    }

    if modifier < 0 {
        return true;
    }

    match (typ, expression) {
        (&Type::VARCHAR, DefaultExpression::StringLiteral(literal)) => {
            string_literal_length(literal).is_some_and(|length| length <= modifier - 4)
        }
        (&Type::BPCHAR, DefaultExpression::StringLiteral(literal)) => {
            string_literal_length(literal).is_some_and(|length| length == modifier - 4)
        }
        (&Type::NUMERIC, DefaultExpression::NumericLiteral(literal)) => {
            let fraction_digits = literal.split_once('.').map_or(0, |(_, fraction)| fraction.len());
            numeric_modifiers(modifier)
                .and_then(|modifiers| usize::try_from(modifiers.s).ok())
                .is_some_and(|scale| fraction_digits <= scale)
        }
        (
            &Type::TIME | &Type::TIMETZ | &Type::TIMESTAMP | &Type::TIMESTAMPTZ,
            DefaultExpression::TimeLiteral(literal)
            | DefaultExpression::TimeTzLiteral(literal)
            | DefaultExpression::TimestampLiteral(literal)
            | DefaultExpression::TimestampTzLiteral(literal),
        ) => {
            i32::try_from(fractional_second_digits(literal)).is_ok_and(|digits| digits <= modifier)
        }
        _ => false,
    }
}

/// The type a domain is built on, after resolving nested domains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DomainBaseType<'a> {
    /// OID of the base type.
    pub oid: u32,
    /// Type modifier of the innermost domain, or `-1` for none.
    pub modifier: i32,
    /// `format_type` output for the base type and modifier.
    pub formatted_type: &'a str,
}

/// Returns the default ETL replicates for a column, or `None` when no
/// destination can reproduce the value Postgres stores.
///
/// Built-in types keep their default, which destinations parse themselves.
/// ETL replicates any other type as text: the type's output for each value.
/// Such a column keeps a default that is one string literal cast to the
/// column's own unmodified type, as enum defaults render; Postgres has then
/// already run the type's input function.
///
/// A domain default renders as a value of `base_type`, before the domain's
/// type modifier pads or rounds it. When the base type is built in, unmodified,
/// and prints its values only under settings ETL pins, and the default is one
/// constant of it, the constant's text is what Postgres stores, so the default
/// becomes that text as a string literal. Constants render with
/// `etl.describe_table_schema`'s pinned output settings, as replicated values
/// do. Defaults that convert a value, such as an integer domain's `1.5`, are
/// not constants of the base type and are dropped.
pub fn replicated_column_default(
    type_oid: u32,
    formatted_type: &str,
    base_type: Option<DomainBaseType<'_>>,
    expression: String,
) -> Option<String> {
    if Type::from_oid(type_oid).is_some() || own_type_literal(&expression, formatted_type).is_some()
    {
        return Some(expression);
    }

    let base_type = base_type?;
    let typ = Type::from_oid(base_type.oid)?;
    if base_type.modifier >= 0 || !has_pinned_output(&typ) {
        return None;
    }

    let value = base_constant_text(expression.trim(), &typ, base_type.formatted_type)?;

    Some(format!("'{}'", value.replace('\'', "''")))
}

/// Returns whether a built-in type's text output depends only on the settings
/// ETL pins on its connections and on `etl.describe_table_schema`.
///
/// Other types, such as the `reg*` types, which print names relative to
/// `search_path`, and `money`, which follows `lc_monetary`, can render a
/// default differently from the values ETL replicates.
fn has_pinned_output(typ: &Type) -> bool {
    let typ = match typ.kind() {
        Kind::Array(element) => element,
        _ => typ,
    };

    matches!(
        typ,
        &Type::BOOL
            | &Type::INT2
            | &Type::INT4
            | &Type::INT8
            | &Type::NUMERIC
            | &Type::FLOAT4
            | &Type::FLOAT8
            | &Type::TEXT
            | &Type::VARCHAR
            | &Type::BPCHAR
            | &Type::NAME
            | &Type::CHAR
            | &Type::DATE
            | &Type::TIME
            | &Type::TIMETZ
            | &Type::TIMESTAMP
            | &Type::TIMESTAMPTZ
            | &Type::INTERVAL
            | &Type::UUID
            | &Type::JSON
            | &Type::JSONB
            | &Type::BYTEA
            | &Type::INET
            | &Type::CIDR
            | &Type::MACADDR
            | &Type::MACADDR8
    )
}

/// Returns the string literal of `expression` when it is one string literal
/// cast to `formatted_type`, which must carry no type modifier.
fn own_type_literal<'a>(expression: &'a str, formatted_type: &str) -> Option<&'a str> {
    if formatted_type.contains('(') {
        return None;
    }

    let expression = expression.trim();
    let cast_start = top_level_cast_start(expression)?;
    let cast_subject = expression.get(..cast_start)?.trim();
    let cast_type = expression.get(cast_start.checked_add(2)?..)?.trim();

    (cast_type == formatted_type && is_string_literal(cast_subject)).then_some(cast_subject)
}

/// Returns the output text of a domain default that is one constant of the
/// built-in base type `typ`.
///
/// `pg_get_expr` prints most constants as a string literal cast to their type,
/// but prints positive integer and numeric constants and booleans bare.
fn base_constant_text(expression: &str, typ: &Type, formatted_type: &str) -> Option<String> {
    if let Some(literal) = own_type_literal(expression, formatted_type) {
        return unquote_postgres_string_literal(literal);
    }

    match typ {
        // The boolean output function prints `t` and `f`.
        &Type::BOOL if expression == "true" => Some("t".to_owned()),
        &Type::BOOL if expression == "false" => Some("f".to_owned()),
        // A fraction is a numeric constant that the integer cast rounds.
        typ if is_integer_type(typ) && expression.bytes().all(|byte| byte.is_ascii_digit()) => {
            (!expression.is_empty()).then(|| expression.to_owned())
        }
        // Negative constants render as cast string literals, so a bare one
        // starts and ends with a digit.
        &Type::NUMERIC
            if is_numeric_literal(expression)
                && expression.starts_with(|ch: char| ch.is_ascii_digit())
                && expression.ends_with(|ch: char| ch.is_ascii_digit()) =>
        {
            Some(expression.to_owned())
        }
        _ => None,
    }
}

/// Returns the character length of a SQL string literal.
fn string_literal_length(literal: &str) -> Option<i32> {
    i32::try_from(unquote_postgres_string_literal(literal)?.chars().count()).ok()
}

/// Returns the number of fractional-second digits in a time or timestamp
/// literal.
///
/// Temporal type modifiers are the raw precision, with no `VARHDRSZ` offset.
fn fractional_second_digits(literal: &str) -> usize {
    literal
        .rsplit_once('.')
        .map_or(0, |(_, rest)| rest.bytes().take_while(u8::is_ascii_digit).count())
}

/// Normalizes PostgreSQL-specific expression wrappers.
fn normalize_postgres_expression<'a>(expression: &'a str, typ: &Type) -> &'a str {
    let mut expression = expression.trim();
    let max_iterations = expression.len();

    for _ in 0..max_iterations {
        let stripped = strip_outer_parens(strip_postgres_cast(expression, typ));
        if stripped == expression {
            return expression;
        }

        if stripped.len() >= expression.len() {
            warn_default_parser_guard(
                "normalization rewrite did not shrink expression",
                expression.len(),
                None,
            );

            return expression;
        }

        expression = stripped;
    }

    warn_default_parser_guard("normalization reached iteration limit", expression.len(), None);

    expression
}

/// Strips a trailing Postgres type cast that keeps the value of a `typ` column.
fn strip_postgres_cast<'a>(expression: &'a str, typ: &Type) -> &'a str {
    let Some(cast_start) = top_level_cast_start(expression) else {
        return expression;
    };

    let Some(type_start) = cast_start.checked_add(2) else {
        warn_default_parser_guard("cast suffix index overflow", expression.len(), Some(cast_start));

        return expression;
    };

    let Some(type_name) = expression.get(type_start..) else {
        warn_default_parser_guard(
            "cast suffix index out of bounds",
            expression.len(),
            Some(type_start),
        );

        return expression;
    };

    let Some(cast_subject) = expression.get(..cast_start) else {
        warn_default_parser_guard(
            "cast subject index out of bounds",
            expression.len(),
            Some(cast_start),
        );

        return expression;
    };

    let type_name = type_name.trim();
    let cast_subject = cast_subject.trim();
    if is_cast_type_name(type_name)
        && is_value_preserving_cast(type_name, typ)
        && !has_top_level_binary_operator(cast_subject)
    {
        cast_subject
    } else {
        expression
    }
}

/// Finds a top-level `::` cast in an expression.
fn top_level_cast_start(expression: &str) -> Option<usize> {
    let bytes = expression.as_bytes();
    let mut index = 0;
    let mut paren_depth: usize = 0;
    let mut in_string = false;

    while index < bytes.len() {
        match bytes[index] {
            b'\'' => {
                in_string = !in_string;
                index = advance_index(index, 1, bytes.len());
                while in_string && index < bytes.len() {
                    if bytes[index] == b'\'' {
                        if next_byte_is(bytes, index, b'\'') {
                            index = advance_index(index, 2, bytes.len());
                        } else {
                            in_string = false;
                            index = advance_index(index, 1, bytes.len());
                        }
                    } else {
                        index = advance_index(index, 1, bytes.len());
                    }
                }
            }
            b'(' if !in_string => {
                let Some(new_depth) = paren_depth.checked_add(1) else {
                    warn_default_parser_guard(
                        "cast parser parenthesis depth overflow",
                        bytes.len(),
                        Some(index),
                    );

                    return None;
                };
                paren_depth = new_depth;
                index = advance_index(index, 1, bytes.len());
            }
            b')' if !in_string => {
                paren_depth = paren_depth.saturating_sub(1);
                index = advance_index(index, 1, bytes.len());
            }
            b':' if !in_string && paren_depth == 0 && next_byte_is(bytes, index, b':') => {
                return Some(index);
            }
            _ => index = advance_index(index, 1, bytes.len()),
        }
    }

    None
}

/// Returns whether a cast suffix looks like a plain Postgres type name.
fn is_cast_type_name(type_name: &str) -> bool {
    !type_name.is_empty()
        && type_name.chars().all(|ch| {
            ch.is_ascii_alphanumeric()
                || matches!(ch, '_' | ' ' | '"' | '.' | '[' | ']' | '(' | ')' | ',')
        })
}

/// Returns whether a cast to `type_name` keeps the value once Postgres
/// converts the result to the column type `typ`.
///
/// Modifiers truncate or round. `bpchar` trims trailing blanks, `"char"` keeps
/// one byte, `name` keeps 63 bytes, `real` loses precision when converted to
/// another type, and integer casts round fractions for non-integer columns.
///
/// Some conversions read settings of the session that evaluates the default,
/// so the value they store is not fixed. A text-like column stores another
/// type's output, which follows `DateStyle`, `IntervalStyle`,
/// `extra_float_digits`, `TimeZone`, or `bytea_output` for built-in types, so
/// it only keeps casts to text types and to schema-qualified types. ETL reads
/// defaults with `search_path = pg_catalog`, so only user-defined types, such
/// as the enums ETL replicates as text, are qualified. A domain over a
/// session-dependent type still passes. A temporal or interval column parses
/// text with `DateStyle`, `IntervalStyle`, or `TimeZone`, so it keeps no text
/// casts. Conversions to or from `timestamp with time zone`, and from `time`
/// to `time with time zone`, read `TimeZone`.
fn is_value_preserving_cast(type_name: &str, typ: &Type) -> bool {
    if type_name.contains('(') {
        return false;
    }

    let type_name = type_name.to_ascii_lowercase();
    if is_text_type(typ) {
        return match type_name.as_str() {
            "text" | "character varying" | "varchar" => *typ != Type::CHAR && *typ != Type::NAME,
            "name" => *typ == Type::NAME,
            "bpchar" | "character" | "char" => *typ == Type::BPCHAR,
            "\"char\"" => *typ == Type::CHAR,
            user_type => user_type.contains('.'),
        };
    }

    match type_name.as_str() {
        "text" | "character varying" | "varchar" | "name" => !is_temporal_type(typ),
        "bpchar" | "character" | "char" | "\"char\"" => false,
        "real" | "float4" => *typ == Type::FLOAT4,
        "timestamp with time zone" | "timestamptz" => *typ == Type::TIMESTAMPTZ,
        "timestamp without time zone" | "timestamp" | "date" => *typ != Type::TIMESTAMPTZ,
        "time without time zone" | "time" => *typ != Type::TIMETZ,
        "smallint" | "integer" | "bigint" | "int2" | "int4" | "int8" | "int" => {
            is_integer_type(typ)
        }
        _ => true,
    }
}

/// Returns whether a Postgres type parses text with session settings.
fn is_temporal_type(typ: &Type) -> bool {
    matches!(
        typ,
        &Type::DATE
            | &Type::TIME
            | &Type::TIMETZ
            | &Type::TIMESTAMP
            | &Type::TIMESTAMPTZ
            | &Type::INTERVAL
    )
}

/// Returns whether a Postgres type is text-like.
fn is_text_type(typ: &Type) -> bool {
    matches!(typ, &Type::CHAR | &Type::BPCHAR | &Type::VARCHAR | &Type::NAME | &Type::TEXT)
}

/// Returns whether a Postgres type is an integer type.
fn is_integer_type(typ: &Type) -> bool {
    matches!(typ, &Type::INT2 | &Type::INT4 | &Type::INT8)
}

/// Returns whether a Postgres type is numeric-like.
fn is_numeric_type(typ: &Type) -> bool {
    matches!(
        typ,
        &Type::INT2
            | &Type::INT4
            | &Type::INT8
            | &Type::FLOAT4
            | &Type::FLOAT8
            | &Type::NUMERIC
            | &Type::OID
    )
}

/// Returns a SQL string literal for a parser-validated simple literal.
fn quote_simple_string_literal(expression: &str) -> String {
    format!("'{expression}'")
}

/// Decodes a PostgreSQL SQL single-quoted string literal.
///
/// The returned value contains semantic string content rather than SQL quoting,
/// allowing destinations with different escape rules to quote it in their own
/// dialect.
pub fn unquote_postgres_string_literal(expression: &str) -> Option<String> {
    if !is_string_literal(expression) {
        return None;
    }

    let end = expression.len().checked_sub(1)?;
    Some(expression.get(1..end)?.replace("''", "'"))
}

/// Returns whether an expression contains a top-level binary operator.
fn has_top_level_binary_operator(expression: &str) -> bool {
    let bytes = expression.as_bytes();
    let mut index = 0;
    let mut paren_depth: usize = 0;

    while index < bytes.len() {
        match bytes[index] {
            b'\'' => {
                index = skip_string_literal(bytes, index);
            }
            b'(' => {
                let Some(new_depth) = paren_depth.checked_add(1) else {
                    warn_default_parser_guard(
                        "binary operator parser parenthesis depth overflow",
                        bytes.len(),
                        Some(index),
                    );

                    return true;
                };
                paren_depth = new_depth;
                index = advance_index(index, 1, bytes.len());
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                index = advance_index(index, 1, bytes.len());
            }
            b'+' | b'-' if paren_depth == 0 && index == 0 => {
                index = advance_index(index, 1, bytes.len());
            }
            b'+' | b'-' | b'*' | b'/' | b'%' if paren_depth == 0 => {
                return true;
            }
            b'|' if paren_depth == 0 && next_byte_is(bytes, index, b'|') => {
                return true;
            }
            _ => index = advance_index(index, 1, bytes.len()),
        }
    }

    false
}

/// Skips over a SQL single-quoted string literal.
fn skip_string_literal(bytes: &[u8], index: usize) -> usize {
    let Some(end) = string_literal_end(bytes, index) else {
        return bytes.len();
    };

    end
}

/// Returns the byte after a SQL single-quoted string literal.
fn string_literal_end(bytes: &[u8], mut index: usize) -> Option<usize> {
    if bytes.get(index) != Some(&b'\'') {
        return None;
    }

    index = advance_index(index, 1, bytes.len());

    while index < bytes.len() {
        if bytes[index] == b'\'' {
            if next_byte_is(bytes, index, b'\'') {
                index = advance_index(index, 2, bytes.len());
            } else {
                return Some(advance_index(index, 1, bytes.len()));
            }
        } else {
            index = advance_index(index, 1, bytes.len());
        }
    }

    None
}

/// Advances a byte index, capping at the input length on overflow.
fn advance_index(index: usize, amount: usize, len: usize) -> usize {
    index.checked_add(amount).unwrap_or(len).min(len)
}

/// Returns whether the byte after `index` equals `expected`.
fn next_byte_is(bytes: &[u8], index: usize, expected: u8) -> bool {
    index
        .checked_add(1)
        .and_then(|next_index| bytes.get(next_index))
        .is_some_and(|byte| *byte == expected)
}

/// Logs a defensive parser guard without including source default contents.
fn warn_default_parser_guard(
    reason: &'static str,
    expression_len: usize,
    byte_index: Option<usize>,
) {
    if let Some(byte_index) = byte_index {
        warn!(reason, expression_len, byte_index, "default expression parser hit defensive guard");
    } else {
        warn!(reason, expression_len, "default expression parser hit defensive guard");
    }
}

/// Returns whether a string starts with an ASCII prefix, ignoring case.
fn starts_with_ignore_ascii_case(value: &str, prefix: &str) -> bool {
    value
        .as_bytes()
        .get(..prefix.len())
        .is_some_and(|value| value.eq_ignore_ascii_case(prefix.as_bytes()))
}

/// Returns whether a string contains an ASCII needle, ignoring case.
fn contains_ignore_ascii_case(value: &str, needle: &str) -> bool {
    let needle = needle.as_bytes();
    !needle.is_empty()
        && value.as_bytes().windows(needle.len()).any(|window| window.eq_ignore_ascii_case(needle))
}

/// Strips one pair of wrapping parentheses around an entire expression.
fn strip_outer_parens(expression: &str) -> &str {
    let expression = expression.trim();
    if !expression.starts_with('(') || !expression.ends_with(')') {
        return expression;
    }

    let bytes = expression.as_bytes();
    let mut depth = 0usize;
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'\'' => {
                index = skip_string_literal(bytes, index);
            }
            b'(' => {
                let Some(new_depth) = depth.checked_add(1) else {
                    warn_default_parser_guard(
                        "outer parenthesis parser depth overflow",
                        bytes.len(),
                        Some(index),
                    );

                    return expression;
                };
                depth = new_depth;
                index = advance_index(index, 1, bytes.len());
            }
            b')' => {
                let Some(new_depth) = depth.checked_sub(1) else {
                    warn_default_parser_guard(
                        "outer parenthesis parser depth underflow",
                        bytes.len(),
                        Some(index),
                    );

                    return expression;
                };
                depth = new_depth;
                if depth == 0 && index != bytes.len().saturating_sub(1) {
                    return expression;
                }
                index = advance_index(index, 1, bytes.len());
            }
            _ => index = advance_index(index, 1, bytes.len()),
        }
    }

    if depth != 0 {
        return expression;
    }

    let Some(end) = expression.len().checked_sub(1) else {
        return expression;
    };

    expression.get(1..end).map_or(expression, str::trim)
}

/// Returns whether an expression is exactly one SQL string literal.
fn is_string_literal(expression: &str) -> bool {
    string_literal_end(expression.as_bytes(), 0).is_some_and(|end| end == expression.len())
}

/// Returns whether an expression is a numeric SQL literal.
fn is_numeric_literal(expression: &str) -> bool {
    let mut chars = expression.chars().peekable();
    if matches!(chars.peek(), Some('+' | '-')) {
        chars.next();
    }

    let mut has_digit = false;
    let mut has_decimal = false;
    for ch in chars {
        if ch.is_ascii_digit() {
            has_digit = true;
        } else if ch == '.' && !has_decimal {
            has_decimal = true;
        } else {
            return false;
        }
    }

    has_digit
}

/// Returns whether an expression is a SQL boolean literal.
fn is_bool_literal(expression: &str) -> bool {
    expression.eq_ignore_ascii_case("true") || expression.eq_ignore_ascii_case("false")
}

/// Returns whether an expression crosses a known portability boundary.
fn is_unsupported_portability_boundary(expression: &str) -> bool {
    starts_with_ignore_ascii_case(expression, "nextval(")
        || contains_ignore_ascii_case(expression, "select ")
        || expression.contains("::")
        || starts_with_ignore_ascii_case(expression, "array[")
        || starts_with_ignore_ascii_case(expression, "array ")
}

/// Parses string literals, including type-shaped literals.
fn parse_string_literal(expression: &str, typ: &Type) -> Option<DefaultExpression> {
    match typ {
        &Type::BOOL => {
            let expression = unquote_postgres_string_literal(expression)?;
            is_bool_literal(&expression).then_some(DefaultExpression::BooleanLiteral(expression))
        }
        typ if is_numeric_type(typ) => {
            let expression = unquote_postgres_string_literal(expression)?;
            is_numeric_literal(&expression).then_some(DefaultExpression::NumericLiteral(expression))
        }
        &Type::DATE => Some(DefaultExpression::DateLiteral(expression.to_owned())),
        &Type::TIME => Some(DefaultExpression::TimeLiteral(expression.to_owned())),
        &Type::TIMETZ => Some(DefaultExpression::TimeTzLiteral(expression.to_owned())),
        &Type::TIMESTAMP => Some(DefaultExpression::TimestampLiteral(expression.to_owned())),
        &Type::TIMESTAMPTZ => Some(DefaultExpression::TimestampTzLiteral(expression.to_owned())),
        &Type::INTERVAL => Some(DefaultExpression::IntervalLiteral(expression.to_owned())),
        &Type::JSON | &Type::JSONB => Some(DefaultExpression::JsonLiteral(expression.to_owned())),
        _ => Some(DefaultExpression::StringLiteral(expression.to_owned())),
    }
}

/// Parses numeric literals, using text-like column types to disambiguate.
fn parse_numeric_literal(expression: &str, typ: &Type) -> DefaultExpression {
    if is_text_type(typ) {
        DefaultExpression::StringLiteral(quote_simple_string_literal(expression))
    } else {
        DefaultExpression::NumericLiteral(expression.to_owned())
    }
}

/// Parses boolean literals, using text-like column types to disambiguate.
fn parse_bool_literal(expression: &str, typ: &Type) -> DefaultExpression {
    if is_text_type(typ) {
        DefaultExpression::StringLiteral(quote_simple_string_literal(expression))
    } else {
        DefaultExpression::BooleanLiteral(expression.to_owned())
    }
}

#[cfg(test)]
#[path = "default_expression_test.rs"]
mod tests;
