use tokio_postgres::types::Type;

use super::*;
use crate::{
    error::ErrorKind, schema::ColumnSchema, test_utils::replication_stream::parse_copy_row,
};

/// Creates a test column schema with sensible defaults.
fn test_column(
    name: &str,
    typ: Type,
    ordinal_position: i32,
    nullable: bool,
    primary_key: bool,
) -> ColumnSchema {
    ColumnSchema::new(name.to_owned(), typ, -1, ordinal_position, nullable)
        .with_primary_key_ordinal_position(if primary_key { Some(1) } else { None })
}

fn create_test_column_schemas() -> Vec<ColumnSchema> {
    vec![
        test_column("id", Type::INT4, 1, false, true),
        test_column("name", Type::TEXT, 2, true, false),
        test_column("active", Type::BOOL, 3, false, false),
    ]
}

fn create_single_column_schema(name: &str, typ: Type) -> Vec<ColumnSchema> {
    vec![test_column(name, typ, 1, false, false)]
}

#[test]
fn try_from_simple_row() {
    let column_schemas = create_test_column_schemas();
    let row_data = b"123\tJohn Doe\tt\n";

    let result = parse_copy_row(row_data, &column_schemas).unwrap();

    assert_eq!(result.values().len(), 3);
    assert_eq!(result.values()[0], Cell::I32(123));
    assert_eq!(result.values()[1], Cell::String("John Doe".to_owned()));
    assert_eq!(result.values()[2], Cell::Bool(true));
}

#[test]
fn try_from_with_null_values() {
    let column_schemas = create_test_column_schemas();
    let row_data = b"456\t\\N\tf\n";

    let result = parse_copy_row(row_data, &column_schemas).unwrap();

    assert_eq!(result.values().len(), 3);
    assert_eq!(result.values()[0], Cell::I32(456));
    assert_eq!(result.values()[1], Cell::Null);
    assert_eq!(result.values()[2], Cell::Bool(false));
}

#[test]
fn try_from_empty_strings() {
    let column_schemas = create_test_column_schemas();
    let row_data = b"0\t\tf\n";

    let result = parse_copy_row(row_data, &column_schemas).unwrap();

    assert_eq!(result.values().len(), 3);
    assert_eq!(result.values()[0], Cell::I32(0));
    assert_eq!(result.values()[1], Cell::String("".to_owned()));
    assert_eq!(result.values()[2], Cell::Bool(false));
}

#[test]
fn try_from_single_column() {
    let column_schemas = create_single_column_schema("value", Type::INT4);
    let row_data = b"42\n";

    let result = parse_copy_row(row_data, &column_schemas).unwrap();

    assert_eq!(result.values().len(), 1);
    assert_eq!(result.values()[0], Cell::I32(42));
}

#[test]
fn try_from_multiple_columns_different_types() {
    let column_schemas = [
        test_column("int_col", Type::INT4, 1, false, false),
        test_column("float_col", Type::FLOAT8, 2, false, false),
        test_column("text_col", Type::TEXT, 3, false, false),
        test_column("bool_col", Type::BOOL, 4, false, false),
    ];

    let row_data = b"123\t3.15\tHello World\tt\n";

    let result = parse_copy_row(row_data, &column_schemas).unwrap();

    assert_eq!(result.values().len(), 4);
    assert_eq!(result.values()[0], Cell::I32(123));
    assert_eq!(result.values()[1], Cell::F64(3.15));
    assert_eq!(result.values()[2], Cell::String("Hello World".to_owned()));
    assert_eq!(result.values()[3], Cell::Bool(true));
}

#[test]
fn try_from_not_terminated() {
    let column_schemas = create_single_column_schema("value", Type::INT4);
    let row_data = b"42"; // Missing newline

    let result = parse_copy_row(row_data, &column_schemas);

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(matches!(err.kind(), ErrorKind::ConversionError));
    assert!(err.to_string().contains("Row data not properly terminated"));
}

#[test]
fn try_from_trailing_backslash_with_no_terminator() {
    let column_schemas = create_single_column_schema("value", Type::TEXT);
    let row_data = b"text\\"; // Dangling escape byte, no following character at all

    let result = parse_copy_row(row_data, &column_schemas);

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert!(matches!(err.kind(), ErrorKind::ConversionError));
    assert!(err.to_string().contains("Row data not properly terminated"));
}

#[test]
fn try_from_column_count_mismatch() {
    let column_schemas = create_test_column_schemas();
    let row_data = b"123\tJohn\n";

    let result_empty = parse_copy_row(row_data, &column_schemas);
    assert!(result_empty.is_err());
    let err = result_empty.unwrap_err();
    assert_eq!(
        err.description(),
        Some("Postgres COPY row contains fewer columns than the table schema")
    );
    assert_eq!(
        err.detail(),
        Some(
            "The table schema expects 3 replicated columns, but the COPY row contains 2. The next \
             missing column is 'active' at position 3."
        )
    );
}

#[test]
fn try_from_too_many_columns() {
    let column_schemas = create_test_column_schemas();
    let row_data = b"123\tJohn\tt\textra\n";

    let result = parse_copy_row(row_data, &column_schemas);

    assert!(result.is_err());
    let err = result.unwrap_err();
    assert_eq!(
        err.description(),
        Some("Postgres COPY row contains more columns than the table schema")
    );
    assert_eq!(
        err.detail(),
        Some(
            "The table schema expects 3 replicated columns, but the COPY row contains at least 4. \
             The first extra field is at position 4."
        )
    );
}

#[test]
fn try_from_invalid_utf8() {
    let column_schemas = create_single_column_schema("value", Type::TEXT);
    let row_data = &[0xFF, 0xFE, 0xFD, b'\n']; // Invalid UTF-8

    let result = parse_copy_row(row_data, &column_schemas);

    assert!(result.is_err());
}

#[test]
fn try_from_parsing_error() {
    let column_schemas = create_single_column_schema("number", Type::INT4);
    let row_data = b"not_a_number\n";

    let result = parse_copy_row(row_data, &column_schemas);

    assert!(result.is_err());
}

#[test]
fn try_from_trailing_escape() {
    let column_schemas = create_single_column_schema("data", Type::TEXT);

    let row_data = b"Text\\\\\n";
    let result = parse_copy_row(row_data, &column_schemas).unwrap();

    assert_eq!(result.values().len(), 1);
    assert_eq!(result.values()[0], Cell::String("Text\\".to_owned()));
}

#[test]
fn try_from_whitespace_handling() {
    let column_schemas = create_test_column_schemas();

    let row_data = b"123\t John Doe \tt\n";
    let result = parse_copy_row(row_data, &column_schemas).unwrap();

    assert_eq!(result.values().len(), 3);
    assert_eq!(result.values()[0], Cell::I32(123));
    assert_eq!(result.values()[1], Cell::String(" John Doe ".to_owned())); // Spaces preserved
    assert_eq!(result.values()[2], Cell::Bool(true));
}

#[test]
fn try_from_large_row() {
    let mut column_schemas = Vec::new();
    let mut expected_row = String::new();

    for i in 0i32..50 {
        column_schemas.push(test_column(&format!("col{i}"), Type::INT4, i + 1, false, false));
        if i > 0 {
            expected_row.push('\t');
        }
        expected_row.push_str(&i.to_string());
    }
    expected_row.push('\n');

    let result = parse_copy_row(expected_row.as_bytes(), &column_schemas).unwrap();

    assert_eq!(result.values().len(), 50);
    for i in 0..50 {
        assert_eq!(result.values()[i], Cell::I32(i as i32));
    }
}

#[test]
fn try_from_empty_row_with_columns() {
    let column_schemas = create_test_column_schemas();
    let row_data = b"\t\t\n"; // Empty values but correct number of tabs

    let result = parse_copy_row(row_data, &column_schemas);

    assert!(result.is_err());
}

#[test]
fn try_from_postgres_delimiter_escaping() {
    let column_schemas = [
        test_column("col1", Type::TEXT, 1, false, false),
        test_column("col2", Type::TEXT, 2, false, false),
    ];

    // Postgres escapes tab characters in data with \\t
    let row_data = b"value\\twith\\ttabs\tnormal\\tvalue\n";
    let result = parse_copy_row(row_data, &column_schemas).unwrap();

    assert_eq!(result.values()[0], Cell::String("value\twith\ttabs".to_owned()));
    assert_eq!(result.values()[1], Cell::String("normal\tvalue".to_owned()));
}

#[test]
fn try_from_postgres_escape_at_field_boundaries() {
    let column_schemas = [
        test_column("col1", Type::TEXT, 1, false, false),
        test_column("col2", Type::TEXT, 2, false, false),
        test_column("col3", Type::TEXT, 3, false, false),
    ];

    // Escapes at the beginning, middle, and end of fields
    let row_data = b"\\tstart\tmiddle\\nvalue\tend\\r\n";
    let result = parse_copy_row(row_data, &column_schemas).unwrap();

    assert_eq!(result.values()[0], Cell::String("\tstart".to_owned()));
    assert_eq!(result.values()[1], Cell::String("middle\nvalue".to_owned()));
    assert_eq!(result.values()[2], Cell::String("end\r".to_owned()));
}

#[test]
fn try_from_postgres_multibyte_with_escapes() {
    let column_schemas = create_single_column_schema("data", Type::TEXT);

    // Unicode text with escape sequences (testing multibyte character
    // handling)
    let row_data = "Hello\\t🌍\\nWorld\\r测试".as_bytes();
    let mut row_with_newline = row_data.to_vec();
    row_with_newline.push(b'\n');

    let result = parse_copy_row(&row_with_newline, &column_schemas).unwrap();

    assert_eq!(result.values()[0], Cell::String("Hello\t🌍\nWorld\r测试".to_owned()));
}

#[test]
fn try_from_postgres_escape_sequences() {
    let column_schemas = create_single_column_schema("data", Type::TEXT);

    // Comprehensive test of all escape sequences that Postgres COPY TO
    // produces
    let test_cases: Vec<(&[u8], &str)> = vec![
        // Control character escapes
        (b"\\b\n", "\u{0008}"), // backspace
        (b"\\f\n", "\u{000C}"), // form feed
        (b"\\n\n", "\n"),       // newline
        (b"\\r\n", "\r"),       // carriage return
        (b"\\t\n", "\t"),       // tab
        (b"\\v\n", "\u{000B}"), // vertical tab
        (b"\\\\\n", "\\"),      // backslash
        // Non-special characters (backslash removed, character kept)
        (b"\\x\n", "x"),   // letter
        (b"\\1\n", "1"),   // digit
        (b"\\!\n", "!"),   // punctuation
        (b"\\@\n", "@"),   // symbol
        (b"\\\"\n", "\""), // quote
        (b"value\\Ntail\n", "valueNtail"),
        // Complex patterns
        (b"\\\\A\n", "\\A"),
        ("Text\\bwith\\bbackspaces\n".as_bytes(), "Text\u{0008}with\u{0008}backspaces"),
        ("Form\\ffeed\\ftest\n".as_bytes(), "Form\u{000C}feed\u{000C}test"),
        ("Vertical\\vtab\\vtest\n".as_bytes(), "Vertical\u{000B}tab\u{000B}test"),
        ("Path\\\\to\\\\file.txt\n".as_bytes(), "Path\\to\\file.txt"),
        ("\\n\\n\\t\\t\\r\\r\n".as_bytes(), "\n\n\t\t\r\r"), // consecutive escapes
        // Mixed escape combinations
        ("Line1\\nTab:\\tBackslash:\\\\End\n".as_bytes(), "Line1\nTab:\tBackslash:\\End"),
    ];

    for (input, expected) in test_cases {
        let result = parse_copy_row(input, &column_schemas).unwrap();
        assert_eq!(
            result.values()[0],
            Cell::String(expected.to_owned()),
            "Failed for input: {:?}",
            str::from_utf8(input).unwrap_or("<invalid UTF-8>")
        );
    }
}

#[test]
fn try_from_postgres_null_handling() {
    let column_schemas = create_single_column_schema("data", Type::TEXT);

    // Test NULL marker vs empty string vs literal \N
    let test_cases: Vec<(&[u8], Cell)> = vec![
        (b"\\N\n", Cell::Null),                                 // NULL marker
        (b"\n", Cell::String("".to_owned())),                   // empty string
        ("\\\\N\n".as_bytes(), Cell::String("\\N".to_owned())), // literal \N
    ];

    for (input, expected) in test_cases {
        let result = parse_copy_row(input, &column_schemas).unwrap();
        assert_eq!(
            result.values()[0],
            expected,
            "Failed for input: {:?}",
            str::from_utf8(input).unwrap_or("<invalid UTF-8>")
        );
    }
}

#[test]
fn reused_unescape_buffer_does_not_leak_between_rows() {
    let column_schemas = vec![
        test_column("id", Type::INT4, 1, false, true),
        test_column("data", Type::TEXT, 2, false, false),
    ];
    let mut field_buffer = String::new();
    let mut parse = |row: &[u8]| {
        parse_table_row_from_postgres_copy_bytes(row, &column_schemas, &mut field_buffer)
    };

    let long = parse(b"1\tfirst\\tvalue with a long tail\n").unwrap();
    assert_eq!(long.values()[1], Cell::String("first\tvalue with a long tail".to_owned()));

    // A shorter escaped value must not keep the previous row's tail.
    let short = parse(b"2\ta\\nb\n").unwrap();
    assert_eq!(short.values()[1], Cell::String("a\nb".to_owned()));

    // This row fails after its escaped integer field filled the buffer.
    parse(b"1\\t2\tignored\n").unwrap_err();

    let after_failure = parse(b"3\t\\\\x\n").unwrap();
    assert_eq!(after_failure.values()[1], Cell::String("\\x".to_owned()));
}
