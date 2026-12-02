use super::*;

#[test]
fn quote_identifier_escapes_embedded_quotes() {
    assert_eq!(quote_identifier("plain"), "\"plain\"");
    assert_eq!(quote_identifier("has\"quote"), "\"has\\\"quote\"");
    assert_eq!(quote_identifier("path\\name"), "\"path\\\\name\"");
    assert_eq!(quote_identifier("line\nbreak"), "\"line\\nbreak\"");
}

#[test]
fn quote_string_literal_escapes_backslashes_and_quotes() {
    let cases = [
        ("plain", "'plain'"),
        ("it's", "'it\\'s'"),
        ("C:\\temp", "'C:\\\\temp'"),
        ("abc\\", "'abc\\\\'"),
        ("has\"quote", "'has\"quote'"),
        ("line\nbreak", "'line\\nbreak'"),
        (r"C:\temp'; select 1; --", r"'C:\\temp\'; select 1; --'"),
    ];

    for (value, expected) in cases {
        let literal = quote_string_literal(value);

        assert_eq!(literal, expected);
    }
}
