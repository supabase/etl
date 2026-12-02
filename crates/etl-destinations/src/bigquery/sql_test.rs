use super::*;

#[test]
fn quote_identifier_escapes_backticks_and_backslashes() {
    assert_eq!(
        quote_identifier(r#"pwn`name\suffix"#, "column").expect("quoted identifier"),
        r#"`pwn\`name\\suffix`"#
    );
}

#[test]
fn quote_identifier_rejects_control_chars() {
    let result = quote_identifier("bad\nname", "column");

    assert!(matches!(
        result,
        Err(err) if err.kind() == ErrorKind::DestinationTableNameInvalid
    ));
}

#[test]
fn quote_string_literal_escapes_quotes_backslashes_and_controls() {
    assert_eq!(quote_string_literal(r"don't C:\temp"), r"'don\'t C:\\temp'");
    assert_eq!(quote_string_literal("line\nnext\ttab\u{1}"), r"'line\nnext\ttab\u0001'");
}

#[test]
fn quote_string_literal_escapes_supplementary_unicode_as_scalar_values() {
    assert_eq!(
        quote_string_literal("é 中文 \u{ffff}\u{10000}😀\u{10ffff}"),
        "'é 中文 \u{ffff}\\U00010000\\U0001f600\\U0010ffff'"
    );
    assert_eq!(quote_string_literal(r"\U0001f600"), r"'\\U0001f600'");
}

#[test]
fn quote_table_path_quotes_entire_path() {
    assert_eq!(
        quote_table_path(&"project".to_owned(), &"data`set".to_owned(), &"table\\name".to_owned())
            .expect("quoted path"),
        r#"`project.data\`set.table\\name`"#
    );
}
