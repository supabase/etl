use super::*;

#[test]
fn quote_identifier_cases() {
    let cases = [("my_table", r#""my_table""#), (r#"my"table"#, r#""my""table""#), ("", r#""""#)];
    for (input, expected) in cases {
        assert_eq!(quote_identifier(input), expected, "input: {input:?}");
    }
}

#[test]
fn quote_string_literal_escapes_single_quotes_and_backslashes() {
    assert_eq!(quote_string_literal(r#"a_b%c\d'e"#), r#"'a_b%c\\d''e'"#);
    assert_eq!(quote_string_literal("line\nnext"), r#"'line\nnext'"#);
}
