//! Parsing and destination encoding compatibility.

use etl_json::{Json, MAX_JSON_NESTING_DEPTH};
use serde_json::Value;

#[test]
fn text_and_embedded_json_match_serde_json() {
    for input in [
        r#"{"z": 0, "x": 1, "x": 2, "\u0078": 3, "a": {"b": false, "a": true}}"#,
        r#"[null, "null", [], {}, "雪", "\ud83d\ude80", "\u0000", "\n\t"]"#,
        &format!(r#"["{}", "{}", "雪"]"#, "é".repeat(125), "雪".repeat(256)),
    ] {
        let expected: Value = serde_json::from_str(input).unwrap();
        let parsed: Json = input.parse().unwrap();

        assert_eq!(parsed.to_string(), expected.to_string());
        assert_eq!(format!("{parsed:#}"), format!("{expected:#}"));
        assert_eq!(serde_json::to_vec(&parsed).unwrap(), serde_json::to_vec(&expected).unwrap());
        assert_eq!(parsed, serde_json::from_str::<Json>(input).unwrap());
        assert_eq!(parsed, Json::from(expected.clone()));
        assert_eq!(Value::try_from(parsed).unwrap(), expected);
    }
}

#[test]
fn duplicate_keys_keep_the_last_value_in_wide_objects() {
    for count in [3, 4, 5, 1024, 4097] {
        let entries = (0..count).rev().map(|i| format!(r#""k{i}":{i}"#)).collect::<Vec<_>>();
        let input = format!(r#"{{"k0":false,{},"\u006b0":[1,2]}}"#, entries.join(","));
        let expected: Value = input.parse().unwrap();
        let document: Json = input.parse().unwrap();

        assert_eq!(document.to_string(), expected.to_string());
        assert_eq!(document, Json::from(expected.clone()));
        assert_eq!(Value::try_from(document).unwrap(), expected);
    }
}

#[test]
fn rejects_invalid_and_incomplete_documents() {
    for input in [
        "",
        "{",
        "[1,]",
        "0x10",
        "01",
        "1.",
        "1e",
        "NaN",
        "Infinity",
        "true false",
        r#""\ud800""#,
        r#""\udc00""#,
        r#""\u雪""#,
        r#""\q""#,
        r#"{"a":"雪"#,
    ] {
        assert!(input.parse::<Json>().is_err(), "{input}");
    }
}

#[test]
fn nesting_is_bounded_for_arrays_and_objects() {
    for (open, close) in [("[", "]"), (r#"{"key":"#, "}")] {
        let input = format!(
            "{}0{}",
            open.repeat(MAX_JSON_NESTING_DEPTH),
            close.repeat(MAX_JSON_NESTING_DEPTH)
        );
        let document: Json = input.parse().unwrap();

        assert_eq!(document.to_string(), input);
        assert!(format!("{open}{input}{close}").parse::<Json>().is_err());
    }
}

#[cfg(feature = "serde-json-arbitrary-precision")]
#[test]
fn conversion_to_value_preserves_postgres_numbers() {
    let input = r#"{"price":19.90,"quantity":18446744073709551616,"scale":1e+5}"#;
    let document: Json = input.parse().unwrap();

    let value = Value::try_from(document).unwrap();

    assert_eq!(value.to_string(), input);
}

#[test]
fn both_writers_preserve_json_numbers() {
    let input = "[-0,1.00,1E309,0.1000000000000000000001,18446744073709551616]";
    let expected = "[-0,1.00,1e+309,0.1000000000000000000001,18446744073709551616]";

    let document: Json = input.parse().unwrap();

    assert_eq!(document.to_string(), expected);
    assert_eq!(serde_json::to_string(&document).unwrap(), expected);
}
