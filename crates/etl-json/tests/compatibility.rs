//! Parsing and destination encoding compatibility.

use etl_json::{Json, MAX_JSON_NESTING_DEPTH};
use jiter::{JiterErrorType, JsonErrorType};
use serde_json::Value;

#[test]
fn compact_output_appends_to_a_reusable_buffer() {
    let mut output = vec![0xff];
    let document: Json = r#"{ "b": "雪", "a": [1.00, null] }"#.parse().unwrap();

    document.write_compact(&mut output).unwrap();

    assert_eq!(output[0], 0xff);
    assert_eq!(&output[1..], r#"{"a":[1.00,null],"b":"雪"}"#.as_bytes());

    output.clear();
    "true".parse::<Json>().unwrap().write_compact(&mut output).unwrap();

    assert_eq!(output, b"true");
}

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
        assert_eq!(parsed, Json::from(expected));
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
        assert_eq!(document, Json::from(expected));
    }
}

#[test]
fn nested_duplicates_preserve_surrounding_values() {
    let number = "9".repeat(5000);
    let input = format!(
        r#"{{"b":0,"a":"first","b":[true,{{"n":0,"x":1,"n":{number}}},false],"c":"last"}}"#
    );
    let expected = format!(r#"{{"a":"first","b":[true,{{"n":{number},"x":1}},false],"c":"last"}}"#);

    let document: Json = input.parse().unwrap();

    assert_eq!(document.to_string(), expected);
    assert_eq!(serde_json::to_string(&document).unwrap(), expected);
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
        "[1,2,\n3,",
        r#"{"x":[1,{"bad":"\ud800"}],"x":2}"#,
    ] {
        assert!(input.parse::<Json>().is_err(), "{input}");
    }
}

#[test]
fn errors_use_the_original_byte_index_after_long_numbers() {
    let number = "9".repeat(5000);
    let input = format!(r#"["雪",{number},{number}]!"#);

    let error = input.parse::<Json>().unwrap_err();

    assert_eq!(error.error_type, JiterErrorType::JsonError(JsonErrorType::TrailingCharacters));
    assert_eq!(error.index, input.find('!').unwrap());
}

#[test]
fn long_integers_use_the_same_fraction_and_exponent_rules_as_short_ones() {
    // The last integer digit can be zero, including just before an exponent.
    let number = format!("-{}0", "9".repeat(5000));
    let input = format!(r#"["雪",{number}.00E7,{number}e-3]"#);
    let expected = format!(r#"["雪",{number}.00e+7,{number}e-3]"#);

    let document: Json = input.parse().unwrap();

    assert_eq!(document.to_string(), expected);
    assert_eq!(serde_json::to_string(&document).unwrap(), expected);

    let prefix = format!(r#"["雪",{number},"#);
    for suffix in [".]", "e+]", "e", ".0e-雪]", "!]"] {
        let short = format!("{prefix}0{suffix}").parse::<Json>().unwrap_err();
        let long = format!("{prefix}{number}{suffix}").parse::<Json>().unwrap_err();

        assert_eq!(long.error_type, short.error_type);
        assert_eq!(long.index, short.index + number.len() - 1);
    }
}

#[test]
fn nesting_is_bounded_for_arrays_and_objects() {
    for (open, close) in [("[", "]"), (r#"{"key":"#, "}"), (r#"{"key":1,"other":0,"key":"#, "}")] {
        let input = format!(
            "{}0{}",
            open.repeat(MAX_JSON_NESTING_DEPTH),
            close.repeat(MAX_JSON_NESTING_DEPTH)
        );
        let expected: Value = input.parse().unwrap();
        let document: Json = input.parse().unwrap();

        assert_eq!(document.to_string(), expected.to_string());
        assert!(format!("{open}{input}{close}").parse::<Json>().is_err());
    }
}

#[test]
fn both_writers_preserve_json_numbers() {
    let input = "[-0,1.00,1E309,0.1000000000000000000001,18446744073709551616]";
    let expected = "[-0,1.00,1e+309,0.1000000000000000000001,18446744073709551616]";

    let document: Json = input.parse().unwrap();

    assert_eq!(document.to_string(), expected);
    assert_eq!(serde_json::to_string(&document).unwrap(), expected);
}
