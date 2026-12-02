use chrono::{Datelike, NaiveDateTime, NaiveTime, Timelike};
use etl_postgres::{
    numeric::PgNumeric,
    time::{TIME_FORMAT, TIMESTAMP_FORMAT},
};

use super::*;
use crate::{
    data::{Date, PgTime, Timestamp},
    error::Retryability,
};

/// Builds a JSON value nesting `depth` empty arrays.
fn nested_json_array(depth: usize) -> String {
    format!("{}{}", "[".repeat(depth), "]".repeat(depth))
}

#[test]
fn parse_text_array_quoted_null_as_string() {
    let cell = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, "{\"a\",\"null\"}").unwrap();
    match cell {
        Cell::Array(ArrayCell::String(v)) => {
            assert_eq!(v, vec![Some("a".to_owned()), Some("null".to_owned())]);
        }
        _ => panic!("unexpected cell"),
    }
}

#[test]
fn parse_text_array_unquoted_null_is_parsed_correctly() {
    let cell = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, "{a,NULL}").unwrap();
    match cell {
        Cell::Array(ArrayCell::String(v)) => {
            assert_eq!(v, vec![Some("a".to_owned()), None]);
        }
        _ => panic!("unexpected cell"),
    }
}

#[test]
fn parse_numeric_array_with_parsing_error() {
    // This should return an error because "invalid" cannot be parsed as a
    // number
    let result = parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{1,invalid,3}");
    assert!(result.is_err());
    // The error should be a parsing error, not related to NULL handling
    let error = result.unwrap_err();
    assert!(!error.to_string().contains("NULL"));
}

#[test]
fn parse_array_with_shifted_lower_bound_skips_dimensions_prefix() {
    let cell = parse_cell_from_postgres_text(&Type::INT8_ARRAY, "[0:1]={7,8}").unwrap();
    assert_eq!(cell, Cell::Array(ArrayCell::I64(vec![Some(7), Some(8)])));

    let cell = parse_cell_from_postgres_text(&Type::INT8_ARRAY, "[-3:-2]={7,NULL}").unwrap();
    assert_eq!(cell, Cell::Array(ArrayCell::I64(vec![Some(7), None])));

    let cell = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, "[3:3]={\"a b\"}").unwrap();
    assert_eq!(cell, Cell::Array(ArrayCell::String(vec![Some("a b".to_owned())])));
}

#[test]
fn parse_array_with_malformed_dimensions_prefix_fails() {
    for input in [
        "[",
        "[]={1}",
        "[0:1",
        "[0:1]",
        "[0:1]{1,2}",
        "[0:1={1,2}",
        "[:1]={1}",
        "[0:]={1}",
        "[a:b]={1}",
        "[0--1:1]={1}",
        "[0:1]=",
    ] {
        let result = parse_cell_from_postgres_text(&Type::INT8_ARRAY, input);
        assert!(result.is_err(), "input {input:?} was accepted");
    }
}

#[test]
fn parse_multidimensional_array_fails() {
    // Nested unquoted braces, with and without a dimensions prefix. The
    // text[] cases are regression tests for silent corruption: the flat
    // parser used to return the inner braces as element content, turning
    // `{{NULL},{NULL}}` into two non-null `"{NULL}"` strings.
    for input in ["{{1,2},{3,4}}", "[1:2][1:2]={{1,2},{3,4}}", "{{1}}"] {
        let result = parse_cell_from_postgres_text(&Type::INT8_ARRAY, input);
        assert!(result.is_err(), "input {input:?} was accepted");
    }

    for input in ["{{NULL},{NULL}}", "{{a,b},{c,d}}", "{a,{b}}", "{a}}"] {
        let result = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, input);
        assert!(result.is_err(), "input {input:?} was accepted");
    }
}

#[test]
fn parse_array_with_quoted_braces_is_not_multidimensional() {
    let cell = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, "{\"{\",\"}\"}").unwrap();
    assert_eq!(
        cell,
        Cell::Array(ArrayCell::String(vec![Some("{".to_owned()), Some("}".to_owned())]))
    );

    let cell = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, "{\"{a,b}\"}").unwrap();
    assert_eq!(cell, Cell::Array(ArrayCell::String(vec![Some("{a,b}".to_owned())])));
}

#[test]
fn try_from_str_bool() {
    let cell = parse_cell_from_postgres_text(&Type::BOOL, "t").unwrap();
    assert_eq!(cell, Cell::Bool(true));

    let cell = parse_cell_from_postgres_text(&Type::BOOL, "f").unwrap();
    assert_eq!(cell, Cell::Bool(false));

    assert!(parse_cell_from_postgres_text(&Type::BOOL, "invalid").is_err());
}

#[test]
fn try_from_str_integers() {
    let cell = parse_cell_from_postgres_text(&Type::INT2, "123").unwrap();
    assert_eq!(cell, Cell::I16(123));

    let cell = parse_cell_from_postgres_text(&Type::INT4, "-456").unwrap();
    assert_eq!(cell, Cell::I32(-456));

    let cell = parse_cell_from_postgres_text(&Type::INT8, "9223372036854775807").unwrap();
    assert_eq!(cell, Cell::I64(9223372036854775807));

    let cell = parse_cell_from_postgres_text(&Type::OID, "12345").unwrap();
    assert_eq!(cell, Cell::U32(12345));
}

#[test]
fn try_from_str_integer_boundaries() {
    assert_eq!(parse_cell_from_postgres_text(&Type::INT2, "-32768").unwrap(), Cell::I16(i16::MIN));
    assert_eq!(parse_cell_from_postgres_text(&Type::INT2, "32767").unwrap(), Cell::I16(i16::MAX));
    assert_eq!(
        parse_cell_from_postgres_text(&Type::INT4, "-2147483648").unwrap(),
        Cell::I32(i32::MIN)
    );
    assert_eq!(
        parse_cell_from_postgres_text(&Type::INT4, "2147483647").unwrap(),
        Cell::I32(i32::MAX)
    );
    assert_eq!(
        parse_cell_from_postgres_text(&Type::INT8, "-9223372036854775808").unwrap(),
        Cell::I64(i64::MIN)
    );
    assert_eq!(
        parse_cell_from_postgres_text(&Type::INT8, "9223372036854775807").unwrap(),
        Cell::I64(i64::MAX)
    );
    assert_eq!(
        parse_cell_from_postgres_text(&Type::OID, "4294967295").unwrap(),
        Cell::U32(u32::MAX)
    );
}

#[test]
fn try_from_str_integer_overflow() {
    assert!(parse_cell_from_postgres_text(&Type::INT2, "99999").is_err());
    assert!(parse_cell_from_postgres_text(&Type::INT4, "9999999999").is_err());
    assert!(parse_cell_from_postgres_text(&Type::INT8, "9223372036854775808").is_err());
    assert!(parse_cell_from_postgres_text(&Type::INT8, "-9223372036854775809").is_err());
    assert!(parse_cell_from_postgres_text(&Type::OID, "-1").is_err());
    assert!(parse_cell_from_postgres_text(&Type::OID, "4294967296").is_err());
}

#[test]
fn try_from_str_integer_array_boundaries() {
    assert_eq!(
        parse_cell_from_postgres_text(&Type::INT2_ARRAY, "{-32768,32767,NULL}").unwrap(),
        Cell::Array(ArrayCell::I16(vec![Some(i16::MIN), Some(i16::MAX), None]))
    );
    assert_eq!(
        parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{-2147483648,2147483647,NULL}").unwrap(),
        Cell::Array(ArrayCell::I32(vec![Some(i32::MIN), Some(i32::MAX), None]))
    );
    assert_eq!(
        parse_cell_from_postgres_text(
            &Type::INT8_ARRAY,
            "{-9223372036854775808,9223372036854775807,NULL}",
        )
        .unwrap(),
        Cell::Array(ArrayCell::I64(vec![Some(i64::MIN), Some(i64::MAX), None]))
    );
    assert_eq!(
        parse_cell_from_postgres_text(&Type::OID_ARRAY, "{0,4294967295,NULL}").unwrap(),
        Cell::Array(ArrayCell::U32(vec![Some(0), Some(u32::MAX), None]))
    );
}

#[test]
fn try_from_str_floats() {
    let cell = parse_cell_from_postgres_text(&Type::FLOAT4, "3.15").unwrap();
    assert_eq!(cell, Cell::F32(3.15));

    let cell = parse_cell_from_postgres_text(&Type::FLOAT8, "-2.818").unwrap();
    assert_eq!(cell, Cell::F64(-2.818));

    let cell = parse_cell_from_postgres_text(&Type::FLOAT4, "inf").unwrap();
    assert_eq!(cell, Cell::F32(f32::INFINITY));

    let cell = parse_cell_from_postgres_text(&Type::FLOAT8, "NaN").unwrap();
    assert!(matches!(cell, Cell::F64(val) if val.is_nan()));
}

#[test]
fn try_from_str_float_boundaries() {
    assert_eq!(
        parse_cell_from_postgres_text(&Type::FLOAT4, "3.4028235e38").unwrap(),
        Cell::F32(f32::MAX)
    );
    assert_eq!(
        parse_cell_from_postgres_text(&Type::FLOAT4, "-3.4028235e38").unwrap(),
        Cell::F32(-f32::MAX)
    );
    assert_eq!(
        parse_cell_from_postgres_text(&Type::FLOAT8, "1.7976931348623157e308").unwrap(),
        Cell::F64(f64::MAX)
    );
    assert_eq!(
        parse_cell_from_postgres_text(&Type::FLOAT8, "-1.7976931348623157e308").unwrap(),
        Cell::F64(-f64::MAX)
    );
}

#[test]
fn try_from_str_float_array_boundaries() {
    let cell = parse_cell_from_postgres_text(
        &Type::FLOAT4_ARRAY,
        "{-3.4028235e38,3.4028235e38,NaN,Infinity,-Infinity,NULL}",
    )
    .unwrap();
    if let Cell::Array(ArrayCell::F32(values)) = cell {
        assert_eq!(values[0], Some(-f32::MAX));
        assert_eq!(values[1], Some(f32::MAX));
        assert!(values[2].is_some_and(f32::is_nan));
        assert_eq!(values[3], Some(f32::INFINITY));
        assert_eq!(values[4], Some(f32::NEG_INFINITY));
        assert_eq!(values[5], None);
    } else {
        panic!("Expected FLOAT4 array");
    }

    let cell = parse_cell_from_postgres_text(
        &Type::FLOAT8_ARRAY,
        "{-1.7976931348623157e308,1.7976931348623157e308,NaN,Infinity,-Infinity,NULL}",
    )
    .unwrap();
    if let Cell::Array(ArrayCell::F64(values)) = cell {
        assert_eq!(values[0], Some(-f64::MAX));
        assert_eq!(values[1], Some(f64::MAX));
        assert!(values[2].is_some_and(f64::is_nan));
        assert_eq!(values[3], Some(f64::INFINITY));
        assert_eq!(values[4], Some(f64::NEG_INFINITY));
        assert_eq!(values[5], None);
    } else {
        panic!("Expected FLOAT8 array");
    }
}

#[test]
fn try_from_str_string_types() {
    let test_string = "Hello, World!";

    let cell = parse_cell_from_postgres_text(&Type::TEXT, test_string).unwrap();
    assert_eq!(cell, Cell::String(test_string.to_owned()));

    let cell = parse_cell_from_postgres_text(&Type::VARCHAR, test_string).unwrap();
    assert_eq!(cell, Cell::String(test_string.to_owned()));

    let cell = parse_cell_from_postgres_text(&Type::CHAR, test_string).unwrap();
    assert_eq!(cell, Cell::String(test_string.to_owned()));

    let cell = parse_cell_from_postgres_text(&Type::MONEY, "$1,234.56").unwrap();
    assert_eq!(cell, Cell::String("$1,234.56".to_owned()));
}

#[test]
fn try_from_str_numeric() {
    let cell = parse_cell_from_postgres_text(&Type::NUMERIC, "123.45").unwrap();
    if let Cell::Numeric(num) = cell {
        assert_eq!(num.to_string(), "123.45");
    } else {
        panic!("Expected Numeric cell");
    }

    let cell = parse_cell_from_postgres_text(&Type::NUMERIC, "NaN").unwrap();
    assert_eq!(cell, Cell::Numeric(PgNumeric::NaN));

    let cell = parse_cell_from_postgres_text(&Type::NUMERIC, "Infinity").unwrap();
    assert_eq!(cell, Cell::Numeric(PgNumeric::PositiveInfinity));

    let cell = parse_cell_from_postgres_text(&Type::NUMERIC, "-Infinity").unwrap();
    assert_eq!(cell, Cell::Numeric(PgNumeric::NegativeInfinity));
}

#[test]
fn try_from_str_numeric_postgres_range_boundaries() {
    let cell = parse_cell_from_postgres_text(&Type::NUMERIC, "1e131071").unwrap();
    if let Cell::Numeric(PgNumeric::Value { weight, scale, digits, .. }) = cell {
        assert_eq!(weight, i16::MAX);
        assert_eq!(scale, 0);
        assert_eq!(digits, vec![1000]);
    } else {
        panic!("Expected Numeric cell");
    }

    let cell = parse_cell_from_postgres_text(&Type::NUMERIC, "1e-16383").unwrap();
    if let Cell::Numeric(PgNumeric::Value { weight, scale, digits, .. }) = cell {
        assert_eq!(weight, -4096);
        assert_eq!(scale, 16_383);
        assert_eq!(digits, vec![10]);
    } else {
        panic!("Expected Numeric cell");
    }

    assert!(parse_cell_from_postgres_text(&Type::NUMERIC, "1e131072").is_err());
    assert!(parse_cell_from_postgres_text(&Type::NUMERIC, "1e-16384").is_err());
}

#[test]
fn try_from_str_numeric_array_special_values() {
    let cell =
        parse_cell_from_postgres_text(&Type::NUMERIC_ARRAY, "{-Infinity,NaN,NULL,123.45}").unwrap();
    assert_eq!(
        cell,
        Cell::Array(ArrayCell::Numeric(vec![
            Some(PgNumeric::NegativeInfinity),
            Some(PgNumeric::NaN),
            None,
            Some("123.45".parse().unwrap()),
        ]))
    );
}

#[test]
fn try_from_str_bytea() {
    let cell = parse_cell_from_postgres_text(&Type::BYTEA, "\\x48656c6c6f").unwrap();
    assert_eq!(cell, Cell::Bytes(b"Hello".to_vec()));

    assert!(parse_cell_from_postgres_text(&Type::BYTEA, "invalid").is_err());
}

#[test]
fn try_from_str_dates() {
    let cell = parse_cell_from_postgres_text(&Type::DATE, "2023-12-25").unwrap();
    if let Cell::Date(Date::Value(date)) = cell {
        assert_eq!(date.year(), 2023);
        assert_eq!(date.month(), 12);
        assert_eq!(date.day(), 25);
    } else {
        panic!("Expected Date cell");
    }

    assert!(parse_cell_from_postgres_text(&Type::DATE, "invalid-date").is_err());
}

#[test]
fn try_from_str_time() {
    let cell = parse_cell_from_postgres_text(&Type::TIME, "14:30:45.123").unwrap();
    if let Cell::Time(PgTime::Value(time)) = cell {
        assert_eq!(time.hour(), 14);
        assert_eq!(time.minute(), 30);
        assert_eq!(time.second(), 45);
    } else {
        panic!("Expected Time cell");
    }

    assert!(parse_cell_from_postgres_text(&Type::TIME, "invalid-time").is_err());
}

#[test]
fn try_from_str_timetz() {
    let cell = parse_cell_from_postgres_text(&Type::TIMETZ, "14:30:45.123+02").unwrap();
    if let Cell::TimeTz(time) = cell {
        assert_eq!(time.to_string(), "14:30:45.123+02");
    } else {
        panic!("Expected TimeTz cell");
    }

    let cell =
        parse_cell_from_postgres_text(&Type::TIMETZ_ARRAY, r#"{"14:30:45+02",NULL}"#).unwrap();
    assert_eq!(
        cell,
        Cell::Array(ArrayCell::TimeTz(vec![Some("14:30:45+02".parse().unwrap()), None,]))
    );

    assert!(parse_cell_from_postgres_text(&Type::TIMETZ, "invalid-time").is_err());
}

#[test]
fn try_from_str_timestamp() {
    let cell = parse_cell_from_postgres_text(&Type::TIMESTAMP, "2023-12-25 14:30:45.123").unwrap();
    if let Cell::Timestamp(Timestamp::Value(ts)) = cell {
        assert_eq!(ts.date().year(), 2023);
        assert_eq!(ts.time().hour(), 14);
    } else {
        panic!("Expected TimeStamp cell");
    }
}

#[test]
fn try_from_str_timestamptz() {
    let cell =
        parse_cell_from_postgres_text(&Type::TIMESTAMPTZ, "2023-12-25 14:30:45.123+00:00").unwrap();
    if let Cell::TimestampTz(Timestamp::Value(ts)) = cell {
        assert_eq!(ts.year(), 2023);
    } else {
        panic!("Expected TimeStampTz cell");
    }

    let cell =
        parse_cell_from_postgres_text(&Type::TIMESTAMPTZ, "2023-12-25 14:30:45.123+00").unwrap();
    assert!(matches!(cell, Cell::TimestampTz(_)));

    let cell =
        parse_cell_from_postgres_text(&Type::TIMESTAMPTZ, "2023-12-25 14:30:45.123+00:00:15")
            .unwrap();
    assert!(matches!(cell, Cell::TimestampTz(_)));
}

#[test]
fn try_from_str_temporal_arrays() {
    assert_eq!(
        parse_cell_from_postgres_text(&Type::DATE_ARRAY, "{2023-12-25,NULL,2024-02-29}").unwrap(),
        Cell::Array(ArrayCell::Date(vec![
            Some(Date::Value("2023-12-25".parse().unwrap())),
            None,
            Some(Date::Value("2024-02-29".parse().unwrap())),
        ]))
    );

    assert_eq!(
        parse_cell_from_postgres_text(&Type::TIME_ARRAY, r#"{"14:30:45.123",NULL}"#).unwrap(),
        Cell::Array(ArrayCell::Time(vec![
            Some(PgTime::Value(NaiveTime::parse_from_str("14:30:45.123", TIME_FORMAT).unwrap())),
            None,
        ]))
    );

    assert_eq!(
        parse_cell_from_postgres_text(
            &Type::TIMESTAMP_ARRAY,
            r#"{"2023-12-25 14:30:45.123",NULL}"#,
        )
        .unwrap(),
        Cell::Array(ArrayCell::Timestamp(vec![
            Some(Timestamp::Value(
                NaiveDateTime::parse_from_str("2023-12-25 14:30:45.123", TIMESTAMP_FORMAT,)
                    .unwrap()
            )),
            None,
        ]))
    );
}

#[test]
fn try_from_str_uuid() {
    let uuid_str = "550e8400-e29b-41d4-a716-446655440000";
    let cell = parse_cell_from_postgres_text(&Type::UUID, uuid_str).unwrap();
    if let Cell::Uuid(uuid) = cell {
        assert_eq!(uuid.to_string(), uuid_str);
    } else {
        panic!("Expected Uuid cell");
    }

    assert!(parse_cell_from_postgres_text(&Type::UUID, "invalid-uuid").is_err());
}

#[test]
fn try_from_str_json() {
    let json_str = r#"{"key": "value", "number": 42}"#;
    let cell = parse_cell_from_postgres_text(&Type::JSON, json_str).unwrap();
    if let Cell::Json(json) = cell {
        assert_eq!(json["key"], "value");
        assert_eq!(json["number"], 42);
    } else {
        panic!("Expected Json cell");
    }

    let cell = parse_cell_from_postgres_text(&Type::JSONB, json_str).unwrap();
    assert!(matches!(cell, Cell::Json(_)));

    assert!(parse_cell_from_postgres_text(&Type::JSON, "invalid json").is_err());
}

#[test]
fn try_from_str_json_accepts_wide_number_literals() {
    let json_str = r#"{"value":1e309}"#;
    let cell = parse_cell_from_postgres_text(&Type::JSON, json_str).unwrap();
    if let Cell::Json(json) = cell {
        assert_eq!(json.to_string(), r#"{"value":1e+309}"#);
    } else {
        panic!("Expected Json cell");
    }

    let cell = parse_cell_from_postgres_text(&Type::JSONB, json_str).unwrap();
    assert!(matches!(cell, Cell::Json(_)));
}

#[test]
fn json_at_nesting_limit_decodes() {
    let json_str = nested_json_array(MAX_JSON_NESTING_DEPTH);
    for typ in [Type::JSON, Type::JSONB] {
        let cell = parse_cell_from_postgres_text(&typ, &json_str).unwrap();
        assert!(matches!(cell, Cell::Json(_)));
    }
}

#[test]
fn json_past_nesting_limit_is_an_unsupported_source_value() {
    let json_str = nested_json_array(MAX_JSON_NESTING_DEPTH + 1);
    let json_array_str = format!("{{\"{json_str}\"}}");
    for (typ, input) in [
        (Type::JSON, json_str.as_str()),
        (Type::JSONB, json_str.as_str()),
        (Type::JSON_ARRAY, json_array_str.as_str()),
        (Type::JSONB_ARRAY, json_array_str.as_str()),
    ] {
        let error = parse_cell_from_postgres_text(&typ, input).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::UnsupportedSourceValue, "{typ}");
        assert_eq!(error.retryability(), Retryability::Permanent, "{typ}");
    }
}

/// An escaped backslash ends its escape, so the closing quote after it
/// ends the string and the containers that follow count as nesting.
#[test]
fn json_past_nesting_limit_after_escaped_backslash_is_an_unsupported_source_value() {
    let input = format!("[\"\\\\\", {}]", nested_json_array(MAX_JSON_NESTING_DEPTH));
    let error = parse_cell_from_postgres_text(&Type::JSON, &input).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::UnsupportedSourceValue);
}

/// Brackets inside strings are not nesting, so malformed JSON with deep
/// brackets in a string stays a deserialization error.
#[test]
fn malformed_json_with_brackets_in_strings_is_a_deserialization_error() {
    let open = "[".repeat(MAX_JSON_NESTING_DEPTH + 1);
    for input in [format!("[\"{open}\" oops]"), format!("[\"\\\"{open}\""), format!("\"{open}")] {
        let error = parse_cell_from_postgres_text(&Type::JSON, &input).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DeserializationError, "{input}");
    }
}

#[test]
fn parse_array_basic() {
    let cell = parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{1,2,3}").unwrap();
    match cell {
        Cell::Array(ArrayCell::I32(v)) => {
            assert_eq!(v, vec![Some(1), Some(2), Some(3)]);
        }
        _ => panic!("Expected INT4 array"),
    }
}

#[test]
fn parse_array_with_nulls() {
    let cell = parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{1,NULL,3}").unwrap();
    match cell {
        Cell::Array(ArrayCell::I32(v)) => {
            assert_eq!(v, vec![Some(1), None, Some(3)]);
        }
        _ => panic!("Expected INT4 array"),
    }
}

#[test]
fn parse_array_quoted_strings() {
    let cell = parse_cell_from_postgres_text(
        &Type::TEXT_ARRAY,
        r#"{"hello","world with spaces","with\"quotes"}"#,
    )
    .unwrap();
    match cell {
        Cell::Array(ArrayCell::String(v)) => {
            assert_eq!(
                v,
                vec![
                    Some("hello".to_owned()),
                    Some("world with spaces".to_owned()),
                    Some("with\"quotes".to_owned())
                ]
            );
        }
        _ => panic!("Expected TEXT array"),
    }
}

#[test]
fn parse_money_array_preserves_text_values() {
    let cell = parse_cell_from_postgres_text(&Type::MONEY_ARRAY, r#"{"$1,234.56",NULL,"-$0.01"}"#)
        .unwrap();
    assert_eq!(
        cell,
        Cell::Array(ArrayCell::String(vec![
            Some("$1,234.56".to_owned()),
            None,
            Some("-$0.01".to_owned()),
        ]))
    );
}

#[test]
fn unsupported_builtin_arrays_preserve_array_shape_as_strings() {
    let cell = parse_cell_from_postgres_text(&Type::INTERVAL, "1 day 02:03:04").unwrap();
    assert_eq!(cell, Cell::String("1 day 02:03:04".to_owned()));

    let cell = parse_cell_from_postgres_text(&Type::INTERVAL_ARRAY, r#"{"1 day",NULL,"2 hours"}"#)
        .unwrap();
    assert_eq!(
        cell,
        Cell::Array(ArrayCell::String(vec![
            Some("1 day".to_owned()),
            None,
            Some("2 hours".to_owned()),
        ]))
    );

    let cell = parse_cell_from_postgres_text(&Type::INET_ARRAY, r#"{127.0.0.1,NULL,192.168.0.1}"#)
        .unwrap();
    assert_eq!(
        cell,
        Cell::Array(ArrayCell::String(vec![
            Some("127.0.0.1".to_owned()),
            None,
            Some("192.168.0.1".to_owned()),
        ]))
    );
}

#[test]
fn parse_box_array_splits_on_semicolon_delimiter() {
    let cell =
        parse_cell_from_postgres_text(&Type::BOX_ARRAY, "{(1,1),(0,0);NULL;(3,3),(2,2)}").unwrap();
    assert_eq!(
        cell,
        Cell::Array(ArrayCell::String(vec![
            Some("(1,1),(0,0)".to_owned()),
            None,
            Some("(3,3),(2,2)".to_owned()),
        ]))
    );
}

#[test]
fn parse_array_mixes_borrowed_and_decoded_elements() {
    let cell = parse_cell_from_postgres_text(&Type::TEXT_ARRAY, r#"{plain,a\,b,"c,d",é,"",NULL}"#)
        .unwrap();
    assert_eq!(
        cell,
        Cell::Array(ArrayCell::String(vec![
            Some("plain".to_owned()),
            Some("a,b".to_owned()),
            Some("c,d".to_owned()),
            Some("é".to_owned()),
            Some(String::new()),
            None,
        ]))
    );
}

#[test]
fn parse_array_empty() {
    let cell = parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{}").unwrap();
    match cell {
        Cell::Array(ArrayCell::I32(v)) => {
            assert!(v.is_empty());
        }
        _ => panic!("Expected empty INT4 array"),
    }
}

#[test]
fn parse_array_single_element() {
    let cell = parse_cell_from_postgres_text(&Type::BOOL_ARRAY, "{t}").unwrap();
    match cell {
        Cell::Array(ArrayCell::Bool(v)) => {
            assert_eq!(v, vec![Some(true)]);
        }
        _ => panic!("Expected BOOL array"),
    }
}

#[test]
fn parse_array_invalid_format() {
    // Missing opening brace
    assert!(parse_cell_from_postgres_text(&Type::INT4_ARRAY, "1,2,3}").is_err());

    // Missing closing brace
    assert!(parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{1,2,3").is_err());

    // Too short
    assert!(parse_cell_from_postgres_text(&Type::INT4_ARRAY, "{").is_err());
    assert!(parse_cell_from_postgres_text(&Type::INT4_ARRAY, "}").is_err());
    assert!(parse_cell_from_postgres_text(&Type::INT4_ARRAY, "").is_err());

    // Unterminated quote or escape.
    assert!(parse_cell_from_postgres_text(&Type::TEXT_ARRAY, r#"{"unterminated}"#).is_err());
    assert!(parse_cell_from_postgres_text(&Type::TEXT_ARRAY, r#"{dangling\}"#).is_err());
}

#[test]
fn parse_array_escape_sequences() {
    // The array parser doesn't process escape sequences in the same way as
    // the table row parser It expects literal characters in the array
    // string
    let cell =
        parse_cell_from_postgres_text(&Type::TEXT_ARRAY, r#"{"line1\\nline2","tab\\there"}"#)
            .unwrap();
    match cell {
        Cell::Array(ArrayCell::String(v)) => {
            // These should be literal strings since array parser doesn't
            // decode escapes like table parser
            assert_eq!(v, vec![Some("line1\\nline2".to_owned()), Some("tab\\there".to_owned())]);
        }
        _ => panic!("Expected TEXT array with escape sequences"),
    }
}

#[test]
fn parse_timestamptz_array_fallback() {
    let cell = parse_cell_from_postgres_text(
        &Type::TIMESTAMPTZ_ARRAY,
        "{\"2023-01-01 12:00:00.000+00\",\"2023-01-01 12:00:00.000+00:00:15\"}",
    )
    .unwrap();
    match cell {
        Cell::Array(ArrayCell::TimestampTz(v)) => {
            assert_eq!(v.len(), 2);
            assert!(v[0].is_some());
            assert!(v[1].is_some());
        }
        _ => panic!("Expected TIMESTAMPTZ array"),
    }
}

#[test]
fn unknown_types_to_string() {
    use tokio_postgres::types::Type;
    // Create a custom type that's not normally supported
    let custom_type = Type::new(
        "custom".to_owned(),
        99999,
        tokio_postgres::types::Kind::Simple,
        "public".to_owned(),
    );

    let cell = parse_cell_from_postgres_text(&custom_type, "test").unwrap();
    assert_eq!(cell, Cell::String("test".to_owned()));
}

/// Builds numerics directly from their base-10000 parts, across the full
/// range Postgres accepts. Random text rarely reaches these shapes: the
/// largest weight needs a 131072-digit integer part.
#[cfg(feature = "test-utils")]
mod numeric_parts {
    use bytes::BytesMut;
    use etl_postgres::numeric::{PgNumeric, Sign};
    use proptest::{
        collection::vec,
        prelude::{Just, Strategy, any, prop_oneof},
        prop_assert_eq,
    };
    use tokio_postgres::types::{FromSql, ToSql, Type};

    use crate::{
        data::Cell, postgres::codec::text::parse_cell_from_postgres_text,
        test_utils::property::run_property,
    };

    /// Largest display scale Postgres accepts for a numeric.
    const MAX_SCALE: u32 = 16_383;

    /// Number of decimal digits `digits` occupies after the decimal point
    /// at `weight`, without trailing zeros.
    fn fractional_digits(weight: i16, digits: &[i16]) -> u32 {
        let groups = i32::try_from(digits.len()).unwrap() - i32::from(weight) - 1;
        if groups <= 0 {
            return 0;
        }
        let last = digits.last().copied().unwrap_or(0);
        let trailing_zeros = (0..4).take_while(|power| last % 10i16.pow(power + 1) == 0).count();

        u32::try_from(groups).unwrap() * 4 - u32::try_from(trailing_zeros).unwrap()
    }

    /// Weights biased toward the extremes and the decimal point.
    fn weights() -> impl Strategy<Value = i16> {
        prop_oneof![
            2 => -8i16..=8,
            1 => any::<i16>(),
            1 => prop_oneof![Just(i16::MAX), Just(i16::MAX - 1), -4100i16..=-4090],
        ]
    }

    /// Canonical non-zero Postgres numerics: no leading or trailing zero
    /// groups, a scale that shows every digit, and both within limits.
    fn canonical_values() -> impl Strategy<Value = PgNumeric> {
        let digits = (1i16..=9999, vec(0i16..=9999, 0..=6), 1i16..=9999).prop_map(
            |(first, middle, last)| {
                let mut digits = vec![first];
                if !middle.is_empty() {
                    digits.extend(middle);
                    digits.push(last);
                }
                digits
            },
        );
        let sign = prop_oneof![Just(Sign::Positive), Just(Sign::Negative)];

        (sign, weights(), digits)
            .prop_filter_map("scale exceeds the Postgres limit", |(sign, weight, digits)| {
                let required = fractional_digits(weight, &digits);
                (required <= MAX_SCALE).then_some((sign, weight, digits, required))
            })
            .prop_flat_map(|(sign, weight, digits, required)| {
                let extra = prop_oneof![4 => 0u32..=8, 1 => Just(MAX_SCALE - required)];
                (Just(sign), Just(weight), Just(digits), Just(required), extra)
            })
            .prop_map(|(sign, weight, digits, required, extra)| {
                let scale = u16::try_from(required + extra.min(MAX_SCALE - required)).unwrap();
                PgNumeric::Value { sign, weight, scale, digits }
            })
    }

    /// Values at the largest weights whose digits reach past the decimal
    /// point. Each needs over 32000 digit groups.
    fn max_weight_values() -> impl Strategy<Value = PgNumeric> {
        (i16::MAX - 2..=i16::MAX, 1usize..=3, 1i16..=9999, 0i16..=9999, 1i16..=9999).prop_map(
            |(weight, fraction_groups, first, filler, last)| {
                let integer_groups = usize::try_from(weight).unwrap() + 1;
                let mut digits = vec![filler; integer_groups + fraction_groups];
                digits[0] = first;
                *digits.last_mut().unwrap() = last;
                let scale = u16::try_from(fractional_digits(weight, &digits)).unwrap();
                PgNumeric::Value { sign: Sign::Positive, weight, scale, digits }
            },
        )
    }

    /// Zero with any display scale.
    fn zeros() -> impl Strategy<Value = PgNumeric> {
        prop_oneof![0u16..=8, Just(u16::try_from(MAX_SCALE).unwrap())].prop_map(|scale| {
            PgNumeric::Value { sign: Sign::Positive, weight: 0, scale, digits: vec![] }
        })
    }

    /// Printing a numeric and decoding that text as a `numeric` cell gives
    /// back the same value and text, and the binary form round-trips.
    #[test]
    fn numeric_parts_roundtrip_through_text_and_binary() {
        let strategy = prop_oneof![
            18 => canonical_values(),
            2 => zeros(),
            1 => max_weight_values(),
        ];
        run_property("numeric parts roundtrip", &strategy, |numeric| {
            let text = numeric.to_string();
            let cell = parse_cell_from_postgres_text(&Type::NUMERIC, &text).unwrap();
            prop_assert_eq!(&cell, &Cell::Numeric(numeric.clone()));
            let Cell::Numeric(decoded) = cell else { unreachable!() };
            prop_assert_eq!(decoded.to_string(), text);

            let mut buf = BytesMut::new();
            ToSql::to_sql(numeric, &Type::NUMERIC, &mut buf).unwrap();
            prop_assert_eq!(&PgNumeric::from_sql(&Type::NUMERIC, &buf).unwrap(), numeric);

            Ok(())
        });
    }
}
