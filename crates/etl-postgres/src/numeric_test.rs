use bytes::BytesMut;

use super::*;

#[test]
fn parses_finite_values_into_base_10000_digits() {
    for (input, expected_sign, expected_scale, expected_digits) in [
        ("123", Sign::Positive, 0, vec![123]),
        ("-456", Sign::Negative, 0, vec![456]),
        ("123.45", Sign::Positive, 2, vec![123, 4500]),
    ] {
        let PgNumeric::Value { sign, scale, digits, .. } = PgNumeric::from_str(input).unwrap()
        else {
            panic!("Expected Value variant");
        };

        assert_eq!(sign, expected_sign);
        assert_eq!(scale, expected_scale);
        assert_eq!(digits, expected_digits);
    }
}

#[test]
fn parse_special_values() {
    assert_eq!(PgNumeric::from_str("NaN").unwrap(), PgNumeric::NaN);
    assert_eq!(PgNumeric::from_str("NaN   ").unwrap(), PgNumeric::NaN);
    assert_eq!(PgNumeric::from_str("+NaN").unwrap_err(), ParseNumericError::InvalidSyntax);
    assert_eq!(PgNumeric::from_str("-NaN").unwrap_err(), ParseNumericError::InvalidSyntax);
    assert_eq!(PgNumeric::from_str("Infinity").unwrap(), PgNumeric::PositiveInfinity);
    assert_eq!(PgNumeric::from_str("+Infinity   ").unwrap(), PgNumeric::PositiveInfinity);
    assert_eq!(PgNumeric::from_str("-Infinity").unwrap(), PgNumeric::NegativeInfinity);
    assert_eq!(PgNumeric::from_str("inf").unwrap(), PgNumeric::PositiveInfinity);
    assert_eq!(PgNumeric::from_str("-inf").unwrap(), PgNumeric::NegativeInfinity);
}

#[test]
fn parse_postgres_numeric_weight_boundaries() {
    let max_weight = PgNumeric::from_str("1e131071").unwrap();
    if let PgNumeric::Value { sign, weight, scale, ref digits } = max_weight {
        assert_eq!(sign, Sign::Positive);
        assert_eq!(weight, i16::MAX);
        assert_eq!(scale, 0);
        assert_eq!(digits.as_slice(), &[1000]);
    } else {
        panic!("Expected Value variant");
    }

    let min_scale_weight = PgNumeric::from_str("1e-16383").unwrap();
    if let PgNumeric::Value { sign, weight, scale, ref digits } = min_scale_weight {
        assert_eq!(sign, Sign::Positive);
        assert_eq!(weight, -4096);
        assert_eq!(scale, POSTGRES_NUMERIC_MAX_SCALE as u16);
        assert_eq!(digits.as_slice(), &[10]);
    } else {
        panic!("Expected Value variant");
    }

    assert_eq!(PgNumeric::from_str("1e131072").unwrap_err(), ParseNumericError::ValueOutOfRange);
    assert_eq!(PgNumeric::from_str("1e-16384").unwrap_err(), ParseNumericError::ValueOutOfRange);
    assert_eq!(
        PgNumeric::from_str("1e1000000000").unwrap_err(),
        ParseNumericError::ValueOutOfRange
    );
    assert_eq!(
        PgNumeric::from_str("1e-1000000000").unwrap_err(),
        ParseNumericError::ValueOutOfRange
    );
}

/// Covers the largest Postgres numeric shape, whose `i16::MAX` weight must
/// not overflow while rendering the fractional digits.
#[test]
fn parse_postgres_numeric_max_shape_roundtrips_sql_and_text() {
    let mut value = String::with_capacity(
        POSTGRES_NUMERIC_MAX_SCALE as usize + POSTGRES_NUMERIC_MAX_WEIGHT as usize * 4 + 5,
    );
    value.push_str(&"9".repeat((POSTGRES_NUMERIC_MAX_WEIGHT as usize + 1) * 4));
    value.push('.');
    value.push_str(&"9".repeat(POSTGRES_NUMERIC_MAX_SCALE as usize));

    let numeric = PgNumeric::from_str(&value).unwrap();
    if let PgNumeric::Value { ref sign, weight, scale, ref digits } = numeric {
        assert_eq!(*sign, Sign::Positive);
        assert_eq!(weight, i16::MAX);
        assert_eq!(scale, POSTGRES_NUMERIC_MAX_SCALE as u16);
        assert_eq!(digits.len(), 36_864);
        assert_eq!(digits.first(), Some(&9999));
        assert_eq!(digits.last(), Some(&9990));
    } else {
        panic!("Expected Value variant");
    }

    let mut buf = BytesMut::new();
    ToSql::to_sql(&numeric, &Type::NUMERIC, &mut buf).unwrap();
    let round = PgNumeric::from_sql(&Type::NUMERIC, &buf).unwrap();
    assert_eq!(numeric, round);
    assert_eq!(numeric.to_string(), value);
}

#[test]
fn parse_scientific_notation() {
    let result = PgNumeric::from_str("1.23e2").unwrap();
    if let PgNumeric::Value { sign, weight, scale, digits } = result {
        assert_eq!(sign, Sign::Positive);
        assert_eq!(weight, 0);
        assert_eq!(scale, 0);
        assert_eq!(digits, vec![123]);
    } else {
        panic!("Expected Value variant");
    }

    assert_eq!(PgNumeric::from_str("1e-2").unwrap().to_string(), "0.01");
    assert_eq!(PgNumeric::from_str("1.23e-2").unwrap().to_string(), "0.0123");
    assert_eq!(PgNumeric::from_str("123e-2").unwrap().to_string(), "1.23");
}

#[test]
fn parse_errors() {
    assert!(PgNumeric::from_str("").is_err());
    assert!(PgNumeric::from_str("abc").is_err());
    assert!(PgNumeric::from_str("1.2.3").is_err());
    // NaN cannot have a sign.
    assert!(PgNumeric::from_str("-NaN").is_err());

    for input in [
        "+", "-", ".", "+.", "-.", "1e", "1e+", "1e-", "1e_", "1e1_", "_1", "1_", "1__2", "1._2",
        "1é",
    ] {
        assert_eq!(
            PgNumeric::from_str(input).unwrap_err(),
            ParseNumericError::InvalidSyntax,
            "input: {input}"
        );
    }
}

#[test]
fn display_special_values() {
    assert_eq!(format!("{}", PgNumeric::NaN), "NaN");
    assert_eq!(format!("{}", PgNumeric::PositiveInfinity), "Infinity");
    assert_eq!(format!("{}", PgNumeric::NegativeInfinity), "-Infinity");
}

#[test]
fn displays_finite_values() {
    for (num, expected) in [
        (PgNumeric::Value { sign: Sign::Positive, weight: 0, scale: 0, digits: vec![123] }, "123"),
        (PgNumeric::Value { sign: Sign::Negative, weight: 0, scale: 0, digits: vec![456] }, "-456"),
        (
            PgNumeric::Value {
                sign: Sign::Positive,
                weight: 0,
                scale: 2,
                digits: vec![1234, 5000],
            },
            "1234.50",
        ),
        (PgNumeric::Value { sign: Sign::Positive, weight: 0, scale: 0, digits: vec![] }, "0"),
        (
            PgNumeric::Value {
                sign: Sign::Positive,
                weight: 1,
                scale: 0,
                digits: vec![1234, 5678],
            },
            "12345678",
        ),
        (
            PgNumeric::Value { sign: Sign::Positive, weight: -1, scale: 4, digits: vec![1234] },
            "0.1234",
        ),
        (
            PgNumeric::Value { sign: Sign::Positive, weight: 0, scale: 4, digits: vec![1200, 0] },
            "1200.0000",
        ),
    ] {
        assert_eq!(num.to_string(), expected);
    }
}

#[test]
fn zero_canonicalization_normalizes_sign_and_preserves_scale() {
    for (s, expected) in [
        ("0", "0"),
        ("0.0", "0.0"),
        ("000", "0"),
        ("000.000", "0.000"),
        ("-0", "0"),
        ("-0.00", "0.00"),
    ] {
        let num = PgNumeric::from_str(s).unwrap();
        assert_eq!(num.to_string(), expected);

        if let PgNumeric::Value { sign, weight, scale: _, digits } = num {
            assert_eq!(sign, Sign::Positive);
            assert_eq!(weight, 0);
            assert!(digits.is_empty());
        } else {
            panic!("Expected Value variant");
        }
    }
}

#[test]
fn zero_display_preserves_scale_from_exponent() {
    // Regression for the value-roundtrip property: Postgres renders `0e-1`
    // as `0.0`, so the display scale of zero must survive the parse/format
    // roundtrip.
    for (s, expected) in [("0e-1", "0.0"), ("0e-6", "0.000000"), ("0.00e-1", "0.000")] {
        let num = PgNumeric::from_str(s).unwrap();
        assert_eq!(num.to_string(), expected);
    }
}

#[test]
fn zero_roundtrip_sql() {
    for s in ["0", "0.000"] {
        let num = PgNumeric::from_str(s).unwrap();
        let mut buf = BytesMut::new();
        ToSql::to_sql(&num, &Type::NUMERIC, &mut buf).unwrap();
        let round = PgNumeric::from_sql(&Type::NUMERIC, &buf).unwrap();
        // Internal representation should be canonical zero with same scale.
        assert_eq!(num, round);
        if let PgNumeric::Value { sign, weight, digits, .. } = round {
            assert_eq!(sign, Sign::Positive);
            assert_eq!(weight, 0);
            assert!(digits.is_empty());
        } else {
            panic!("Expected Value variant");
        }
    }
}

#[test]
fn weight_ignores_trailing_fraction_groups() {
    // 0.0012000 has groups [12, 0], and weight must stay at -1 after
    // stripping.
    let num = PgNumeric::from_str("0.0012000").unwrap();
    assert_eq!(num.to_string(), "0.0012000");

    if let PgNumeric::Value { sign, weight, scale, ref digits } = num {
        assert_eq!(sign, Sign::Positive);
        assert_eq!(weight, -1, "weight should remain -1");
        assert_eq!(scale, 7, "scale preserved for display");
        assert_eq!(digits.as_slice(), &[12], "trailing base-10000 zero group stripped");
    } else {
        panic!("Expected Value variant");
    }
}

#[test]
fn weight_and_groups_boundary_cases() {
    // 9999.9999 is exactly two full groups with weight 0.
    let num_1 = PgNumeric::from_str("9999.9999").unwrap();
    assert_eq!(num_1.to_string(), "9999.9999");

    if let PgNumeric::Value { sign, weight, scale, ref digits } = num_1 {
        assert_eq!(sign, Sign::Positive);
        assert_eq!(weight, 0);
        assert_eq!(scale, 4);
        assert_eq!(digits.as_slice(), &[9999, 9999]);
    } else {
        panic!("Expected Value variant");
    }

    // 10000.0001 crosses the 10^4 boundary.
    let num_2 = PgNumeric::from_str("10000.0001").unwrap();
    assert_eq!(num_2.to_string(), "10000.0001");

    if let PgNumeric::Value { sign, weight, scale, ref digits } = num_2 {
        assert_eq!(sign, Sign::Positive);
        assert_eq!(weight, 1);
        assert_eq!(scale, 4);
        // The value has two integer groups and one fractional group.
        assert_eq!(digits.as_slice(), &[1, 0, 1]);
    } else {
        panic!("Expected Value variant");
    }
}

#[test]
fn ignores_input_leading_zeros() {
    let num = PgNumeric::from_str("0000120.00").unwrap();
    assert_eq!(num.to_string(), "120.00");

    if let PgNumeric::Value { sign, weight, scale, ref digits } = num {
        assert_eq!(sign, Sign::Positive);
        assert_eq!(weight, 0);
        assert_eq!(scale, 2);
        assert_eq!(digits.as_slice(), &[120]);
    } else {
        panic!("Expected Value variant");
    }
}

#[test]
fn roundtrip_stability() {
    let cases = ["120.00", "1.2000", "0.0120", "9999.9999", "10000.0001", "-120.00", "1200000"];

    for case in &cases {
        let parsed = PgNumeric::from_str(case).unwrap();
        let printed = parsed.to_string();
        let reparsed = PgNumeric::from_str(&printed).unwrap();

        // String form should be stable across two parses.
        assert_eq!(printed, reparsed.to_string(), "unstable print for {case}");

        // Value representation should be equal across parse, print, and
        // parse.
        assert_eq!(parsed, reparsed, "unstable internal value for {case}");
    }
}

#[test]
fn large_integer_weight() {
    // 1,200,000 is 120 * 10000 + 0, giving digits [120, 0] before
    // stripping. We expect trailing zero group to be stripped, weight stays
    // 1.
    let num = PgNumeric::from_str("1200000").unwrap();
    assert_eq!(num.to_string(), "1200000");

    if let PgNumeric::Value { sign, weight, scale, ref digits } = num {
        assert_eq!(sign, Sign::Positive);
        assert_eq!(weight, 1);
        assert_eq!(scale, 0);
        assert_eq!(digits.as_slice(), &[120]);
    } else {
        panic!("Expected Value variant");
    }
}

#[test]
fn tosql_fromsql_special_values() {
    let cases = [PgNumeric::NaN, PgNumeric::PositiveInfinity, PgNumeric::NegativeInfinity];

    for case in cases {
        let mut buf = BytesMut::new();
        ToSql::to_sql(&case, &Type::NUMERIC, &mut buf).unwrap();
        let round = PgNumeric::from_sql(&Type::NUMERIC, &buf).unwrap();
        assert_eq!(format!("{case}"), format!("{}", round));
        assert_eq!(case, round);
    }
}
