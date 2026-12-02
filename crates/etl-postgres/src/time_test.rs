use super::*;

#[test]
fn timetz_parses_and_formats_offsets() {
    let value: PgTimeTz = "12:30:00.123+02".parse().unwrap();
    assert_eq!(value.to_string(), "12:30:00.123+02");

    let value: PgTimeTz = "12:30:00-07:30".parse().unwrap();
    assert_eq!(value.to_string(), "12:30:00-07:30");

    let value: PgTimeTz = "12:30:00+07:30:15".parse().unwrap();
    assert_eq!(value.to_string(), "12:30:00+07:30:15");
}

#[test]
fn timetz_preserves_local_time_and_fixed_offset() {
    let value: PgTimeTz = "12:30:00.123456+02:30".parse().unwrap();

    assert_eq!(
        value.time(),
        crate::time::PgTime::Value(NaiveTime::from_hms_micro_opt(12, 30, 0, 123_456).unwrap())
    );
    assert_eq!(value.offset().local_minus_utc(), 9_000);
}

#[test]
fn timetz_parses_postgres_offset_boundary() {
    let value: PgTimeTz = "00:00:00+15:59:59".parse().unwrap();
    assert_eq!(value.to_string(), "00:00:00+15:59:59");

    let value: PgTimeTz = "23:59:59.999999-15:59:59".parse().unwrap();
    assert_eq!(value.offset().local_minus_utc(), -57_599);
}

#[test]
fn timetz_rejects_invalid_values() {
    assert!("12:30:00".parse::<PgTimeTz>().is_err());
    assert!("24:00:01+00".parse::<PgTimeTz>().is_err());
    assert!("12:30:00+16".parse::<PgTimeTz>().is_err());
    assert!("12:30:00+16:00".parse::<PgTimeTz>().is_err());
    assert!("12:30:00+15:60".parse::<PgTimeTz>().is_err());
    assert!("12:30:00+15:59:60".parse::<PgTimeTz>().is_err());
    assert!("12:30:00+1".parse::<PgTimeTz>().is_err());
    assert!("12:30:00+01:02:03:04".parse::<PgTimeTz>().is_err());
    assert!("12:30:00+aéa".parse::<PgTimeTz>().is_err());
}

#[test]
fn timetz_distinguishes_chrono_and_offset_errors() {
    assert!(matches!("24:00:01+00".parse::<PgTimeTz>().unwrap_err(), ParseTimeError::Chrono(_)));
    assert_eq!("12:30:00+16".parse::<PgTimeTz>().unwrap_err(), ParseTimeError::InvalidSyntax);
}

#[test]
fn utc_offset_parser_accepts_postgres_forms() {
    assert_eq!(parse_postgres_utc_offset("+02").unwrap().local_minus_utc(), 7_200);
    assert_eq!(parse_postgres_utc_offset("+0230").unwrap().local_minus_utc(), 9_000);
    assert_eq!(parse_postgres_utc_offset("+023015").unwrap().local_minus_utc(), 9_015);
    assert_eq!(parse_postgres_utc_offset("+02:30").unwrap().local_minus_utc(), 9_000);
    assert_eq!(parse_postgres_utc_offset("-02:30:15").unwrap().local_minus_utc(), -9_015);
    assert_eq!(parse_postgres_utc_offset("+15:59:59").unwrap().local_minus_utc(), 57_599);
}

#[test]
fn utc_offset_parser_rejects_invalid_values() {
    assert!(parse_postgres_utc_offset("").is_none());
    assert!(parse_postgres_utc_offset("02").is_none());
    assert!(parse_postgres_utc_offset("+1").is_none());
    assert!(parse_postgres_utc_offset("+16").is_none());
    assert!(parse_postgres_utc_offset("+16:00").is_none());
    assert!(parse_postgres_utc_offset("+15:60").is_none());
    assert!(parse_postgres_utc_offset("+15:59:60").is_none());
    assert!(parse_postgres_utc_offset("+01:02:03:04").is_none());
    assert!(parse_postgres_utc_offset("+aéa").is_none());
}
