//! Date and time conversion helpers for Postgres text output.

use std::borrow::Cow;

use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone};
use etl_postgres::time::{
    DATE_FORMAT, Date, ParseTimeError, PgTime, PgTimeTz, TIME_FORMAT, TIMESTAMP_FORMAT, Timestamp,
    parse_postgres_utc_offset,
};

/// Minimum byte index after `YYYY-MM-DD` where a UTC offset sign can appear.
const MIN_TIMESTAMP_OFFSET_INDEX: usize = 10;

/// Returns whether `value` already uses chrono's year syntax: a four-byte
/// year other than `0000`, ended by the first `-`, with no `BC` suffix.
///
/// Almost every value has this form, so it is checked on bytes before the
/// era and year are split out.
fn has_plain_year(value: &str) -> bool {
    let bytes = value.as_bytes();

    matches!(
        bytes.split_first_chunk::<4>(),
        Some((year, [b'-', ..])) if !year.contains(&b'-') && year != b"0000"
    ) && !bytes.ends_with(b" BC")
}

/// Converts Postgres era notation to chrono's astronomical year syntax.
///
/// Finite values remain limited to chrono's calendar range.
fn normalize_year(value: &str) -> Result<Cow<'_, str>, ParseTimeError> {
    if has_plain_year(value) {
        return Ok(Cow::Borrowed(value));
    }

    let (value, bc) = value.strip_suffix(" BC").map_or((value, false), |value| (value, true));
    let (year, rest) = value.split_once('-').ok_or(ParseTimeError::InvalidSyntax)?;
    if year.is_empty() || !year.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(ParseTimeError::InvalidSyntax);
    }
    let year: i32 = year.parse().map_err(|_| ParseTimeError::InvalidSyntax)?;
    if year == 0 {
        return Err(ParseTimeError::InvalidSyntax);
    }
    let year = if bc { 1 - year } else { year };
    let year =
        if (0..10_000).contains(&year) { format!("{year:04}") } else { format!("{year:+05}") };
    Ok(Cow::Owned(format!("{year}-{rest}")))
}

/// Returns whether a date or timestamp text value names a year outside
/// chrono's calendar range.
///
/// Postgres accepts dates up to 5874897 AD and timestamps up to 294276 AD,
/// past chrono's last year, so such values fail to parse on every retry.
pub(crate) fn exceeds_calendar_range(value: &str) -> bool {
    let (value, bc) = value.strip_suffix(" BC").map_or((value, false), |value| (value, true));
    let Some((year, _)) = value.split_once('-') else {
        return false;
    };
    if year.is_empty() || !year.bytes().all(|byte| byte.is_ascii_digit()) {
        return false;
    }
    let Ok(year) = year.parse::<i64>() else {
        return true;
    };
    let year = if bc { 1 - year } else { year };

    !(i64::from(NaiveDate::MIN.year())..=i64::from(NaiveDate::MAX.year())).contains(&year)
}

/// Parses a finite or infinite Postgres date.
pub(crate) fn parse_postgres_date(value: &str) -> Result<Date<NaiveDate>, ParseTimeError> {
    match value {
        "infinity" => Ok(Date::PosInfinity),
        "-infinity" => Ok(Date::NegInfinity),
        _ => Ok(Date::Value(parse_finite_date(&normalize_year(value)?)?)),
    }
}

/// Parses a Postgres time, preserving the distinct end-of-day value.
pub(crate) fn parse_postgres_time(value: &str) -> Result<PgTime, ParseTimeError> {
    if value.starts_with("24:") {
        return value.parse();
    }
    Ok(PgTime::Value(parse_finite_time(value)?))
}

/// Parses a finite or infinite Postgres timestamp.
pub(crate) fn parse_postgres_timestamp(
    value: &str,
) -> Result<Timestamp<NaiveDateTime>, ParseTimeError> {
    match value {
        "infinity" => Ok(Timestamp::PosInfinity),
        "-infinity" => Ok(Timestamp::NegInfinity),
        _ => Ok(Timestamp::Value(parse_finite_timestamp(&normalize_year(value)?)?)),
    }
}

/// Parses a Postgres timestamp with time zone and normalizes finite values to
/// UTC.
pub(crate) fn parse_postgres_timestamptz(
    value: &str,
) -> Result<Timestamp<chrono::DateTime<chrono::Utc>>, ParseTimeError> {
    match value {
        "infinity" => Ok(Timestamp::PosInfinity),
        "-infinity" => Ok(Timestamp::NegInfinity),
        _ => Ok(Timestamp::Value(parse_finite_timestamptz(&normalize_year(value)?)?.into())),
    }
}

/// Parses a Postgres `time with time zone` text value.
///
/// Postgres emits `HH:MM:SS[.ffffff]` followed by a numeric UTC offset on
/// replication connections. That shape is decoded with the fixed-layout time
/// parser; anything else falls back to [`PgTimeTz`]'s parser so accepted and
/// rejected inputs stay identical.
pub(crate) fn parse_postgres_timetz(value: &str) -> Result<PgTimeTz, ParseTimeError> {
    if let Some(timetz) = parse_iso_timetz_fast(value) {
        return Ok(timetz);
    }

    value.parse()
}

/// Parses a Postgres `date` text value.
///
/// Postgres emits ISO dates as `YYYY-MM-DD` on replication connections. That
/// shape is decoded with a fixed-layout byte parser; anything else falls back
/// to chrono's format machinery so accepted and rejected inputs stay identical.
fn parse_finite_date(value: &str) -> Result<NaiveDate, chrono::ParseError> {
    if let Some(date) = parse_iso_date_fast(value.as_bytes()) {
        return Ok(date);
    }

    NaiveDate::parse_from_str(value, DATE_FORMAT)
}

/// Parses a Postgres `time` text value.
///
/// Postgres emits ISO times as `HH:MM:SS[.ffffff]` on replication connections.
/// That shape is decoded with a fixed-layout byte parser; anything else falls
/// back to chrono's format machinery so accepted and rejected inputs stay
/// identical.
fn parse_finite_time(value: &str) -> Result<NaiveTime, chrono::ParseError> {
    if let Some(time) = parse_iso_time_fast(value.as_bytes()) {
        return Ok(time);
    }

    NaiveTime::parse_from_str(value, TIME_FORMAT)
}

/// Parses a Postgres `timestamp` text value.
///
/// Postgres emits ISO timestamps as `YYYY-MM-DD HH:MM:SS[.ffffff]` on
/// replication connections. That shape is decoded with a fixed-layout byte
/// parser; anything else falls back to chrono's format machinery so accepted
/// and rejected inputs stay identical.
fn parse_finite_timestamp(value: &str) -> Result<NaiveDateTime, chrono::ParseError> {
    if let Some(timestamp) = parse_iso_timestamp_fast(value.as_bytes()) {
        return Ok(timestamp);
    }

    NaiveDateTime::parse_from_str(value, TIMESTAMP_FORMAT)
}

/// Parses a Postgres `timestamp with time zone` text value.
///
/// Replication connections set the Postgres session timezone to UTC. This
/// parser accepts numeric offsets, but UTC session output keeps `timestamptz`
/// values deterministic before they are normalized into [`chrono::Utc`].
fn parse_finite_timestamptz(value: &str) -> Result<DateTime<FixedOffset>, ParseTimeError> {
    let (timestamp, offset) = split_timestamp_offset(value).ok_or(ParseTimeError::InvalidSyntax)?;
    let timestamp = parse_finite_timestamp(timestamp.trim_end())?;
    let offset = parse_postgres_utc_offset(offset).ok_or(ParseTimeError::InvalidSyntax)?;

    offset.from_local_datetime(&timestamp).single().ok_or(ParseTimeError::InvalidSyntax)
}

/// Parses two ASCII decimal digits into a number.
#[inline]
fn parse_two_digits([high, low]: [u8; 2]) -> Option<u32> {
    let high = high.wrapping_sub(b'0');
    let low = low.wrapping_sub(b'0');
    if high > 9 || low > 9 {
        return None;
    }

    Some(u32::from(high) * 10 + u32::from(low))
}

/// Parses a strict `YYYY-MM-DD` byte layout into a [`NaiveDate`].
///
/// Returns [`None`] for any deviation, including out-of-range components, so
/// the caller can defer to chrono for the exact accept/reject decision.
fn parse_iso_date_fast(bytes: &[u8]) -> Option<NaiveDate> {
    if bytes.len() != 10 || bytes[4] != b'-' || bytes[7] != b'-' {
        return None;
    }

    let year =
        parse_two_digits([bytes[0], bytes[1]])? * 100 + parse_two_digits([bytes[2], bytes[3]])?;
    let month = parse_two_digits([bytes[5], bytes[6]])?;
    let day = parse_two_digits([bytes[8], bytes[9]])?;

    NaiveDate::from_ymd_opt(year as i32, month, day)
}

/// Parses a strict `HH:MM:SS[.f{1,9}]` byte layout into a [`NaiveTime`].
///
/// Returns [`None`] for any deviation, including out-of-range components and
/// leap seconds, so the caller can defer to chrono for the exact accept/reject
/// decision.
fn parse_iso_time_fast(bytes: &[u8]) -> Option<NaiveTime> {
    if bytes.len() < 8 || bytes[2] != b':' || bytes[5] != b':' {
        return None;
    }

    let hour = parse_two_digits([bytes[0], bytes[1]])?;
    let minute = parse_two_digits([bytes[3], bytes[4]])?;
    let second = parse_two_digits([bytes[6], bytes[7]])?;

    let nanos = if bytes.len() == 8 {
        0
    } else {
        if bytes[8] != b'.' {
            return None;
        }

        let fraction = &bytes[9..];
        if fraction.is_empty() || fraction.len() > 9 {
            return None;
        }

        let mut nanos: u32 = 0;
        for &byte in fraction {
            let digit = byte.wrapping_sub(b'0');
            if digit > 9 {
                return None;
            }
            nanos = nanos * 10 + u32::from(digit);
        }

        nanos * 10u32.pow(9 - fraction.len() as u32)
    };

    NaiveTime::from_hms_nano_opt(hour, minute, second, nanos)
}

/// Parses a strict `YYYY-MM-DD HH:MM:SS[.f{1,9}]` byte layout into a
/// [`NaiveDateTime`].
fn parse_iso_timestamp_fast(bytes: &[u8]) -> Option<NaiveDateTime> {
    if bytes.len() < 19 || bytes[10] != b' ' {
        return None;
    }

    let date = parse_iso_date_fast(&bytes[..10])?;
    let time = parse_iso_time_fast(&bytes[11..])?;

    Some(NaiveDateTime::new(date, time))
}

/// Parses a strict `HH:MM:SS[.f{1,9}]` layout followed by a numeric UTC offset
/// into a [`PgTimeTz`].
///
/// Returns [`None`] for any deviation, including the end-of-day time
/// `24:00:00`, so the caller can defer to [`PgTimeTz`]'s parser for the exact
/// accept/reject decision.
fn parse_iso_timetz_fast(value: &str) -> Option<PgTimeTz> {
    // The offset starts at the last sign. A sign is ASCII, so the split falls
    // on a character boundary.
    let sign_index = value.bytes().rposition(|byte| matches!(byte, b'+' | b'-'))?;
    let (time, offset) = value.split_at(sign_index);

    let time = parse_iso_time_fast(time.as_bytes())?;
    let offset = parse_postgres_utc_offset(offset)?;

    Some(PgTimeTz::new(time, offset))
}

/// Splits a timestamp string into timestamp and numeric UTC offset parts.
///
/// The offset starts at the last sign, which must come after the date. A sign
/// is ASCII, so scanning bytes finds the same position as scanning characters
/// and the split falls on a character boundary.
fn split_timestamp_offset(value: &str) -> Option<(&str, &str)> {
    let sign_index = value.bytes().rposition(|byte| matches!(byte, b'+' | b'-'))?;

    (sign_index > MIN_TIMESTAMP_OFFSET_INDEX).then(|| value.split_at(sign_index))
}

/// Checks that each fast path accepts only inputs its reference parser
/// accepts, with the same value.
///
/// The reference is chrono for dates, times, and timestamps, and
/// [`PgTimeTz`]'s parser for times with a UTC offset. Inputs the fast paths
/// decline already go to the reference, so this covers every way the fast
/// paths can change a parse result.
///
/// # Panics
///
/// Panics when a fast path accepts an input that its reference rejects or
/// decodes differently; that panic is the fuzz target's finding signal.
#[cfg(any(all(test, feature = "test-utils"), feature = "fuzzing"))]
pub(crate) fn check_fast_paths_match_chrono(value: &str) {
    if let Some(date) = parse_iso_date_fast(value.as_bytes()) {
        assert_eq!(
            NaiveDate::parse_from_str(value, DATE_FORMAT).ok(),
            Some(date),
            "date fast path disagrees with chrono for {value:?}"
        );
    }
    if let Some(time) = parse_iso_time_fast(value.as_bytes()) {
        assert_eq!(
            NaiveTime::parse_from_str(value, TIME_FORMAT).ok(),
            Some(time),
            "time fast path disagrees with chrono for {value:?}"
        );
    }
    if let Some(timestamp) = parse_iso_timestamp_fast(value.as_bytes()) {
        assert_eq!(
            NaiveDateTime::parse_from_str(value, TIMESTAMP_FORMAT).ok(),
            Some(timestamp),
            "timestamp fast path disagrees with chrono for {value:?}"
        );
    }
    if let Some(timetz) = parse_iso_timetz_fast(value) {
        assert_eq!(
            value.parse::<PgTimeTz>().ok(),
            Some(timetz),
            "timetz fast path disagrees with the reference parser for {value:?}"
        );
    }
}

#[cfg(kani)]
mod verification;

#[cfg(test)]
mod tests {
    use chrono::{NaiveTime, Timelike};

    use super::*;

    #[test]
    fn exceeds_calendar_range_checks_the_year_against_chrono() {
        let last_year = NaiveDate::MAX.year();
        assert!(!exceeds_calendar_range(&format!("{last_year}-12-31")));
        assert!(exceeds_calendar_range(&format!("{}-01-01", last_year + 1)));
        assert!(exceeds_calendar_range("275760-09-13 00:00:00+00"));
        assert!(exceeds_calendar_range("99999999999999999999-01-01"));
        assert!(!exceeds_calendar_range("4713-01-01 00:00:00+00 BC"));
        assert!(!exceeds_calendar_range("2026-13-01"));
        assert!(!exceeds_calendar_range("infinity"));
        assert!(!exceeds_calendar_range("-infinity"));
    }
    use crate::data::PgTime;

    #[test]
    fn date_fast_path_matches_chrono_for_iso_dates() {
        for value in ["2023-12-25", "0001-01-01", "9999-12-31", "2024-02-29"] {
            assert_eq!(
                parse_finite_date(value).unwrap(),
                NaiveDate::parse_from_str(value, DATE_FORMAT).unwrap(),
                "value: {value}"
            );
        }
    }

    #[test]
    fn date_falls_back_for_non_iso_shapes() {
        // Single-digit components are chrono-only shapes.
        assert_eq!(
            parse_finite_date("2023-1-01").unwrap(),
            NaiveDate::parse_from_str("2023-1-01", DATE_FORMAT).unwrap()
        );

        // Chrono's `%Y` requires a `+` prefix for years above 4 digits, so the
        // fallback rejects this exactly like the previous direct parse did.
        assert!(parse_finite_date("12023-01-01").is_err());
        assert!(parse_finite_date("2023-13-01").is_err());
        assert!(parse_finite_date("2023-02-30").is_err());
        assert!(parse_finite_date("2023-12-25 BC").is_err());
        assert!(parse_finite_date("2023-1é-01").is_err());
        assert!(parse_finite_date("not-a-date").is_err());
        assert!(parse_finite_date("").is_err());
    }

    #[test]
    fn time_fast_path_matches_chrono_for_iso_times() {
        for value in
            ["00:00:00", "23:59:59", "14:30:45.1", "14:30:45.123", "14:30:45.123456", "12:00:00.5"]
        {
            assert_eq!(
                parse_finite_time(value).unwrap(),
                NaiveTime::parse_from_str(value, TIME_FORMAT).unwrap(),
                "value: {value}"
            );
        }
    }

    #[test]
    fn time_falls_back_for_non_iso_shapes() {
        // Leap seconds only parse through chrono.
        assert_eq!(
            parse_finite_time("23:59:60").unwrap(),
            NaiveTime::parse_from_str("23:59:60", TIME_FORMAT).unwrap()
        );

        // Chrono's `%.f` accepts more than nine fractional digits, so the
        // fallback keeps accepting them exactly like the previous direct parse
        // did.
        assert_eq!(
            parse_finite_time("12:30:45.1234567890").unwrap(),
            NaiveTime::parse_from_str("12:30:45.1234567890", TIME_FORMAT).unwrap()
        );

        assert!(parse_finite_time("24:00:00").is_err());
        assert!(parse_finite_time("12:61:00").is_err());
        assert!(parse_finite_time("12:30:45.").is_err());
        assert!(parse_finite_time("12:30:45extra").is_err());
        assert!(parse_finite_time("12:30:4é").is_err());
        assert!(parse_finite_time("invalid").is_err());
    }

    #[test]
    fn timestamp_fast_path_matches_chrono_for_iso_timestamps() {
        for value in [
            "2023-12-25 14:30:45",
            "2023-12-25 14:30:45.123",
            "2023-12-25 14:30:45.123456",
            "1970-01-01 00:00:00",
        ] {
            assert_eq!(
                parse_finite_timestamp(value).unwrap(),
                NaiveDateTime::parse_from_str(value, TIMESTAMP_FORMAT).unwrap(),
                "value: {value}"
            );
        }
    }

    #[test]
    fn timestamp_falls_back_for_non_iso_shapes() {
        assert_eq!(
            parse_finite_timestamp("2023-12-25 23:59:60").unwrap(),
            NaiveDateTime::parse_from_str("2023-12-25 23:59:60", TIMESTAMP_FORMAT).unwrap()
        );
        assert_eq!(
            parse_finite_timestamp("2023-12-25 12:30:45.1234567890").unwrap(),
            NaiveDateTime::parse_from_str("2023-12-25 12:30:45.1234567890", TIMESTAMP_FORMAT)
                .unwrap()
        );

        assert!(parse_finite_timestamp("2023-12-25T14:30:45").is_err());
        assert!(parse_finite_timestamp("2023-12-25 14:30").is_err());
        assert!(parse_finite_timestamp("2023-12-25 14:30:45 tail").is_err());
        assert!(parse_finite_timestamp("2023-12-25 12:30:4é").is_err());
        assert!(parse_finite_timestamp("").is_err());
    }

    #[test]
    fn timetz_parses_via_shared_type() {
        let value = parse_postgres_timetz("12:30:00.123456+02:30").unwrap();

        assert_eq!(
            value.time(),
            PgTime::Value(NaiveTime::from_hms_micro_opt(12, 30, 0, 123_456).unwrap())
        );
        assert_eq!(value.offset().local_minus_utc(), 9_000);
    }

    #[test]
    fn timetz_rejects_invalid_values() {
        assert!(parse_postgres_timetz("12:30:00").is_err());
        assert!(parse_postgres_timetz("24:00:00.000001+00").is_err());
        assert!(parse_postgres_timetz("12:30:00+16").is_err());
    }

    #[test]
    fn timestamptz_parses_supported_offset_forms() {
        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00+02").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), 7_200);

        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00+0230").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), 9_000);

        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00+023015").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), 9_015);

        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00+02:30").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), 9_000);

        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00+02:30:15").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), 9_015);
    }

    #[test]
    fn timestamptz_preserves_local_time_before_utc_normalization() {
        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00.123456-07:30").unwrap();

        assert_eq!(datetime.time().hour(), 12);
        assert_eq!(datetime.time().minute(), 30);
        assert_eq!(datetime.time().second(), 0);
        assert_eq!(datetime.time().nanosecond(), 123_456_000);
        assert_eq!(datetime.offset().local_minus_utc(), -27_000);
    }

    #[test]
    fn timestamptz_parses_postgres_offset_boundary() {
        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00+15:59:59").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), 57_599);

        let datetime = parse_finite_timestamptz("2026-01-01 12:30:00-15:59:59").unwrap();
        assert_eq!(datetime.offset().local_minus_utc(), -57_599);
    }

    #[test]
    fn timestamptz_rejects_invalid_values() {
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00").is_err());
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00+16").is_err());
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00+16:00").is_err());
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00+15:60").is_err());
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00+15:59:60").is_err());
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00+1").is_err());
        assert!(parse_finite_timestamptz("2026-01-01 12:30:00+01:02:03:04").is_err());
    }

    #[test]
    fn timestamptz_distinguishes_chrono_and_offset_errors() {
        assert!(matches!(
            parse_finite_timestamptz("2026-99-01 12:30:00+00").unwrap_err(),
            ParseTimeError::Chrono(_)
        ));
        assert_eq!(
            parse_finite_timestamptz("2026-01-01 12:30:00+16").unwrap_err(),
            ParseTimeError::InvalidSyntax
        );
    }
    #[test]
    fn special_temporal_values_preserve_meaning() {
        for (text, date, timestamp) in [
            ("infinity", Date::PosInfinity, Timestamp::PosInfinity),
            ("-infinity", Date::NegInfinity, Timestamp::NegInfinity),
        ] {
            assert_eq!(parse_postgres_date(text).unwrap(), date);
            assert_eq!(parse_postgres_timestamp(text).unwrap(), timestamp);
            assert!(matches!(
                parse_postgres_timestamptz(text).unwrap(),
                Timestamp::PosInfinity | Timestamp::NegInfinity
            ));
        }
        for (text, year) in [("0001-02-29 BC", 0), ("0044-02-01 BC", -43), ("12023-02-01", 12023)] {
            let day = if year == 0 { 29 } else { 1 };
            assert_eq!(
                parse_postgres_date(text).unwrap(),
                Date::Value(NaiveDate::from_ymd_opt(year, 2, day).unwrap())
            );
        }
        assert_eq!(
            parse_postgres_timestamptz("0001-01-01 00:30:00+01 BC").unwrap(),
            Timestamp::Value(
                NaiveDate::from_ymd_opt(-1, 12, 31)
                    .unwrap()
                    .and_hms_opt(23, 30, 0)
                    .unwrap()
                    .and_utc()
            )
        );
        assert_eq!(parse_postgres_time("24:00:00.000000").unwrap(), PgTime::EndOfDay);
        assert_ne!(
            parse_postgres_time("24:00:00").unwrap(),
            parse_postgres_time("00:00:00").unwrap()
        );
        let time = parse_postgres_timetz("24:00:00+02:30:15").unwrap();
        assert_eq!(time.time(), PgTime::EndOfDay);
        assert_eq!(time.to_string(), "24:00:00+02:30:15");
    }

    #[test]
    fn special_temporal_parsers_reject_malformed_and_out_of_range_values() {
        for value in [
            "",
            "é",
            "infinityx",
            "0000-01-01",
            "0000-01-01 BC",
            "999999999999-01-01 BC",
            "300000-01-01",
            "0001-02-29",
            "0001-0é-01 BC",
        ] {
            assert!(parse_postgres_date(value).is_err());
        }
        for value in
            ["24:00:00.000001", "24:00:01", "24:01:00", "24:00:00.", "24:00:00.é", "25:00:00"]
        {
            assert!(parse_postgres_time(value).is_err());
        }
        assert!(parse_postgres_timestamp("270000-01-01 00:00:00").is_err());
        assert!(parse_postgres_timestamptz("270000-01-01 00:00:00+00").is_err());
        assert!(parse_postgres_timestamptz("0001-01-01 00:00:00+16 BC").is_err());
    }

    /// Generated checks of the fast paths and of Postgres text rendering.
    #[cfg(feature = "test-utils")]
    mod properties {
        use chrono::{Datelike, NaiveDate, NaiveDateTime, Timelike};
        use proptest::{prelude::*, prop_assert_eq};

        use crate::{
            postgres::codec::time::{
                Date, Timestamp, check_fast_paths_match_chrono, parse_postgres_date,
                parse_postgres_timestamp, parse_postgres_timestamptz,
            },
            test_utils::property::run_property,
        };

        /// Two digits covering valid, boundary and out-of-range components.
        fn two_digits() -> impl Strategy<Value = String> {
            prop_oneof![0u32..=31, 32u32..=99].prop_map(|value| format!("{value:02}"))
        }

        /// An optional fraction of 1 to 12 digits, around chrono's 9-digit
        /// nanosecond precision.
        fn fraction() -> impl Strategy<Value = String> {
            prop_oneof![Just(String::new()), "\\.[0-9]{0,12}"]
        }

        /// Strings shaped like Postgres ISO output, with every component
        /// varied, then optionally one byte replaced so near-miss layouts
        /// reach the fast paths too.
        fn iso_shaped() -> impl Strategy<Value = String> {
            let date = (0u32..=9999, two_digits(), two_digits())
                .prop_map(|(year, month, day)| format!("{year:04}-{month}-{day}"))
                .boxed();
            let time = (
                two_digits(),
                two_digits(),
                prop_oneof![two_digits(), Just("60".into())],
                fraction(),
            )
                .prop_map(|(hour, minute, second, fraction)| {
                    format!("{hour}:{minute}:{second}{fraction}")
                })
                .boxed();
            let offset = prop_oneof![
                (prop_oneof![Just('+'), Just('-')], two_digits())
                    .prop_map(|(sign, hours)| format!("{sign}{hours}")),
                (prop_oneof![Just('+'), Just('-')], two_digits(), two_digits())
                    .prop_map(|(sign, hours, minutes)| format!("{sign}{hours}:{minutes}")),
                (prop_oneof![Just('+'), Just('-')], two_digits(), two_digits(), two_digits())
                    .prop_map(|(sign, hours, minutes, seconds)| {
                        format!("{sign}{hours}:{minutes}:{seconds}")
                    }),
            ];
            let shaped = prop_oneof![
                date.clone(),
                time.clone(),
                (date, time.clone()).prop_map(|(date, time)| format!("{date} {time}")),
                (time, offset).prop_map(|(time, offset)| format!("{time}{offset}")),
            ];
            (shaped, any::<prop::sample::Index>(), proptest::option::of(any::<char>())).prop_map(
                |(value, index, replacement)| {
                    let Some(replacement) = replacement else { return value };
                    let mut chars: Vec<char> = value.chars().collect();
                    let position = index.index(chars.len());
                    chars[position] = replacement;
                    chars.into_iter().collect()
                },
            )
        }

        /// Every fast path agrees with chrono on near-ISO and arbitrary input.
        #[test]
        fn fast_paths_match_chrono() {
            let strategy = prop_oneof![9 => iso_shaped(), 1 => any::<String>()];
            run_property("time fast paths match chrono", &strategy, |value| {
                check_fast_paths_match_chrono(value);
                Ok(())
            });
        }

        /// Renders a value the way Postgres does with `DateStyle = ISO`:
        /// years before 1 as `BC` with no year 0, trailing fraction zeros
        /// trimmed.
        fn postgres_text(value: NaiveDateTime) -> (String, String) {
            let (year, era) =
                if value.year() <= 0 { (1 - value.year(), " BC") } else { (value.year(), "") };
            let date = format!("{year:04}-{:02}-{:02}", value.month(), value.day());
            let mut time =
                format!("{:02}:{:02}:{:02}", value.hour(), value.minute(), value.second());
            let micros = value.nanosecond() / 1_000;
            if micros > 0 {
                time.push_str(format!(".{micros:06}").trim_end_matches('0'));
            }
            (format!("{date}{era}"), format!("{date} {time}"))
        }

        /// Microsecond timestamps across chrono's whole calendar range.
        fn postgres_timestamp() -> impl Strategy<Value = NaiveDateTime> {
            let min = NaiveDate::MIN.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_micros();
            let max = NaiveDate::MAX.and_hms_opt(23, 59, 59).unwrap().and_utc().timestamp_micros();
            let near_epoch = -1_000_000_000_000_000i64..=1_000_000_000_000_000;
            prop_oneof![near_epoch, min..=max].prop_map(|micros| {
                chrono::DateTime::from_timestamp_micros(micros).unwrap().naive_utc()
            })
        }

        /// Dates and timestamps rendered as Postgres text parse back to the
        /// same value, including BC years and years above 9999.
        #[test]
        fn postgres_text_roundtrips() {
            run_property(
                "postgres date and timestamp text roundtrip",
                &postgres_timestamp(),
                |value| {
                    let (date, timestamp) = postgres_text(*value);
                    let era = if value.year() <= 0 { " BC" } else { "" };
                    prop_assert_eq!(parse_postgres_date(&date).unwrap(), Date::Value(value.date()));
                    prop_assert_eq!(
                        parse_postgres_timestamp(&format!("{timestamp}{era}")).unwrap(),
                        Timestamp::Value(*value)
                    );
                    prop_assert_eq!(
                        parse_postgres_timestamptz(&format!("{timestamp}+00{era}")).unwrap(),
                        Timestamp::Value(value.and_utc())
                    );
                    Ok(())
                },
            );
        }
    }
}
