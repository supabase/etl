//! Date and time conversion helpers for Postgres text output.

use std::borrow::Cow;

use chrono::{DateTime, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, TimeZone};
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
#[path = "time_test.rs"]
mod tests;
