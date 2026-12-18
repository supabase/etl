//! Postgres temporal parsing and wire-format helpers.

use std::{
    fmt::{self, Write},
    str::FromStr,
    sync::LazyLock,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, NaiveDateTime, NaiveTime, Timelike, Utc};
use thiserror::Error;
pub use tokio_postgres::types::{Date, Timestamp};

use crate::ascii::AsciiOutput;

/// Postgres date format string for parsing dates in YYYY-MM-DD format.
pub const DATE_FORMAT: &str = "%Y-%m-%d";

/// Postgres time format string for parsing times with optional fractional
/// seconds.
pub const TIME_FORMAT: &str = "%H:%M:%S%.f";

/// Postgres timestamp format string for parsing timestamps with optional
/// fractional seconds.
pub const TIMESTAMP_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.f";

/// Postgres timestamptz format string with time zone offset in +HH:MM format.
pub const TIMESTAMPTZ_FORMAT_HH_MM: &str = "%Y-%m-%d %H:%M:%S%.f%:z";

/// Maximum numeric UTC offset accepted by Postgres, exclusive.
const POSTGRES_UTC_OFFSET_LIMIT_SECONDS: i32 = 16 * 60 * 60;

/// Number of seconds between Unix epoch (1970-01-01) and Postgres epoch
/// (2000-01-01).
const POSTGRES_EPOCH_OFFSET_SECONDS: u64 = 946_684_800;

/// Nanoseconds in one second; chrono stores a leap second as a nanosecond
/// count at or above this.
const NANOSECONDS_PER_SECOND: u32 = 1_000_000_000;

/// Postgres epoch (2000-01-01 00:00:00 UTC) for timestamp calculations.
pub static POSTGRES_EPOCH: LazyLock<SystemTime> =
    LazyLock::new(|| UNIX_EPOCH + Duration::from_secs(POSTGRES_EPOCH_OFFSET_SECONDS));

/// Error types that can occur when parsing Postgres temporal strings.
#[derive(Debug, Clone, PartialEq, Error)]
pub enum ParseTimeError {
    /// The underlying calendar or clock value failed chrono parsing.
    #[error("{0}")]
    Chrono(#[from] chrono::ParseError),
    /// The input string has invalid temporal syntax.
    #[error("Invalid syntax")]
    InvalidSyntax,
}

/// Appends a time of day as chrono renders [`TIME_FORMAT`].
///
/// The fraction is omitted when zero, and otherwise has three, six, or nine
/// digits, the shortest of those that loses nothing.
fn push_time(output: &mut AsciiOutput<'_, '_>, time: NaiveTime) -> fmt::Result {
    let nanosecond = time.nanosecond();
    if nanosecond >= NANOSECONDS_PER_SECOND {
        // Postgres never sends a leap second, so keep chrono's rendering of
        // second 60 instead of reproducing it.
        return write!(output, "{}", time.format(TIME_FORMAT));
    }

    output.push_decimal::<2>(time.hour())?;
    output.push(b':')?;
    output.push_decimal::<2>(time.minute())?;
    output.push(b':')?;
    output.push_decimal::<2>(time.second())?;

    if nanosecond == 0 {
        return Ok(());
    }

    output.push(b'.')?;
    if nanosecond.is_multiple_of(1_000_000) {
        output.push_decimal::<3>(nanosecond / 1_000_000)
    } else if nanosecond.is_multiple_of(1_000) {
        output.push_decimal::<6>(nanosecond / 1_000)
    } else {
        output.push_decimal::<9>(nanosecond)
    }
}

/// Appends a date using astronomical year numbering.
fn push_date(output: &mut AsciiOutput<'_, '_>, date: NaiveDate) -> fmt::Result {
    let year = date.year();
    match u32::try_from(year) {
        Ok(year) if year <= 9999 => {
            output.push_decimal::<4>(year)?;
            output.push(b'-')?;
            output.push_decimal::<2>(date.month())?;
            output.push(b'-')?;
            output.push_decimal::<2>(date.day())
        }
        // Native SQL parsers accept expanded positive years without chrono's
        // leading `+`.
        Ok(_) => write!(output, "{}{}", year, date.format("-%m-%d")),
        // Years before 1 BCE are rare, so keep chrono's signed rendering.
        Err(_) => write!(output, "{}", date.format(DATE_FORMAT)),
    }
}

/// A Postgres time of day, including the distinct end-of-day value.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum PgTime {
    /// A time before the end of the day.
    Value(NaiveTime),
    /// The end of the day, `24:00:00`, distinct from midnight.
    EndOfDay,
}

impl PgTime {
    /// Appends the time of day, with the end of the day as `24:00:00`.
    fn push_to(self, output: &mut AsciiOutput<'_, '_>) -> fmt::Result {
        match self {
            Self::Value(time) => push_time(output, time),
            Self::EndOfDay => output.push_bytes(b"24:00:00"),
        }
    }
}

impl Default for PgTime {
    fn default() -> Self {
        Self::Value(NaiveTime::default())
    }
}

impl From<NaiveTime> for PgTime {
    fn from(time: NaiveTime) -> Self {
        Self::Value(time)
    }
}

impl FromStr for PgTime {
    type Err = ParseTimeError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value == "24:00:00"
            || value.strip_prefix("24:00:00.").is_some_and(|fraction| {
                !fraction.is_empty() && fraction.bytes().all(|byte| byte == b'0')
            })
        {
            return Ok(Self::EndOfDay);
        }
        Ok(Self::Value(NaiveTime::parse_from_str(value, TIME_FORMAT)?))
    }
}

impl fmt::Display for PgTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut output = AsciiOutput::new(f);
        self.push_to(&mut output)?;

        output.finish()
    }
}

/// Formats a date using astronomical year numbering or an infinity literal.
pub fn format_date(value: &Date<NaiveDate>) -> impl fmt::Display + '_ {
    fmt::from_fn(move |f| match value {
        Date::Value(value) => {
            let mut output = AsciiOutput::new(f);
            push_date(&mut output, *value)?;

            output.finish()
        }
        Date::PosInfinity => f.write_str("infinity"),
        Date::NegInfinity => f.write_str("-infinity"),
    })
}

/// Formats a timestamp using astronomical year numbering or an infinity
/// literal.
pub fn format_timestamp(value: &Timestamp<NaiveDateTime>) -> impl fmt::Display + '_ {
    fmt::from_fn(move |f| match value {
        Timestamp::Value(value) => {
            let mut output = AsciiOutput::new(f);
            push_date(&mut output, value.date())?;
            output.push(b' ')?;
            push_time(&mut output, value.time())?;

            output.finish()
        }
        Timestamp::PosInfinity => f.write_str("infinity"),
        Timestamp::NegInfinity => f.write_str("-infinity"),
    })
}

/// Formats a UTC timestamp using astronomical year numbering or an infinity
/// literal.
pub fn format_timestamptz(value: &Timestamp<DateTime<Utc>>) -> impl fmt::Display + '_ {
    fmt::from_fn(move |f| match value {
        Timestamp::Value(value) => {
            // The UTC offset is zero, so the stored UTC fields are the local
            // ones. `date_naive` and `time` would each apply it anyway.
            let value = value.naive_utc();
            let mut output = AsciiOutput::new(f);
            push_date(&mut output, value.date())?;
            output.push(b' ')?;
            push_time(&mut output, value.time())?;
            output.push_bytes(b"+00:00")?;

            output.finish()
        }
        Timestamp::PosInfinity => f.write_str("infinity"),
        Timestamp::NegInfinity => f.write_str("-infinity"),
    })
}

/// A Postgres `time with time zone` value.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct PgTimeTz {
    /// The time of day without a date.
    time: PgTime,
    /// The fixed UTC offset associated with the time.
    offset: FixedOffset,
}

impl PgTimeTz {
    /// Creates a new [`PgTimeTz`] from a time of day and fixed UTC offset.
    pub fn new(time: impl Into<PgTime>, offset: FixedOffset) -> Self {
        Self { time: time.into(), offset }
    }

    /// Returns the time of day.
    pub fn time(&self) -> PgTime {
        self.time
    }

    /// Returns the fixed UTC offset.
    pub fn offset(&self) -> FixedOffset {
        self.offset
    }
}

impl Default for PgTimeTz {
    fn default() -> Self {
        Self {
            time: PgTime::default(),
            offset: FixedOffset::east_opt(0).expect("zero UTC offset should be valid"),
        }
    }
}

impl FromStr for PgTimeTz {
    type Err = ParseTimeError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        parse_postgres_timetz(value)
    }
}

impl fmt::Display for PgTimeTz {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut output = AsciiOutput::new(f);
        self.time.push_to(&mut output)?;
        push_utc_offset(&mut output, self.offset)?;

        output.finish()
    }
}

/// Parses a Postgres timetz text value with supported UTC offset forms.
fn parse_postgres_timetz(value: &str) -> Result<PgTimeTz, ParseTimeError> {
    let (time, offset) = split_timetz_offset(value).ok_or(ParseTimeError::InvalidSyntax)?;
    let time = time.trim_end().parse::<PgTime>()?;
    let offset = parse_postgres_utc_offset(offset).ok_or(ParseTimeError::InvalidSyntax)?;

    Ok(PgTimeTz::new(time, offset))
}

/// Splits a timetz string into time and numeric UTC offset parts.
fn split_timetz_offset(value: &str) -> Option<(&str, &str)> {
    split_utc_offset(value, 0)
}

/// Splits a string at the last UTC offset sign after `minimum_sign_index`.
fn split_utc_offset(value: &str, minimum_sign_index: usize) -> Option<(&str, &str)> {
    value.char_indices().rev().find_map(|(idx, ch)| {
        (idx > minimum_sign_index && matches!(ch, '+' | '-')).then(|| value.split_at(idx))
    })
}

/// Parses exactly two ASCII digit bytes.
fn parse_two_digit_bytes([tens, units]: [u8; 2]) -> Option<i32> {
    if !tens.is_ascii_digit() || !units.is_ascii_digit() {
        return None;
    }

    Some(i32::from(tens - b'0') * 10 + i32::from(units - b'0'))
}

/// Parses a signed UTC offset in +HH, +HHMM, +HHMMSS, +HH:MM, or +HH:MM:SS
/// form.
pub fn parse_postgres_utc_offset(value: &str) -> Option<FixedOffset> {
    let (sign, body) = match value.as_bytes() {
        [b'+', body @ ..] => (1, body),
        [b'-', body @ ..] => (-1, body),
        _ => return None,
    };
    let (hours, minutes, seconds) = match *body {
        [h1, h2] => ([h1, h2], 0, 0),
        [h1, h2, m1, m2] | [h1, h2, b':', m1, m2] => {
            ([h1, h2], parse_two_digit_bytes([m1, m2])?, 0)
        }
        [h1, h2, m1, m2, s1, s2] | [h1, h2, b':', m1, m2, b':', s1, s2] => {
            ([h1, h2], parse_two_digit_bytes([m1, m2])?, parse_two_digit_bytes([s1, s2])?)
        }
        _ => return None,
    };
    let hours = parse_two_digit_bytes(hours)?;

    if minutes >= 60 || seconds >= 60 {
        return None;
    }

    let total_seconds = (hours * 3600) + (minutes * 60) + seconds;
    if total_seconds >= POSTGRES_UTC_OFFSET_LIMIT_SECONDS {
        return None;
    }

    FixedOffset::east_opt(sign * total_seconds)
}

/// Appends a fixed offset the same way Postgres ISO output does.
fn push_utc_offset(output: &mut AsciiOutput<'_, '_>, offset: FixedOffset) -> fmt::Result {
    let seconds = offset.local_minus_utc();
    output.push(if seconds < 0 { b'-' } else { b'+' })?;

    let seconds = seconds.unsigned_abs();
    let minutes = (seconds % 3600) / 60;
    let remaining_seconds = seconds % 60;

    output.push_decimal::<2>(seconds / 3600)?;
    if minutes != 0 || remaining_seconds != 0 {
        output.push(b':')?;
        output.push_decimal::<2>(minutes)?;
    }
    if remaining_seconds != 0 {
        output.push(b':')?;
        output.push_decimal::<2>(remaining_seconds)?;
    }

    Ok(())
}

#[cfg(kani)]
mod verification;

#[cfg(test)]
mod tests {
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
        assert!(matches!(
            "24:00:01+00".parse::<PgTimeTz>().unwrap_err(),
            ParseTimeError::Chrono(_)
        ));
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
        assert!(parse_postgres_utc_offset("+01:0203").is_none());
        assert!(parse_postgres_utc_offset("+0102:03").is_none());
        assert!(parse_postgres_utc_offset("+é").is_none());
        assert!(parse_postgres_utc_offset("+aéa").is_none());
    }

    /// Years 1 through 9999 take the hand-written path, which must render every
    /// fraction width and a leap second exactly as chrono does.
    #[test]
    fn formatters_match_chrono_for_four_digit_years() {
        let dates =
            [(1, 1, 1), (9, 12, 31), (99, 6, 15), (999, 2, 28), (2000, 2, 29), (9999, 12, 31)]
                .map(|(year, month, day)| NaiveDate::from_ymd_opt(year, month, day).unwrap());
        let times = [
            NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
            NaiveTime::from_hms_milli_opt(1, 2, 3, 4).unwrap(),
            NaiveTime::from_hms_micro_opt(12, 34, 56, 789_012).unwrap(),
            NaiveTime::from_hms_nano_opt(23, 59, 59, 999_999_999).unwrap(),
            // chrono stores a leap second as a nanosecond count of at least one
            // second.
            NaiveTime::from_hms_nano_opt(23, 59, 59, 1_500_000_000).unwrap(),
        ];

        for date in dates {
            assert_eq!(
                format_date(&Date::Value(date)).to_string(),
                date.format(DATE_FORMAT).to_string()
            );

            for time in times {
                let local = date.and_time(time);
                assert_eq!(
                    format_timestamp(&Timestamp::Value(local)).to_string(),
                    local.format(TIMESTAMP_FORMAT).to_string()
                );

                let utc = local.and_utc();
                assert_eq!(
                    format_timestamptz(&Timestamp::Value(utc)).to_string(),
                    utc.format(TIMESTAMPTZ_FORMAT_HH_MM).to_string()
                );
            }
        }
    }
}
