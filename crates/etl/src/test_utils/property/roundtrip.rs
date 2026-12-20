//! Generators and comparisons for Postgres value roundtrips.

use chrono::NaiveTime;
use proptest::{
    arbitrary::any,
    prop_oneof,
    strategy::{Just, Strategy},
};

/// Compares floats bit-for-bit, treating every NaN payload as equal.
///
/// Sign and value bits of non-NaN floats (including signed zeros) must survive
/// a roundtrip exactly; NaN payloads are only required to stay NaN, since not
/// every transport preserves them.
pub fn f64_matches(expected: f64, parsed: f64) -> bool {
    if expected.is_nan() { parsed.is_nan() } else { expected.to_bits() == parsed.to_bits() }
}

/// [`f64_matches`] for `f32`.
pub fn f32_matches(expected: f32, parsed: f32) -> bool {
    if expected.is_nan() { parsed.is_nan() } else { expected.to_bits() == parsed.to_bits() }
}

/// Optional-aware [`f64_matches`].
pub fn opt_f64_matches(expected: Option<f64>, parsed: Option<f64>) -> bool {
    match (expected, parsed) {
        (None, None) => true,
        (Some(expected), Some(parsed)) => f64_matches(expected, parsed),
        _ => false,
    }
}

/// Optional-aware [`f32_matches`].
pub fn opt_f32_matches(expected: Option<f32>, parsed: Option<f32>) -> bool {
    match (expected, parsed) {
        (None, None) => true,
        (Some(expected), Some(parsed)) => f32_matches(expected, parsed),
        _ => false,
    }
}

/// All `f64` bit patterns: normals, subnormals, zeros, infinities, NaNs.
pub fn any_f64() -> impl Strategy<Value = f64> {
    any::<u64>().prop_map(f64::from_bits)
}

/// All `f32` bit patterns: normals, subnormals, zeros, infinities, NaNs.
pub fn any_f32() -> impl Strategy<Value = f32> {
    any::<u32>().prop_map(f32::from_bits)
}

/// Strings that are valid Postgres `text` values (no NUL bytes).
pub fn pg_text() -> impl Strategy<Value = String> {
    any::<String>().prop_filter("postgres text cannot contain NUL", |s| !s.contains('\0'))
}

/// Microsecond-precision times of day, matching Postgres's time resolution.
///
/// Fractional seconds are biased toward the rendering boundaries (whole seconds
/// and whole milliseconds) so format-dependent consumers exercise every
/// fraction shape instead of almost always drawing six-digit fractions.
///
/// Postgres also accepts and stores `24:00:00`, but `chrono::NaiveTime` cannot
/// represent it and the codec rejects it (a pinned known gap; see
/// `time_falls_back_for_non_iso_shapes` in the codec tests). It stays outside
/// the envelope until the codec and destinations decide how to carry it.
pub fn pg_time() -> impl Strategy<Value = NaiveTime> {
    let micros = prop_oneof![
        8 => 0u32..1_000_000,
        1 => (0u32..1_000).prop_map(|millis| millis * 1_000),
        1 => Just(0u32),
    ];

    (0u32..86_400, micros).prop_map(|(seconds, micros)| {
        NaiveTime::from_num_seconds_from_midnight_opt(seconds, micros * 1_000).unwrap()
    })
}
