use std::num::NonZeroI32;

use crate::source::extract_server_version;

/// Modern release numbers use the minor component without scaling it.
#[test]
fn extract_server_version_basic_versions() {
    assert_eq!(extract_server_version("10.1"), NonZeroI32::new(100001));
    assert_eq!(extract_server_version("15.5"), NonZeroI32::new(150005));
    assert_eq!(extract_server_version("14.2"), NonZeroI32::new(140002));
    assert_eq!(extract_server_version("13.0"), NonZeroI32::new(130000));
    assert_eq!(extract_server_version("16.1"), NonZeroI32::new(160001));
    assert_eq!(extract_server_version("15"), NonZeroI32::new(150000));
}

/// Legacy releases retain the encoding of all three version components.
#[test]
fn extract_server_version_legacy_versions() {
    assert_eq!(extract_server_version("9.6.3"), NonZeroI32::new(90603));
    assert_eq!(extract_server_version("9.6.0"), NonZeroI32::new(90600));
    assert_eq!(extract_server_version("9.6"), NonZeroI32::new(90600));
    assert_eq!(extract_server_version("8.4.22"), NonZeroI32::new(80422));
}

/// Whitespace separates vendor and build suffixes from the numeric version.
#[test]
fn extract_server_version_with_suffixes() {
    assert_eq!(extract_server_version("15.5 (Homebrew)"), NonZeroI32::new(150005));
    assert_eq!(extract_server_version("14.2 on x86_64-pc-linux-gnu"), NonZeroI32::new(140002));
    assert_eq!(extract_server_version("13.7 (Ubuntu 13.7-1.pgdg20.04+1)"), NonZeroI32::new(130007));
    assert_eq!(extract_server_version("16.0 devel"), NonZeroI32::new(160000));
    assert_eq!(extract_server_version("9.6.3 (Homebrew)"), NonZeroI32::new(90603));
}

/// Nonstandard modern three-component inputs preserve their existing
/// values.
#[test]
fn extract_server_version_three_component_compatibility() {
    assert_eq!(extract_server_version("15.5.1"), NonZeroI32::new(150501));
    assert_eq!(extract_server_version("15.5.0"), NonZeroI32::new(150500));
    assert_eq!(extract_server_version("14.10.3"), NonZeroI32::new(141003));
    assert_eq!(extract_server_version("13.12.25"), NonZeroI32::new(131225));
    assert_eq!(extract_server_version("15.5.1 (Homebrew)"), NonZeroI32::new(150501));
}

/// Encoding changes do not tighten or expand the existing parsing rules.
#[test]
fn extract_server_version_permissive_parsing_compatibility() {
    assert_eq!(extract_server_version("15beta1"), None);
    assert_eq!(extract_server_version("15devel"), None);
    assert_eq!(extract_server_version("9.6devel"), NonZeroI32::new(90000));
    assert_eq!(extract_server_version("15.5-custom"), NonZeroI32::new(150000));
    assert_eq!(extract_server_version("15.invalid"), NonZeroI32::new(150000));
    assert_eq!(extract_server_version("15.5.invalid"), NonZeroI32::new(150500));
    assert_eq!(extract_server_version("15.5."), NonZeroI32::new(150500));
    assert_eq!(extract_server_version("15..1"), NonZeroI32::new(150001));
    assert_eq!(extract_server_version("15.5.1.2"), NonZeroI32::new(150501));
}

/// Inputs without any parseable nonzero components remain unknown.
#[test]
fn extract_server_version_invalid_inputs() {
    assert_eq!(extract_server_version(""), None);
    assert_eq!(extract_server_version("invalid"), None);
    assert_eq!(extract_server_version("not.a.version"), None);
    assert_eq!(extract_server_version("PostgreSQL"), None);
    assert_eq!(extract_server_version("   "), None);
    assert_eq!(extract_server_version("１５.５"), None);
    assert_eq!(extract_server_version("é"), None);
}

/// Zero results and negative components are rejected without panicking.
#[test]
fn extract_server_version_zero_versions() {
    assert_eq!(extract_server_version("0.0.0"), None);
    assert_eq!(extract_server_version("0.0"), None);
    assert_eq!(extract_server_version("-1.0"), None);
    assert_eq!(extract_server_version("15.-1"), None);
    assert_eq!(extract_server_version("9.6.-1"), None);
    assert_eq!(extract_server_version("15.5.-1"), None);
}

/// Leading and trailing whitespace do not change the extracted version.
#[test]
fn extract_server_version_whitespace_handling() {
    assert_eq!(extract_server_version("  15.5  "), NonZeroI32::new(150005));
    assert_eq!(extract_server_version("15.5\t(Homebrew)"), NonZeroI32::new(150005));
    assert_eq!(extract_server_version("15.5\n"), NonZeroI32::new(150005));
}

/// Both encodings allow the largest result and reject arithmetic overflow.
#[test]
fn extract_server_version_overflow_returns_none() {
    assert_eq!(extract_server_version("999999999.999999999.999999999"), None);
    assert_eq!(extract_server_version("214748.3647"), NonZeroI32::new(i32::MAX));
    assert_eq!(extract_server_version("214748.3648"), None);
    assert_eq!(extract_server_version("214749.0"), None);
    assert_eq!(extract_server_version("214748.36.47"), NonZeroI32::new(i32::MAX));
    assert_eq!(extract_server_version("214748.36.48"), None);
    assert_eq!(extract_server_version("9.21474837"), None);
}
