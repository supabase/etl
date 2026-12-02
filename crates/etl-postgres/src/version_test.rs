use super::*;

#[test]
fn version_constants() {
    assert_eq!(POSTGRES_14, 140000);
    assert_eq!(POSTGRES_15, 150000);
    assert_eq!(POSTGRES_16, 160000);
    assert_eq!(POSTGRES_17, 170000);
    assert_eq!(POSTGRES_18, 180000);
    assert_eq!(POSTGRES_19, 190000);
}

#[test]
fn meets_version_with_some() {
    let version = NonZeroI32::new(150005);
    assert!(meets_version(version, POSTGRES_14));
    assert!(meets_version(version, POSTGRES_15));
    assert!(!meets_version(version, POSTGRES_16));
    assert!(!meets_version(version, POSTGRES_17));
    assert!(!meets_version(version, POSTGRES_18));
}

#[test]
fn meets_version_with_none() {
    assert!(!meets_version(None, POSTGRES_14));
    assert!(!meets_version(None, POSTGRES_15));
    assert!(!meets_version(None, POSTGRES_16));
    assert!(!meets_version(None, POSTGRES_17));
    assert!(!meets_version(None, POSTGRES_18));
}

#[test]
fn meets_version_exact_match() {
    let version = NonZeroI32::new(POSTGRES_15);
    assert!(meets_version(version, POSTGRES_15));
}

/// Parsed modern versions compare against PostgreSQL minor-release numbers.
#[test]
fn meets_version_with_parsed_minor_release() {
    let version = crate::source::extract_server_version("15.5 (Homebrew)");
    assert!(meets_version(version, 150004));
    assert!(meets_version(version, 150005));
    assert!(!meets_version(version, 150006));
}

#[test]
fn requires_version_macro() {
    let version = NonZeroI32::new(160002);
    assert!(requires_version!(version, POSTGRES_14));
    assert!(requires_version!(version, POSTGRES_15));
    assert!(requires_version!(version, POSTGRES_16));
    assert!(!requires_version!(version, POSTGRES_17));
    assert!(!requires_version!(version, POSTGRES_18));
}

#[test]
fn below_version_macro() {
    let version = NonZeroI32::new(140008);
    assert!(!below_version!(version, POSTGRES_14));
    assert!(below_version!(version, POSTGRES_15));
    assert!(below_version!(version, POSTGRES_16));
    assert!(below_version!(version, POSTGRES_17));
    assert!(below_version!(version, POSTGRES_18));
}

#[test]
fn below_version_with_none() {
    let version: Option<NonZeroI32> = None;
    assert!(!below_version!(version, POSTGRES_14));
    assert!(!below_version!(version, POSTGRES_18));
}

#[test]
fn requires_version_with_none() {
    let version: Option<NonZeroI32> = None;
    assert!(!requires_version!(version, POSTGRES_14));
    assert!(!requires_version!(version, POSTGRES_18));
}
