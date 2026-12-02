use crate::lag::parse_lsn;

/// Server addresses preserve the full unsigned WAL range.
#[test]
fn source_lsn_parsing_preserves_range_and_missing_positions() {
    assert_eq!(parse_lsn(None).unwrap(), None);
    assert_eq!(parse_lsn(Some("0/0")).unwrap(), Some(0));
    assert_eq!(parse_lsn(Some("1/0")).unwrap(), Some(1_u64 << 32));
    assert_eq!(parse_lsn(Some("FFFFFFFF/FFFFFFFF")).unwrap(), Some(u64::MAX));
}

/// Malformed addresses return errors rather than panicking or truncating.
#[test]
fn source_lsn_parsing_rejects_malformed_addresses() {
    for value in
        ["", "0", "/", "0/", "/0", "0/0/0", "100000000/0", "0/100000000", "é/0", "0/💥", "-1/0"]
    {
        assert!(parse_lsn(Some(value)).is_err());
    }
}
