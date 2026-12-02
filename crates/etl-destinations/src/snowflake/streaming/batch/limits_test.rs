use super::*;

#[test]
fn compress_bound_matches_zstd_formula() {
    // Below one block the formula adds a shrinking margin, above it only
    // 1/256.
    assert_eq!(zstd_compress_bound(1_000), 1_000 + 3 + 63);
    assert_eq!(zstd_compress_bound(131_072), 131_584);
    assert_eq!(zstd_compress_bound(262_144), 263_168);
}

#[test]
fn consistency_requires_room_for_a_full_small_row() {
    let mut limits = BatchLimits::SNOWFLAKE;
    assert!(limits.is_consistent());

    limits.request_limit = limits.stream_headroom() + limits.small_row_limit;
    assert!(!limits.is_consistent());
}
