use etl::{schema::PgLsn, test_utils::property::run_property};
use proptest::{prelude::*, prop_oneof};

use super::*;

/// WAL positions biased toward shared LSNs and hex-digit boundaries, where
/// a wrong digit case or width would reorder tokens.
fn wal_position() -> impl Strategy<Value = (u64, u64)> {
    let component = prop_oneof![
        4 => any::<u64>(),
        2 => 0u64..=0x20,
        1 => (0u32..64).prop_map(|shift| 1u64 << shift),
        1 => (1u32..64).prop_map(|shift| (1u64 << shift) - 1),
        1 => Just(u64::MAX),
    ];
    (component.clone(), component)
}

/// Checks that `token` is exactly what [`OffsetToken::new`] renders for
/// its decoded position.
fn assert_canonical(input: &str, token: &OffsetToken) -> std::result::Result<(), TestCaseError> {
    prop_assert_eq!(token.to_string(), input);
    let (lsn, ordinal) = token.decode().map_err(|error| {
        TestCaseError::fail(format!("parsed token {input:?} failed decode: {error}"))
    })?;
    prop_assert_eq!(&OffsetToken::new(lsn, ordinal), token);
    Ok(())
}

/// Token order, token string byte order (what the materialization query
/// compares under `collate(seq, 'utf8')`), and WAL tuple order agree.
#[test]
fn token_order_matches_wal_order() {
    let strategy = (wal_position(), wal_position(), any::<bool>());
    run_property("offset token order matches wal order", &strategy, |(a, b, share_lsn)| {
        // Equal LSNs make the transaction ordinal decide the order.
        let b = &if *share_lsn { (a.0, b.1) } else { *b };
        let token_a = OffsetToken::new(PgLsn::from(a.0), a.1);
        let token_b = OffsetToken::new(PgLsn::from(b.0), b.1);
        prop_assert_eq!(token_a.cmp(&token_b), a.cmp(b));
        prop_assert_eq!(token_a.as_ref().as_bytes().cmp(token_b.as_ref().as_bytes()), a.cmp(b));

        let parsed: OffsetToken = token_a.to_string().parse().unwrap();
        prop_assert_eq!(&parsed, &token_a);
        let (lsn, ordinal) = parsed.decode().unwrap();
        prop_assert_eq!((u64::from(lsn), ordinal), *a);
        Ok(())
    });
}

/// Every accepted string is the canonical rendering of its own position,
/// so a token read back from Snowflake orders like a locally built one.
#[test]
fn only_canonical_tokens_parse() {
    let near_miss = "[0-9a-fA-F+ x_-]{15,17}/[0-9a-fA-F+ x_-]{15,17}";
    let strategy = prop_oneof![
        3 => "[0-9a-f]{16}/[0-9a-f]{16}",
        2 => "[0-9a-fA-F]{16}/[0-9a-fA-F]{16}",
        3 => near_miss,
        1 => "[0-9a-f/]{30,36}",
        1 => "\\PC{0,40}",
    ];
    run_property("only canonical offset tokens parse", &strategy, |input| {
        if let Ok(token) = input.parse::<OffsetToken>() {
            assert_canonical(input, &token)?;
        }
        Ok(())
    });
}

#[test]
fn orders_by_lsn_then_transaction_ordinal() {
    let low_lsn_high_ordinal = OffsetToken::new(PgLsn::from(10), 99);
    let high_lsn_low_ordinal = OffsetToken::new(PgLsn::from(11), 0);
    let same_lsn_low_ordinal = OffsetToken::new(PgLsn::from(11), 1);
    let same_lsn_high_ordinal = OffsetToken::new(PgLsn::from(11), 2);

    assert!(high_lsn_low_ordinal > low_lsn_high_ordinal);
    assert!(same_lsn_high_ordinal > same_lsn_low_ordinal);
    assert!(same_lsn_high_ordinal >= same_lsn_low_ordinal);
    assert!(same_lsn_low_ordinal < same_lsn_high_ordinal);
}
