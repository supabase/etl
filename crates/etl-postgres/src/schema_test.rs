use super::*;

#[test]
fn column_schema_builder_sets_optional_fields() {
    let schema = ColumnSchema::builder("status".to_owned(), Type::TEXT, 3)
        .primary_key(1)
        .not_null()
        .default_expression("'new'::text".to_owned())
        .build();

    assert_eq!(schema.name, "status");
    assert_eq!(schema.typ, Type::TEXT);
    assert_eq!(schema.modifier, -1);
    assert_eq!(schema.ordinal_position, 3);
    assert_eq!(schema.primary_key_ordinal_position, Some(1));
    assert!(!schema.nullable);
    assert_eq!(schema.default_expression.as_deref(), Some("'new'::text"));
}

/// Encodes `numeric(precision, scale)` exactly like Postgres 15+.
///
/// Copied from `make_numeric_typmod` in `src/backend/utils/adt/numeric.c`
/// so the decoder is checked against Postgres's encoding, not its own
/// inverse.
fn make_numeric_typmod(precision: i32, scale: i32) -> i32 {
    ((precision << 16) | (scale & 0x7ff)) + VARHDRSZ
}

#[test]
fn numeric_modifiers_unconstrained() {
    assert_eq!(numeric_modifiers(-1), None);
}

#[test]
fn numeric_modifiers_decodes_postgres_atttypmod() {
    // `pg_attribute.atttypmod` values read from a Postgres 18 server for
    // the declared column types, so this pins the real on-disk encoding.
    let cases = [
        (655366, 10, 2),
        (329730, 5, -2),
        (133121, 2, -3),
        (65537004, 1000, 1000),
        (65537052, 1000, -1000),
    ];

    for (typmod, p, s) in cases {
        assert_eq!(numeric_modifiers(typmod), Some(NumericModifiers { p, s }), "{typmod}");
    }
}

#[test]
fn numeric_modifiers_inverts_postgres_encoding_for_every_valid_typmod() {
    // The domain is only about two million pairs, so check all of them
    // instead of sampling.
    for p in 1i16..=1000 {
        for s in -1000i16..=1000 {
            let typmod = make_numeric_typmod(i32::from(p), i32::from(s));
            assert_eq!(
                numeric_modifiers(typmod),
                Some(NumericModifiers { p, s }),
                "numeric({p}, {s}) typmod {typmod}"
            );
        }
    }
}
