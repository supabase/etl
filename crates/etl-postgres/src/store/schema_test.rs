use tokio_postgres::types::{Kind, Type};

use crate::store::schema::{
    get_test_type_mappings, postgres_type_to_string, string_to_postgres_type,
};

/// Every persisted built-in type retains its identity on reload.
#[test]
fn type_string_conversion() {
    for (pg_type, type_string) in get_test_type_mappings() {
        assert_eq!(postgres_type_to_string(&pg_type), type_string);
        assert_eq!(string_to_postgres_type(type_string), pg_type);
    }

    // Previously unmapped built-ins must retain their saved snapshot types.
    assert_eq!(string_to_postgres_type("UNKNOWN(pg_ndistinct)"), Type::PG_NDISTINCT);
    assert_eq!(string_to_postgres_type("UNKNOWN(pg_dependencies)"), Type::PG_DEPENDENCIES);
    assert_eq!(string_to_postgres_type("UNKNOWN_TYPE"), Type::TEXT);
    assert_eq!(string_to_postgres_type("UNKNOWN(custom)"), Type::TEXT);
}

/// Relation validation compares stored types with decoded built-in OIDs,
/// so every built-in column type must survive a store round trip.
#[test]
fn every_builtin_column_type_round_trips() {
    // PostgreSQL assigns built-in OIDs below FirstNormalObjectId (16384).
    // Pseudo-types, including `unknown`, cannot be table column types.
    for typ in (0..16_384)
        .filter_map(Type::from_oid)
        .filter(|typ| !matches!(typ.kind(), Kind::Pseudo) && *typ != Type::UNKNOWN)
    {
        assert_eq!(string_to_postgres_type(&postgres_type_to_string(&typ)), typ);
    }
}
