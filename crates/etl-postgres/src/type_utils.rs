//! Utility helpers for working with Postgres type metadata.

use tokio_postgres::types::{Kind, Type};

/// Converts a Postgres type OID to a [`Type`] instance.
///
/// Returns a properly constructed [`Type`] for the given OID, or return TEXT
/// type as fallback if the OID lookup fails.
pub fn convert_type_oid_to_type(type_oid: u32) -> Type {
    Type::from_oid(type_oid).unwrap_or(Type::TEXT)
}

/// Returns whether the Postgres type is an array type.
pub fn is_array_type(typ: &Type) -> bool {
    // `int2vector` and `oidvector` have array kind, but they are not regular
    // PostgreSQL array types and do not use underscore-prefixed array names.
    matches!(typ.kind(), Kind::Array(_)) && typ.name().starts_with('_')
}

#[cfg(test)]
#[path = "type_utils_test.rs"]
mod tests;
