//! Source type compatibility shared by the built-in destinations.
//!
//! Each destination also checks its physical types and write encoding.
//! Snapshots cannot reveal value transformations in a custom USING clause.

use std::fmt::Display;

use etl::{
    error::{ErrorKind, EtlResult},
    etl_error,
    schema::{
        ColumnAlterationKind, ColumnSchema, NumericModifiers, SchemaOperation, SchemaPlan, Type,
        is_array_type, numeric_modifiers,
    },
};
use tokio_postgres::types::Kind;

#[cfg(test)]
pub(crate) mod tests;

/// Compare scalar types or the elements of two regular arrays. A change
/// between a scalar and an array always requires a resync. Postgres vectors
/// have array kind but ETL treats them as scalar text.
pub(crate) fn comparable_types<'a>(
    before: &'a Type,
    after: &'a Type,
) -> Option<(&'a Type, &'a Type)> {
    match (is_array_type(before), is_array_type(after)) {
        (false, false) => Some((before, after)),
        (true, true) => match (before.kind(), after.kind()) {
            (Kind::Array(a), Kind::Array(b)) => Some((a, b)),
            _ => None,
        },
        _ => None,
    }
}

/// Native decimal storage can grow the scale if all integral digits still fit.
pub(crate) fn widens_decimal(old: NumericModifiers, new: NumericModifiers) -> bool {
    let integral = |n: NumericModifiers| i32::from(n.p) - i32::from(n.s);
    new.s >= old.s && integral(new) >= integral(old)
}

/// Whether a modifier change keeps the representation of existing values.
fn compatible_modifiers(typ: &Type, old: i32, new: i32) -> bool {
    if old == new {
        return true;
    }

    match *typ {
        Type::VARCHAR => new == -1 || (old >= 0 && new > old),
        // Scale changes affect text encodings, e.g. 1.20 becomes 1.200.
        Type::NUMERIC => {
            new == -1
                || matches!(
                    (numeric_modifiers(old), numeric_modifiers(new)),
                    (Some(a), Some(b)) if a.s == b.s && widens_decimal(a, b)
                )
        }
        Type::TIME | Type::TIMETZ | Type::TIMESTAMP | Type::TIMESTAMPTZ => {
            let precision = |n| if n == -1 { 6 } else { n };
            precision(new) >= precision(old)
        }
        _ => false,
    }
}

/// A shared destination type alone is insufficient. For example, Postgres
/// can reinterpret a negative signed integer as a positive OID.
pub(crate) fn is_compatible_type_change(before: &ColumnSchema, after: &ColumnSchema) -> bool {
    let Some((from, to)) = comparable_types(&before.typ, &after.typ) else {
        return false;
    };

    match (from, to) {
        _ if before.typ == after.typ => compatible_modifiers(from, before.modifier, after.modifier),
        (&Type::INT2, &Type::INT4 | &Type::INT8)
        | (&Type::INT4 | &Type::OID, &Type::INT8)
        | (&Type::FLOAT4, &Type::FLOAT8)
        | (&Type::VARCHAR | &Type::NAME | &Type::UUID, &Type::TEXT) => true,
        // The reverse direction normalizes exponent notation. A rounded
        // double such as 9007199254740993e0 can become an exact integer.
        (&Type::JSONB, &Type::JSON) => true,
        (&Type::TEXT | &Type::NAME, &Type::VARCHAR) => after.modifier == -1,
        // A UUID prints as 36 characters. Bounded varchar modifiers
        // include the four-byte varlena header.
        (&Type::UUID, &Type::VARCHAR) => after.modifier == -1 || after.modifier >= 36 + 4,
        _ => false,
    }
}

/// Validates all type operations before recording a pending transition or
/// executing any DDL. The planner has already mapped names, resolved renames
/// and separated nullability and default changes from each type change.
pub(crate) fn ensure_supported_type_changes(
    table_name: impl Display,
    plan: &SchemaPlan,
    description: &'static str,
    supports: impl Fn(&ColumnSchema, &ColumnSchema) -> bool,
) -> EtlResult<()> {
    for operation in plan.ordered_operations() {
        let SchemaOperation::AlterColumn { alteration } = operation else {
            continue;
        };
        if alteration.kind() != ColumnAlterationKind::Type {
            continue;
        }

        let before = alteration.before_column_schema();
        let after = alteration.after_column_schema();
        if !supports(before, after) {
            return Err(etl_error!(
                ErrorKind::SourceSchemaError,
                description,
                format!(
                    "Table '{table_name}' changes column '{}' from {} (modifier {}) to {} \
                     (modifier {}). ETL cannot guarantee that existing values will match new \
                     writes. Resynchronize the table.",
                    before.name,
                    before.typ.name(),
                    before.modifier,
                    after.typ.name(),
                    after.modifier,
                )
            ));
        }
    }

    Ok(())
}
