//! Source type compatibility shared by the built-in destinations.
//!
//! Each destination also checks its physical types and write encoding.
//! Snapshots cannot reveal value transformations in a custom USING clause.

use std::fmt::Display;

use etl::{
    error::{ErrorKind, EtlResult},
    etl_error,
    schema::{
        ColumnAlterationKind, ColumnMetadataChange, ColumnSchema, NumericModifiers,
        SchemaOperation, SchemaPlan, Type, is_array_type, numeric_modifiers,
    },
};
use tokio_postgres::types::Kind;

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

/// Checks the ordinary Postgres cast before a destination reuses storage.
/// Each destination must also check its physical type and encoding. Equal
/// storage alone could hide a negative integer reinterpreted as a positive OID.
pub(crate) fn is_compatible_source_type_change(
    before: &ColumnSchema,
    after: &ColumnSchema,
) -> bool {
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

/// Live checks run before DDL and need the original names, even when the
/// ordered type operations refer to a renamed column or its old name is reused.
pub(crate) fn columns_before_type_change(plan: &SchemaPlan) -> impl Iterator<Item = &ColumnSchema> {
    plan.diff()
        .altered_columns
        .iter()
        .filter(|change| change.data_type_changed())
        .map(ColumnMetadataChange::before_column_schema)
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

#[cfg(test)]
pub(crate) mod tests {
    //! Independent expectations for each destination's ordered type-change
    //! preflight.

    use std::sync::Arc;

    use etl::{
        error::{ErrorKind, EtlResult, Retryability},
        schema::{
            ColumnNameMapping, ColumnSchema, ReplicatedTableSchema, SchemaPlan, TableId, TableName,
            TableSchema, Type,
        },
    };
    use etl_config::shared::DestinationKind::{self, BigQuery, ClickHouse, Ducklake, Snowflake};
    use tokio_postgres::types::Kind;

    /// Shortest, longest and the boundary around a printed UUID.
    const VARCHAR_LIMITS: [i32; 5] = [1, 35, 36, 37, 10_485_760];

    /// Enumerate the driver's built-ins below Postgres FirstNormalObjectId.
    /// This includes fallback types and pseudo-types, not just the dedicated
    /// encodings. Unrecognized OIDs have already become TEXT at this boundary.
    pub(crate) fn builtins() -> Vec<Type> {
        (1..16_384).filter_map(Type::from_oid).collect()
    }

    /// Return the regular array element, excluding oidvector and int2vector.
    pub(crate) fn element(typ: &Type) -> Option<&Type> {
        match typ.kind() {
            Kind::Array(inner) if typ.name().starts_with('_') => Some(inner),
            _ => None,
        }
    }

    /// The documented allowlist for unmodified columns. Avoid consulting the
    /// production predicates or inferring compatibility from a storage type.
    pub(crate) fn accepts(destination: DestinationKind, from: &Type, to: &Type) -> bool {
        if from == to {
            return true;
        }

        let (a, b, array) = match (element(from), element(to)) {
            (None, None) => (from, to, false),
            (Some(a), Some(b)) => (a, b, true),
            _ => return false,
        };

        match (a, b) {
            (&Type::VARCHAR, &Type::TEXT)
            | (&Type::TEXT, &Type::VARCHAR)
            | (&Type::NAME, &Type::TEXT | &Type::VARCHAR)
            | (&Type::JSONB, &Type::JSON) => true,
            (&Type::INT2, &Type::INT4 | &Type::INT8) | (&Type::INT4, &Type::INT8) => {
                destination != ClickHouse
            }
            (&Type::OID, &Type::INT8) | (&Type::UUID, &Type::TEXT | &Type::VARCHAR) => {
                destination == BigQuery || destination == Snowflake
            }
            (&Type::FLOAT4, &Type::FLOAT8) => {
                destination == BigQuery || (array && destination == Ducklake)
            }
            (&Type::INT2, &Type::FLOAT4 | &Type::FLOAT8) | (&Type::INT4, &Type::FLOAT8) => {
                destination == Ducklake
            }
            _ => false,
        }
    }

    /// The mixed target drops a column, reuses the old name after a rename,
    /// widens another column first and relaxes nullability on the tested
    /// column.
    fn schema(typ: &Type, modifier: i32, mixed_target: bool) -> ReplicatedTableSchema {
        let id = ColumnSchema::new("id".into(), Type::INT4, -1, 1, false).with_primary_key(1);
        let columns = if mixed_target {
            vec![
                id,
                ColumnSchema::new("label".into(), Type::TEXT, -1, 2, true),
                ColumnSchema::new("Renamed".into(), typ.clone(), modifier, 3, true),
                ColumnSchema::new("value".into(), Type::TEXT, -1, 5, true),
            ]
        } else {
            vec![
                id,
                ColumnSchema::new("label".into(), Type::VARCHAR, 14, 2, true),
                ColumnSchema::new("value".into(), typ.clone(), modifier, 3, false),
                ColumnSchema::new("removed".into(), Type::TEXT, -1, 4, true),
            ]
        };
        ReplicatedTableSchema::all(Arc::new(TableSchema::new(
            TableId::new(1),
            TableName::new("public".into(), "events".into()),
            columns,
        )))
    }

    fn numeric(precision: i32, scale: i32) -> i32 {
        ((precision << 16) | (scale & 0x7ff)) + 4
    }

    /// Exercise the real schema planner and destination preflight in both
    /// directions, including no-ops, scalar/array mismatches and typmod edges.
    pub(crate) fn assert_type_change_matrix(
        destination: DestinationKind,
        mapping: ColumnNameMapping,
        validate: impl Fn(&ReplicatedTableSchema, &SchemaPlan) -> EtlResult<()>,
    ) {
        let check = |from: &Type, old, to: &Type, new, expected| {
            let before = schema(from, old, false);
            for mixed in [false, true] {
                let after = schema(to, new, mixed);
                let plan = before.plan_schema_change(&after, mapping).unwrap();
                let result = validate(&after, &plan);
                assert_eq!(
                    result.is_ok(),
                    expected,
                    "{destination:?} {from}({old}) -> {to}({new}), mixed={mixed}: {result:?}"
                );
                if let Err(error) = result {
                    assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
                    assert_eq!(error.retryability(), Retryability::Permanent);
                    let name = mapping.map_name(if mixed { "Renamed" } else { "value" });
                    assert!(error.to_string().contains(&format!("column '{name}'")), "{error}");
                }
            }
        };

        let types = builtins();
        for from in &types {
            for to in &types {
                check(from, -1, to, -1, accepts(destination, from, to));
            }
        }

        for typ in [
            Type::TIME,
            Type::TIME_ARRAY,
            Type::TIMETZ,
            Type::TIMETZ_ARRAY,
            Type::TIMESTAMP,
            Type::TIMESTAMP_ARRAY,
            Type::TIMESTAMPTZ,
            Type::TIMESTAMPTZ_ARRAY,
        ] {
            for old in -1..=6 {
                for new in -1..=6 {
                    let allowed = new == -1 || new == 6 || (old != -1 && old <= new);
                    check(&typ, old, &typ, new, allowed);
                }
            }
        }

        for (varchar, text, uuid, fixed) in [
            (Type::VARCHAR, Type::TEXT, Type::UUID, Type::BPCHAR),
            (Type::VARCHAR_ARRAY, Type::TEXT_ARRAY, Type::UUID_ARRAY, Type::BPCHAR_ARRAY),
        ] {
            for limit in VARCHAR_LIMITS {
                let modifier = limit + 4;
                check(&varchar, modifier, &varchar, -1, true);
                check(&varchar, -1, &varchar, modifier, false);
                check(&varchar, modifier, &text, -1, true);
                check(&text, -1, &varchar, modifier, false);
                check(
                    &uuid,
                    -1,
                    &varchar,
                    modifier,
                    limit >= 36 && accepts(destination, &uuid, &varchar),
                );
                check(&fixed, modifier, &text, -1, false);
                for other in VARCHAR_LIMITS {
                    check(&varchar, modifier, &varchar, other + 4, limit <= other);
                    check(&fixed, modifier, &fixed, other + 4, limit == other);
                }
            }
        }

        for typ in [Type::NUMERIC, Type::NUMERIC_ARRAY] {
            let decimal = destination == Ducklake && typ == Type::NUMERIC;
            let native = destination == BigQuery || decimal;
            for (old, new, expected) in [
                (numeric(8, 2), numeric(38, 2), true),
                (numeric(8, 2), numeric(39, 2), !decimal),
                (numeric(8, 2), -1, !decimal),
                (numeric(8, 2), numeric(9, 3), native),
                (numeric(8, 2), numeric(9, 4), false),
                (numeric(8, 2), numeric(10, 1), false),
                (numeric(1, 1), numeric(38, 38), native),
                (numeric(38, 2), numeric(39, 2), !decimal),
                (numeric(39, 2), numeric(1000, 2), true),
                (numeric(8, -2), numeric(9, -2), true),
                (numeric(8, -2), numeric(10, 0), destination == BigQuery),
                (numeric(3, 5), numeric(4, 5), true),
                (numeric(3, 5), numeric(5, 5), !decimal),
                (numeric(38, 2), -1, !decimal),
                (numeric(39, 2), -1, true),
            ] {
                check(&typ, old, &typ, new, expected);
                check(&typ, new, &typ, old, false);
            }
        }

        for (integer, list, digits) in [
            (Type::INT2, Type::INT2_ARRAY, 5),
            (Type::INT4, Type::INT4_ARRAY, 10),
            (Type::INT8, Type::INT8_ARRAY, 19),
        ] {
            for scale in [0, 2, 38 - digits] {
                let target = numeric(digits + scale, scale);
                check(&integer, -1, &Type::NUMERIC, target, destination == Ducklake);
                check(&integer, -1, &Type::NUMERIC, numeric(digits + scale - 1, scale), false);
                check(&integer, -1, &Type::NUMERIC, numeric(39, scale), false);
                check(&list, -1, &Type::NUMERIC_ARRAY, target, false);
                check(&Type::NUMERIC, target, &integer, -1, false);
            }
        }
    }
}
