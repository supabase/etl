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
fn accepts(destination: DestinationKind, from: &Type, to: &Type) -> bool {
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
/// widens another column first and relaxes nullability on the tested column.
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
