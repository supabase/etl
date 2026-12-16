//! Shared helpers for destination schema-transition safety and recovery.

use std::fmt::Display;

use etl::{
    destination::DestinationTableMetadata,
    error::{ErrorKind, EtlResult},
    etl_error,
    schema::{
        ColumnAlterationKind, ColumnSchema, ReplicatedTableSchema, ReplicationMask,
        SchemaOperation, SchemaPlan, SnapshotId, TableId, Type, numeric_modifiers,
    },
};

/// Checks that a native decimal widening preserves both the fractional
/// digits and the available places to the left of the decimal point.
/// Text storage needs the stricter same-scale check below because changing
/// the scale changes the representation of existing values (1.20 vs 1.200).
#[cfg(any(feature = "bigquery", feature = "ducklake"))]
pub(crate) fn widens_decimal(before: i32, after: i32) -> bool {
    let (Some(old), Some(new)) = (numeric_modifiers(before), numeric_modifiers(after)) else {
        return false;
    };

    let integral = |n: etl::schema::NumericModifiers| i32::from(n.p) - i32::from(n.s);
    new.s >= old.s && integral(new) >= integral(old)
}

/// Checks source changes for which an existing destination representation can
/// be reused. Callers must also check their physical types and encodings.
///
/// A shared SQL type alone is insufficient. For example, Postgres casts a
/// negative integer to an unsigned OID, and a binary column stored as hex
/// does not contain the text that Postgres produces for a bytea cast.
/// Snapshots cannot reveal value transformations in a custom USING clause.
pub(crate) fn is_compatible_type_change(before: &ColumnSchema, after: &ColumnSchema) -> bool {
    let (old, new) = (before.modifier, after.modifier);
    if before.typ == after.typ {
        if old == new {
            return true;
        }

        return match before.typ {
            // An unbounded varchar has modifier -1. Bounded modifiers include
            // the same fixed header, so their order matches the length order.
            Type::VARCHAR | Type::VARCHAR_ARRAY => new == -1 || (old >= 0 && new > old),
            Type::NUMERIC | Type::NUMERIC_ARRAY => {
                new == -1
                    || matches!(
                        (numeric_modifiers(old), numeric_modifiers(new)),
                        (Some(a), Some(b)) if a.s == b.s && a.p < b.p
                    )
            }
            Type::TIME
            | Type::TIME_ARRAY
            | Type::TIMETZ
            | Type::TIMETZ_ARRAY
            | Type::TIMESTAMP
            | Type::TIMESTAMP_ARRAY
            | Type::TIMESTAMPTZ
            | Type::TIMESTAMPTZ_ARRAY => {
                // Unspecified precision keeps all six fractional digits.
                let precision = |n| if n == -1 { 6 } else { n };
                precision(new) >= precision(old)
            }
            _ => false,
        };
    }

    match (&before.typ, &after.typ) {
        (&Type::INT2, &Type::INT4 | &Type::INT8)
        | (&Type::INT2_ARRAY, &Type::INT4_ARRAY | &Type::INT8_ARRAY)
        | (&Type::INT4 | &Type::OID, &Type::INT8)
        | (&Type::INT4_ARRAY | &Type::OID_ARRAY, &Type::INT8_ARRAY)
        | (&Type::FLOAT4, &Type::FLOAT8)
        | (&Type::FLOAT4_ARRAY, &Type::FLOAT8_ARRAY)
        // The reverse direction normalizes exponent notation. For example,
        // 9007199254740993e0 can be parsed as a rounded double while its
        // jsonb spelling 9007199254740993 is an exact integer.
        | (&Type::JSONB, &Type::JSON)
        | (&Type::JSONB_ARRAY, &Type::JSON_ARRAY)
        | (&Type::VARCHAR | &Type::NAME | &Type::UUID, &Type::TEXT)
        | (&Type::VARCHAR_ARRAY | &Type::NAME_ARRAY | &Type::UUID_ARRAY, &Type::TEXT_ARRAY) => true,
        (&Type::TEXT | &Type::NAME, &Type::VARCHAR)
        | (&Type::TEXT_ARRAY | &Type::NAME_ARRAY, &Type::VARCHAR_ARRAY) => new == -1,
        // Postgres always prints a UUID as 36 characters. Bounded varchar
        // modifiers include the four-byte varlena header.
        (&Type::UUID, &Type::VARCHAR) | (&Type::UUID_ARRAY, &Type::VARCHAR_ARRAY) => {
            new == -1 || new >= 36 + 4
        }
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

/// Validates that a relation can advance an applied destination schema.
///
/// Supported schema and publication-mask changes receive a new [`SnapshotId`].
/// Publication snapshots order changes to the replicated projection even when
/// the full source table is unchanged. Repeated relation metadata with the same
/// snapshot and mask is valid and needs no new schema transition.
/// An equal snapshot with a different mask therefore has no valid ordering and
/// must fail closed instead of driving destination DDL.
pub(crate) fn ensure_relation_schema_transition(
    destination_name: &str,
    table_id: TableId,
    applied_snapshot_id: SnapshotId,
    applied_replication_mask: &ReplicationMask,
    received_snapshot_id: SnapshotId,
    received_replication_mask: &ReplicationMask,
) -> EtlResult<()> {
    if received_snapshot_id < applied_snapshot_id {
        return Err(etl_error!(
            ErrorKind::DestinationSchemaRewind,
            "Destination schema is newer than the replayed schema snapshot",
            format!(
                "{destination_name} table {} received schema snapshot {}, but the destination \
                 already applied snapshot {}. Reverse DDL is not executed because it could delete \
                 newer column data; resynchronize the table to recover.",
                table_id, received_snapshot_id, applied_snapshot_id,
            )
        ));
    }

    if received_snapshot_id == applied_snapshot_id
        && received_replication_mask != applied_replication_mask
    {
        return Err(etl_error!(
            ErrorKind::DestinationSchemaRewind,
            "Relation reused an applied schema snapshot with a different replication mask",
            format!(
                "{destination_name} table {} received schema snapshot {} with replication mask \
                 {}, but the destination already applied the same snapshot with replication mask \
                 {}. Supported publication column-list changes use a newer schema snapshot, and \
                 equal-snapshot relations have no ordering with which to choose a mask; \
                 resynchronize the table to recover.",
                table_id, received_snapshot_id, received_replication_mask, applied_replication_mask,
            )
        ));
    }

    Ok(())
}

/// Requires an arriving schema to match the exact endpoint in destination
/// metadata.
///
/// Caches may avoid remote work after this check, but they cannot replace it:
/// the durable snapshot ID and replication mask define the only row shape the
/// current destination table may accept.
pub(crate) fn ensure_destination_schema_matches_metadata(
    destination_name: &str,
    table_id: TableId,
    metadata: &DestinationTableMetadata,
    received_schema: &ReplicatedTableSchema,
) -> EtlResult<()> {
    let received_snapshot_id = received_schema.inner().snapshot_id;
    let received_replication_mask = received_schema.replication_mask();
    if metadata.snapshot_id() == received_snapshot_id
        && metadata.replication_mask() == received_replication_mask
    {
        return Ok(());
    }

    Err(etl_error!(
        ErrorKind::DestinationSchemaRewind,
        "Destination metadata does not match the received schema",
        format!(
            "{destination_name} table {table_id} has destination metadata for snapshot {} and \
             replication mask {}, but received snapshot {received_snapshot_id} and replication \
             mask {received_replication_mask}. Recover the recorded destination operation or \
             resynchronize the table before retrying.",
            metadata.snapshot_id(),
            metadata.replication_mask(),
        )
    ))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use etl::{
        destination::DestinationTableMetadata,
        error::ErrorKind,
        schema::{
            ColumnSchema, PgLsn, ReplicatedTableSchema, ReplicationMask, SnapshotId, TableId,
            TableName, TableSchema, Type,
        },
    };

    use crate::recovery::{
        ensure_destination_schema_matches_metadata, ensure_relation_schema_transition,
        is_compatible_type_change,
    };

    /// Creates a synthetic composite snapshot ID for tests.
    fn test_snapshot_id(commit_lsn: u64, message_lsn: u64) -> SnapshotId {
        SnapshotId::new(PgLsn::from(commit_lsn), PgLsn::from(message_lsn))
    }

    #[test]
    fn compatible_type_changes_preserve_modifiers_or_relax_constraints() {
        let numeric = |precision, scale| (precision << 16) + scale + 4;
        for (typ, old, new, expected) in [
            (Type::VARCHAR, 14, 24, true),
            (Type::VARCHAR_ARRAY, 14, -1, true),
            (Type::VARCHAR, -1, 24, false),
            (Type::VARCHAR, 24, 14, false),
            (Type::BPCHAR, 14, 24, false),
            (Type::NUMERIC, numeric(8, 2), numeric(12, 2), true),
            (Type::NUMERIC, numeric(8, 2), numeric(12, 3), false),
            (Type::NUMERIC_ARRAY, numeric(8, 2), numeric(6, 2), false),
            (Type::NUMERIC, numeric(8, 2), -1, true),
            (Type::NUMERIC, -1, numeric(8, 2), false),
            (Type::TIMESTAMP, 3, -1, true),
            (Type::TIMESTAMPTZ_ARRAY, -1, 3, false),
            (Type::TIME, -1, 6, true),
            (Type::TIMETZ, 4, 3, false),
        ] {
            let before = ColumnSchema::new("value".into(), typ.clone(), old, 1, true);
            let after = ColumnSchema::new("value".into(), typ.clone(), new, 1, true);

            assert_eq!(
                is_compatible_type_change(&before, &after),
                expected,
                "{typ} {old} -> {new}"
            );
        }
    }

    #[test]
    fn relation_schema_transition_accepts_identical_or_newer_state() {
        let table_id = TableId::new(7);
        let applied_snapshot_id = test_snapshot_id(200_u64, 200_u64);
        let applied_mask = ReplicationMask::from_bytes(vec![1, 1, 0]);

        ensure_relation_schema_transition(
            "Test",
            table_id,
            applied_snapshot_id,
            &applied_mask,
            applied_snapshot_id,
            &applied_mask,
        )
        .unwrap();
        ensure_relation_schema_transition(
            "Test",
            table_id,
            applied_snapshot_id,
            &applied_mask,
            test_snapshot_id(300_u64, 300_u64),
            &ReplicationMask::from_bytes(vec![1, 0, 1]),
        )
        .unwrap();
    }

    #[test]
    fn relation_schema_transition_rejects_older_snapshot() {
        let table_id = TableId::new(7);
        let applied_snapshot_id = test_snapshot_id(200_u64, 200_u64);
        let applied_mask = ReplicationMask::from_bytes(vec![1, 1, 0]);
        let older_error = ensure_relation_schema_transition(
            "Test",
            table_id,
            applied_snapshot_id,
            &applied_mask,
            test_snapshot_id(100_u64, 100_u64),
            &applied_mask,
        )
        .unwrap_err();
        assert_eq!(older_error.kind(), ErrorKind::DestinationSchemaRewind);
    }

    #[test]
    fn relation_schema_transition_rejects_different_mask_at_equal_snapshot() {
        let table_id = TableId::new(7);
        let applied_snapshot_id = test_snapshot_id(200_u64, 200_u64);
        let applied_mask = ReplicationMask::from_bytes(vec![1, 1, 0]);
        let ambiguous_error = ensure_relation_schema_transition(
            "Test",
            table_id,
            applied_snapshot_id,
            &applied_mask,
            applied_snapshot_id,
            &ReplicationMask::from_bytes(vec![1, 0, 1]),
        )
        .unwrap_err();
        assert_eq!(ambiguous_error.kind(), ErrorKind::DestinationSchemaRewind);
    }

    #[test]
    fn destination_schema_match_requires_snapshot_and_replication_mask() {
        let table_id = TableId::new(7);
        let snapshot_id = test_snapshot_id(200_u64, 200_u64);
        let table_schema = Arc::new(TableSchema::with_snapshot_id(
            table_id,
            TableName::new("public".to_owned(), "users".to_owned()),
            vec![ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false)],
            snapshot_id,
        ));
        let schema = ReplicatedTableSchema::all(table_schema);
        let metadata = DestinationTableMetadata::new_applied(
            "users".to_owned(),
            snapshot_id,
            schema.replication_mask().clone(),
        );

        ensure_destination_schema_matches_metadata("Test", table_id, &metadata, &schema).unwrap();

        let different_snapshot = DestinationTableMetadata::new_applied(
            "users".to_owned(),
            test_snapshot_id(300_u64, 300_u64),
            schema.replication_mask().clone(),
        );
        let snapshot_error = ensure_destination_schema_matches_metadata(
            "Test",
            table_id,
            &different_snapshot,
            &schema,
        )
        .unwrap_err();
        assert_eq!(snapshot_error.kind(), ErrorKind::DestinationSchemaRewind);

        let different_mask = DestinationTableMetadata::new_applied(
            "users".to_owned(),
            snapshot_id,
            ReplicationMask::from_bytes(vec![0]),
        );
        let mask_error =
            ensure_destination_schema_matches_metadata("Test", table_id, &different_mask, &schema)
                .unwrap_err();
        assert_eq!(mask_error.kind(), ErrorKind::DestinationSchemaRewind);
    }
}
