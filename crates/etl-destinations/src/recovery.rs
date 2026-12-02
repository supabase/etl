//! Shared helpers for destination schema-transition safety and recovery.

use etl::{
    destination::DestinationTableMetadata,
    error::{ErrorKind, EtlResult},
    etl_error,
    schema::{ReplicatedTableSchema, ReplicationMask, SnapshotId, TableId},
};

/// Warns that a destination is intentionally skipping a column type change.
#[cfg(any(feature = "ducklake", feature = "snowflake"))]
pub(crate) fn warn_unsupported_column_type_change(
    destination_name: &str,
    destination_table_id: impl std::fmt::Display,
    alteration: &etl::schema::ColumnAlteration,
) {
    let before = alteration.before_column_schema();
    let after = alteration.after_column_schema();
    tracing::warn!(
        destination_name,
        destination_table_id = %destination_table_id,
        column_name = %before.name,
        before_data_type = before.typ.name(),
        before_type_modifier = before.modifier,
        after_data_type = after.typ.name(),
        after_type_modifier = after.modifier,
        "{destination_name} column type changes are currently unsupported; subsequent schema \
         changes and row writes may fail or behave unpredictably until type-change support is \
         implemented"
    );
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
#[path = "recovery_test.rs"]
mod tests;
