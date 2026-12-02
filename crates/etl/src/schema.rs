//! ETL schema projection and replication schema model.
//!
//! This module owns the schema view that ETL exposes to destinations and event
//! consumers. Base Postgres schema identifiers are shared from `etl-postgres`,
//! while replication masks and projected schemas live here with the ETL domain.
//!
//! Source schema snapshots are not projected for individual pipelines. Each
//! pipeline combines a snapshot selected in WAL order with column membership
//! from its PostgreSQL `RELATION` metadata. This lets publication column-list
//! changes use the same logical schema-planning path as table DDL.
//!
//! Schema-change handling is in public beta. Catalog-helper visibility,
//! concurrent DDL under an older transaction snapshot, and relation-mask
//! ambiguity remain [documented limitations](https://supabase.github.io/etl/explanation/schema-changes/#current-limitations).

use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashMap, HashSet},
    fmt,
    sync::Arc,
};

pub use etl_postgres::{
    default_expression::{
        DefaultExpression, parse_default_expression, unquote_postgres_string_literal,
    },
    schema::{
        ColumnSchema, NumericModifiers, SchemaError, SnapshotId, TableId, TableName, TableSchema,
        numeric_modifiers,
    },
    type_utils::is_array_type,
};
pub use tokio_postgres::types::{PgLsn, Type};
use tracing::warn;

/// Prefix reserved for generated cycle-breaking column names.
const DDL_TEMPORARY_COLUMN_PREFIX: &str = "supabase_etl_ddl_tmp_column_";

/// Validates that all named columns exist in the supplied [`TableSchema`].
///
/// # Errors
///
/// Returns [`SchemaError::UnknownReplicatedColumns`] if any provided column
/// name does not exist in the table schema.
fn validate_mask_column_names(
    table_schema: &TableSchema,
    column_names: &HashSet<String>,
) -> Result<(), SchemaError> {
    let schema_column_names: HashSet<&str> = table_schema
        .column_schemas
        .iter()
        .map(|column_schema| column_schema.name.as_str())
        .collect();

    let unknown_columns: Vec<String> = column_names
        .iter()
        .filter(|name| !schema_column_names.contains(name.as_str()))
        .cloned()
        .collect();

    if !unknown_columns.is_empty() {
        return Err(SchemaError::UnknownReplicatedColumns(unknown_columns));
    }

    Ok(())
}

/// Builds raw mask bytes from schema order and a validated set of column names.
fn build_mask_bytes(table_schema: &TableSchema, column_names: &HashSet<String>) -> Vec<u8> {
    table_schema
        .column_schemas
        .iter()
        .map(|column_schema| u8::from(column_names.contains(&column_schema.name)))
        .collect()
}

/// Writes mask bytes as `(0,1,1)` for log and error display.
fn write_mask_bytes(f: &mut fmt::Formatter<'_>, bytes: &[u8]) -> fmt::Result {
    write!(f, "(")?;
    for (i, &value) in bytes.iter().enumerate() {
        if i > 0 {
            write!(f, ",")?;
        }
        write!(f, "{value}")?;
    }
    write!(f, ")")
}

/// A bitmask indicating which columns are being replicated.
///
/// Each element is either 0 (not replicated) or 1 (replicated), with indices
/// corresponding to the columns in the table schema. Wrapped in [`Arc`] for
/// efficient sharing across multiple events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationMask(Arc<Vec<u8>>);

impl fmt::Display for ReplicationMask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_mask_bytes(f, &self.0)
    }
}

impl ReplicationMask {
    /// Tries to create a new [`ReplicationMask`] from a table schema and column
    /// names.
    ///
    /// The mask is constructed by checking which column names from the schema
    /// are present in the provided set of replicated column names.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaError::UnknownReplicatedColumns`] if any column in
    /// `replicated_column_names` does not exist in the table schema.
    ///
    /// # Limitations
    ///
    /// A stored column absent from `replicated_column_names` is interpreted as
    /// publication filtering. The same subset can arise when the selected
    /// snapshot and relation metadata disagree, for example during schema
    /// capture or replay. This method cannot distinguish those cases. Success
    /// validates column membership, not the snapshot's temporal correctness.
    pub fn try_build(
        table_schema: &TableSchema,
        replicated_column_names: &HashSet<String>,
    ) -> Result<Self, SchemaError> {
        // The stored snapshot and protocol relation must describe the same
        // schema state. Membership validation detects unknown columns but
        // cannot prove that every omission is intentional publication
        // filtering.
        validate_mask_column_names(table_schema, replicated_column_names)?;

        Ok(Self(Arc::new(build_mask_bytes(table_schema, replicated_column_names))))
    }

    /// Creates a new [`ReplicationMask`] from a table schema and column names,
    /// falling back to an all-replicated mask if validation fails.
    ///
    /// This method attempts to validate that all replicated column names exist
    /// in the schema. If validation succeeds, it builds a mask based on
    /// matching columns. If validation fails (unknown columns are present), it
    /// returns a mask with all columns marked as replicated.
    ///
    /// This fallback behavior handles the case where Postgres sends a
    /// `Relation` message on reconnection with the current schema, but the
    /// stored schema is from an earlier point before DDL changes. Rather than
    /// failing, we enable all columns and let the system converge when the
    /// actual DDL message is replayed.
    pub fn build_or_all(
        table_schema: &TableSchema,
        replicated_column_names: &HashSet<String>,
    ) -> Self {
        match Self::try_build(table_schema, replicated_column_names) {
            Ok(mask) => mask,
            Err(_) => Self::all(table_schema),
        }
    }

    /// Creates a new [`ReplicationMask`] from a table schema and column names.
    pub fn build(table_schema: &TableSchema, replicated_column_names: &HashSet<String>) -> Self {
        Self(Arc::new(build_mask_bytes(table_schema, replicated_column_names)))
    }

    /// Creates a [`ReplicationMask`] with all columns marked as replicated.
    pub fn all(table_schema: &TableSchema) -> Self {
        let mask = vec![1; table_schema.column_schemas.len()];
        Self(Arc::new(mask))
    }

    /// Creates a [`ReplicationMask`] from raw bytes.
    ///
    /// Used for deserializing a mask from storage.
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self(Arc::new(bytes))
    }

    /// Returns the underlying mask as a slice.
    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }

    /// Returns the underlying mask as a vector of bytes.
    ///
    /// Used for serializing the mask to storage.
    pub fn to_bytes(&self) -> Vec<u8> {
        self.0.as_ref().clone()
    }

    /// Returns the number of columns in the mask.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` if the mask is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Returns the number of replicated columns (count of 1s in the mask).
    pub fn replicated_count(&self) -> usize {
        self.0.iter().filter(|&&m| m == 1).count()
    }
}

/// A bitmask indicating which replicated columns belong to the replica
/// identity.
///
/// Unlike [`ReplicationMask`], this type is only used for runtime row-identity
/// semantics. It therefore exposes a smaller API surface: callers can build it
/// from schema metadata or raw bytes, then inspect the resulting bit pattern.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdentityMask(Arc<Vec<u8>>);

impl fmt::Display for IdentityMask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_mask_bytes(f, &self.0)
    }
}

impl IdentityMask {
    /// Tries to create a new [`IdentityMask`] from a table schema and column
    /// names.
    ///
    /// The mask is constructed by checking which schema columns are present in
    /// the provided set of identity column names.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaError::UnknownReplicatedColumns`] if any provided column
    /// name does not exist in the supplied table schema.
    pub fn try_build(
        table_schema: &TableSchema,
        identity_column_names: &HashSet<String>,
    ) -> Result<Self, SchemaError> {
        validate_mask_column_names(table_schema, identity_column_names)?;

        Ok(Self(Arc::new(build_mask_bytes(table_schema, identity_column_names))))
    }

    /// Creates an [`IdentityMask`] from raw bytes.
    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self(Arc::new(bytes))
    }

    /// Returns the underlying mask as a slice.
    pub fn as_slice(&self) -> &[u8] {
        &self.0
    }

    /// Returns the underlying mask as a vector of bytes.
    ///
    /// Used for serializing the mask into durable `SyncDone` decoding state.
    pub fn to_bytes(&self) -> Vec<u8> {
        self.0.as_ref().clone()
    }

    /// Returns the number of columns in the mask.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns `true` if the mask is empty.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Returns whether PostgreSQL may store values of `typ` out of line (TOAST).
///
/// Only fixed-width built-in types are never TOASTed. Every other type counts
/// as TOASTable, including enums and domains, which arrive here as `text`
/// because ETL maps unrecognized OIDs to it. A false warning is acceptable; a
/// missed one is not.
fn may_be_toasted(typ: &Type) -> bool {
    !matches!(
        *typ,
        Type::BOOL
            | Type::CHAR
            | Type::INT2
            | Type::INT4
            | Type::INT8
            | Type::OID
            | Type::FLOAT4
            | Type::FLOAT8
            | Type::MONEY
            | Type::DATE
            | Type::TIME
            | Type::TIMETZ
            | Type::TIMESTAMP
            | Type::TIMESTAMPTZ
            | Type::INTERVAL
            | Type::UUID
            | Type::MACADDR
            | Type::MACADDR8
            | Type::PG_LSN
    )
}

/// Returns customer-facing remediation for a table that emitted an update whose
/// new row omits unchanged TOAST values.
///
/// Changing the replica identity only affects later WAL, so the table must be
/// resynchronized to get past updates already in the replication stream.
pub fn partial_update_remediation(table_name: &TableName) -> String {
    format!(
        "This can be fixed by running `{}` on the source database (and on each partition if the \
         table is partitioned, because PostgreSQL does not cascade it), then resynchronizing the \
         table, because changes already in the replication stream still omit these values.",
        table_name.replica_identity_full_sql()
    )
}

/// Semantic classification of the replica identity used for row events.
///
/// This captures the meaning of the runtime identity, not just the raw
/// identity-column mask:
/// - [`IdentityType::PrimaryKey`] means row identity matches the table primary
///   key, whether that came from `REPLICA IDENTITY DEFAULT` or `USING INDEX`
///   pointing at the primary-key index.
/// - [`IdentityType::AlternativeKey`] means row identity comes from a distinct
///   unique index.
/// - [`IdentityType::Full`] means the whole replicated row is the old-row key.
/// - [`IdentityType::Missing`] means updates and deletes do not have a usable
///   row identity.
///
/// Equivalence is established structurally from the current replicated schema
/// columns, not from the raw PostgreSQL mode byte or from an index OID. In
/// practice that means a `USING INDEX` identity is treated as
/// [`IdentityType::PrimaryKey`] whenever it resolves to the same current
/// columns as the primary key. This is the semantic question destinations care
/// about, and it remains stable across supported DDL evolution because ETL
/// keeps rebuilding the runtime schema from schema-change messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdentityType {
    /// The full replicated row is the row identity.
    Full,
    /// The replica identity matches the table primary key.
    PrimaryKey,
    /// The replica identity comes from a non-primary-key unique index.
    AlternativeKey,
    /// No usable replica identity is available.
    Missing,
}

impl fmt::Display for IdentityType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let value = match self {
            IdentityType::Full => "full",
            IdentityType::PrimaryKey => "primary_key",
            IdentityType::AlternativeKey => "alternative_key",
            IdentityType::Missing => "missing",
        };

        f.write_str(value)
    }
}

/// An iterator wrapper that provides an exact size even when the inner iterator
/// doesn't know its length.
///
/// This is useful for iterators like `FilterMap` where the exact count is not
/// known upfront, but can be pre-computed. The wrapper stores the pre-computed
/// length and implements [`ExactSizeIterator`].
#[derive(Clone)]
pub struct SizedIterator<I> {
    inner: I,
    len: usize,
}

impl<I> SizedIterator<I> {
    /// Creates a new [`SizedIterator`] with a pre-computed length.
    pub fn new(inner: I, len: usize) -> Self {
        Self { inner, len }
    }
}

impl<I: Iterator> Iterator for SizedIterator<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.inner.next();
        if item.is_some() {
            self.len = self.len.saturating_sub(1);
        }
        item
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.len, Some(self.len))
    }
}

impl<I: Iterator> ExactSizeIterator for SizedIterator<I> {
    fn len(&self) -> usize {
        self.len
    }
}

/// Maps exact PostgreSQL column names into a destination namespace.
///
/// The mapping is idempotent and defines both the physical destination name and
/// which source names collide there. Logical columns remain identified by their
/// PostgreSQL ordinal positions. A rename with the same mapped name remains in
/// the logical diff but requires no physical operation.
///
/// A mapping is an integration contract with a destination's identifier
/// semantics, not a property discovered from each table. Initial creation, data
/// writes, schema planning, and recovery must use the same mapping. If a
/// destination release or configuration change alters those semantics, existing
/// tables may need compatibility handling or a resync before this mapping can
/// change safely. Otherwise the planner could reject a valid schema, miss a
/// collision, or classify a required rename as a no-op.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnNameMapping {
    /// Preserves the source name exactly.
    Identity,
    /// Converts the source name to Unicode lowercase.
    UnicodeLowercase,
    /// Converts ASCII uppercase letters in the source name to lowercase.
    AsciiLowercase,
}

impl ColumnNameMapping {
    /// Returns whether two names identify the same destination column.
    pub fn equivalent(self, left: &str, right: &str) -> bool {
        self.map_name(left) == self.map_name(right)
    }

    /// Maps an exact PostgreSQL name to its physical destination name.
    pub fn map_name(self, name: &str) -> String {
        match self {
            Self::Identity => name.to_owned(),
            Self::UnicodeLowercase => name.to_lowercase(),
            Self::AsciiLowercase => name.to_ascii_lowercase(),
        }
    }

    /// Clones a source column with its name mapped for the destination.
    pub fn map_column_schema(self, column_schema: &ColumnSchema) -> ColumnSchema {
        let mut destination_column_schema = column_schema.clone();
        destination_column_schema.name = self.map_name(&column_schema.name);
        destination_column_schema
    }
}

impl fmt::Display for ColumnNameMapping {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identity => write!(f, "identity"),
            Self::UnicodeLowercase => write!(f, "Unicode lowercase"),
            Self::AsciiLowercase => write!(f, "ASCII lowercase"),
        }
    }
}

/// A wrapper around [`TableSchema`] that tracks replicated and identity
/// columns.
///
/// This struct holds a reference to the underlying table schema, a
/// [`ReplicationMask`] indicating which columns are included in replication,
/// and an [`IdentityMask`] indicating which replicated columns participate in
/// row identity for logical replication events.
#[derive(Debug, Clone)]
pub struct ReplicatedTableSchema {
    /// The underlying table schema.
    table_schema: Arc<TableSchema>,
    /// A bitmask where 1 indicates the column at that index is replicated.
    replication_mask: ReplicationMask,
    /// Cached number of replicated columns.
    replicated_column_count: usize,
    /// A bitmask where 1 indicates the column at that index is a replicated row
    /// identity column used by logical replication.
    identity_mask: IdentityMask,
    /// Cached number of replicated identity columns.
    identity_column_count: usize,
    /// Cached number of replicated primary-key columns.
    primary_key_column_count: usize,
    /// Semantic classification of the replica identity for this runtime schema.
    identity_type: IdentityType,
}

impl ReplicatedTableSchema {
    /// Creates a [`ReplicatedTableSchema`] from a schema and pre-computed
    /// masks, inferring the identity type from the mask shape.
    ///
    /// Both masks are expressed in full table-schema width. The identity mask
    /// must be a subset of the replication mask because row-event decoding can
    /// only consume key columns that PostgreSQL includes in the relation
    /// payload.
    ///
    /// ETL stores runtime identity, not raw source catalog identity. Initial
    /// copy follows streaming relation-message semantics by marking only
    /// replicated columns as identity columns. Update/delete replication relies
    /// on PostgreSQL validating that the source identity is covered;
    /// insert-only publications do not need identity data.
    ///
    /// This constructor infers the semantic identity type from the table schema
    /// and supplied masks, and caches the derived column counts needed by the
    /// iterator accessors.
    pub fn from_masks(
        table_schema: Arc<TableSchema>,
        replication_mask: ReplicationMask,
        identity_mask: IdentityMask,
    ) -> Self {
        let identity_type =
            Self::infer_identity_type(&table_schema, &replication_mask, &identity_mask);

        debug_assert_eq!(
            table_schema.column_schemas.len(),
            replication_mask.len(),
            "mask length must match column count"
        );

        debug_assert_eq!(
            table_schema.column_schemas.len(),
            identity_mask.len(),
            "identity mask length must match column count"
        );

        for ((column_schema, &replicated), &identity) in table_schema
            .column_schemas
            .iter()
            .zip(replication_mask.as_slice().iter())
            .zip(identity_mask.as_slice().iter())
        {
            if identity == 1 && replicated == 0 {
                warn!(
                    table_id = %table_schema.id,
                    table_name = %table_schema.name,
                    column_name = %column_schema.name,
                    "replica identity column is not replicated"
                );
            }
        }

        // We pre-compute counts to avoid computing them each time since they
        // are needed for the exact size iterators.
        let replicated_column_count = replication_mask.replicated_count();
        let identity_column_count = replication_mask
            .as_slice()
            .iter()
            .zip(identity_mask.as_slice().iter())
            .filter(|(replicated, identity)| **replicated == 1 && **identity == 1)
            .count();
        let primary_key_column_count = table_schema
            .column_schemas
            .iter()
            .zip(replication_mask.as_slice().iter())
            .filter(|(column_schema, replicated)| **replicated == 1 && column_schema.primary_key())
            .count();

        Self {
            table_schema,
            replication_mask,
            replicated_column_count,
            identity_mask,
            identity_column_count,
            primary_key_column_count,
            identity_type,
        }
    }

    /// Creates a [`ReplicatedTableSchema`] from a schema and a pre-computed
    /// replication mask.
    ///
    /// The identity mask is derived from replicated primary-key membership.
    /// This is a convenient fallback for code paths that only need replicated
    /// columns or when the source schema and identity are known to match
    /// primary-key semantics.
    pub fn from_mask(table_schema: Arc<TableSchema>, replication_mask: ReplicationMask) -> Self {
        let identity_mask = Self::primary_key_identity_mask(&table_schema, &replication_mask);
        Self::from_masks(table_schema, replication_mask, identity_mask)
    }

    /// Creates a [`ReplicatedTableSchema`] where all columns are replicated.
    pub fn all(table_schema: Arc<TableSchema>) -> Self {
        let replication_mask = ReplicationMask::all(&table_schema);
        Self::from_mask(table_schema, replication_mask)
    }

    /// Returns the table ID.
    pub fn id(&self) -> TableId {
        self.table_schema.id
    }

    /// Returns the table name.
    pub fn name(&self) -> &TableName {
        &self.table_schema.name
    }

    /// Returns the underlying table schema.
    pub fn inner(&self) -> &TableSchema {
        &self.table_schema
    }

    /// Returns the replication mask.
    pub fn replication_mask(&self) -> &ReplicationMask {
        &self.replication_mask
    }

    /// Returns the identity mask.
    pub fn identity_mask(&self) -> &IdentityMask {
        &self.identity_mask
    }

    /// Returns the semantic replica-identity classification for this schema.
    pub fn identity_type(&self) -> IdentityType {
        self.identity_type
    }

    /// Returns an iterator over only the column schemas that are being
    /// replicated.
    ///
    /// This filters the columns based on the mask, returning only those where
    /// the corresponding mask value is 1. The returned iterator implements
    /// [`ExactSizeIterator`].
    pub fn column_schemas(&self) -> impl ExactSizeIterator<Item = &ColumnSchema> + Clone + '_ {
        // Assuming that the schema is created via the constructor, we can
        // safely assume that the column schemas and replication mask are of the
        // same length.
        debug_assert!(
            self.replication_mask.len() == self.table_schema.column_schemas.len(),
            "the replication mask columns have a different len from the table schema columns, \
             they should be the same"
        );

        let inner = self
            .table_schema
            .column_schemas
            .iter()
            .zip(self.replication_mask.as_slice().iter())
            .filter_map(|(cs, &m)| if m == 1 { Some(cs) } else { None });

        SizedIterator::new(inner, self.replicated_column_count)
    }

    /// Returns an iterator over only the column schemas that are part of the
    /// row identity, preserving replicated table-column order.
    pub fn identity_column_schemas(
        &self,
    ) -> impl ExactSizeIterator<Item = &ColumnSchema> + Clone + '_ {
        // Key tuples from PostgreSQL should only use columns present in the
        // relation payload. Check both masks here so tuple decoding only sees
        // columns that are both identity columns and actually replicated.
        let inner = self
            .table_schema
            .column_schemas
            .iter()
            .zip(self.replication_mask.as_slice().iter().zip(self.identity_mask.as_slice().iter()))
            .filter_map(
                |(column_schema, (&replicated, &identity))| {
                    if replicated == 1 && identity == 1 { Some(column_schema) } else { None }
                },
            );

        SizedIterator::new(inner, self.identity_column_count)
    }

    /// Returns replicated columns that updates may omit under the current
    /// replica identity, preserving replicated table-column order.
    ///
    /// PostgreSQL leaves unchanged TOAST values out of an update's new row.
    /// ETL can restore them only from the old row image, which carries every
    /// replicated column with `REPLICA IDENTITY FULL` and only identity columns
    /// otherwise. Updates that omit a returned column become
    /// [`crate::data::UpdatedTableRow::Partial`].
    pub fn partial_update_column_schemas(&self) -> impl Iterator<Item = &ColumnSchema> + '_ {
        self.table_schema
            .column_schemas
            .iter()
            .zip(self.replication_mask.as_slice().iter().zip(self.identity_mask.as_slice().iter()))
            .filter_map(|(column_schema, (&replicated, &identity))| {
                (replicated == 1 && identity == 0 && may_be_toasted(&column_schema.typ))
                    .then_some(column_schema)
            })
    }

    /// Returns an iterator over only the replicated primary-key columns,
    /// preserving replicated table-column order.
    pub fn primary_key_column_schemas(
        &self,
    ) -> impl ExactSizeIterator<Item = &ColumnSchema> + Clone + '_ {
        let inner = self
            .table_schema
            .column_schemas
            .iter()
            .zip(self.replication_mask.as_slice().iter())
            .filter_map(|(column_schema, &replicated)| {
                if replicated == 1 && column_schema.primary_key() {
                    Some(column_schema)
                } else {
                    None
                }
            });

        SizedIterator::new(inner, self.primary_key_column_count)
    }

    /// Returns whether every source primary-key column is replicated.
    ///
    /// Destinations that match rows by the source primary key need this check
    /// in addition to runtime identity checks, because replicated primary-key
    /// iterators intentionally expose only the replicated subset.
    pub fn all_primary_key_columns_replicated(&self) -> bool {
        self.unreplicated_primary_key_column_schemas().next().is_none()
    }

    /// Returns source primary-key columns omitted from replication.
    pub fn unreplicated_primary_key_column_schemas(
        &self,
    ) -> impl Iterator<Item = &ColumnSchema> + Clone + '_ {
        self.table_schema
            .column_schemas
            .iter()
            .zip(self.replication_mask.as_slice().iter())
            .filter_map(|(column_schema, &replicated)| {
                if column_schema.primary_key() && replicated == 0 {
                    Some(column_schema)
                } else {
                    None
                }
            })
    }

    /// Computes the diff between this schema (old) and another schema (new).
    ///
    /// Only consider replicated columns. Uses ordinal positions to track
    /// columns:
    /// - Columns in the same position with different names are renamed.
    /// - Type or type-modifier changes in the same position are retained for
    ///   fail-closed planning.
    /// - Nullability and default changes in the same position are modified.
    /// - Positions only in the before schema are columns to drop.
    /// - Positions only in the after schema are columns to add.
    ///
    /// Each DDL message stores a complete post-statement table snapshot, but it
    /// does not materialize a schema change at the destination. `pgoutput`
    /// emits relation metadata lazily before the next DML event, and that
    /// [`crate::event::RelationEvent`] advances the destination from its last
    /// applied schema to the newest stored snapshot. Several DDL statements
    /// without intervening DML can therefore appear here as one endpoint diff
    /// containing any combination of additions, drops, renames, and metadata
    /// changes, including rename chains or cycles that one `ALTER TABLE`
    /// statement could not express.
    ///
    /// Diffing catalog snapshots is intentional. Row decoding still requires
    /// immutable schemas at their WAL positions, so capturing operations would
    /// not replace snapshots: ETL would first have to reproduce PostgreSQL's
    /// `attnum` allocation, command ordering, dependencies, and implicit
    /// catalog effects to rebuild them. The post-DDL catalog already provides
    /// that canonical result.
    ///
    /// Source snapshots contain only PostgreSQL catalog states used to decode
    /// WAL rows. Planner-generated temporary names exist only while destination
    /// DDL is running and are never stored as source schema versions. The
    /// planner emits only the operations needed to reach the schema used by the
    /// next row event.
    pub fn diff(&self, after_schema: &ReplicatedTableSchema) -> SchemaDiff {
        let before_table_ordinals: HashSet<_> =
            self.inner().column_schemas.iter().map(|column| column.ordinal_position).collect();
        let after_table_ordinals: HashSet<_> = after_schema
            .inner()
            .column_schemas
            .iter()
            .map(|column| column.ordinal_position)
            .collect();
        let mut before_columns: Vec<_> = self.column_schemas().collect();
        let mut after_columns: Vec<_> = after_schema.column_schemas().collect();

        // PostgreSQL snapshots arrive in `attnum` order. Preserve correctness
        // for schemas assembled through the public constructors as well,
        // without paying for sorting on the production path.
        if !before_columns.is_sorted_by_key(|column| column.ordinal_position) {
            before_columns.sort_unstable_by_key(|column| column.ordinal_position);
        }
        if !after_columns.is_sorted_by_key(|column| column.ordinal_position) {
            after_columns.sort_unstable_by_key(|column| column.ordinal_position);
        }

        // Once ordered by `attnum`, one linear merge classifies the endpoint
        // difference. Planning happens afterward because a rename after-name
        // may still be occupied by a higher-`attnum` column that is itself
        // renamed or dropped by the same endpoint transition.
        let mut before_index = 0;
        let mut after_index = 0;
        let mut added_columns = Vec::new();
        let mut altered_columns = Vec::new();
        let mut dropped_columns = Vec::new();

        while let (Some(&before_column), Some(&after_column)) =
            (before_columns.get(before_index), after_columns.get(after_index))
        {
            match before_column.ordinal_position.cmp(&after_column.ordinal_position) {
                Ordering::Less => {
                    let reason = if after_table_ordinals.contains(&before_column.ordinal_position) {
                        ColumnPresenceChangeReason::ReplicationMask
                    } else {
                        ColumnPresenceChangeReason::TableSchema
                    };

                    dropped_columns.push(ColumnRemoval {
                        before_column_schema: before_column.clone(),
                        reason,
                    });

                    before_index += 1;
                }
                Ordering::Greater => {
                    let reason = if before_table_ordinals.contains(&after_column.ordinal_position) {
                        ColumnPresenceChangeReason::ReplicationMask
                    } else {
                        ColumnPresenceChangeReason::TableSchema
                    };

                    added_columns
                        .push(ColumnAddition { after_column_schema: after_column.clone(), reason });

                    after_index += 1;
                }
                Ordering::Equal => {
                    // Equal `attnum` means the same logical column. A rename
                    // and its metadata changes therefore stay grouped even when
                    // the endpoint name changed.
                    if let Some(change) = ColumnMetadataChange::between(before_column, after_column)
                    {
                        altered_columns.push(change);
                    }

                    before_index += 1;
                    after_index += 1;
                }
            }
        }

        dropped_columns.extend(before_columns[before_index..].iter().map(|column| {
            let reason = if after_table_ordinals.contains(&column.ordinal_position) {
                ColumnPresenceChangeReason::ReplicationMask
            } else {
                ColumnPresenceChangeReason::TableSchema
            };

            ColumnRemoval { before_column_schema: (**column).clone(), reason }
        }));
        added_columns.extend(after_columns[after_index..].iter().map(|column| {
            let reason = if before_table_ordinals.contains(&column.ordinal_position) {
                ColumnPresenceChangeReason::ReplicationMask
            } else {
                ColumnPresenceChangeReason::TableSchema
            };

            ColumnAddition { after_column_schema: (**column).clone(), reason }
        }));

        SchemaDiff::from_column_changes(added_columns, dropped_columns, altered_columns)
    }

    /// Computes the exact endpoint diff and plans it for a destination.
    ///
    /// This is the preferred entrypoint whenever both replicated endpoint
    /// schemas are available. Diffing remains independent of destination
    /// identifier behavior and retains exact PostgreSQL names. Planning maps
    /// both endpoint namespaces, validates them, and maps every emitted
    /// operation before ordering it in the destination namespace. Consumers of
    /// [`SchemaPlan::ordered_operations`] must therefore execute those names as
    /// provided rather than mapping them again.
    ///
    /// `column_name_mapping` is assumed to describe both the currently applied
    /// destination schema and the destination semantics used during execution.
    /// Changing that interpretation without migrating or resyncing the applied
    /// table can invalidate no-op and name-occupancy decisions.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaPlanError`] when the destination cannot represent an
    /// endpoint namespace or the derived diff cannot be planned safely.
    pub fn plan_schema_change(
        &self,
        after_schema: &ReplicatedTableSchema,
        column_name_mapping: ColumnNameMapping,
    ) -> Result<SchemaPlan, SchemaPlanError> {
        SchemaPlan::from_schemas(self.diff(after_schema), self, after_schema, column_name_mapping)
    }

    /// Validates that replicated column names are unique for a destination.
    ///
    /// Exact PostgreSQL names remain unchanged. This method only checks that
    /// no two names map to the same destination column. Use it
    /// for initial table setup when no schema plan is built;
    /// [`ReplicatedTableSchema::plan_schema_change`] performs the same check
    /// for both schema-change endpoints.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaPlanError::DestinationColumnNameCollision`] when two
    /// replicated columns would occupy the same destination namespace entry.
    pub fn validate_destination_column_names(
        &self,
        column_name_mapping: ColumnNameMapping,
    ) -> Result<(), SchemaPlanError> {
        let column_schemas = self.column_schemas();
        let mut source_name_by_destination_name = HashMap::with_capacity(column_schemas.len());

        for column_schema in column_schemas {
            let destination_name = column_name_mapping.map_name(&column_schema.name);
            if let Some(first_column_name) = source_name_by_destination_name
                .insert(destination_name, column_schema.name.as_str())
            {
                return Err(SchemaPlanError::DestinationColumnNameCollision {
                    endpoint: SchemaEndpoint::After,
                    column_name_mapping,
                    first_column_name: first_column_name.to_owned(),
                    second_column_name: column_schema.name.clone(),
                });
            }
        }

        Ok(())
    }

    /// Returns replicated columns with destination-mapped names.
    ///
    /// Source schema metadata remains unchanged; callers should use these owned
    /// columns whenever names cross a destination boundary.
    pub fn destination_column_schemas(
        &self,
        column_name_mapping: ColumnNameMapping,
    ) -> impl ExactSizeIterator<Item = ColumnSchema> + '_ {
        self.column_schemas().map(move |column| column_name_mapping.map_column_schema(column))
    }

    /// Builds the primary-key identity mask within the replicated schema width.
    fn primary_key_identity_mask(
        table_schema: &TableSchema,
        replication_mask: &ReplicationMask,
    ) -> IdentityMask {
        IdentityMask::from_bytes(
            table_schema
                .column_schemas
                .iter()
                .zip(replication_mask.as_slice().iter())
                .map(|(column_schema, &replicated)| {
                    u8::from(replicated == 1 && column_schema.primary_key())
                })
                .collect(),
        )
    }

    /// Infers the identity type from a schema and mask pair.
    ///
    /// This is used only for fallback constructors that do not receive the
    /// explicit PostgreSQL identity mode.
    ///
    /// In the case when a primary key is made up of all the table columns, the
    /// identity will be marked as [`IdentityType::PrimaryKey`].
    ///
    /// The inference is structural: if the identity mask selects the same
    /// current replicated columns as the primary key mask, the result is
    /// [`IdentityType::PrimaryKey`] even if the original source mode might have
    /// been `USING INDEX`.
    fn infer_identity_type(
        table_schema: &TableSchema,
        replication_mask: &ReplicationMask,
        identity_mask: &IdentityMask,
    ) -> IdentityType {
        let mut has_identity = false;
        let mut matches_primary_key = true;
        let mut matches_full = true;

        for ((column_schema, &replicated), &identity) in table_schema
            .column_schemas
            .iter()
            .zip(replication_mask.as_slice().iter())
            .zip(identity_mask.as_slice().iter())
        {
            has_identity |= identity == 1;

            if identity != u8::from(replicated == 1 && column_schema.primary_key()) {
                matches_primary_key = false;
            }

            if identity != replicated {
                matches_full = false;
            }
        }

        if !has_identity {
            IdentityType::Missing
        } else if matches_primary_key {
            IdentityType::PrimaryKey
        } else if matches_full {
            IdentityType::Full
        } else {
            IdentityType::AlternativeKey
        }
    }
}

/// One endpoint-to-endpoint metadata diff for an existing logical column.
///
/// The endpoint schemas have the same PostgreSQL ordinal position, which is the
/// logical-column identity used by diffing. Their exact source names and
/// metadata remain unmodified by destination identifier rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnMetadataChange {
    /// The column schema at the before endpoint.
    before_column_schema: ColumnSchema,
    /// The column schema at the after endpoint.
    after_column_schema: ColumnSchema,
}

impl ColumnMetadataChange {
    /// Builds a change from two endpoint states of one logical column.
    pub fn between(
        before_column_schema: &ColumnSchema,
        after_column_schema: &ColumnSchema,
    ) -> Option<Self> {
        let change = Self {
            before_column_schema: before_column_schema.clone(),
            after_column_schema: after_column_schema.clone(),
        };

        change.has_changes().then_some(change)
    }

    /// Returns the column schema at the before endpoint.
    pub fn before_column_schema(&self) -> &ColumnSchema {
        &self.before_column_schema
    }

    /// Returns the column schema at the after endpoint.
    pub fn after_column_schema(&self) -> &ColumnSchema {
        &self.after_column_schema
    }

    /// Returns whether the column name changed.
    pub fn name_changed(&self) -> bool {
        self.before_column_schema.name != self.after_column_schema.name
    }

    /// Returns whether the column type or type modifier changed.
    pub fn data_type_changed(&self) -> bool {
        self.before_column_schema.typ != self.after_column_schema.typ
            || self.before_column_schema.modifier != self.after_column_schema.modifier
    }

    /// Returns whether the column nullability changed.
    pub fn nullability_changed(&self) -> bool {
        self.before_column_schema.nullable != self.after_column_schema.nullable
    }

    /// Returns whether the column default expression changed.
    pub fn default_changed(&self) -> bool {
        self.before_column_schema.default_expression != self.after_column_schema.default_expression
    }

    /// Returns whether primary-key membership or order changed.
    pub fn primary_key_changed(&self) -> bool {
        self.before_column_schema.primary_key_ordinal_position
            != self.after_column_schema.primary_key_ordinal_position
    }

    /// Returns whether any classified metadata field changed.
    fn has_changes(&self) -> bool {
        self.name_changed()
            || self.data_type_changed()
            || self.nullability_changed()
            || self.default_changed()
            || self.primary_key_changed()
    }
}

/// Identifies why a column entered or left the replicated destination schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnPresenceChangeReason {
    /// The column was added to or removed from the physical PostgreSQL table
    /// schema.
    TableSchema,
    /// The physical column exists in both endpoint schemas, but its publication
    /// column-list membership changed.
    ReplicationMask,
}

/// One column added to the replicated destination schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnAddition {
    /// The column schema present at the after endpoint.
    pub after_column_schema: ColumnSchema,
    /// Why the column entered the replicated endpoint.
    pub reason: ColumnPresenceChangeReason,
}

/// One column removed from the replicated destination schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnRemoval {
    /// The column schema present at the before endpoint.
    pub before_column_schema: ColumnSchema,
    /// Why the column left the replicated endpoint.
    pub reason: ColumnPresenceChangeReason,
}

/// Identifies the single field changed by an executable column alteration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnAlterationKind {
    /// Changes the destination-mapped column name.
    Rename,
    /// Changes the PostgreSQL column type or type modifier.
    Type,
    /// Changes whether the column accepts null values.
    Nullability,
    /// Changes the source default expression.
    Default,
}

/// One executable, operation-local column transition.
///
/// [`ColumnAlteration::before_column_schema`] is the state expected after every
/// earlier ordered operation has completed.
/// [`ColumnAlteration::after_column_schema`] changes only the field identified
/// by [`ColumnAlteration::kind`]. For consecutive alterations of one logical
/// column, the earlier `after` state is the later `before` state. Both states
/// use destination-mapped names and may therefore contain a planner-generated
/// temporary rename.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnAlteration {
    /// The state expected immediately before this operation.
    before_column_schema: ColumnSchema,
    /// The state expected immediately after this operation.
    after_column_schema: ColumnSchema,
    /// The single field changed between the two states.
    kind: ColumnAlterationKind,
}

impl ColumnAlteration {
    /// Creates one validated planner-owned transition.
    fn new(
        before_column_schema: ColumnSchema,
        after_column_schema: ColumnSchema,
        kind: ColumnAlterationKind,
    ) -> Self {
        debug_assert_eq!(
            before_column_schema.ordinal_position, after_column_schema.ordinal_position,
            "column alteration states should identify the same logical column"
        );
        debug_assert_ne!(
            before_column_schema, after_column_schema,
            "column alteration should change its identified field"
        );
        let mut expected_after = before_column_schema.clone();
        match kind {
            ColumnAlterationKind::Rename => {
                expected_after.name.clone_from(&after_column_schema.name);
            }
            ColumnAlterationKind::Type => {
                expected_after.typ.clone_from(&after_column_schema.typ);
                expected_after.modifier = after_column_schema.modifier;
            }
            ColumnAlterationKind::Nullability => {
                expected_after.nullable = after_column_schema.nullable;
            }
            ColumnAlterationKind::Default => {
                expected_after
                    .default_expression
                    .clone_from(&after_column_schema.default_expression);
            }
        }
        debug_assert_eq!(
            expected_after, after_column_schema,
            "column alteration should change only the field identified by its kind"
        );
        Self { before_column_schema, after_column_schema, kind }
    }

    /// Returns the state expected immediately before this operation.
    pub fn before_column_schema(&self) -> &ColumnSchema {
        &self.before_column_schema
    }

    /// Returns the state expected immediately after this operation.
    pub fn after_column_schema(&self) -> &ColumnSchema {
        &self.after_column_schema
    }

    /// Returns the single field changed by this operation.
    pub fn kind(&self) -> ColumnAlterationKind {
        self.kind
    }
}

/// One ordered operation in a destination schema transition.
///
/// Destinations preserve this order and decide whether each alteration is
/// supported. Built-in destinations that execute schema plans currently warn
/// and skip unsupported type alterations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SchemaOperation {
    /// Drop a column that is absent from the after endpoint schema.
    DropColumn {
        /// The state expected immediately before the column is removed.
        before_column_schema: ColumnSchema,
        /// Why the column left the replicated endpoint.
        reason: ColumnPresenceChangeReason,
    },
    /// Add a new logical column.
    AddColumn {
        /// The target logical state, including the current source default and
        /// captured add-time value. Destinations render their own DDL steps.
        after_column_schema: ColumnSchema,
        /// Why the column entered the replicated endpoint.
        reason: ColumnPresenceChangeReason,
    },
    /// Alter one field of an existing logical column.
    AlterColumn {
        /// The operation-local before and after column states.
        alteration: ColumnAlteration,
    },
}

/// Represents differences between two schema versions.
///
/// This type contains only exact facts from the PostgreSQL endpoint snapshots.
/// It does not apply destination identifier semantics or contain generated
/// temporary renames. Use [`ReplicatedTableSchema::plan_schema_change`] to
/// validate destination name compatibility and produce an executable
/// [`SchemaPlan`]. Type and type-modifier changes are planned explicitly even
/// though built-in destinations that execute schema plans currently warn and
/// skip their execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaDiff {
    /// Columns that need to be added to the destination.
    pub added_columns: Vec<ColumnAddition>,
    /// Columns that need to be dropped from the destination.
    pub dropped_columns: Vec<ColumnRemoval>,
    /// Existing columns whose endpoint metadata must be altered.
    pub altered_columns: Vec<ColumnMetadataChange>,
}

impl SchemaDiff {
    /// Builds a diff from explicit physical table-schema operations.
    ///
    /// Prefer [`ReplicatedTableSchema::diff`] when both endpoint schemas are
    /// available so additions and removals can be distinguished from
    /// replication-mask changes. Additions and removals supplied here are
    /// classified as [`ColumnPresenceChangeReason::TableSchema`]. The caller is
    /// responsible for supplying endpoint facts produced by the same rules as
    /// [`ReplicatedTableSchema::diff`].
    pub fn new(
        added_columns: Vec<ColumnSchema>,
        dropped_columns: Vec<ColumnSchema>,
        altered_columns: Vec<ColumnMetadataChange>,
    ) -> Self {
        let added_columns = added_columns
            .into_iter()
            .map(|after_column_schema| ColumnAddition {
                after_column_schema,
                reason: ColumnPresenceChangeReason::TableSchema,
            })
            .collect();
        let dropped_columns = dropped_columns
            .into_iter()
            .map(|before_column_schema| ColumnRemoval {
                before_column_schema,
                reason: ColumnPresenceChangeReason::TableSchema,
            })
            .collect();

        Self { added_columns, dropped_columns, altered_columns }
    }

    /// Builds a diff whose add and drop reasons were derived from both full
    /// table-schema endpoints.
    fn from_column_changes(
        added_columns: Vec<ColumnAddition>,
        dropped_columns: Vec<ColumnRemoval>,
        altered_columns: Vec<ColumnMetadataChange>,
    ) -> Self {
        Self { added_columns, dropped_columns, altered_columns }
    }

    /// Plans an explicit diff when complete replicated schemas are unavailable.
    ///
    /// This lower-level entrypoint is intended for destination recovery paths
    /// that know both physical endpoint namespaces but cannot reconstruct a
    /// complete before [`ReplicatedTableSchema`]. Prefer
    /// [`ReplicatedTableSchema::plan_schema_change`] otherwise.
    ///
    /// A rename cycle receives one temporary rename that avoids both endpoint
    /// namespaces. Exact source names remain in [`SchemaPlan::diff`], while
    /// executable operations use mapped destination names. Endpoint names are
    /// mapped before validation and ordering; recovery callers may pass names
    /// already read from the destination because every [`ColumnNameMapping`] is
    /// idempotent.
    ///
    /// # Errors
    ///
    /// Returns [`SchemaPlanError`] if either endpoint maps two source columns
    /// to the same destination name or rename ordering cannot make progress.
    pub fn plan_for_column_names(
        self,
        before_column_names: Vec<String>,
        after_column_names: Vec<String>,
        column_name_mapping: ColumnNameMapping,
    ) -> Result<SchemaPlan, SchemaPlanError> {
        SchemaPlan::from_column_names(
            self,
            before_column_names,
            after_column_names,
            column_name_mapping,
        )
    }

    /// Returns `true` if there are no schema changes.
    pub fn is_empty(&self) -> bool {
        self.added_columns.is_empty()
            && self.dropped_columns.is_empty()
            && self.altered_columns.is_empty()
    }
}

/// Identifies an endpoint while validating destination column names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SchemaEndpoint {
    /// The schema before applying the diff.
    Before,
    /// The schema after applying the diff.
    After,
}

impl fmt::Display for SchemaEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Before => write!(f, "before"),
            Self::After => write!(f, "after"),
        }
    }
}

/// Errors produced while validating or ordering a destination schema plan.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SchemaPlanError {
    /// Two exact source names occupy the same destination namespace entry.
    #[error(
        "Destination column names '{first_column_name}' and '{second_column_name}' collide in the \
         {endpoint} schema under {column_name_mapping} mapping"
    )]
    DestinationColumnNameCollision {
        /// The endpoint containing the collision.
        endpoint: SchemaEndpoint,
        /// The destination name mapping that produced the collision.
        column_name_mapping: ColumnNameMapping,
        /// The first exact source column name.
        first_column_name: String,
        /// The second exact source column name.
        second_column_name: String,
    },
    /// A blocked rename after-name is not owned by another pending rename.
    #[error(
        "Rename from '{before_column_name}' to '{after_column_name}' is blocked by a column \
         outside the pending rename set"
    )]
    BlockedRenameAfterName {
        /// The exact name immediately before the rename.
        before_column_name: String,
        /// The exact requested name immediately after the rename.
        after_column_name: String,
    },
    /// A ready rename no longer exists in the pending rename set.
    #[error("Ready rename at ordinal {ordinal_position} is absent from the pending rename set")]
    ReadyRenameNotPending {
        /// PostgreSQL ordinal position identifying the logical column.
        ordinal_position: i32,
    },
}

/// A destination-validated schema transition with physical operations in safe
/// order.
///
/// The exact endpoint facts remain available through [`SchemaPlan::diff`]. The
/// generated operation sequence uses mapped destination names and may contain
/// temporary renames used to break cycles in that destination namespace. Its
/// operations are ready for destination execution and must not be mapped a
/// second time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SchemaPlan {
    /// The exact source endpoint difference.
    diff: SchemaDiff,
    /// Operations in destination-safe execution order.
    ordered_operations: Vec<SchemaOperation>,
    /// Destination identifier rules used to produce the operation sequence.
    column_name_mapping: ColumnNameMapping,
}

impl SchemaPlan {
    /// Plans an exact diff using its authoritative replicated endpoints.
    fn from_schemas(
        diff: SchemaDiff,
        before_schema: &ReplicatedTableSchema,
        after_schema: &ReplicatedTableSchema,
        column_name_mapping: ColumnNameMapping,
    ) -> Result<Self, SchemaPlanError> {
        let before_column_names: Vec<_> =
            before_schema.column_schemas().map(|column| column.name.clone()).collect();
        let after_column_names: Vec<_> =
            after_schema.column_schemas().map(|column| column.name.clone()).collect();

        Self::from_column_names(diff, before_column_names, after_column_names, column_name_mapping)
    }

    /// Plans a trusted diff using explicit endpoint name sets.
    fn from_column_names(
        diff: SchemaDiff,
        before_column_names: Vec<String>,
        after_column_names: Vec<String>,
        column_name_mapping: ColumnNameMapping,
    ) -> Result<Self, SchemaPlanError> {
        // Map the endpoint names first so validation and ordering model the
        // same physical namespace in which the DDL will execute.
        let namespaces = SchemaPlanNamespaces::from_column_names(
            &before_column_names,
            &after_column_names,
            column_name_mapping,
        )?;

        // The diff keeps exact source names. The operation planner maps each
        // column as it emits the destination-executable sequence.
        let ordered_operations =
            SchemaOperationPlanner::new(namespaces, column_name_mapping).plan(&diff)?;

        Ok(Self { diff, ordered_operations, column_name_mapping })
    }

    /// Returns the exact endpoint diff represented by this plan.
    pub fn diff(&self) -> &SchemaDiff {
        &self.diff
    }

    /// Returns `true` if the plan contains no operations.
    pub fn is_empty(&self) -> bool {
        self.ordered_operations.is_empty()
    }

    /// Returns the only destination-executable schema operations.
    ///
    /// Every column name is already mapped for the destination. The mapping
    /// must match the one used to create the currently applied schema.
    ///
    /// Drops precede renames, followed by additions and type, nullability, and
    /// default alterations. A default alteration's before and after expressions
    /// identify whether the destination must remove, set, or replace a default.
    /// Destinations must preserve this exact order and must not independently
    /// apply the classified diff fields.
    pub fn ordered_operations(&self) -> &[SchemaOperation] {
        &self.ordered_operations
    }

    /// Returns whether the plan contains a rename cycle.
    ///
    /// Each cycle requires one planner-generated rename in addition to its
    /// endpoint renames.
    pub fn has_rename_cycles(&self) -> bool {
        let endpoint_rename_count = self
            .diff
            .altered_columns
            .iter()
            .filter(|change| {
                change.name_changed()
                    && !self.column_name_mapping.equivalent(
                        &change.before_column_schema().name,
                        &change.after_column_schema().name,
                    )
            })
            .count();
        let planned_rename_count = self
            .ordered_operations
            .iter()
            .filter(|operation| {
                matches!(operation, SchemaOperation::AlterColumn { alteration }
                    if alteration.kind() == ColumnAlterationKind::Rename)
            })
            .count();

        planned_rename_count > endpoint_rename_count
    }
}

/// Collects exact source names by mapped destination name and rejects
/// collisions.
fn collect_unique_column_names(
    column_names: &[String],
    column_name_mapping: ColumnNameMapping,
    endpoint: SchemaEndpoint,
) -> Result<HashMap<String, String>, SchemaPlanError> {
    let mut source_name_by_destination_name = HashMap::with_capacity(column_names.len());

    for column_name in column_names {
        let destination_name = column_name_mapping.map_name(column_name);
        if let Some(first_column_name) =
            source_name_by_destination_name.insert(destination_name, column_name.clone())
        {
            return Err(SchemaPlanError::DestinationColumnNameCollision {
                endpoint,
                column_name_mapping,
                first_column_name,
                second_column_name: column_name.clone(),
            });
        }
    }

    Ok(source_name_by_destination_name)
}

/// Validated destination namespace state needed to order physical operations.
#[derive(Debug)]
struct SchemaPlanNamespaces {
    /// Names occupied at the before endpoint.
    occupied_destination_names: HashSet<String>,
    /// Names reserved by either endpoint.
    reserved_destination_names: HashSet<String>,
}

impl SchemaPlanNamespaces {
    /// Validates both endpoints and collects their occupied name keys.
    fn from_column_names(
        before_column_names: &[String],
        after_column_names: &[String],
        column_name_mapping: ColumnNameMapping,
    ) -> Result<Self, SchemaPlanError> {
        let before_names = collect_unique_column_names(
            before_column_names,
            column_name_mapping,
            SchemaEndpoint::Before,
        )?;
        let after_names = collect_unique_column_names(
            after_column_names,
            column_name_mapping,
            SchemaEndpoint::After,
        )?;

        Ok(Self {
            occupied_destination_names: before_names.keys().cloned().collect(),
            reserved_destination_names: before_names
                .keys()
                .chain(after_names.keys())
                .cloned()
                .collect(),
        })
    }
}

/// A pending logical rename tracked by ordinal identity.
#[derive(Debug)]
struct PendingRename {
    /// The state immediately before the pending rename.
    before_column_schema: ColumnSchema,
    /// The final name from the after endpoint.
    after_name: String,
}

/// Maps and orders a validated diff into destination-executable phases.
struct SchemaOperationPlanner {
    /// Operations accumulated in execution order.
    operations: Vec<SchemaOperation>,
    /// Names occupied at the current point in the operation sequence.
    occupied_destination_names: HashSet<String>,
    /// Endpoint and generated names unavailable for temporary renames.
    reserved_destination_names: HashSet<String>,
    /// Destination rules used to map exact diff names into physical names.
    column_name_mapping: ColumnNameMapping,
}

impl SchemaOperationPlanner {
    /// Creates a planner from already validated endpoint namespaces.
    fn new(namespaces: SchemaPlanNamespaces, column_name_mapping: ColumnNameMapping) -> Self {
        Self {
            operations: Vec::new(),
            occupied_destination_names: namespaces.occupied_destination_names,
            reserved_destination_names: namespaces.reserved_destination_names,
            column_name_mapping,
        }
    }

    /// Maps operations while building the four required physical phases.
    fn plan(mut self, diff: &SchemaDiff) -> Result<Vec<SchemaOperation>, SchemaPlanError> {
        self.plan_drops(&diff.dropped_columns);
        self.plan_renames(&diff.altered_columns)?;
        self.plan_additions(&diff.added_columns);
        self.plan_alterations(&diff.altered_columns);

        Ok(self.operations)
    }

    /// Phase 1: emits drops and frees every reusable before-name.
    fn plan_drops(&mut self, dropped_columns: &[ColumnRemoval]) {
        for change in dropped_columns {
            let before_column_schema =
                self.column_name_mapping.map_column_schema(&change.before_column_schema);
            self.occupied_destination_names.remove(&before_column_schema.name);
            self.operations
                .push(SchemaOperation::DropColumn { before_column_schema, reason: change.reason });
        }
    }

    /// Phase 2: emits rename chains and breaks each cycle once.
    fn plan_renames(
        &mut self,
        altered_columns: &[ColumnMetadataChange],
    ) -> Result<(), SchemaPlanError> {
        // Pending work is keyed by ordinal identity. The ordered map makes
        // cycle-root selection deterministic.
        let mut pending_renames = BTreeMap::new();

        // This reverse lookup identifies the rename unblocked when another
        // rename releases its after-name. Validated after-names are unique.
        let mut waiting_ordinal_by_after_name = HashMap::new();
        for change in altered_columns {
            if !change.name_changed()
                || self.column_name_mapping.equivalent(
                    &change.before_column_schema().name,
                    &change.after_column_schema().name,
                )
            {
                continue;
            }

            let ordinal_position = change.before_column_schema().ordinal_position;
            let before_column_schema =
                self.column_name_mapping.map_column_schema(change.before_column_schema());
            let after_name = self.column_name_mapping.map_name(&change.after_column_schema().name);
            waiting_ordinal_by_after_name.insert(after_name.clone(), ordinal_position);
            pending_renames
                .insert(ordinal_position, PendingRename { before_column_schema, after_name });
        }

        // Free after-names form the initial ready frontier. Ordinal ordering
        // keeps independent rename components deterministic.
        let mut ready_renames: BTreeSet<i32> = pending_renames
            .iter()
            .filter_map(|(&ordinal_position, rename)| {
                (!self.occupied_destination_names.contains(&rename.after_name))
                    .then_some(ordinal_position)
            })
            .collect();
        let mut temporary_name_sequence = 0_u64;

        while !pending_renames.is_empty() {
            if let Some(ordinal_position) = ready_renames.pop_first() {
                let Some(rename) = pending_renames.remove(&ordinal_position) else {
                    return Err(SchemaPlanError::ReadyRenameNotPending { ordinal_position });
                };

                // Consume the free after-name, release the before-name, and
                // wake the rename waiting for that released name.
                let before_name = rename.before_column_schema.name.clone();
                self.occupied_destination_names.remove(&before_name);
                self.occupied_destination_names.insert(rename.after_name.clone());
                if let Some(waiting_ordinal) = waiting_ordinal_by_after_name.get(&before_name)
                    && pending_renames.contains_key(waiting_ordinal)
                {
                    ready_renames.insert(*waiting_ordinal);
                }

                let before_column_schema = rename.before_column_schema;
                let mut after_column_schema = before_column_schema.clone();
                after_column_schema.name = rename.after_name;
                self.push_alteration(
                    before_column_schema,
                    after_column_schema,
                    ColumnAlterationKind::Rename,
                );
                continue;
            }

            // With no free after-name, every valid remaining component is a
            // cycle. Break the smallest-ordinal component with one reserved
            // temporary name; ordinary ready processing then unwinds the cycle.
            let Some((&ordinal_position, rename)) = pending_renames.first_key_value() else {
                break;
            };
            if !pending_renames
                .values()
                .any(|pending_rename| pending_rename.before_column_schema.name == rename.after_name)
            {
                return Err(SchemaPlanError::BlockedRenameAfterName {
                    before_column_name: rename.before_column_schema.name.clone(),
                    after_column_name: rename.after_name.clone(),
                });
            }

            let temporary_name = loop {
                let candidate = format!(
                    "{DDL_TEMPORARY_COLUMN_PREFIX}{ordinal_position}_{temporary_name_sequence}"
                );
                temporary_name_sequence += 1;
                if self.reserved_destination_names.insert(candidate.clone()) {
                    break candidate;
                }
            };

            let before_column_schema = rename.before_column_schema.clone();
            let mut temporary_column_schema = before_column_schema.clone();
            temporary_column_schema.name = temporary_name.clone();
            let after_name = rename.after_name.clone();
            let before_destination_name = before_column_schema.name.clone();
            self.occupied_destination_names.remove(&before_destination_name);
            self.occupied_destination_names.insert(temporary_name.clone());
            if let Some(waiting_ordinal) =
                waiting_ordinal_by_after_name.get(&before_destination_name)
            {
                ready_renames.insert(*waiting_ordinal);
            }
            self.push_alteration(
                before_column_schema,
                temporary_column_schema.clone(),
                ColumnAlterationKind::Rename,
            );
            pending_renames.insert(
                ordinal_position,
                PendingRename { before_column_schema: temporary_column_schema, after_name },
            );
        }

        Ok(())
    }

    /// Phase 3: emits additions with their final schema and captured add-time
    /// values for destinations to interpret according to their capabilities.
    fn plan_additions(&mut self, added_columns: &[ColumnAddition]) {
        for change in added_columns {
            self.operations.push(SchemaOperation::AddColumn {
                after_column_schema: self
                    .column_name_mapping
                    .map_column_schema(&change.after_column_schema),
                reason: change.reason,
            });
        }
    }

    /// Phase 4: emits metadata changes against after endpoint names.
    fn plan_alterations(&mut self, altered_columns: &[ColumnMetadataChange]) {
        for change in altered_columns {
            let mut before_column_schema = self.column_schema_after_renames(change);
            let endpoint_after_column_schema =
                self.column_name_mapping.map_column_schema(change.after_column_schema());

            if change.data_type_changed() {
                let mut after_column_schema = before_column_schema.clone();
                after_column_schema.typ.clone_from(&endpoint_after_column_schema.typ);
                after_column_schema.modifier = endpoint_after_column_schema.modifier;
                self.push_alteration(
                    before_column_schema.clone(),
                    after_column_schema.clone(),
                    ColumnAlterationKind::Type,
                );
                before_column_schema = after_column_schema;
            }

            if change.nullability_changed() {
                let mut after_column_schema = before_column_schema.clone();
                after_column_schema.nullable = endpoint_after_column_schema.nullable;
                self.push_alteration(
                    before_column_schema.clone(),
                    after_column_schema.clone(),
                    ColumnAlterationKind::Nullability,
                );
                before_column_schema = after_column_schema;
            }

            if change.default_changed() {
                let mut after_column_schema = before_column_schema.clone();
                after_column_schema
                    .default_expression
                    .clone_from(&endpoint_after_column_schema.default_expression);
                self.push_alteration(
                    before_column_schema,
                    after_column_schema,
                    ColumnAlterationKind::Default,
                );
            }
        }
    }

    /// Returns the expected column state after the rename phase.
    fn column_schema_after_renames(&self, change: &ColumnMetadataChange) -> ColumnSchema {
        let mut column_schema =
            self.column_name_mapping.map_column_schema(change.before_column_schema());
        column_schema.name = self.column_name_mapping.map_name(&change.after_column_schema().name);
        column_schema
    }

    /// Emits one operation-local alteration.
    fn push_alteration(
        &mut self,
        before_column_schema: ColumnSchema,
        after_column_schema: ColumnSchema,
        kind: ColumnAlterationKind,
    ) {
        let alteration = ColumnAlteration::new(before_column_schema, after_column_schema, kind);
        self.operations.push(SchemaOperation::AlterColumn { alteration });
    }
}

#[cfg(test)]
#[path = "schema_test.rs"]
mod tests;
