//! Shared Postgres schema identifiers and table schema metadata.

use std::{
    fmt,
    hash::{Hash, Hasher},
    str::FromStr,
};

use pg_escape::quote_identifier;
use thiserror::Error;
use tokio_postgres::types::{FromSql, PgLsn, ToSql, Type};

/// Errors that can occur during schema operations.
#[derive(Debug, Error)]
pub enum SchemaError {
    /// Columns were received during replication that do not exist in the stored
    /// table schema.
    #[error("Received columns during replication that are not in the stored table schema: {0:?}")]
    UnknownReplicatedColumns(Vec<String>),

    /// A snapshot ID string could not be converted to the [`SnapshotId`] type.
    #[error("Invalid snapshot id '{0}'")]
    InvalidSnapshotId(String),
}

/// An object identifier in Postgres.
type Oid = u32;

/// Snapshot identifier for schema versioning.
///
/// ETL's non-streaming logical-decoding session delivers whole transactions in
/// commit order, which can differ from the WAL positions of messages written
/// inside those transactions. For example, if one transaction writes DDL
/// messages `M1` and `M2`, a second transaction later writes `M3`, and the
/// second transaction commits first, delivery order is `M3`, `M1`, `M2` even
/// though message-LSN order is `M1`, `M2`, `M3`. The commit LSN therefore
/// orders transactions containing schema changes, while the message LSN orders
/// multiple schema changes within one transaction.
///
/// The commit LSN also prevents an uncommitted schema message from becoming
/// visible too early. A message at `M` may be below a durable checkpoint `P`
/// while its transaction remains open and eventually commits at `C >= P`.
/// Ordering only by `M` would incorrectly select that schema at `P`. Ordering
/// by `(C, M)` and using [`SnapshotId::before_lsn`] for the exclusive restart
/// boundary keeps that transaction's schemas out until they are replayed.
///
/// The `0:0` value represents the initial table-copy schema, which has no
/// schema-message commit position. It remains eligible even at a zero replay
/// frontier.
///
/// The string representation encodes both LSNs as decimal `u64` values
/// separated by a colon.
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
pub struct SnapshotId {
    /// Start of the COMMIT WAL record that orders this schema's transaction.
    commit_lsn: PgLsn,
    /// Message LSN that orders schemas sharing the same commit LSN.
    message_lsn: PgLsn,
}

impl SnapshotId {
    /// Returns the initial snapshot ID (`0:0`) for the first schema version.
    pub fn initial() -> Self {
        Self::new(PgLsn::from(0), PgLsn::from(0))
    }

    /// Returns the maximum possible snapshot ID.
    pub fn max() -> Self {
        Self::new(PgLsn::from(u64::MAX), PgLsn::from(u64::MAX))
    }

    /// Creates a schema snapshot identifier from its commit and message LSNs.
    pub fn new(commit_lsn: PgLsn, message_lsn: PgLsn) -> Self {
        Self { commit_lsn, message_lsn }
    }

    /// Returns an inclusive snapshot upper bound for a commit LSN.
    ///
    /// Every schema committed at or before `lsn` sorts at or below this value,
    /// including every schema message sharing that commit LSN. For exclusive
    /// replication progress, use [`SnapshotId::before_lsn`] instead.
    pub fn at_lsn(lsn: PgLsn) -> Self {
        Self::new(lsn, PgLsn::from(u64::MAX))
    }

    /// Returns a snapshot upper bound strictly before an exclusive WAL
    /// frontier.
    ///
    /// A transaction whose commit record starts at `lsn` is still replayed when
    /// replication resumes there. Exclude all its schema messages, even when
    /// they were persisted by an earlier attempt. This conversion applies to
    /// schema lookup and retention, not to the replication start LSN itself.
    /// A zero frontier retains only the initial schema sentinel.
    pub fn before_lsn(lsn: PgLsn) -> Self {
        match u64::from(lsn).checked_sub(1) {
            Some(previous_lsn) => Self::at_lsn(PgLsn::from(previous_lsn)),
            None => Self::initial(),
        }
    }

    /// Returns the start of the schema transaction's COMMIT WAL record.
    pub fn commit_lsn(self) -> PgLsn {
        self.commit_lsn
    }

    /// Returns the logical-message LSN that distinguishes schemas sharing the
    /// same commit LSN.
    pub fn message_lsn(self) -> PgLsn {
        self.message_lsn
    }
}

impl Hash for SnapshotId {
    fn hash<H: Hasher>(&self, state: &mut H) {
        u64::from(self.commit_lsn).hash(state);
        u64::from(self.message_lsn).hash(state);
    }
}

impl FromStr for SnapshotId {
    type Err = SchemaError;

    /// Parses a snapshot identifier from its string representation.
    ///
    /// Values contain two decimal `u64` components separated by a colon.
    /// Startup migrations convert every message-LSN-only `pg_lsn` value before
    /// stores load it, so this parser intentionally accepts only the composite
    /// representation.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let Some((commit_lsn, message_lsn)) = s.split_once(':') else {
            return Err(SchemaError::InvalidSnapshotId(s.to_owned()));
        };
        if message_lsn.contains(':') {
            return Err(SchemaError::InvalidSnapshotId(s.to_owned()));
        }

        let commit_lsn = commit_lsn
            .parse::<u64>()
            .map(PgLsn::from)
            .map_err(|_| SchemaError::InvalidSnapshotId(s.to_owned()))?;
        let message_lsn = message_lsn
            .parse::<u64>()
            .map(PgLsn::from)
            .map_err(|_| SchemaError::InvalidSnapshotId(s.to_owned()))?;

        Ok(Self::new(commit_lsn, message_lsn))
    }
}

impl fmt::Display for SnapshotId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", u64::from(self.commit_lsn), u64::from(self.message_lsn))
    }
}

#[cfg(test)]
#[path = "schema_snapshot_id_test.rs"]
mod snapshot_id_tests;

/// A fully qualified Postgres table name consisting of a schema and table name.
///
/// This type represents a table identifier in Postgres, which requires both a
/// schema name and a table name. It provides methods for formatting the name in
/// different contexts.
#[derive(Debug, Clone, Eq, PartialEq, PartialOrd, Ord)]
pub struct TableName {
    /// The schema name containing the table
    pub schema: String,
    /// The name of the table within the schema
    pub name: String,
}

impl TableName {
    /// Creates a fully qualified table name from schema and table components.
    pub fn new(schema: String, name: String) -> TableName {
        Self { schema, name }
    }

    /// Returns the table name as a properly quoted Postgres identifier.
    ///
    /// This method ensures the schema and table names are properly escaped
    /// according to Postgres identifier quoting rules.
    pub fn as_quoted_identifier(&self) -> String {
        let quoted_schema = quote_identifier(&self.schema);
        let quoted_name = quote_identifier(&self.name);

        format!("{quoted_schema}.{quoted_name}")
    }

    /// Returns the statement that sets `REPLICA IDENTITY FULL` on this table.
    ///
    /// The statement is shown to users as remediation, so it must run as
    /// written. PostgreSQL does not cascade it from a partitioned table to its
    /// partitions.
    pub fn replica_identity_full_sql(&self) -> String {
        format!("alter table {} replica identity full;", self.as_quoted_identifier())
    }
}

impl fmt::Display for TableName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_fmt(format_args!("{0}.{1}", self.schema, self.name))
    }
}

/// A type alias for Postgres type modifiers.
///
/// Type modifiers in Postgres are used to specify additional type-specific
/// attributes, such as length for varchar or precision for numeric types.
type TypeModifier = i32;

/// The size of the varlena header that Postgres adds to stored type modifiers.
///
/// Postgres encodes type-specific parameters into `atttypmod` with a `VARHDRSZ`
/// offset so that `-1` (no modifier) never collides with a valid encoded value.
///
/// Postgres reference: `src/include/c.h`.
const VARHDRSZ: i32 = 4;

/// Decoded precision and scale from a Postgres `NUMERIC(p, s)` type modifier.
///
/// Postgres encodes the modifier as `((p << 16) | (s & 0x7ff)) + VARHDRSZ`, so
/// the scale is an 11-bit two's-complement field. Modifiers below `VARHDRSZ`
/// (in practice `-1`) mark unconstrained `NUMERIC` columns and produce `None`
/// from [`numeric_modifiers`].
///
/// `p` (precision) ranges from 1 to 1000 and `s` (scale) ranges from -1000 to
/// 1000. Negative scales are permitted since Postgres 15.
///
/// Postgres reference: `src/backend/utils/adt/numeric.c`.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct NumericModifiers {
    /// The total number of significant digits (1..=1000).
    pub p: i16,
    /// The number of digits to the right of the decimal point (-1000..=1000).
    pub s: i16,
}

/// Decodes a Postgres `atttypmod` value for a `NUMERIC` column into its
/// precision and scale components.
///
/// Returns `None` when `modifier` is below `VARHDRSZ`, which Postgres uses for
/// unconstrained `NUMERIC` columns that have no explicit precision or scale.
///
/// Postgres reference: `src/backend/utils/adt/numeric.c`,
/// `is_valid_numeric_typmod`, `numeric_typmod_precision` and
/// `numeric_typmod_scale`.
pub fn numeric_modifiers(modifier: TypeModifier) -> Option<NumericModifiers> {
    if modifier < VARHDRSZ {
        return None;
    }

    let tmp = modifier - VARHDRSZ;
    let p = ((tmp >> 16) & 0xffff) as i16;
    // The scale occupies only the low 11 bits; flipping and subtracting the
    // sign bit sign-extends it, exactly like `numeric_typmod_scale`.
    let s = (((tmp & 0x7ff) ^ 1024) - 1024) as i16;

    Some(NumericModifiers { p, s })
}

/// Represents the schema of a single column in a Postgres table.
///
/// This type contains all metadata about a column including its name, data
/// type, type modifier, ordinal position, primary key information, nullability,
/// default expression, and captured missing-row value.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct ColumnSchema {
    /// The name of the column.
    pub name: String,
    /// The Postgres data type of the column.
    pub typ: Type,
    /// Type-specific modifier value (e.g., length for varchar).
    pub modifier: TypeModifier,
    /// The PostgreSQL attribute number (`pg_attribute.attnum`) in DDL-aware
    /// schemas. Stable across renames; dropped columns leave gaps and their
    /// numbers are not reused within the same table. This is not an index
    /// into a row. Legacy snapshots migrated from positional metadata
    /// instead retain their original 1-based column order.
    pub ordinal_position: i32,
    /// The 1-based ordinal position of this column in the primary key, or None
    /// if not a primary key.
    pub primary_key_ordinal_position: Option<i32>,
    /// Whether the column can contain NULL values.
    pub nullable: bool,
    /// The current source expression used when future inserts omit this column.
    pub default_expression: Option<String>,
    /// The captured SQL literal used for rows missing this physical column.
    ///
    /// Destinations with add-time default semantics use this for existing rows
    /// when adding a physical column. `None` falls back to
    /// [`Self::default_expression`], including legacy metadata, matching
    /// expressions, and columns without a stored fast-add value.
    /// Publication-only additions do not backfill this value. This is not a
    /// history of values materialized by heap rewrites or volatile
    /// defaults.
    pub missing_value_expression: Option<String>,
}

impl ColumnSchema {
    /// Creates a new [`ColumnSchema`] without optional metadata.
    pub fn new(
        name: String,
        typ: Type,
        modifier: TypeModifier,
        ordinal_position: i32,
        nullable: bool,
    ) -> ColumnSchema {
        Self {
            name,
            typ,
            modifier,
            ordinal_position,
            primary_key_ordinal_position: None,
            nullable,
            default_expression: None,
            missing_value_expression: None,
        }
    }

    /// Creates a new [`ColumnSchemaBuilder`].
    pub fn builder(name: String, typ: Type, ordinal_position: i32) -> ColumnSchemaBuilder {
        ColumnSchemaBuilder::new(name, typ, ordinal_position)
    }

    /// Sets the primary key ordinal position for this column.
    pub fn with_primary_key(mut self, ordinal_position: i32) -> Self {
        self.primary_key_ordinal_position = Some(ordinal_position);
        self
    }

    /// Sets the optional primary key ordinal position for this column.
    pub fn with_primary_key_ordinal_position(mut self, ordinal_position: Option<i32>) -> Self {
        self.primary_key_ordinal_position = ordinal_position;
        self
    }

    /// Sets the source default expression for this column.
    pub fn with_default_expression(mut self, default_expression: String) -> Self {
        self.default_expression = Some(default_expression);
        self
    }

    /// Sets the optional source default expression for this column.
    pub fn with_default_expression_option(mut self, default_expression: Option<String>) -> Self {
        self.default_expression = default_expression;
        self
    }

    /// Sets the captured literal for a physically missing column value.
    pub fn with_missing_value_expression(mut self, expression: Option<String>) -> Self {
        self.missing_value_expression = expression;
        self
    }

    /// Returns the default used to populate existing rows on a physical column
    /// addition in destinations that support that behavior.
    ///
    /// A captured fast-add value takes precedence; otherwise the current
    /// default applies, including legacy schemas and matching expressions.
    /// Publication-only additions must not use this value to backfill
    /// historical rows.
    pub fn initial_default_expression(&self) -> Option<&str> {
        self.missing_value_expression.as_deref().or(self.default_expression.as_deref())
    }

    /// Returns whether this column is part of the table's primary key.
    pub fn primary_key(&self) -> bool {
        self.primary_key_ordinal_position.is_some()
    }
}

/// Builds a [`ColumnSchema`] with named optional settings.
#[derive(Debug, Clone)]
pub struct ColumnSchemaBuilder {
    name: String,
    typ: Type,
    modifier: TypeModifier,
    ordinal_position: i32,
    primary_key_ordinal_position: Option<i32>,
    nullable: bool,
    default_expression: Option<String>,
}

impl ColumnSchemaBuilder {
    /// Creates a new [`ColumnSchemaBuilder`] for a column.
    fn new(name: String, typ: Type, ordinal_position: i32) -> Self {
        Self {
            name,
            typ,
            modifier: -1,
            ordinal_position,
            primary_key_ordinal_position: None,
            nullable: true,
            default_expression: None,
        }
    }

    /// Sets the column type modifier.
    pub fn type_modifier(mut self, modifier: TypeModifier) -> Self {
        self.modifier = modifier;
        self
    }

    /// Sets the primary key ordinal position for this column.
    pub fn primary_key(mut self, ordinal_position: i32) -> Self {
        self.primary_key_ordinal_position = Some(ordinal_position);
        self
    }

    /// Sets the optional primary key ordinal position for this column.
    pub fn primary_key_ordinal_position(mut self, ordinal_position: Option<i32>) -> Self {
        self.primary_key_ordinal_position = ordinal_position;
        self
    }

    /// Marks the column as nullable or not nullable.
    pub fn nullable(mut self, nullable: bool) -> Self {
        self.nullable = nullable;
        self
    }

    /// Marks the column as not nullable.
    pub fn not_null(mut self) -> Self {
        self.nullable = false;
        self
    }

    /// Sets the source default expression for this column.
    pub fn default_expression(mut self, default_expression: String) -> Self {
        self.default_expression = Some(default_expression);
        self
    }

    /// Sets the optional source default expression for this column.
    pub fn default_expression_option(mut self, default_expression: Option<String>) -> Self {
        self.default_expression = default_expression;
        self
    }

    /// Builds the [`ColumnSchema`].
    pub fn build(self) -> ColumnSchema {
        ColumnSchema {
            name: self.name,
            typ: self.typ,
            modifier: self.modifier,
            ordinal_position: self.ordinal_position,
            primary_key_ordinal_position: self.primary_key_ordinal_position,
            nullable: self.nullable,
            default_expression: self.default_expression,
            missing_value_expression: None,
        }
    }
}

/// A type-safe wrapper for Postgres table OIDs.
///
/// Table OIDs are unique identifiers assigned to tables in Postgres.
///
/// This newtype provides type safety by preventing accidental use of raw
/// Postgres OID values where a table identifier is expected.
#[derive(Debug, Clone, Copy, Eq, PartialEq, PartialOrd, Ord, Hash)]
pub struct TableId(pub Oid);

impl TableId {
    /// Creates a new [`TableId`] from a Postgres OID.
    pub fn new(oid: Oid) -> Self {
        Self(oid)
    }

    /// Returns the underlying Postgres OID value.
    pub fn into_inner(self) -> Oid {
        self.0
    }
}

impl From<Oid> for TableId {
    fn from(oid: Oid) -> Self {
        Self(oid)
    }
}

impl From<TableId> for Oid {
    fn from(table_id: TableId) -> Self {
        table_id.0
    }
}

impl fmt::Display for TableId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for TableId {
    type Err = <Oid as FromStr>::Err;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse::<Oid>().map(TableId::new)
    }
}

impl<'a> FromSql<'a> for TableId {
    fn from_sql(
        ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(TableId::new(Oid::from_sql(ty, raw)?))
    }

    fn accepts(ty: &Type) -> bool {
        <Oid as FromSql>::accepts(ty)
    }
}

impl ToSql for TableId {
    fn to_sql(
        &self,
        ty: &Type,
        w: &mut bytes::BytesMut,
    ) -> Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Sync + Send>>
    where
        Self: Sized,
    {
        self.0.to_sql(ty, w)
    }

    fn accepts(ty: &Type) -> bool
    where
        Self: Sized,
    {
        <Oid as ToSql>::accepts(ty)
    }

    tokio_postgres::types::to_sql_checked!();
}

/// Represents the complete schema of a Postgres table.
///
/// This type contains all metadata about a table including its name, OID, the
/// schemas of all its columns, and a snapshot identifier for versioning.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct TableSchema {
    /// The Postgres OID of the table.
    pub id: TableId,
    /// The fully qualified name of the table.
    pub name: TableName,
    /// The schemas of all columns in the table.
    pub column_schemas: Vec<ColumnSchema>,
    /// Whether the source primary-key constraint is `DEFERRABLE`.
    ///
    /// A deferrable key may hold duplicate values until its constraint check
    /// runs at the end of a statement or transaction, so a row change can move
    /// a row into a key before the key's previous row moves out.
    pub primary_key_deferrable: bool,
    /// The identifier for this stored source schema version.
    ///
    /// The commit LSN orders transactions, and the message LSN orders schema
    /// changes within each transaction.
    pub snapshot_id: SnapshotId,
}

impl TableSchema {
    /// Creates a new [`TableSchema`] with the initial snapshot ID (`0:0`).
    pub fn new(id: TableId, name: TableName, column_schemas: Vec<ColumnSchema>) -> Self {
        Self::with_snapshot_id(id, name, column_schemas, SnapshotId::initial())
    }

    /// Creates a new [`TableSchema`] with a specific snapshot ID.
    pub fn with_snapshot_id(
        id: TableId,
        name: TableName,
        column_schemas: Vec<ColumnSchema>,
        snapshot_id: SnapshotId,
    ) -> Self {
        Self { id, name, column_schemas, primary_key_deferrable: false, snapshot_id }
    }

    /// Sets whether the source primary-key constraint is `DEFERRABLE`.
    pub fn with_primary_key_deferrable(mut self, primary_key_deferrable: bool) -> Self {
        self.primary_key_deferrable = primary_key_deferrable;
        self
    }

    /// Adds a new column schema to this [`TableSchema`].
    pub fn add_column_schema(&mut self, column_schema: ColumnSchema) {
        self.column_schemas.push(column_schema);
    }

    /// Returns whether the table has any primary key columns.
    ///
    /// This method checks if any column in the table is marked as part of the
    /// primary key.
    pub fn has_primary_keys(&self) -> bool {
        self.column_schemas.iter().any(ColumnSchema::primary_key)
    }
}

#[cfg(test)]
#[path = "schema_test.rs"]
mod tests;
