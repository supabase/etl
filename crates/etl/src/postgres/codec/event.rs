use core::str;
use std::{
    collections::{HashMap, HashSet},
    fmt,
    str::FromStr,
    sync::Arc,
};

use etl_postgres::{
    default_expression::{DomainBaseType, replicated_column_default},
    type_utils::convert_type_oid_to_type,
};
use postgres_replication::protocol;
use serde::Deserialize;
use tokio_postgres::types::{PgLsn, Type};
use tracing::warn;

use crate::{
    bail,
    data::{Cell, OldTableRow, PartialTableRow, TableRow, UpdatedTableRow},
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
    event::{BeginEvent, CommitEvent, DeleteEvent, InsertEvent, TruncateEvent, UpdateEvent},
    postgres::codec::text::parse_cell_from_postgres_text,
    schema::{
        ColumnSchema, IdentityMask, ReplicatedTableSchema, ReplicationMask, SnapshotId, TableId,
        TableName, TableSchema,
    },
};

/// The prefix used for DDL schema change messages emitted by the
/// `etl.emit_schema_change_messages` event trigger. Messages with this prefix
/// contain JSON-encoded schema information.
pub(crate) const DDL_MESSAGE_PREFIX: &str = "supabase_etl_ddl";

/// Represents a schema change message emitted by Postgres event trigger.
///
/// This message is emitted when supported table or publication commands affect
/// tables that are part of a publication.
///
/// Unknown fields are ignored on purpose so the SQL payload can grow richer
/// without forcing a synchronized rollout of every consumer.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct SchemaChangeMessage {
    /// The command tag from `pg_event_trigger_ddl_commands().command_tag`.
    pub(crate) command_tag: String,
    /// The publication changed by an `ALTER PUBLICATION` command.
    ///
    /// This is absent for table DDL and payloads emitted before publication
    /// schema change messages were introduced. Publication DDL without this
    /// field is rejected by [`SchemaChangeMessage::applies_to_publication`].
    pub(crate) publication_name: Option<String>,
    /// The schema name from `pg_namespace.nspname`.
    pub(crate) nspname: String,
    /// The table name from `pg_class.relname`.
    pub(crate) relname: String,
    /// The table OID from `pg_class.oid`.
    pub(crate) oid: u32,
    /// The identity metadata emitted by Postgres for this table snapshot.
    pub(crate) identity: IdentityMessage,
    /// The columns of the table after the schema change.
    pub(crate) columns: Vec<ColumnSchemaMessage>,
}

impl SchemaChangeMessage {
    /// Returns the table identifier as [`TableId`].
    pub(crate) fn table_id(&self) -> TableId {
        TableId::new(self.oid)
    }

    /// Returns whether this message applies to `publication_name`.
    ///
    /// Table DDL is global to every publication containing the table.
    /// Publication DDL without an explicit publication is rejected so it cannot
    /// mutate another pipeline's schema state.
    pub(crate) fn applies_to_publication(&self, publication_name: &str) -> bool {
        if self.command_tag == "ALTER PUBLICATION" {
            return self.publication_name.as_deref() == Some(publication_name);
        }

        true
    }

    /// Converts a [`SchemaChangeMessage`] to a [`TableSchema`] with a specific
    /// snapshot ID.
    ///
    /// This is used to update the stored table schema when a DDL change is
    /// detected. The snapshot ID identifies both the transaction's COMMIT
    /// record start and the logical DDL message LSN within that transaction.
    pub(crate) fn into_table_schema(self, snapshot_id: SnapshotId) -> TableSchema {
        build_table_schema(
            self.table_id(),
            TableName::new(self.nspname, self.relname),
            self.columns,
            self.identity.primary_key_attnums,
            self.identity.primary_key_condeferrable,
            snapshot_id,
        )
    }
}

impl FromStr for SchemaChangeMessage {
    type Err = EtlError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        serde_json::from_str(s).map_err(|error| {
            etl_error!(
                ErrorKind::ConversionError,
                "Failed to parse schema change message",
                source: error
            )
        })
    }
}

/// Returns the durable schema snapshot identifier for a logical message.
///
/// The commit LSN orders transactions because they are decoded in commit
/// order. The message LSN cannot provide that order across
/// overlapping transactions, but it does preserve the order of multiple DDL
/// messages delivered within the same commit.
pub(crate) fn schema_snapshot_id_from_message(
    commit_lsn: PgLsn,
    message: &protocol::MessageBody,
) -> SnapshotId {
    SnapshotId::new(commit_lsn, PgLsn::from(message.message_lsn()))
}

/// Source identity fields, including the legacy explicit-index representation.
#[derive(Deserialize)]
struct IdentityMessagePayload {
    /// The source primary-key columns.
    primary_key_attnums: Vec<i32>,
    /// Whether the source primary key is deferrable.
    #[serde(default)]
    primary_key_condeferrable: bool,
    /// The source replica-identity mode.
    relreplident: String,
    /// The resolved table-local replication index keys, when supplied.
    replica_identity_attnums: Option<Vec<i32>>,
    /// Explicit-index keys supplied by older source helpers.
    replica_identity_index_attnums: Option<Vec<i32>>,
}

/// The identity metadata emitted by Postgres.
#[derive(Debug, Clone, Deserialize)]
#[serde(try_from = "IdentityMessagePayload")]
pub struct IdentityMessage {
    /// The primary key columns in key order, expressed as `pg_attribute.attnum`
    /// values.
    pub(crate) primary_key_attnums: Vec<i32>,
    /// Whether the primary-key constraint is `DEFERRABLE`, from
    /// `pg_constraint.condeferrable`.
    ///
    /// Payloads emitted before the source helper reported it omit the field;
    /// they are read as not deferrable.
    pub(crate) primary_key_condeferrable: bool,
    /// The replica-identity mode from `pg_class.relreplident`.
    pub(crate) relreplident: String,
    /// The table-local replication index keys, expressed as
    /// `pg_attribute.attnum` values in index-key order.
    ///
    /// Both default and explicit-index identity use these resolved keys.
    /// Older payloads are normalized during deserialization.
    pub(crate) replica_identity_attnums: Vec<i32>,
}

impl IdentityMessage {
    /// Builds the runtime identity mask for a replicated table schema.
    ///
    /// The returned mask is expressed in full table-schema width so it can be
    /// combined with the replication mask held by [`ReplicatedTableSchema`].
    ///
    /// ETL stores runtime identity over replicated columns, matching relation
    /// messages where PostgreSQL can only flag columns present in the relation
    /// payload. PostgreSQL should reject update/delete publications whose
    /// column lists do not cover the source identity; insert-only publications
    /// do not use identity data.
    ///
    /// `REPLICA IDENTITY FULL` uses every replicated column as the runtime row
    /// identity. `DEFAULT` uses the table-local non-deferrable primary index,
    /// `USING INDEX` uses the eligible configured replica-identity index, and
    /// `NOTHING` produces an empty identity mask, each intersected with the
    /// replication mask. Both index-based modes exclude non-immediate indexes,
    /// including an explicit identity index later attached to a deferrable
    /// unique constraint.
    pub(crate) fn build_identity_mask(
        &self,
        table_schema: &TableSchema,
        replication_mask: &ReplicationMask,
    ) -> EtlResult<IdentityMask> {
        match self.relreplident.as_str() {
            "f" => Ok(IdentityMask::from_bytes(replication_mask.as_slice().to_vec())),
            "d" | "i" => Ok(Self::build_identity_mask_from_attnums(
                table_schema,
                replication_mask,
                &self.replica_identity_attnums,
            )),
            "n" => Ok(IdentityMask::from_bytes(vec![0; table_schema.column_schemas.len()])),
            relreplident => {
                bail!(
                    ErrorKind::ConversionError,
                    "Invalid replica identity metadata",
                    format!(
                        "Unsupported replica identity mode '{}' for table '{}'",
                        relreplident, table_schema.name
                    )
                );
            }
        }
    }

    /// Builds an identity mask from ordered attribute numbers.
    ///
    /// Initial schema metadata describes the source table identity, which can
    /// include columns omitted by an insert-only publication column list.
    /// Filter through the replication mask so initial copy matches streaming
    /// relation-message semantics.
    fn build_identity_mask_from_attnums(
        table_schema: &TableSchema,
        replication_mask: &ReplicationMask,
        attnums: &[i32],
    ) -> IdentityMask {
        let attnums: HashSet<i32> = attnums.iter().copied().collect();

        IdentityMask::from_bytes(
            table_schema
                .column_schemas
                .iter()
                .zip(replication_mask.as_slice().iter())
                .map(|(column_schema, &replicated)| {
                    u8::from(replicated == 1 && attnums.contains(&column_schema.ordinal_position))
                })
                .collect(),
        )
    }
}

impl TryFrom<IdentityMessagePayload> for IdentityMessage {
    type Error = &'static str;

    fn try_from(payload: IdentityMessagePayload) -> Result<Self, Self::Error> {
        // Resolve legacy payloads once so mask construction only uses protocol
        // keys. An explicit empty set is authoritative, not missing metadata.
        let replica_identity_attnums = match payload.replica_identity_attnums {
            Some(attnums) => attnums,
            None => match payload.relreplident.as_str() {
                "d" if !payload.primary_key_condeferrable => payload.primary_key_attnums.clone(),
                "i" => payload
                    .replica_identity_index_attnums
                    .ok_or("Missing replica identity index columns")?,
                _ => Vec::new(),
            },
        };

        if replica_identity_attnums
            .iter()
            .any(|attnum| !i16::try_from(*attnum).is_ok_and(|attnum| attnum > 0))
        {
            return Err("Invalid replica identity column number");
        }

        Ok(Self {
            primary_key_attnums: payload.primary_key_attnums,
            primary_key_condeferrable: payload.primary_key_condeferrable,
            relreplident: payload.relreplident,
            replica_identity_attnums,
        })
    }
}

/// The column schema shape emitted by Postgres.
#[derive(Debug, Clone, Deserialize)]
pub(crate) struct ColumnSchemaMessage {
    /// The column name from `pg_attribute.attname`.
    pub(crate) attname: String,
    /// The type OID from `pg_attribute.atttypid`.
    pub(crate) atttypid: u32,
    /// The type modifier from `pg_attribute.atttypmod`.
    pub(crate) atttypmod: i32,
    /// The `format_type` output for the column type and modifier.
    pub(crate) formatted_type: String,
    /// The base type OID after resolving domains, if the payload has it.
    ///
    /// DDL messages written before the source migration that adds base types
    /// lack these fields.
    #[serde(default)]
    pub(crate) base_type_oid: Option<u32>,
    /// The type modifier of the innermost domain, if the payload has it.
    #[serde(default)]
    pub(crate) base_typmod: Option<i32>,
    /// The `format_type` output for the base type, if the payload has it.
    #[serde(default)]
    pub(crate) base_formatted_type: Option<String>,
    /// The physical column number from `pg_attribute.attnum`.
    pub(crate) attnum: i32,
    /// Whether the column is marked `NOT NULL` in `pg_attribute.attnotnull`.
    pub(crate) attnotnull: bool,
    /// The default expression from `pg_attrdef`, if one exists.
    pub(crate) default_expression: Option<String>,
    /// The captured missing-value literal, omitted by legacy payloads.
    pub(crate) missing_value_expression: Option<String>,
}

/// Builds [`ColumnSchema`] values from PostgreSQL-native schema and identity
/// snapshots.
///
/// The resulting columns are always sorted by `attnum`, preserving physical
/// table order, while `primary_key_ordinal_position` stays tied to the order of
/// `primary_key_attnums`. Defaults go through [`replicated_column_default`],
/// which drops those no destination can reproduce and rewrites domain
/// constants as the text Postgres stores.
pub(crate) fn build_column_schemas(
    mut columns: Vec<ColumnSchemaMessage>,
    primary_key_attnums: Vec<i32>,
) -> Vec<ColumnSchema> {
    let primary_key_positions: HashMap<i32, i32> = primary_key_attnums
        .into_iter()
        .enumerate()
        .map(|(index, attnum)| (attnum, (index + 1) as i32))
        .collect();

    // We sort columns by their ordinal position to keep the ordering consistent
    // within the application.
    columns.sort_by_key(|column| column.attnum);

    columns
        .into_iter()
        .map(|column| {
            let typ = convert_type_oid_to_type(column.atttypid);
            // A domain resolves to another type; other types resolve to
            // themselves and need no base.
            let base_type =
                match (column.base_type_oid, column.base_typmod, &column.base_formatted_type) {
                    (Some(oid), Some(modifier), Some(formatted_type)) if oid != column.atttypid => {
                        Some(DomainBaseType { oid, modifier, formatted_type })
                    }
                    _ => None,
                };
            let default_expression = column.default_expression.and_then(|expression| {
                let replicated = replicated_column_default(
                    column.atttypid,
                    &column.formatted_type,
                    base_type,
                    expression,
                );
                if replicated.is_none() {
                    warn!(
                        column_name = %column.attname,
                        column_type = %column.formatted_type,
                        "skipping unsupported source column default for a type replicated as text"
                    );
                }

                replicated
            });
            ColumnSchema::new(
                column.attname,
                typ,
                column.atttypmod,
                column.attnum,
                !column.attnotnull,
            )
            .with_primary_key_ordinal_position(primary_key_positions.get(&column.attnum).copied())
            .with_default_expression_option(default_expression)
            .with_missing_value_expression(column.missing_value_expression)
        })
        .collect()
}

/// Builds a [`TableSchema`] from PostgreSQL-native schema and identity
/// snapshots.
///
/// This is shared by bootstrap schema loading and DDL message handling so both
/// paths produce the exact same [`TableSchema`] representation.
pub(crate) fn build_table_schema(
    table_id: TableId,
    table_name: TableName,
    columns: Vec<ColumnSchemaMessage>,
    primary_key_attnums: Vec<i32>,
    primary_key_deferrable: bool,
    snapshot_id: SnapshotId,
) -> TableSchema {
    TableSchema::with_snapshot_id(
        table_id,
        table_name,
        build_column_schemas(columns, primary_key_attnums),
        snapshot_id,
    )
    .with_primary_key_deferrable(primary_key_deferrable)
}

/// Calculates the uncompressed value bytes in a pgoutput tuple.
///
/// Text and binary values contribute their emitted byte length. `NULL` and
/// unchanged TOAST fields contribute zero bytes. Tuple markers, value-length
/// fields, column counts, relation IDs, and replication protocol framing are
/// excluded.
pub(crate) fn calculate_tuple_bytes(tuple_data: &[protocol::TupleData]) -> u64 {
    tuple_data
        .iter()
        .map(|data| match data {
            protocol::TupleData::Null | protocol::TupleData::UnchangedToast => 0,
            protocol::TupleData::Text(bytes) | protocol::TupleData::Binary(bytes) => {
                bytes.len() as u64
            }
        })
        .sum()
}

/// Calculates the new-tuple value bytes in an insert message.
pub(crate) fn insert_message_payload_bytes(insert_body: &protocol::InsertBody) -> u64 {
    calculate_tuple_bytes(insert_body.tuple().tuple_data())
}

/// Calculates the new- and emitted old-identity-tuple value bytes in an update.
pub(crate) fn update_message_payload_bytes(update_body: &protocol::UpdateBody) -> u64 {
    let new_tuple_data = update_body.new_tuple().tuple_data();
    let mut total_bytes = calculate_tuple_bytes(new_tuple_data);

    if let Some(identity) = update_body.old_tuple().or(update_body.key_tuple()) {
        total_bytes += calculate_tuple_bytes(identity.tuple_data());
    }

    total_bytes
}

/// Calculates the emitted old-identity-tuple value bytes in a delete message.
pub(crate) fn delete_message_payload_bytes(delete_body: &protocol::DeleteBody) -> u64 {
    delete_body
        .old_tuple()
        .or(delete_body.key_tuple())
        .map(|identity| calculate_tuple_bytes(identity.tuple_data()))
        .unwrap_or_default()
}

/// Creates a [`BeginEvent`] from Postgres protocol data.
///
/// This method parses the replication protocol begin message and extracts
/// transaction metadata for use in the ETL pipeline.
pub(crate) fn parse_event_from_begin_message(
    commit_lsn: PgLsn,
    tx_ordinal: u64,
    begin_body: &protocol::BeginBody,
) -> BeginEvent {
    BeginEvent { commit_lsn, tx_ordinal, timestamp: begin_body.timestamp(), xid: begin_body.xid() }
}

/// Creates a [`CommitEvent`] from Postgres protocol data.
///
/// This method parses the replication protocol commit message and extracts
/// transaction completion metadata for use in the ETL pipeline.
pub(crate) fn parse_event_from_commit_message(
    commit_lsn: PgLsn,
    tx_ordinal: u64,
    commit_body: &protocol::CommitBody,
) -> CommitEvent {
    CommitEvent {
        commit_lsn,
        tx_ordinal,
        flags: commit_body.flags(),
        end_lsn: commit_body.end_lsn().into(),
        timestamp: commit_body.timestamp(),
    }
}

/// Returns the set of column names to replicate from a relation message.
///
/// PostgreSQL pgoutput emits relation columns by iterating the relation
/// `TupleDesc` in physical `pg_attribute.attnum` order and skipping columns
/// that are not published.
///
/// This function intentionally returns a [`HashSet`]: mask membership is built
/// by column name, and PostgreSQL requires live column names to be unique
/// within one table schema version. Relation-message order is therefore not
/// needed to decide which columns are included. The order matters later, when
/// tuple data is decoded, because tuple fields are sent in the same order as
/// the relation message. Applying the name-based masks to ETL's stored,
/// `attnum`-ordered [`TableSchema`] creates the [`ReplicatedTableSchema`] view
/// used for positional tuple decoding.
fn parse_replicated_column_names(
    relation_body: &protocol::RelationBody,
) -> EtlResult<HashSet<String>> {
    let column_names = relation_body
        .columns()
        .iter()
        .map(|column| column.name().map(str::to_owned))
        .collect::<Result<HashSet<String>, _>>()?;

    Ok(column_names)
}

/// Returns the set of relation-message key column names.
///
/// PostgreSQL exposes replica-identity mode on the relation itself and
/// key-column membership on each [`protocol::RelationBody`] column. For
/// `REPLICA IDENTITY FULL`, every relation-message column belongs to the
/// runtime old-row identity. Otherwise, the low bit of the column flags marks
/// identity membership. The column order is the same `attnum` order described
/// in [`parse_replicated_column_names`]. This returns names because
/// identity-mask membership is also name-based; tuple interpretation relies on
/// the resulting replicated schema preserving relation-message order after the
/// masks are applied.
fn parse_replica_identity_column_names(
    relation_body: &protocol::RelationBody,
) -> EtlResult<HashSet<String>> {
    let column_names = match relation_body.replica_identity() {
        protocol::ReplicaIdentity::Full => relation_body
            .columns()
            .iter()
            .map(|column| column.name().map(str::to_owned))
            .collect::<Result<HashSet<String>, _>>()?,
        _ => relation_body
            .columns()
            .iter()
            // PostgreSQL sends relation column flags as a bitmask. Bit 0 is
            // LOGICALREP_IS_REPLICA_IDENTITY, so `& 1` tests only that bit while ignoring any other
            // protocol flags that may be present.
            .filter(|column| column.flags() & 1 == 1)
            .map(|column| column.name().map(str::to_owned))
            .collect::<Result<HashSet<String>, _>>()?,
    };

    Ok(column_names)
}

/// How a relation message disagrees with the decoder built from the stored
/// table schema.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RelationSchemaMismatchKind {
    /// The relation lists a different number of columns.
    ColumnCount,
    /// A different column name sits at the same position, so values decode
    /// into the wrong column.
    NameOrder,
    /// A column type differs, but the stored type is a string type that keeps
    /// any value's text unchanged.
    TextCompatibleType,
    /// A column type differs and values may decode differently.
    Type,
    /// A column type agrees, but its modifier differs, so destination length
    /// or precision metadata is stale.
    TypeModifier,
    /// Default replica identity flags different key columns than the stored
    /// primary key, so key-based destinations would match rows on a stale key.
    PrimaryKey,
}

impl RelationSchemaMismatchKind {
    /// Returns the metric label for this kind.
    pub(crate) fn as_label(self) -> &'static str {
        match self {
            Self::ColumnCount => "column_count",
            Self::NameOrder => "name_order",
            Self::TextCompatibleType => "text_compatible_type",
            Self::Type => "type",
            Self::TypeModifier => "type_modifier",
            Self::PrimaryKey => "primary_key",
        }
    }

    /// Returns whether decoding with the stored schema would put values in
    /// the wrong columns, decode them with the wrong type, or match rows on
    /// the wrong key.
    pub(crate) fn misaligns_values(self) -> bool {
        match self {
            Self::ColumnCount | Self::NameOrder | Self::Type | Self::PrimaryKey => true,
            Self::TextCompatibleType | Self::TypeModifier => false,
        }
    }
}

/// The first position where a relation message disagrees with the decoder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RelationSchemaMismatch {
    /// How the relation disagrees.
    kind: RelationSchemaMismatchKind,
    /// Column names, types, and position of the disagreement.
    detail: String,
}

impl RelationSchemaMismatch {
    /// Returns how the relation disagrees.
    pub(crate) fn kind(&self) -> RelationSchemaMismatchKind {
        self.kind
    }
}

impl fmt::Display for RelationSchemaMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.detail)
    }
}

/// Returns whether decoding with `stored` keeps any relation value's text
/// unchanged, whatever type the relation now reports.
///
/// Values arrive as text, and string types keep that text as-is. Types the
/// stored schema could not map, such as built-ins an older client library did
/// not know, are stored as text and stay lossless when the relation later
/// maps them natively.
pub(crate) fn decodes_relation_text_losslessly(stored: &Type) -> bool {
    const STRING_TYPES: [Type; 4] = [Type::TEXT, Type::VARCHAR, Type::BPCHAR, Type::NAME];
    STRING_TYPES.contains(stored)
}

/// Returns how a relation message disagrees with the decoder's column order,
/// types, type modifiers, and primary key, if it does.
///
/// Masks are built by name, but tuples are decoded by position. A stored
/// snapshot that is stale relative to the relation, for example after a
/// column rename-swap or a type change that emitted no DDL message, can pass
/// the name check while decoding values into the wrong column or with the
/// wrong type. Types are compared after the same OID mapping used for stored
/// schemas, so types ETL decodes as text still agree.
///
/// Every column is checked: the first positional disagreement that misaligns
/// values is reported, then a primary-key disagreement, and otherwise the
/// first harmless disagreement.
fn detect_relation_schema_mismatch(
    relation_body: &protocol::RelationBody,
    replicated_table_schema: &ReplicatedTableSchema,
) -> EtlResult<Option<RelationSchemaMismatch>> {
    let relation_columns = relation_body.columns();
    let decoder_columns = replicated_table_schema.column_schemas();
    if relation_columns.len() != decoder_columns.len() {
        return Ok(Some(RelationSchemaMismatch {
            kind: RelationSchemaMismatchKind::ColumnCount,
            detail: format!(
                "relation lists {} columns, but the stored schema replicates {}",
                relation_columns.len(),
                decoder_columns.len()
            ),
        }));
    }

    let mut first_harmless = None;
    for (index, (relation_column, decoder_column)) in
        relation_columns.iter().zip(decoder_columns).enumerate()
    {
        let name = relation_column.name()?;
        // The protocol library exposes the unsigned OID through an i32, so
        // OIDs above `i32::MAX` must be reinterpreted rather than converted.
        let type_oid = relation_column.type_id().cast_unsigned();
        let typ = convert_type_oid_to_type(type_oid);
        let kind = if name != decoder_column.name {
            RelationSchemaMismatchKind::NameOrder
        } else if typ != decoder_column.typ {
            if decodes_relation_text_losslessly(&decoder_column.typ) {
                RelationSchemaMismatchKind::TextCompatibleType
            } else {
                RelationSchemaMismatchKind::Type
            }
        } else if relation_column.type_modifier() != decoder_column.modifier {
            RelationSchemaMismatchKind::TypeModifier
        } else {
            continue;
        };

        let mismatch = RelationSchemaMismatch {
            kind,
            detail: format!(
                "relation column {} is '{}' with type OID {} and modifier {}, but the stored \
                 schema has '{}' of type {} and modifier {}",
                index + 1,
                name,
                type_oid,
                relation_column.type_modifier(),
                decoder_column.name,
                decoder_column.typ,
                decoder_column.modifier
            ),
        };
        if kind.misaligns_values() {
            return Ok(Some(mismatch));
        }
        first_harmless.get_or_insert(mismatch);
    }

    if let Some(mismatch) = detect_primary_key_mismatch(relation_body, replicated_table_schema)? {
        return Ok(Some(mismatch));
    }

    Ok(first_harmless)
}

/// Returns a mismatch when default replica identity flags different columns
/// than the stored primary key.
///
/// Under `REPLICA IDENTITY DEFAULT`, pgoutput flags the table's usable
/// primary-key columns among those it sends, so flagged columns must equal
/// the replicated stored key. A relation flagging nothing proves nothing: a
/// deferrable key, an invalid partitioned primary index before PostgreSQL 18,
/// and legacy snapshots that stored a parent's key all send no flags while a
/// stored key exists. Other modes do not describe the primary key.
fn detect_primary_key_mismatch(
    relation_body: &protocol::RelationBody,
    replicated_table_schema: &ReplicatedTableSchema,
) -> EtlResult<Option<RelationSchemaMismatch>> {
    if !matches!(relation_body.replica_identity(), protocol::ReplicaIdentity::Default) {
        return Ok(None);
    }

    let mut relation_key = Vec::new();
    for column in relation_body.columns() {
        if column.flags() & 1 == 1 {
            relation_key.push(column.name()?);
        }
    }
    if relation_key.is_empty() {
        return Ok(None);
    }
    relation_key.sort_unstable();
    let mut stored_key: Vec<&str> = replicated_table_schema
        .column_schemas()
        .filter(|column| column.primary_key())
        .map(|column| column.name.as_str())
        .collect();
    stored_key.sort_unstable();
    if relation_key == stored_key {
        return Ok(None);
    }

    Ok(Some(RelationSchemaMismatch {
        kind: RelationSchemaMismatchKind::PrimaryKey,
        detail: format!(
            "relation identifies rows by {relation_key:?}, but the stored schema's primary key is \
             {stored_key:?}"
        ),
    }))
}

/// Builds the positional row decoder for a relation message from a stored
/// table schema.
///
/// The replication and identity masks are built by column name, so the result
/// keeps the stored `attnum` order. The returned mismatch is the first
/// position that would misalign decoded values, or else the first harmless
/// type or modifier difference.
///
/// Fails when a relation column name is not UTF-8 or is missing from the
/// stored schema.
pub(crate) fn replicated_table_schema_from_relation(
    table_schema: Arc<TableSchema>,
    relation_body: &protocol::RelationBody,
) -> EtlResult<(ReplicatedTableSchema, Option<RelationSchemaMismatch>)> {
    let replicated_column_names = parse_replicated_column_names(relation_body)?;
    let identity_column_names = parse_replica_identity_column_names(relation_body)?;
    let replication_mask = ReplicationMask::try_build(&table_schema, &replicated_column_names)?;
    let identity_mask = IdentityMask::try_build(&table_schema, &identity_column_names)?;
    let replicated_table_schema =
        ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask);
    let mismatch = detect_relation_schema_mismatch(relation_body, &replicated_table_schema)?;

    Ok((replicated_table_schema, mismatch))
}

/// Converts a Postgres insert message into an [`InsertEvent`].
///
/// This function processes an insert operation from the replication stream and
/// constructs an insert event with the new row data ready for ETL processing.
pub(crate) fn parse_event_from_insert_message(
    replicated_table_schema: ReplicatedTableSchema,
    commit_lsn: PgLsn,
    tx_ordinal: u64,
    insert_body: &protocol::InsertBody,
) -> EtlResult<InsertEvent> {
    let tuple_data = insert_body.tuple().tuple_data();
    let table_row = convert_tuple_to_row(replicated_table_schema.column_schemas(), tuple_data)?;

    Ok(InsertEvent { commit_lsn, tx_ordinal, replicated_table_schema, table_row })
}

/// Converts a Postgres update message into an [`UpdateEvent`].
///
/// This function preserves pgoutput's update tuple markers:
///
/// - `REPLICA IDENTITY FULL` emits `old_tuple`, which we decode as
///   [`OldTableRow::Full`] for every published update.
/// - `REPLICA IDENTITY DEFAULT` with a primary key and `USING INDEX` may emit
///   `key_tuple`, which we decode as [`OldTableRow::Key`]. PostgreSQL does this
///   when any replica-identity column changed, or when a replica-identity
///   column has external data that must be available from the old tuple.
/// - `REPLICA IDENTITY DEFAULT` with a primary key and `USING INDEX` otherwise
///   emit no old-side tuple and `old_table_row` stays `None`.
/// - `REPLICA IDENTITY NOTHING`, and `DEFAULT` without a primary key, do not
///   produce published update messages when the table publishes updates. The
///   source `UPDATE` is rejected before pgoutput emits an event.
/// - `REPLICA IDENTITY FULL` updates with no old row are not emitted by
///   PostgreSQL pgoutput.
///
/// The new tuple is decoded separately. `UnchangedToast` values are recovered
/// from the old-side row image when possible; otherwise the result is
/// [`UpdatedTableRow::Partial`].
pub(crate) fn parse_event_from_update_message(
    replicated_table_schema: ReplicatedTableSchema,
    commit_lsn: PgLsn,
    tx_ordinal: u64,
    update_body: &protocol::UpdateBody,
) -> EtlResult<UpdateEvent> {
    // PostgreSQL can attach either a full old tuple (`old_tuple`) or only the
    // replica-identity columns (`key_tuple`) to an update. If neither is
    // present, the publisher determined that no old-side image was required for
    // this key-based replica-identity update. We preserve that shape in
    // `OldTableRow`. The new tuple is decoded separately below, where the old
    // row acts only as a source for resolving `UnchangedToast`.
    let is_key = update_body.old_tuple().is_none();
    let old_tuple = update_body.old_tuple().or(update_body.key_tuple());
    let new_tuple_data = update_body.new_tuple().tuple_data();

    let old_table_row = match old_tuple {
        Some(identity) if is_key => Some(OldTableRow::Key(normalize_key_tuple_to_row(
            &replicated_table_schema,
            identity.tuple_data(),
        )?)),
        Some(identity) => Some(OldTableRow::Full(convert_tuple_to_row(
            replicated_table_schema.column_schemas(),
            identity.tuple_data(),
        )?)),
        None => None,
    };

    // Old-row shape matters only for `UnchangedToast` resolution:
    // - full rows can recover any unchanged column by index.
    // - key rows can recover only unchanged key columns, consuming key values
    //   in replicated table order as we walk the schema below.
    let table_row = convert_update_tuple_to_updated_table_row(
        &replicated_table_schema,
        new_tuple_data,
        old_table_row.as_ref(),
    )?;

    Ok(UpdateEvent {
        commit_lsn,
        tx_ordinal,
        replicated_table_schema,
        updated_table_row: table_row,
        old_table_row,
    })
}

/// Converts a Postgres delete message into a [`DeleteEvent`].
///
/// Delete messages carry only an old-side row image:
///
/// - `REPLICA IDENTITY FULL` emits `old_tuple`, which we decode as
///   [`OldTableRow::Full`].
/// - `REPLICA IDENTITY DEFAULT` with a primary key and `USING INDEX` emit
///   `key_tuple`, which we decode as [`OldTableRow::Key`].
/// - `REPLICA IDENTITY NOTHING`, and `DEFAULT` without a primary key, do not
///   produce published delete messages when the table publishes deletes. The
///   source `DELETE` is rejected before pgoutput emits an event.
///
/// PostgreSQL pgoutput sends an old-side tuple for every published delete. This
/// decoder preserves that tuple shape, normalizing key tuples into dense
/// replica-identity rows in replicated table order.
pub(crate) fn parse_event_from_delete_message(
    replicated_table_schema: ReplicatedTableSchema,
    commit_lsn: PgLsn,
    tx_ordinal: u64,
    delete_body: &protocol::DeleteBody,
) -> EtlResult<DeleteEvent> {
    // Published delete messages carry an old-side image. PostgreSQL sends
    // either the full old row or only the replica-identity columns, and we
    // preserve that shape here.
    let is_key = delete_body.old_tuple().is_none();
    let old_tuple = delete_body.old_tuple().or(delete_body.key_tuple());

    let old_table_row = match old_tuple {
        Some(identity) if is_key => Some(OldTableRow::Key(normalize_key_tuple_to_row(
            &replicated_table_schema,
            identity.tuple_data(),
        )?)),
        Some(identity) => Some(OldTableRow::Full(convert_tuple_to_row(
            replicated_table_schema.column_schemas(),
            identity.tuple_data(),
        )?)),
        None => None,
    };

    Ok(DeleteEvent { commit_lsn, tx_ordinal, replicated_table_schema, old_table_row })
}

/// Creates a [`TruncateEvent`] from Postgres protocol data.
///
/// This method parses the replication protocol truncate message and extracts
/// information about which tables were truncated and with what options.
pub(crate) fn parse_event_from_truncate_message(
    commit_lsn: PgLsn,
    tx_ordinal: u64,
    truncate_body: &protocol::TruncateBody,
    truncated_tables: Vec<ReplicatedTableSchema>,
) -> TruncateEvent {
    TruncateEvent { commit_lsn, tx_ordinal, options: truncate_body.options(), truncated_tables }
}

/// Converts a full tuple image into a dense [`TableRow`].
///
/// The tuple width must exactly match the number of provided column schemas.
/// Every field must decode to a concrete [`Cell`]; `UnchangedToast` is
/// therefore rejected here because full row images must be self-contained.
pub(crate) fn convert_tuple_to_row<'a>(
    column_schemas: impl ExactSizeIterator<Item = &'a ColumnSchema>,
    tuple_data: &[protocol::TupleData],
) -> EtlResult<TableRow> {
    let column_count = column_schemas.len();
    if tuple_data.len() != column_count {
        bail!(
            ErrorKind::ConversionError,
            "Tuple data field count does not match schema",
            format!("Expected {} tuple values, got {}", column_count, tuple_data.len())
        );
    }

    let mut values = Vec::with_capacity(column_count);
    for (index, (column_schema, tuple_data)) in column_schemas.zip(tuple_data.iter()).enumerate() {
        let ConvertedTupleCell::Present(value) =
            convert_tuple_data_to_cell(index, column_schema, tuple_data, None)?
        else {
            bail!(
                ErrorKind::ConversionError,
                "Tuple missing source value for full row image",
                format!(
                    "Column '{}' at position {} was omitted from a row that requires a full image",
                    column_schema.name,
                    index + 1
                )
            );
        };

        values.push(value);
    }

    Ok(TableRow::new(values))
}

/// Converts a Postgres update tuple into a full or partial new row image.
///
/// `old_table_row` preserves PostgreSQL's original old-row shape.
///
/// This function is update-specific: it decodes the new tuple and optionally
/// consults the old row to resolve `UnchangedToast` fields.
///
/// Full rows can resolve any `UnchangedToast` field by column index. Key rows
/// can resolve only unchanged key columns, consuming key values in replicated
/// table-column order as the decoder walks the schema. This means the shared
/// key-row decoding logic stays generic, while the update-only meaning of that
/// old row stays localized here.
///
/// When PostgreSQL emits `UnchangedToast` for a column that cannot be resolved
/// from the available old-row image, the column position is marked missing and
/// the result becomes [`UpdatedTableRow::Partial`].
fn convert_update_tuple_to_updated_table_row(
    replicated_table_schema: &ReplicatedTableSchema,
    tuple_data: &[protocol::TupleData],
    old_table_row: Option<&OldTableRow>,
) -> EtlResult<UpdatedTableRow> {
    let column_count = replicated_table_schema.column_schemas().len();
    if tuple_data.len() != column_count {
        bail!(
            ErrorKind::ConversionError,
            "Tuple data field count does not match schema",
            format!("Expected {} tuple values, got {}", column_count, tuple_data.len())
        );
    }

    let mut old_row_resolver = OldRowResolver::new(old_table_row, column_count)?;

    let mut full_values = Vec::with_capacity(column_count);
    let mut present_values = Vec::new();
    let mut missing_column_indexes = Vec::new();
    let mut partial_row = false;

    let mut identity_columns = replicated_table_schema.identity_column_schemas().peekable();
    for (index, (column_schema, tuple_data)) in
        replicated_table_schema.column_schemas().zip(tuple_data.iter()).enumerate()
    {
        // We try to resolve the old row so that we can use its values to avoid
        // submitting a partial table row due to unchanged toast values in the
        // tuple data.
        let is_identity = identity_columns.peek().is_some_and(|identity_column| {
            identity_column.ordinal_position == column_schema.ordinal_position
        });
        let old_value = old_row_resolver.value_for_column(is_identity)?;
        if is_identity {
            let _ = identity_columns.next();
        }
        match convert_tuple_data_to_cell(index, column_schema, tuple_data, old_value)? {
            ConvertedTupleCell::Present(value) if partial_row => {
                present_values.push(value);
            }
            ConvertedTupleCell::Present(value) => full_values.push(value),
            ConvertedTupleCell::Missing => {
                if !partial_row {
                    // This is the first column we cannot reconstruct. Up to
                    // this point `full_values` held a dense prefix of known
                    // values, so we move that prefix into `present_values` and
                    // continue collecting only the values we do know plus the
                    // indexes we do not.
                    present_values.reserve(column_count.saturating_sub(index));
                    present_values.append(&mut full_values);
                    partial_row = true;
                }
                // Missing indexes stay in replicated-column order so consumers
                // can align the sparse row against the attached replicated
                // schema without guessing positions.
                missing_column_indexes.push(index);
            }
        }
    }

    old_row_resolver.finish()?;

    if partial_row {
        Ok(UpdatedTableRow::Partial(PartialTableRow::new(
            column_count,
            TableRow::new(present_values),
            missing_column_indexes,
        )))
    } else {
        Ok(UpdatedTableRow::Full(TableRow::new(full_values)))
    }
}

/// Resolves old-row values while decoding an update new tuple.
///
/// This resolver exists only for update decoding.
///
/// Delete events can forward the old row as-is, but update decoding may need to
/// consult the old row to resolve `UnchangedToast` fields in the new tuple.
/// Key-row resolution consumes values in replicated table order as the decoder
/// walks the schema.
#[derive(Debug)]
enum OldRowResolver<'a> {
    None,
    Full { values: &'a [Cell], next_column_index: usize },
    Key { values: &'a [Cell], next_key_index: usize },
}

impl<'a> OldRowResolver<'a> {
    /// Creates a resolver for the provided old row image.
    ///
    /// Full rows must match the replicated schema width. Key rows are kept
    /// dense and are validated incrementally as key columns are consumed.
    fn new(old_table_row: Option<&'a OldTableRow>, column_count: usize) -> EtlResult<Self> {
        match old_table_row {
            Some(OldTableRow::Full(row)) => {
                if row.values().len() != column_count {
                    bail!(
                        ErrorKind::ConversionError,
                        "Old tuple row width does not match schema",
                        format!(
                            "Expected {} old row values, got {}",
                            column_count,
                            row.values().len()
                        )
                    );
                }

                Ok(Self::Full { values: row.values(), next_column_index: 0 })
            }
            Some(OldTableRow::Key(row)) => {
                Ok(Self::Key { values: row.values(), next_key_index: 0 })
            }
            None => Ok(Self::None),
        }
    }

    /// Returns the old value aligned with the next schema column when
    /// available.
    ///
    /// For full rows this advances one value per schema column. For key rows
    /// this advances only when the current schema column belongs to the key.
    fn value_for_column(&mut self, is_identity_column: bool) -> EtlResult<Option<&'a Cell>> {
        match self {
            Self::None => Ok(None),
            Self::Full { values, next_column_index } => {
                let Some(value) = values.get(*next_column_index) else {
                    bail!(
                        ErrorKind::ConversionError,
                        "Old tuple row width does not match schema",
                        format!(
                            "Expected at least {} old row values, got {}",
                            *next_column_index + 1,
                            values.len()
                        )
                    );
                };

                *next_column_index += 1;
                Ok(Some(value))
            }
            Self::Key { values, next_key_index } => {
                if !is_identity_column {
                    return Ok(None);
                }

                let Some(value) = values.get(*next_key_index) else {
                    bail!(
                        ErrorKind::ConversionError,
                        "Replica-identity tuple shape does not match schema",
                        format!(
                            "Expected at least {} key values, got {}",
                            *next_key_index + 1,
                            values.len()
                        )
                    );
                };

                *next_key_index += 1;
                Ok(Some(value))
            }
        }
    }

    /// Verifies that the key row width matched the number of key columns
    /// encountered during the schema walk.
    fn finish(&self) -> EtlResult<()> {
        match self {
            Self::Full { values, next_column_index } if *next_column_index != values.len() => {
                bail!(
                    ErrorKind::ConversionError,
                    "Old tuple row width does not match schema",
                    format!("Expected {} old row values, got {}", *next_column_index, values.len())
                );
            }
            Self::Key { values, next_key_index } if *next_key_index != values.len() => {
                bail!(
                    ErrorKind::ConversionError,
                    "Replica-identity tuple shape does not match schema",
                    format!("Expected {} key values, got {}", *next_key_index, values.len())
                );
            }
            _ => {}
        }

        Ok(())
    }
}

/// Converts a dense key-image tuple into a dense row containing only
/// replica-identity columns in replicated table-column order.
fn convert_dense_key_tuple_to_row<'a>(
    identity_column_schemas: impl ExactSizeIterator<Item = &'a ColumnSchema>,
    tuple_data: &[protocol::TupleData],
) -> EtlResult<TableRow> {
    let identity_column_count = identity_column_schemas.len();
    let mut values = Vec::with_capacity(identity_column_count);

    for (i, (column_schema, tuple_data)) in
        identity_column_schemas.zip(tuple_data.iter()).enumerate()
    {
        let ConvertedTupleCell::Present(value) =
            convert_tuple_data_to_cell(i, column_schema, tuple_data, None)?
        else {
            bail!(
                ErrorKind::ConversionError,
                "Replica-identity tuple missing source value",
                format!(
                    "Replica-identity column '{}' did not carry a concrete value",
                    column_schema.name
                )
            );
        };
        values.push(value);
    }

    Ok(TableRow::new(values))
}

/// Converts a full-width key-image tuple into a dense row containing only
/// replica-identity columns in replicated table-column order.
fn convert_full_width_key_tuple_to_row<'a>(
    identity_column_schemas: impl ExactSizeIterator<Item = &'a ColumnSchema>,
    replicated_column_schemas: impl Iterator<Item = &'a ColumnSchema>,
    tuple_data: &[protocol::TupleData],
) -> EtlResult<TableRow> {
    let identity_column_count = identity_column_schemas.len();
    let mut values = Vec::with_capacity(identity_column_count);
    let mut identity_columns = identity_column_schemas.peekable();

    for (i, (column_schema, tuple_data)) in
        replicated_column_schemas.zip(tuple_data.iter()).enumerate()
    {
        if !identity_columns.peek().is_some_and(|identity_column| {
            identity_column.ordinal_position == column_schema.ordinal_position
        }) {
            continue;
        }

        let Some(identity_column) = identity_columns.next() else {
            bail!(
                ErrorKind::ConversionError,
                "Replica-identity tuple shape does not match schema",
                "Replica-identity column iterator ended unexpectedly"
            );
        };
        let ConvertedTupleCell::Present(value) =
            convert_tuple_data_to_cell(i, identity_column, tuple_data, None)?
        else {
            bail!(
                ErrorKind::ConversionError,
                "Replica-identity tuple missing source value",
                format!(
                    "Replica-identity column '{}' did not carry a concrete value",
                    identity_column.name
                )
            );
        };
        values.push(value);
    }

    Ok(TableRow::new(values))
}

/// Normalizes a key-image tuple into a dense row containing only
/// replica-identity columns in replicated table-column order.
///
/// This function is shared by update and delete parsing because the decoding
/// rule for a PostgreSQL key image is the same in both cases. The semantic
/// difference between update and delete lives above this boundary:
/// - updates use the decoded key row only as an old-side helper for new-row
///   reconstruction.
/// - deletes forward the decoded key row as the entire old-side payload.
///
/// PostgreSQL may encode a key image either as:
/// - a dense tuple containing only replica-identity values, or
/// - a tuple aligned to the full replicated schema.
///
/// In both cases this function normalizes the result to the internal dense
/// key-row shape so downstream code does not need to reason about the wire
/// layout it came from.
fn normalize_key_tuple_to_row(
    replicated_table_schema: &ReplicatedTableSchema,
    tuple_data: &[protocol::TupleData],
) -> EtlResult<TableRow> {
    let identity_column_count = replicated_table_schema.identity_column_schemas().len();
    let replicated_column_count = replicated_table_schema.column_schemas().len();

    if identity_column_count == 0 {
        bail!(
            ErrorKind::ConversionError,
            "Replica-identity tuple missing key columns",
            "Key-image row was received for a table without replicated replica-identity columns"
        );
    }

    match tuple_data.len() {
        len if len == identity_column_count => convert_dense_key_tuple_to_row(
            replicated_table_schema.identity_column_schemas(),
            tuple_data,
        ),
        len if len == replicated_column_count => convert_full_width_key_tuple_to_row(
            replicated_table_schema.identity_column_schemas(),
            replicated_table_schema.column_schemas(),
            tuple_data,
        ),
        _ => {
            bail!(
                ErrorKind::ConversionError,
                "Replica-identity tuple shape does not match schema",
                format!(
                    "Expected {} key values or {} replicated values for key image, got {}",
                    identity_column_count,
                    replicated_column_count,
                    tuple_data.len()
                )
            );
        }
    }
}

/// Result of decoding a single tuple field.
#[derive(Debug)]
enum ConvertedTupleCell {
    /// The field decoded to a concrete [`Cell`] value.
    Present(Cell),
    /// The field was omitted by PostgreSQL and remains unknown.
    Missing,
}

/// Converts one Postgres tuple field into a [`Cell`] or a missing marker.
///
/// `old_value` is used only to resolve `UnchangedToast` values while decoding
/// update new-tuples.
fn convert_tuple_data_to_cell(
    _index: usize,
    column_schema: &ColumnSchema,
    tuple_data: &protocol::TupleData,
    old_value: Option<&Cell>,
) -> EtlResult<ConvertedTupleCell> {
    match tuple_data {
        protocol::TupleData::Null => {
            // If a column schema is nullable and there is no value, it's fine,
            // but if it's not nullable this is a problem, and we need to raise
            // it.
            if column_schema.nullable {
                Ok(ConvertedTupleCell::Present(Cell::Null))
            } else {
                bail!(
                    ErrorKind::InvalidData,
                    "Required column missing from tuple",
                    format!(
                        "Non-nullable column '{}' received NULL value, indicating protocol-level \
                         corruption",
                        column_schema.name
                    )
                );
            }
        }
        protocol::TupleData::UnchangedToast => {
            // PostgreSQL always sends the update's new tuple, but unchanged
            // TOASTed values can be represented as `UnchangedToast` instead of
            // an actual value. The caller passes an aligned old value when it
            // can recover one from the available old-row image; otherwise we
            // surface the field as missing and let the caller produce a partial
            // updated row.
            if let Some(old_value) = old_value {
                Ok(ConvertedTupleCell::Present(old_value.clone()))
            } else {
                Ok(ConvertedTupleCell::Missing)
            }
        }
        protocol::TupleData::Text(bytes) => {
            let str = str::from_utf8(&bytes[..])?;
            parse_cell_from_postgres_text(&column_schema.typ, str).map(ConvertedTupleCell::Present)
        }
        protocol::TupleData::Binary(_) => {
            bail!(ErrorKind::ConversionError, "Binary format not supported in tuple data");
        }
    }
}

#[cfg(test)]
#[path = "event_test.rs"]
mod tests;
