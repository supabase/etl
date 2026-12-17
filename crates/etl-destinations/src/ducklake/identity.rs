//! Physical identity for destructive re-copy operations. The path alone can
//! be reused by an external writer between publication removal and re-add.

use duckdb::{Connection, OptionalExt, params};
use etl::{
    error::{ErrorKind, EtlResult},
    etl_error,
};
use etl_maintenance::ducklake::RedactedDuckDbError;
use pg_escape::quote_literal;
use rand::Rng;
use serde::{Deserialize, Serialize};

use crate::{
    ducklake::{DuckLakeTableName, LAKE_CATALOG, sql::quote_identifier},
    retry::classified_error,
};

/// Stored in the existing destination table identifier. Only the creation
/// attempt needs snapshot history. Once applied, the UUID survives ordinary
/// schema changes and expiration of the creation snapshot.
#[derive(Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub(super) enum StoredTable {
    /// The physical object created by this pipeline.
    Owned { name: DuckLakeTableName, table_uuid: String },
    /// A crash may leave CREATE committed before the UUID reached the store.
    Creating { name: DuckLakeTableName, creation_id: String },
    /// Pre-upgrade names remain readable but cannot authorize a drop.
    Legacy(DuckLakeTableName),
}

impl StoredTable {
    /// Binds an attempt to a single CREATE commit before issuing DDL.
    pub(super) fn creating(name: &DuckLakeTableName) -> Self {
        Self::Creating {
            name: name.clone(),
            creation_id: format!("{:032x}", rand::rng().random::<u128>()),
        }
    }

    /// Parses the mapping and rejects internal replay helpers.
    pub(super) fn parse(value: &str) -> EtlResult<Self> {
        let target: Self = serde_json::from_str(value).map_err(|source| {
            classified_error(
                ErrorKind::InvalidState,
                "DuckLake destination table metadata is invalid",
                source,
            )
        })?;
        target.name().validate_source_target()?;
        Ok(target)
    }

    /// Serializes the identity without changing replay keys.
    pub(super) fn encode(&self) -> EtlResult<String> {
        serde_json::to_string(self).map_err(|source| {
            classified_error(
                ErrorKind::InvalidState,
                "DuckLake destination table metadata serialization failed",
                source,
            )
        })
    }

    /// Returns the namespace-qualified target for all metadata versions.
    pub(super) fn name(&self) -> &DuckLakeTableName {
        match self {
            Self::Owned { name, .. } | Self::Creating { name, .. } | Self::Legacy(name) => name,
        }
    }

    /// Looks up the exact target at the transaction's DuckLake snapshot.
    /// Pin the snapshot before reading the backing catalog, so a concurrent
    /// replace cannot redirect the subsequent DROP. Never issue DROP on a miss.
    pub(super) fn verified_uuid(
        &self,
        conn: &Connection,
        metadata_schema: &str,
    ) -> EtlResult<Option<String>> {
        let name = self.name();
        let snapshot: i64 = conn
            .query_row(&format!("select id from {LAKE_CATALOG}.current_snapshot()"), [], |row| {
                row.get(0)
            })
            .map_err(identity_query_error)?;
        let catalog =
            format!("__ducklake_metadata_{LAKE_CATALOG}.{}", quote_identifier(metadata_schema));
        // Older flat catalogs have no parent_schema_id column.
        let query = format!(
            "select t.table_uuid::varchar, t.begin_snapshot
             from {catalog}.ducklake_table t
             join {catalog}.ducklake_schema s on s.schema_id = t.schema_id
             left join {catalog}.ducklake_schema p
               on p.schema_id = (to_json(s)->>'parent_schema_id')::bigint
              and p.begin_snapshot <= $1 and (p.end_snapshot is null or p.end_snapshot > $1)
             where s.schema_name = $2 and t.table_name = $3
               and s.begin_snapshot <= $1 and (s.end_snapshot is null or s.end_snapshot > $1)
               and t.begin_snapshot <= $1 and (t.end_snapshot is null or t.end_snapshot > $1)
               and (($4::varchar is null and (to_json(s)->>'parent_schema_id') is null)
                    or (p.schema_name = $4 and (to_json(p)->>'parent_schema_id') is null))"
        );
        let row: Option<(String, i64)> = conn
            .query_row(
                &query,
                params![snapshot, name.schema(), name.table(), name.namespace()],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .map_err(identity_query_error)?;
        let Some((uuid, created_at)) = row else { return Ok(None) };
        let verified = match self {
            Self::Owned { table_uuid, .. } => table_uuid == &uuid,
            Self::Creating { creation_id, .. } => {
                // Fetch only this commit. A later reset with an applied UUID
                // is independent of snapshot retention.
                conn.query_row(
                    &format!(
                        "select exists (select 1 from {catalog}.ducklake_snapshot_changes where \
                         snapshot_id = $1 and commit_extra_info = $2)"
                    ),
                    params![created_at, creation_id],
                    |row| row.get::<_, bool>(0),
                )
                .map_err(identity_query_error)?
            }
            Self::Legacy(_) => false,
        };
        if !verified {
            return Err(etl_error!(
                ErrorKind::InvalidState,
                "DuckLake table ownership could not be verified",
                format!(
                    "Table {name} has a different or unknown physical identity. Move the existing \
                     table aside before retrying the copy."
                )
            ));
        }
        Ok(Some(uuid))
    }

    /// Marks the same transaction that creates the object. If a previous
    /// attempt committed, only that exact attempt can finish recovery.
    pub(super) fn create(
        &self,
        conn: &Connection,
        metadata_schema: &str,
        ddl: &str,
    ) -> EtlResult<String> {
        let Self::Creating { name, creation_id } = self else {
            return Err(etl_error!(ErrorKind::InvalidState, "DuckLake creation attempt missing"));
        };
        let uuid = if let Some(uuid) = self.verified_uuid(conn, metadata_schema)? {
            uuid
        } else {
            let tx = conn.unchecked_transaction().map_err(identity_query_error)?;
            tx.execute_batch(ddl).map_err(|source| {
                classified_error(
                    ErrorKind::DestinationQueryFailed,
                    "DuckLake create table failed",
                    RedactedDuckDbError::from(source),
                )
            })?;
            tx.execute_batch(&format!(
                "call {LAKE_CATALOG}.set_commit_message('etl', 'create table', extra_info => {})",
                quote_literal(creation_id)
            ))
            .map_err(identity_query_error)?;
            tx.commit().map_err(identity_query_error)?;
            self.verified_uuid(conn, metadata_schema)?.ok_or_else(|| {
                etl_error!(ErrorKind::InvalidState, "Created DuckLake table is missing")
            })?
        };
        Self::Owned { name: name.clone(), table_uuid: uuid }.encode()
    }
}

/// Keeps catalog and native query errors out of diagnostics.
fn identity_query_error(source: duckdb::Error) -> etl::error::EtlError {
    classified_error(
        ErrorKind::DestinationQueryFailed,
        "DuckLake table identity query failed",
        RedactedDuckDbError::from(source),
    )
}
