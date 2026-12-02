//! Source database connection and catalog lookup helpers.

use std::{collections::HashMap, num::NonZeroI32};

use etl_config::shared::{IntoConnectOptions, PgConnectionConfig, PgConnectionOptions};
use sqlx::{
    PgExecutor, PgPool, Row,
    postgres::{PgPoolOptions, types::Oid as SqlxTableId},
};
use thiserror::Error;

use crate::schema::{TableId, TableName};

/// Errors that can occur during table lookups.
#[derive(Debug, Error)]
pub enum TableLookupError {
    /// Querying the source database failed.
    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),

    /// No table exists for the requested source table OID.
    #[error("Table with ID {0} not found")]
    TableNotFound(TableId),
}

/// Connects to the source database with a connection pool.
///
/// Creates a Postgres connection pool with the specified minimum and maximum
/// connection counts for accessing the source database.
///
/// The `options` parameter allows specifying connection-specific Postgres
/// settings. Pass `None` to use server defaults, or `Some(&options)` to apply
/// custom settings.
pub async fn connect_to_source_database(
    config: &PgConnectionConfig,
    min_connections: u32,
    max_connections: u32,
    options: Option<&PgConnectionOptions>,
) -> Result<PgPool, sqlx::Error> {
    let connect_options = config.with_db(options);

    let pool = PgPoolOptions::new()
        .min_connections(min_connections)
        .max_connections(max_connections)
        .connect_with(connect_options)
        .await?;

    Ok(pool)
}

/// Retrieves table names for multiple table ids in a single query.
///
/// Looks up the schema and table names for all given table OIDs using
/// Postgres's pg_class and pg_namespace system tables. Returns a HashMap
/// mapping each TableId to its corresponding TableName.
pub async fn get_table_names_from_table_ids<'c, E>(
    executor: E,
    table_ids: &[TableId],
) -> Result<HashMap<TableId, TableName>, TableLookupError>
where
    E: PgExecutor<'c>,
{
    if table_ids.is_empty() {
        return Ok(HashMap::new());
    }

    let query = "select c.oid, n.nspname as schema_name, c.relname as table_name
    from pg_class c
    join pg_namespace n on c.relnamespace = n.oid
    where c.oid = any($1::oid[])
    ";

    let oids: Vec<SqlxTableId> = table_ids.iter().map(|id| SqlxTableId(id.into_inner())).collect();
    let rows = sqlx::query(query).bind(&oids).fetch_all(executor).await?;

    let mut result = HashMap::with_capacity(rows.len());
    for row in rows {
        let oid: SqlxTableId = row.try_get("oid")?;
        let schema_name: String = row.try_get("schema_name")?;
        let table_name: String = row.try_get("table_name")?;

        result.insert(TableId::new(oid.0), TableName { schema: schema_name, name: table_name });
    }

    Ok(result)
}

/// Extracts the PostgreSQL server version from a version string.
///
/// Two-component versions from PostgreSQL 10 onward use `major * 10000 +
/// minor`, so "15.5 (Homebrew)" becomes `150005`. Earlier versions use
/// `major * 10000 + minor * 100 + patch`, so "9.6.3" becomes `90603`.
///
/// For compatibility, inputs with a third component retain the earlier
/// encoding, even for modern major versions: "15.5.1" remains `150501`, as in
/// libpq. This is not an official modern PostgreSQL release format.
///
/// Only the first whitespace-delimited token and its first three dot-separated
/// components are considered. Missing or unparseable components default to
/// zero. Returns `None` for negative components, arithmetic overflow, or a zero
/// result.
pub fn extract_server_version(server_version_str: impl AsRef<str>) -> Option<NonZeroI32> {
    let version_part = server_version_str.as_ref().split_whitespace().next().unwrap_or("0.0");

    let mut version_components = version_part.split('.');

    let major = version_components.next().and_then(|v| v.parse::<i32>().ok()).unwrap_or(0);
    let minor = version_components.next().and_then(|v| v.parse::<i32>().ok()).unwrap_or(0);
    let patch_component = version_components.next();
    let patch = patch_component.and_then(|v| v.parse::<i32>().ok()).unwrap_or(0);
    if major < 0 || minor < 0 || patch < 0 {
        return None;
    }

    let minor =
        if major >= 10 && patch_component.is_none() { minor } else { minor.checked_mul(100)? };
    let version = major.checked_mul(10_000)?.checked_add(minor)?.checked_add(patch)?;

    NonZeroI32::new(version)
}

#[cfg(test)]
#[path = "source_test.rs"]
mod tests;
