//! Lifecycle of the ordinary view over an ETL-owned Snowflake CDC table.
//!
//! The public name is unavailable during schema changes and resync. Renaming
//! the view aside preserves grants until its definition can be replaced against
//! an applied schema. Remote names and ownership comments make retries work
//! without adding a second durable schema state machine.

use etl::{
    pipeline::PipelineId,
    schema::{ReplicatedTableSchema, TableId},
};
use sha2::{Digest, Sha256};
use tracing::warn;

use crate::snowflake::{
    Error, Result,
    auth::TokenProvider,
    identity::legacy_compatible_pipeline_id,
    materialization::view_query,
    sql::{quote_identifier, quote_string_literal},
    sql_client::SqlClient,
};

/// A parked view with this suffix needs a fresh copy, even if the stored
/// schema appears to support materialization.
const BLOCKED_SUFFIX: &str = ":blocked";

/// When the public and pending names must be free of foreign objects.
enum Lookup {
    /// A new view needs both names.
    Create,
    /// Only an existing managed view reserves the names.
    Reconcile,
    /// Cleanup and unsupported schemas leave foreign objects alone.
    OwnedOnly,
}

/// Fingerprints a definition or a long raw name using the same stable encoding.
fn fingerprint(value: &str) -> String {
    Sha256::digest(value.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect()
}

/// Ordinary current-state view and its reserved name during schema transitions.
pub(super) struct CompanionView<'a> {
    /// Recorded physical table name used by the view definition.
    table: &'a str,
    /// Customer-facing view name in the raw table's namespace.
    name: String,
    /// Reserved name that retains ownership and grants while the view is
    /// offline.
    pending: String,
    /// Exact owner prefix followed by a fingerprint and optional block marker.
    /// Numeric owner markers are retained to recognize existing views.
    owner: String,
}

impl<'a> CompanionView<'a> {
    /// Derives names from recorded destination ownership, never a new source
    /// name.
    pub(super) fn new(pipeline_id: &PipelineId, table_id: TableId, table: &'a str) -> Self {
        // Snowflake identifiers allow 255 characters. Reserve room for the
        // temporary suffix too; the fallback prefix cannot be a raw table name.
        let name = if table.chars().count() + "_CURRENT_PENDING".len() > 255 {
            format!("_ETL_{}_CURRENT", fingerprint(table).to_ascii_uppercase())
        } else {
            format!("{table}_CURRENT")
        };
        Self {
            table,
            pending: format!("{name}_PENDING"),
            name,
            owner: format!(
                "supabase-etl:view:v1:{}:",
                serde_json::json!([
                    legacy_compatible_pipeline_id(pipeline_id.as_str()),
                    table_id.into_inner(),
                    table
                ])
            ),
        }
    }

    /// Restores a view only after the caller has established a usable raw
    /// schema.
    ///
    /// Only a fresh copy can start a view. An applied table without an owned
    /// view may contain deletes that cannot be matched by primary key, even
    /// if the current source identity would support a view.
    pub(super) async fn prepare<T: TokenProvider>(
        &self,
        sql: &SqlClient<T>,
        schema: &ReplicatedTableSchema,
        creating: bool,
    ) -> Result<()> {
        let table = self.table;
        let query = match view_query(table, schema) {
            Ok(query) => query,
            Err(error @ (Error::UnsupportedIdentity(_) | Error::Config(_))) => {
                if let Some((name, comment)) = self.existing(sql, Lookup::OwnedOnly).await? {
                    // Mark first so an interrupted rename cannot look like
                    // recoverable DDL.
                    if !comment.ends_with(BLOCKED_SUFFIX) {
                        sql.execute_ddl(&format!(
                            "alter view {} set comment = {}",
                            sql.fully_qualified_name(&name),
                            quote_string_literal(&format!("{comment}{BLOCKED_SUFFIX}")),
                        ))
                        .await?;
                    }
                    self.park_owned(sql, &name).await?;
                    return Err(Error::CompanionViewUnsupported {
                        name: self.name.clone(),
                        pending: self.pending.clone(),
                        source: Box::new(error),
                    });
                }
                warn!(
                    table_name = table,
                    "snowflake table has no companion view: materialization requires a supported \
                     primary-key identity and source names outside the _cdc_ prefix"
                );
                return Ok(());
            }
            Err(error) => return Err(error),
        };

        let lookup = if creating { Lookup::Create } else { Lookup::Reconcile };
        let existing = self.existing(sql, lookup).await?;
        if !creating {
            let Some((name, comment)) = &existing else {
                return Ok(());
            };
            if comment.ends_with(BLOCKED_SUFFIX) {
                // Finish parking if the process stopped after marking the
                // public view.
                self.park_owned(sql, name).await?;
                return Err(Error::Config(format!(
                    "Snowflake companion view '{}' is blocked. Resynchronize the table with a \
                     supported replica identity and source column names",
                    self.name
                )));
            }
        }

        let mut columns = schema
            .column_schemas()
            .map(|column| {
                let metadata = serde_json::json!({
                    "column_id": column.ordinal_position,
                    "primary_key_position": column.primary_key_ordinal_position,
                })
                .to_string();
                format!(
                    "{} comment {}",
                    quote_identifier(&column.name),
                    quote_string_literal(&metadata)
                )
            })
            .collect::<Vec<_>>();
        columns.extend([
            "\"_cdc_anchored\" comment 'False means the retained lifetime has no insert or \
             snapshot anchor'"
                .to_owned(),
            "\"_cdc_unresolved_columns\" comment 'Source column names with no supplied value in \
             the retained lifetime'"
                .to_owned(),
            "\"_cdc_last_sequence\" comment 'Latest event sequence for this current row'"
                .to_owned(),
        ]);
        let definition = format!("({}) as {query}", columns.join(", "));
        let marker = format!("{}{}", self.owner, fingerprint(&definition));
        match existing {
            Some((name, comment)) if name == self.name && comment == marker => Ok(()),
            Some((name, _)) => {
                self.create(sql, &name, &columns, &query, &marker, true).await?;
                if name == self.pending {
                    self.rename(sql, &self.pending, &self.name).await?;
                }
                Ok(())
            }
            None => self.create(sql, &self.name, &columns, &query, &marker, false).await,
        }
    }

    /// Removes the public name before any raw-table DDL, retaining access
    /// grants.
    pub(super) async fn park<T: TokenProvider>(&self, sql: &SqlClient<T>) -> Result<()> {
        if let Some((name, _)) = self.existing(sql, Lookup::OwnedOnly).await? {
            self.park_owned(sql, &name).await?;
        }
        Ok(())
    }

    /// Parks an already verified public view, leaving a pending one in place.
    async fn park_owned<T: TokenProvider>(&self, sql: &SqlClient<T>, name: &str) -> Result<()> {
        if name == self.name {
            self.rename(sql, &self.name, &self.pending).await?;
        }
        Ok(())
    }

    /// Removes a view when resync moves this source to another physical name.
    pub(super) async fn remove<T: TokenProvider>(&self, sql: &SqlClient<T>) -> Result<()> {
        if let Some((name, _)) = self.existing(sql, Lookup::OwnedOnly).await? {
            sql.execute_ddl(&format!("drop view {}", sql.fully_qualified_name(&name))).await?;
        }
        Ok(())
    }

    /// A malformed signature for this owner must not be mistaken for a
    /// foreign view and silently leave a stale definition online.
    fn owns(&self, comment: &str) -> Result<bool> {
        let Some(signature) = comment.strip_prefix(&self.owner) else {
            return Ok(false);
        };
        let digest = signature.strip_suffix(BLOCKED_SUFFIX).unwrap_or(signature);
        if digest.len() != 64 || !digest.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(Error::Config(format!(
                "Snowflake companion view '{}' has an invalid ownership signature",
                self.name
            )));
        }

        Ok(true)
    }

    /// Returns the sole owned view. Creation requires both names to be free of
    /// foreign objects; raw-only tables and cleanup must leave them untouched.
    async fn existing<T: TokenProvider>(
        &self,
        sql: &SqlClient<T>,
        lookup: Lookup,
    ) -> Result<Option<(String, String)>> {
        let objects = sql.objects_starting_with(&self.name).await?;
        let mut existing = None;
        let mut foreign = None;
        for (name, kind, comment) in objects {
            if name != self.name && name != self.pending {
                continue;
            }
            if kind != "VIEW" || !self.owns(&comment)? {
                foreign = Some(name);
                continue;
            }
            if existing.is_some() {
                return Err(Error::Config(format!(
                    "Snowflake companion view '{}' has both public and pending objects; resolve \
                     the ambiguous state before retrying",
                    self.name
                )));
            }
            existing = Some((name, comment));
        }
        let reject_foreign = match lookup {
            Lookup::Create => true,
            Lookup::Reconcile => existing.is_some(),
            Lookup::OwnedOnly => false,
        };
        if reject_foreign && let Some(name) = foreign {
            return Err(Error::Config(format!(
                "Snowflake object '{name}' conflicts with an ETL companion view; use an unused \
                 destination namespace or resolve the collision"
            )));
        }
        Ok(existing)
    }

    /// Publishes ownership, mapping, and SQL together; replacement preserves
    /// grants.
    async fn create<T: TokenProvider>(
        &self,
        sql: &SqlClient<T>,
        name: &str,
        columns: &[String],
        query: &str,
        marker: &str,
        replace: bool,
    ) -> Result<()> {
        // A plain CREATE fails safely if an unseen or concurrently created
        // object occupies the name. Only a verified owned object is replaced.
        let replace_clause = if replace { "or replace " } else { "" };
        let grants = if replace { "copy grants " } else { "" };
        sql.execute_ddl(&format!(
            "create {replace_clause}view {} ({}) {grants}comment = {} as {query}",
            sql.fully_qualified_name(name),
            columns.join(", "),
            quote_string_literal(marker),
        ))
        .await
    }

    /// Renames within the same schema without replacing an occupied target
    /// name.
    async fn rename<T: TokenProvider>(
        &self,
        sql: &SqlClient<T>,
        from: &str,
        to: &str,
    ) -> Result<()> {
        sql.execute_ddl(&format!(
            "alter view {} rename to {}",
            sql.fully_qualified_name(from),
            sql.fully_qualified_name(to)
        ))
        .await
    }
}

#[cfg(test)]
mod tests {
    use etl::schema::{TableId, TableName};

    use crate::{snowflake::view::CompanionView, table_name::try_stringify_table_name};

    #[test]
    fn ownership_requires_an_exact_fingerprint_and_optional_block_marker() {
        let view = CompanionView::new(&"150".into(), TableId::new(42), "PUBLIC_USERS");
        let marker = format!("{}{}", view.owner, "a".repeat(64));
        assert!(view.owns(&marker).unwrap());
        assert!(view.owns(&format!("{marker}:blocked")).unwrap());
        assert!(!view.owns(&format!("{}:blocked", marker.replace("150", "151"))).unwrap());

        assert!(view.owns(&format!("{marker}:blocked:blocked")).is_err());
        assert!(view.owns(&format!("{marker}:unknown")).is_err());
        assert!(view.owns(&format!("{}:blocked", view.owner)).is_err());
        assert!(view.owns(&format!("{}{}:blocked", view.owner, "z".repeat(64))).is_err());
    }

    #[test]
    fn companion_names_do_not_collide_with_encoded_source_names() {
        let view = CompanionView::new(&"150".into(), TableId::new(42), "PUBLIC_USERS");
        assert_eq!(view.owner, "supabase-etl:view:v1:[150,42,\"PUBLIC_USERS\"]:");
        let long = format!("a{}b", "_".repeat(61));
        let parts = [
            "public",
            "users",
            "users_current",
            "users_current_pending",
            "_users",
            "users_",
            "_",
            "A_B",
            "current",
            "schéma",
            "用户",
            &long,
        ];
        let raw = parts
            .iter()
            .flat_map(|schema| {
                parts.iter().map(move |table| {
                    try_stringify_table_name(&TableName::new((*schema).into(), (*table).into()))
                        .ok()
                        .map(|name| name.to_uppercase())
                })
            })
            .flatten()
            .collect::<std::collections::HashSet<_>>();
        let pipeline_id = "1".into();
        for length in [239, 240] {
            let name = "é".repeat(length);
            let view = CompanionView::new(&pipeline_id, TableId::new(1), &name);
            assert_eq!(view.name.starts_with("_ETL_"), length == 240);
            assert!(view.pending.chars().count() <= 255);
        }
        let mut views = std::collections::HashSet::new();
        for name in &raw {
            let view = CompanionView::new(&pipeline_id, TableId::new(1), name);
            assert!(view.pending.chars().count() <= 255);
            assert!(!raw.contains(&view.name));
            assert!(!raw.contains(&view.pending));
            assert!(views.insert(view.name));
            assert!(views.insert(view.pending));
        }
    }
}
