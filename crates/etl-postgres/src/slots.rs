//! Naming and cleanup helpers for ETL logical replication slots.

use std::{fmt::Display, time::Duration};

use sqlx::{PgPool, error::DatabaseError};
use thiserror::Error;
use tokio::time::{Instant, sleep};
use tokio_postgres::types::Oid;
use tracing::{debug, warn};

use crate::schema::TableId;

/// Maximum length for a Postgres replication slot name in bytes.
const MAX_SLOT_NAME_LENGTH: usize = 63;

/// Prefix used for apply-worker replication slots.
pub const APPLY_WORKER_PREFIX: &str = "supabase_etl_apply";
/// Prefix used for table-sync-worker replication slots.
pub const TABLE_SYNC_WORKER_PREFIX: &str = "supabase_etl_table_sync";

/// Combined length of the two underscores surrounding the pipeline ID.
const TABLE_SYNC_SLOT_SEPARATOR_LENGTH: usize = 2;
/// Maximum decimal length of a PostgreSQL table OID (`u32::MAX`).
const MAX_TABLE_OID_LENGTH: usize = 10;
/// How long pipeline slot cleanup keeps retrying.
///
/// `pg_terminate_backend` only signals the walsender, and dropping a slot
/// fails while its walsender has not exited yet. A walsender stuck writing to
/// a dead peer can take seconds to exit.
const SLOT_CLEANUP_TIMEOUT: Duration = Duration::from_secs(10);
/// Pause between pipeline slot cleanup attempts.
const SLOT_CLEANUP_RETRY_INTERVAL: Duration = Duration::from_millis(100);
/// SQLSTATE `object_in_use`, raised when dropping a slot that a walsender
/// still holds.
const OBJECT_IN_USE_SQLSTATE: &str = "55006";

/// Room for the pipeline ID after the slot prefix, separators, and table OID.
const MAX_PIPELINE_ID_LENGTH: usize = MAX_SLOT_NAME_LENGTH
    - TABLE_SYNC_WORKER_PREFIX.len()
    - TABLE_SYNC_SLOT_SEPARATOR_LENGTH
    - MAX_TABLE_OID_LENGTH;

/// A pipeline ID cannot be represented in every generated replication slot
/// name.
#[derive(Debug, Error)]
#[error(
    "Pipeline ID must contain 1 to {} lowercase ASCII letters, numbers, or underscores.",
    MAX_PIPELINE_ID_LENGTH
)]
pub struct PipelineIdError;

/// Validates an exact pipeline ID against PostgreSQL replication slot bounds.
///
/// Reserves space for the largest table OID so any table can be synchronized.
pub fn validate_pipeline_id(pipeline_id: &str) -> Result<(), PipelineIdError> {
    if pipeline_id.is_empty()
        || pipeline_id.len() > MAX_PIPELINE_ID_LENGTH
        || !pipeline_id
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    {
        return Err(PipelineIdError);
    }

    Ok(())
}

/// Error type for slot operations.
#[derive(Debug, Error)]
pub enum EtlReplicationSlotError {
    /// The generated slot name exceeded Postgres's slot-name length limit.
    #[error("Invalid slot name length: {0}")]
    InvalidSlotNameLength(String),

    /// The slot name did not match an ETL slot naming pattern.
    #[error("Invalid slot name: {0}")]
    InvalidSlotName(String),
}

/// Parsed representation of a replication slot name.
///
/// Pipeline identities are embedded verbatim. PostgreSQL validates allowed
/// slot-name characters when the slot is created.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EtlReplicationSlot {
    /// Apply worker slot for a pipeline.
    Apply {
        /// Pipeline that owns the slot.
        pipeline_id: String,
    },
    /// Table sync worker slot for a pipeline and table.
    TableSync {
        /// Pipeline that owns the slot.
        pipeline_id: String,
        /// Source table copied by the table-sync worker.
        table_id: TableId,
    },
}

impl EtlReplicationSlot {
    /// Creates a new [`EtlReplicationSlot`] for the apply worker.
    pub fn for_apply_worker(pipeline_id: impl Display) -> Self {
        Self::Apply { pipeline_id: pipeline_id.to_string() }
    }

    /// Creates a new [`EtlReplicationSlot`] for the table sync worker.
    pub fn for_table_sync_worker(pipeline_id: impl Display, table_id: TableId) -> Self {
        Self::TableSync { pipeline_id: pipeline_id.to_string(), table_id }
    }

    /// Returns the prefix of apply sync slot for a pipeline.
    pub fn apply_prefix(pipeline_id: impl Display) -> Result<String, EtlReplicationSlotError> {
        let prefix = format!("{APPLY_WORKER_PREFIX}_{pipeline_id}");

        if prefix.len() >= MAX_SLOT_NAME_LENGTH {
            return Err(EtlReplicationSlotError::InvalidSlotNameLength(prefix));
        }

        Ok(prefix)
    }

    /// Returns the prefix of table sync slots for a pipeline.
    pub fn table_sync_prefix(pipeline_id: impl Display) -> Result<String, EtlReplicationSlotError> {
        let prefix = format!("{TABLE_SYNC_WORKER_PREFIX}_{pipeline_id}_");

        if prefix.len() >= MAX_SLOT_NAME_LENGTH {
            return Err(EtlReplicationSlotError::InvalidSlotNameLength(prefix));
        }

        Ok(prefix)
    }
}

impl TryFrom<&str> for EtlReplicationSlot {
    type Error = EtlReplicationSlotError;

    fn try_from(slot_name: &str) -> Result<Self, Self::Error> {
        if let Some(rest) = slot_name.strip_prefix(APPLY_WORKER_PREFIX) {
            let rest = rest
                .strip_prefix('_')
                .ok_or_else(|| EtlReplicationSlotError::InvalidSlotName(slot_name.into()))?;
            if rest.is_empty() {
                return Err(EtlReplicationSlotError::InvalidSlotName(slot_name.to_owned()));
            }

            return Ok(EtlReplicationSlot::for_apply_worker(rest));
        }

        if let Some(rest) = slot_name.strip_prefix(TABLE_SYNC_WORKER_PREFIX) {
            let rest = rest
                .strip_prefix('_')
                .ok_or_else(|| EtlReplicationSlotError::InvalidSlotName(slot_name.into()))?;
            let mut parts = rest.rsplitn(2, '_');
            let table_id_str = parts
                .next()
                .ok_or_else(|| EtlReplicationSlotError::InvalidSlotName(slot_name.into()))?;
            let pipeline_id_str = parts
                .next()
                .ok_or_else(|| EtlReplicationSlotError::InvalidSlotName(slot_name.into()))?;

            if pipeline_id_str.is_empty() {
                return Err(EtlReplicationSlotError::InvalidSlotName(slot_name.to_owned()));
            }
            let table_oid: Oid = table_id_str
                .parse()
                .ok()
                .ok_or_else(|| EtlReplicationSlotError::InvalidSlotName(slot_name.into()))?;

            return Ok(EtlReplicationSlot::for_table_sync_worker(
                pipeline_id_str,
                TableId::new(table_oid),
            ));
        }

        Err(EtlReplicationSlotError::InvalidSlotName(slot_name.into()))
    }
}

impl TryFrom<EtlReplicationSlot> for String {
    type Error = EtlReplicationSlotError;

    fn try_from(slot: EtlReplicationSlot) -> Result<Self, Self::Error> {
        let slot_name = match slot {
            EtlReplicationSlot::Apply { pipeline_id } => {
                format!("{APPLY_WORKER_PREFIX}_{pipeline_id}")
            }
            EtlReplicationSlot::TableSync { pipeline_id, table_id } => {
                format!("{TABLE_SYNC_WORKER_PREFIX}_{pipeline_id}_{}", table_id.into_inner())
            }
        };

        if slot_name.len() > MAX_SLOT_NAME_LENGTH {
            return Err(EtlReplicationSlotError::InvalidSlotNameLength(slot_name));
        }

        Ok(slot_name)
    }
}

/// Returns whether a slot drop failed because a walsender still holds the
/// slot.
fn is_slot_in_use(error: &sqlx::Error) -> bool {
    error.as_database_error().and_then(DatabaseError::code).as_deref()
        == Some(OBJECT_IN_USE_SQLSTATE)
}

/// Deletes all replication slots for a given pipeline.
///
/// This function deletes both the apply worker slot and all table sync worker
/// slots associated with the pipeline.
///
/// The cleanup derives slot names directly from `pipeline_id`: the apply worker
/// slot is matched exactly and table sync worker slots are matched by the known
/// slot prefix followed by a numeric table OID in the current database. This
/// also allows cleanup after source-side ETL metadata has been deleted,
/// without threading table IDs through every caller.
///
/// The tradeoff is that this function identifies slots by our naming convention
/// rather than by state stored in ETL tables. If a user-created replication
/// slot happens to reuse one of these ETL slot names, it could be deleted too.
///
/// This function forcefully terminates active walsender processes and drops
/// slots even if they are active. While a terminated walsender still holds a
/// slot, it repeats both steps until the drop succeeds or
/// [`SLOT_CLEANUP_TIMEOUT`] passes. Any other error returns at once.
///
/// If the slot name can't be computed, this function logs a warning and skips
/// deletion.
pub async fn delete_pipeline_replication_slots(
    pool: &PgPool,
    pipeline_id: impl Display,
) -> sqlx::Result<()> {
    let pipeline_id = pipeline_id.to_string();
    let Ok(apply_slot_name) = String::try_from(EtlReplicationSlot::for_apply_worker(&pipeline_id))
    else {
        warn!(%pipeline_id, "could not derive apply-worker replication slot name during cleanup");
        return Ok(());
    };
    let Ok(table_sync_prefix) = EtlReplicationSlot::table_sync_prefix(&pipeline_id) else {
        warn!(%pipeline_id, "could not derive table-sync replication slot prefix during cleanup");
        return Ok(());
    };

    let deadline = Instant::now() + SLOT_CLEANUP_TIMEOUT;

    loop {
        // Phase 1: terminate active walsender processes for the ETL-managed
        // slots associated with this pipeline id. We use both the exact apply
        // slot name and the table-sync prefix so cleanup can still succeed even
        // if ETL metadata was already removed.
        let terminate_query = r#"
            select pg_terminate_backend(r.active_pid)
            from pg_replication_slots r
            where r.database = current_database()
              and (r.slot_name = $1 or (
                  starts_with(r.slot_name::text, $2)
                  and substr(r.slot_name::text, length($2) + 1) ~ '^[0-9]+$'
              ))
              and r.active = true
              and r.active_pid is not null;
            "#;
        let result = sqlx::query(terminate_query)
            .bind(&apply_slot_name)
            .bind(&table_sync_prefix)
            .execute(pool)
            .await;
        if let Err(err) = result {
            warn!(%pipeline_id, %err, "could not terminate backend(s) using replication slot(s) that have to be deleted");
        }

        // Phase 2: drop all matching replication slots. This fails while a
        // terminated walsender still holds its slot, so the loop retries.
        let drop_query = r#"
            select pg_drop_replication_slot(r.slot_name)
            from pg_replication_slots r
            where r.database = current_database()
              and (r.slot_name = $1 or (
                  starts_with(r.slot_name::text, $2)
                  and substr(r.slot_name::text, length($2) + 1) ~ '^[0-9]+$'
              ));
            "#;
        let result = sqlx::query(drop_query)
            .bind(&apply_slot_name)
            .bind(&table_sync_prefix)
            .execute(pool)
            .await;

        match result {
            Ok(_) => return Ok(()),
            Err(err)
                if is_slot_in_use(&err)
                    && Instant::now() + SLOT_CLEANUP_RETRY_INTERVAL < deadline =>
            {
                debug!(%pipeline_id, %err, "retrying replication slot cleanup");

                sleep(SLOT_CLEANUP_RETRY_INTERVAL).await;
            }
            Err(err) => {
                warn!(%pipeline_id, %err, "could not drop replication slot(s) for pipeline");

                return Err(err);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        schema::TableId,
        slots::{
            APPLY_WORKER_PREFIX, EtlReplicationSlot, EtlReplicationSlotError,
            MAX_PIPELINE_ID_LENGTH, MAX_SLOT_NAME_LENGTH, TABLE_SYNC_WORKER_PREFIX,
            validate_pipeline_id,
        },
    };

    /// IDs retain their exact contents while fitting PostgreSQL slot syntax.
    #[test]
    fn pipeline_id_validation_preserves_supported_strings() {
        for id in ["1", "00150", "03dg2o5teb2eucxr9ggh3uie6", "_", "_a", "a_"] {
            validate_pipeline_id(id).unwrap();
        }
        for id in ["", "A", "pipeline-example", "a.b", "a/b", "a b", "a\0b", "é"] {
            validate_pipeline_id(id).unwrap_err();
        }
    }

    /// The full table OID fits at the pipeline-ID length boundary.
    #[test]
    fn pipeline_id_validation_reserves_the_largest_table_oid() {
        let id = "a".repeat(MAX_PIPELINE_ID_LENGTH);
        validate_pipeline_id(&id).unwrap();
        let apply: String = EtlReplicationSlot::for_apply_worker(&id).try_into().unwrap();
        let sync: String = EtlReplicationSlot::for_table_sync_worker(&id, TableId::new(u32::MAX))
            .try_into()
            .unwrap();
        assert!(apply.len() <= MAX_SLOT_NAME_LENGTH);
        assert_eq!(sync.len(), MAX_SLOT_NAME_LENGTH);
        validate_pipeline_id(&(id + "a")).unwrap_err();
    }

    #[test]
    fn apply_worker_slot_name() {
        let pipeline_id = 1;
        let result: String = EtlReplicationSlot::for_apply_worker(pipeline_id).try_into().unwrap();

        assert!(result.starts_with(APPLY_WORKER_PREFIX));
        assert!(result.len() <= MAX_SLOT_NAME_LENGTH);
        assert_eq!(result, "supabase_etl_apply_1");
    }

    #[test]
    fn table_sync_slot_name() {
        let pipeline_id = 1;
        let result: String =
            EtlReplicationSlot::for_table_sync_worker(pipeline_id, TableId::new(123))
                .try_into()
                .unwrap();

        assert!(result.starts_with(TABLE_SYNC_WORKER_PREFIX));
        assert!(result.len() <= MAX_SLOT_NAME_LENGTH);
        assert_eq!(result, "supabase_etl_table_sync_1_123");
    }

    #[test]
    fn slot_name_length_validation() {
        // Test that normal slot names are within limits Max u64
        let pipeline_id = 9223372036854775807_u64;
        // Max u32
        let result: Result<String, EtlReplicationSlotError> =
            EtlReplicationSlot::for_table_sync_worker(pipeline_id, TableId::new(4294967295))
                .try_into();
        assert!(result.is_ok());

        let slot_name = result.unwrap();
        assert!(slot_name.len() <= MAX_SLOT_NAME_LENGTH);

        // The longest possible slot name with current prefixes should still be
        // valid
        assert_eq!(slot_name, "supabase_etl_table_sync_9223372036854775807_4294967295");
        assert!(slot_name.len() <= MAX_SLOT_NAME_LENGTH);
    }

    #[test]
    fn apply_sync_slot_prefix() {
        let prefix = EtlReplicationSlot::apply_prefix(42).unwrap();
        assert_eq!(prefix, "supabase_etl_apply_42");
    }

    #[test]
    fn table_sync_slot_prefix() {
        let prefix = EtlReplicationSlot::table_sync_prefix(42).unwrap();
        assert_eq!(prefix, "supabase_etl_table_sync_42_");
    }

    #[test]
    fn parse_apply_slot() {
        let parsed = EtlReplicationSlot::try_from("supabase_etl_apply_13").unwrap();
        assert_eq!(parsed, EtlReplicationSlot::Apply { pipeline_id: "13".to_owned() });
    }

    #[test]
    fn parse_table_sync_slot() {
        let parsed = EtlReplicationSlot::try_from("supabase_etl_table_sync_7_12345").unwrap();
        assert_eq!(
            parsed,
            EtlReplicationSlot::TableSync {
                pipeline_id: "7".to_owned(),
                table_id: TableId::new(12345_u32)
            }
        );
    }

    #[test]
    fn parse_invalid_slot() {
        assert!(EtlReplicationSlot::try_from("unknown_slot").is_err());
        assert!(EtlReplicationSlot::try_from("supabase_etl_apply_").is_err());
        assert!(EtlReplicationSlot::try_from("supabase_etl_table_sync_abc").is_err());
    }
}
