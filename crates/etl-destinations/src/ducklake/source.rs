//! Durable source WAL ownership and progress outside the source's restore
//! domain.

use etl::{
    destination::SourceWalHistory,
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
    pipeline::PipelineId,
    schema::PgLsn,
};
use pg_escape::quote_identifier;
use rand::Rng;
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool};

use crate::retry::classified_error;

/// A catalog error while establishing or advancing source replay history.
pub(super) fn catalog_error(error: sqlx::Error) -> EtlError {
    classified_error(
        ErrorKind::DestinationQueryFailed,
        "DuckLake replay source query failed",
        error,
    )
}

/// Requires a full synchronization before replacing the replay source.
fn resync_required() -> EtlError {
    etl_error!(
        ErrorKind::InvalidState,
        "DuckLake replay source requires a full resync",
        "Stop the pipeline, reset all table states for resync and clear the apply checkpoint \
         before restarting"
    )
}

/// Returns the qualified pipeline source binding table.
fn source_table(schema: &str) -> String {
    format!("{}.__etl_replay_sources", quote_identifier(schema))
}

/// A catalog connection exclusively held by a running pipeline.
///
/// A session advisory lock fences a second process pointed at the same lake
/// from resetting ownership while this process still has accepted writes.
pub(super) struct ReplaySource {
    connection: PgConnection,
    table: String,
    namespace: String,
    pub(super) pipeline_id: PipelineId,
    /// Identifies tables bound since the last divergent full resync.
    pub(super) generation: String,
    branch: String,
    through: PgLsn,
}

impl ReplaySource {
    /// Validates durable progress before binding this pipeline to the current
    /// branch.
    pub(super) async fn open(
        pool: &PgPool,
        schema: &str,
        namespace: Option<&str>,
        pipeline_id: &PipelineId,
        history: &SourceWalHistory,
        full_copy: bool,
        checkpoint: Option<PgLsn>,
    ) -> EtlResult<Self> {
        let table = source_table(schema);
        let namespace = namespace.unwrap_or_default().to_owned();
        // Detaching closes the underlying session on drop, including startup
        // errors.
        let mut connection = pool.acquire().await.map_err(catalog_error)?.detach();
        let lock_key = serde_json::to_string(&(schema, &namespace, pipeline_id.as_str()))
            .expect("a tuple of strings is serializable");
        let locked: bool =
            sqlx::query_scalar("select pg_try_advisory_lock(hashtextextended($1, 0))")
                .bind(lock_key)
                .fetch_one(&mut connection)
                .await
                .map_err(catalog_error)?;
        if !locked {
            return Err(etl_error!(
                ErrorKind::ReplicationSlotInUse,
                "Another process owns this DuckLake replay source"
            ));
        }
        let query = format!(
            "select branch, through_lsn::text, generation from {table} where namespace = $1 and \
             pipeline_id = $2"
        );
        let prior: Option<(String, String, String)> = sqlx::query_as(AssertSqlSafe(query))
            .bind(&namespace)
            .bind(pipeline_id.as_str())
            .fetch_optional(&mut connection)
            .await
            .map_err(catalog_error)?;
        let new_generation = || format!("{:032x}", rand::rng().random::<u128>());
        let (through, generation) = match prior {
            Some((branch, lsn, generation)) => {
                let durable: PgLsn = lsn.parse().map_err(|_| {
                    etl_error!(ErrorKind::InvalidState, "Invalid catalog WAL position")
                })?;
                let required = durable.max(checkpoint.unwrap_or(PgLsn::from(0)));
                if history.contains(&branch, required) {
                    (required, generation)
                } else if full_copy && checkpoint.is_none() {
                    (PgLsn::from(0), new_generation())
                } else {
                    return Err(resync_required());
                }
            }
            None if full_copy && checkpoint.is_none() => (PgLsn::from(0), new_generation()),
            None => return Err(resync_required()),
        };
        let query = format!(
            "insert into {table} (namespace, pipeline_id, branch, through_lsn, generation)
            values ($1, $2, $3, $4::text::pg_lsn, $5) on conflict (namespace, pipeline_id)
            do update set branch = excluded.branch, through_lsn = excluded.through_lsn, generation \
             = excluded.generation"
        );
        sqlx::query(AssertSqlSafe(query))
            .bind(&namespace)
            .bind(pipeline_id.as_str())
            .bind(history.branch())
            .bind(through.to_string())
            .bind(&generation)
            .execute(&mut connection)
            .await
            .map_err(catalog_error)?;
        Ok(Self {
            connection,
            table,
            namespace,
            pipeline_id: pipeline_id.clone(),
            branch: history.branch().to_owned(),
            through,
            generation,
        })
    }

    /// Rejects a changed worker endpoint before it can consume a slot.
    ///
    /// Re-enter pipeline startup to adopt a compatible new timeline after
    /// all work from the previous connection has drained.
    pub(super) fn verify_worker(
        &self,
        id: &PipelineId,
        history: &SourceWalHistory,
    ) -> EtlResult<()> {
        if id != &self.pipeline_id
            || history.branch() != self.branch
            || !history.contains(&self.branch, self.through)
        {
            return Err(etl_error!(
                ErrorKind::InvalidState,
                "DuckLake worker source changed",
                "Restart the pipeline to validate the source history before resuming"
            ));
        }
        Ok(())
    }

    /// Records a required WAL prefix before any dependent lake mutation.
    ///
    /// A crash between this update and the lake commit can require a
    /// conservative resync. It cannot authorize applying an old watermark
    /// to a divergent branch.
    pub(super) async fn observe(&mut self, through: PgLsn) -> EtlResult<()> {
        if through <= self.through {
            // A disconnected session loses its advisory lock. Replayed work
            // must observe that loss even when the frontier already covers it.
            self.connection.ping().await.map_err(catalog_error)?;
            return Ok(());
        }
        let query = format!(
            "update {} set through_lsn = $3::text::pg_lsn where namespace = $1 and pipeline_id = \
             $2",
            self.table
        );
        let updated = sqlx::query(AssertSqlSafe(query))
            .bind(&self.namespace)
            .bind(self.pipeline_id.as_str())
            .bind(through.to_string())
            .execute(&mut self.connection)
            .await
            .map_err(catalog_error)?;
        if updated.rows_affected() != 1 {
            return Err(resync_required());
        }
        self.through = through;
        Ok(())
    }
}

/// Creates the catalog binding for new and existing installations.
pub(super) async fn ensure_replay_sources(pool: &PgPool, schema: &str) -> EtlResult<()> {
    let table = source_table(schema);
    sqlx::query(AssertSqlSafe(format!(
        "create table if not exists {table} (
        namespace text not null, pipeline_id text not null, branch text not null,
        through_lsn pg_lsn not null, generation text not null, primary key (namespace, \
         pipeline_id))"
    )))
    .execute(pool)
    .await
    .map_err(catalog_error)?;
    Ok(())
}
