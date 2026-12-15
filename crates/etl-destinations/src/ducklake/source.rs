//! Source continuity and commit-time ownership for DuckLake replication.

use etl::{
    destination::{ReplicationSource, SourceWalHistory},
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
    pipeline::PipelineId,
    schema::PgLsn,
};
use metrics::counter;
use pg_escape::quote_identifier;
use rand::Rng;
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool};
use tracing::info;
use url::Url;

use crate::{
    ducklake::{
        metrics::{
            ETL_DUCKLAKE_LEGACY_ADOPTION_ATTEMPTS_TOTAL, ETL_DUCKLAKE_LEGACY_ADOPTIONS_TOTAL,
        },
        replay_epoch::{ResumedTables, validate_resumed_tables},
    },
    retry::classified_error,
};

/// A catalog error while establishing or checking replay ownership.
pub(super) fn catalog_error(error: sqlx::Error) -> EtlError {
    classified_error(
        ErrorKind::DestinationQueryFailed,
        "DuckLake replay source query failed",
        error,
    )
}

/// A source cannot resume from the saved lake state.
pub(super) fn resync_required() -> EtlError {
    etl_error!(
        ErrorKind::InvalidState,
        "DuckLake replay source requires a full resync",
        "Stop the pipeline, reset all table states for resync and clear the apply checkpoint \
         before restarting"
    )
}

/// Tags both libpq and direct SQLx sessions with the same per-instance ID.
/// The direct catalog endpoint preserves PostgreSQL startup options.
pub(super) fn writer_catalog_url(url: &Url, writer: &str) -> Url {
    let mut tagged = url.clone();
    let mut options = String::new();
    tagged.query_pairs_mut().clear().extend_pairs(url.query_pairs().filter(|(key, value)| {
        if key == "options" {
            options = value.to_string();
            return false;
        }
        true
    }));
    tagged.query_pairs_mut().append_pair("options", &format!("{options} -c etl.writer={writer}"));
    // libpq and tokio-postgres decode percent escapes but treat '+' literally.
    let encoded = tagged.query().unwrap_or_default().replace('+', "%20");
    tagged.set_query(Some(&encoded));
    tagged
}

/// Holds the admission lock. A lost session can be replaced only if another
/// writer has not taken ownership in the meantime.
pub(super) async fn acquire_writer_session(pool: &PgPool, key: &str) -> EtlResult<PgConnection> {
    let mut connection = pool.acquire().await.map_err(catalog_error)?.detach();
    // Bound half-open sessions when a worker host disappears without a FIN.
    sqlx::raw_sql(
        "set tcp_keepalives_idle = 30; set tcp_keepalives_interval = 10; set tcp_keepalives_count \
         = 3",
    )
    .execute(&mut connection)
    .await
    .map_err(catalog_error)?;
    let locked: bool = sqlx::query_scalar("select pg_try_advisory_lock(hashtextextended($1, 0))")
        .bind(key)
        .fetch_one(&mut connection)
        .await
        .map_err(catalog_error)?;

    if !locked {
        return Err(etl_error!(
            ErrorKind::ReplicationSlotInUse,
            "Another process owns this DuckLake replay source"
        ));
    }

    Ok(connection)
}

/// A pipeline's current replay generation and writer admission session.
pub(super) struct ReplaySource {
    connection: PgConnection,
    lock_key: String,
    pub(super) pipeline_id: PipelineId,
    pub(super) generation: String,
    branch: String,
    server_start: String,
}

impl ReplaySource {
    /// Validates continuity and transfers write authority in one transaction.
    pub(super) async fn open(
        pool: &PgPool,
        schema: &str,
        namespace: Option<&str>,
        pipeline_id: &PipelineId,
        source: ReplicationSource<'_>,
        resumed: &ResumedTables<'_>,
        checkpoint: Option<PgLsn>,
    ) -> EtlResult<Self> {
        let history = source.history().await?;
        let namespace = namespace.unwrap_or_default();
        let lock_key = serde_json::to_string(&(schema, namespace, pipeline_id.as_str()))
            .expect("a tuple of strings is serializable");
        let mut connection = acquire_writer_session(pool, &lock_key).await?;
        let mut tx = connection.begin().await.map_err(catalog_error)?;
        let table = format!("{}.__etl_replay_sources", quote_identifier(schema));
        let query = format!(
            "select branch, server_start, generation, through_lsn <= $3::text::pg_lsn from {table}
            where namespace = $1 and pipeline_id = $2"
        );
        let prior: Option<(String, Option<String>, String, bool)> =
            sqlx::query_as(AssertSqlSafe(query))
                .bind(namespace)
                .bind(pipeline_id.as_str())
                .bind(history.tip().to_string())
                .fetch_optional(&mut *tx)
                .await
                .map_err(catalog_error)?;

        // Two restorations of one backup can share even their fork point.
        // Require the same running server and exact branch on automatic resume.
        let legacy = prior.is_none() && !resumed.is_empty();
        let generation = match prior {
            Some((branch, Some(start), generation, true))
                if branch == history.branch()
                    && start == history.server_start()
                    && checkpoint.is_none_or(|lsn| lsn <= history.tip()) =>
            {
                generation
            }
            _ if resumed.is_empty() && checkpoint.is_none() => {
                format!("{:032x}", rand::rng().random::<u128>())
            }
            None if legacy => {
                // Older catalogs never recorded a source identity. Accept this
                // deployment as the baseline only during its first binding.
                counter!(ETL_DUCKLAKE_LEGACY_ADOPTION_ATTEMPTS_TOTAL).increment(1);
                if checkpoint.is_some_and(|lsn| lsn > history.tip())
                    || !resumed.covers_handoffs(history.tip())
                {
                    return Err(resync_required());
                }

                source.verify_apply_slot(pipeline_id, checkpoint, resumed.states()).await?;
                let generation = format!("{:032x}", rand::rng().random::<u128>());
                resumed.adopt_legacy(&mut tx, schema, pipeline_id, &generation).await?;

                generation
            }
            _ => return Err(resync_required()),
        };

        let catalog = quote_identifier(schema);
        // This UPDATE conflicts with the shared row lock taken by each snapshot
        // and epoch transaction. Old transactions finish first or fail closed.
        let retire = format!(
            "update {catalog}.__etl_replay_writers set retired = true
            where writer = (select writer from {table} where namespace = $1 and pipeline_id = $2)
            and writer <> current_setting('etl.writer')"
        );
        sqlx::query(AssertSqlSafe(retire))
            .bind(namespace)
            .bind(pipeline_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(catalog_error)?;
        let register = format!(
            "insert into {catalog}.__etl_replay_writers (writer, backend)
            values (current_setting('etl.writer'), pg_backend_pid())
            on conflict (writer) do update set backend = excluded.backend where not \
             __etl_replay_writers.retired"
        );
        if sqlx::query(AssertSqlSafe(register))
            .execute(&mut *tx)
            .await
            .map_err(catalog_error)?
            .rows_affected()
            != 1
        {
            return Err(resync_required());
        }

        // Wait for earlier writers before validating their last committed
        // changes. A failed check also rolls back the ownership transfer.
        validate_resumed_tables(&mut tx, schema, pipeline_id, &generation, resumed).await?;

        // Keep the last observed startup tip as a lower bound for this
        // server. The apply checkpoint covers later durable stream progress.
        let query = format!(
            "insert into {table} (namespace, pipeline_id, branch, server_start, generation, \
             writer, through_lsn)
            values ($1, $2, $3, $4, $5, current_setting('etl.writer'), $6::text::pg_lsn)
            on conflict (namespace, pipeline_id) do update set branch = excluded.branch,
            through_lsn = excluded.through_lsn,
            server_start = excluded.server_start, generation = excluded.generation, writer = \
             excluded.writer"
        );
        sqlx::query(AssertSqlSafe(query))
            .bind(namespace)
            .bind(pipeline_id.as_str())
            .bind(history.branch())
            .bind(history.server_start())
            .bind(&generation)
            .bind(history.tip().to_string())
            .execute(&mut *tx)
            .await
            .map_err(catalog_error)?;
        tx.commit().await.map_err(catalog_error)?;

        if legacy {
            counter!(ETL_DUCKLAKE_LEGACY_ADOPTIONS_TOTAL).increment(1);
            info!(%pipeline_id, "adopted existing DuckLake replay state");
        }

        Ok(Self {
            connection,
            lock_key,
            pipeline_id: pipeline_id.clone(),
            generation,
            branch: history.branch().to_owned(),
            server_start: history.server_start().to_owned(),
        })
    }

    /// Rechecks the worker endpoint and replaces a dead admission session
    /// only while this writer still owns its fence.
    pub(super) async fn verify_worker(
        &mut self,
        pool: &PgPool,
        schema: &str,
        id: &PipelineId,
        history: &SourceWalHistory,
    ) -> EtlResult<()> {
        if id != &self.pipeline_id
            || history.branch() != self.branch
            || history.server_start() != self.server_start
        {
            return Err(resync_required());
        }
        if self.connection.ping().await.is_ok() {
            return Ok(());
        }

        let mut connection = acquire_writer_session(pool, &self.lock_key).await?;
        let query = format!(
            "update {}.__etl_replay_writers set backend = pg_backend_pid()
            where writer = current_setting('etl.writer') and not retired",
            quote_identifier(schema)
        );
        if sqlx::query(AssertSqlSafe(query))
            .execute(&mut connection)
            .await
            .map_err(catalog_error)?
            .rows_affected()
            != 1
        {
            return Err(resync_required());
        }
        self.connection = connection;
        Ok(())
    }
}

/// Installs commit guards on the catalog tables mutated by ETL. Catalog
/// maintenance and unbound destination setup run without a registered writer.
pub(super) async fn ensure_replay_sources(pool: &PgPool, schema: &str) -> EtlResult<()> {
    let schema = quote_identifier(schema);
    let ddl = include_str!("replay_source.sql").replace("@schema@", &schema);
    sqlx::raw_sql(AssertSqlSafe(ddl)).execute(pool).await.map_err(catalog_error)?;
    Ok(())
}
