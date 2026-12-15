//! Replay bookkeeping uses a direct catalog connection. Each transition is a
//! single atomic SQL statement, so autocommit and prepared-statement caching
//! avoid explicit transaction round trips in copy and streaming replay checks.

use etl::{
    error::{ErrorKind, EtlResult},
    etl_error,
    pipeline::PipelineId,
    schema::{PgLsn, TableId},
    store::{TableState, TableStates},
};
use pg_escape::quote_identifier;
use rand::Rng;
use sqlx::{AssertSqlSafe, PgConnection, PgPool};

use crate::{
    ducklake::{
        DuckLakeTableName,
        source::{catalog_error, resync_required},
    },
    retry::{classified_error, classified_error_with_detail},
};

/// Replay epoch assigned to rows written before epoch tracking existed.
pub(super) const LEGACY_REPLAY_EPOCH: &str = "__legacy__";

/// Metadata catalog table storing replay epoch transitions per DuckLake table.
const REPLAY_EPOCHS_TABLE: &str = "__etl_replay_epochs";

/// Returns the quoted metadata table name for replay epochs.
fn replay_epochs_table_name(metadata_schema: &str) -> String {
    format!("{}.{}", quote_identifier(metadata_schema), quote_identifier(REPLAY_EPOCHS_TABLE))
}

/// Generates a new opaque replay epoch identifier.
fn new_replay_epoch() -> String {
    format!("{:032x}", rand::rng().random::<u128>())
}

/// Ensures the Postgres-backed replay epoch table exists in the DuckLake
/// metadata schema.
pub(super) async fn ensure_replay_epoch_table_exists(
    pool: &PgPool,
    metadata_schema: &str,
) -> EtlResult<()> {
    let table_name = replay_epochs_table_name(metadata_schema);
    let sql = format!(
        r#"create table if not exists {table_name} (
             table_name text primary key,
             replay_epoch text not null,
             pending_replay_epoch text,
             updated_at timestamptz not null default now()
           );"#
    );

    sqlx::query(AssertSqlSafe(sql)).execute(pool).await.map_err(|source| {
        classified_error(
            ErrorKind::DestinationQueryFailed,
            "DuckLake replay epoch table creation failed",
            source,
        )
    })?;

    // A copy or the first upgrade establishes ownership for older rows.
    let sql = format!(
        "alter table {table_name} add column if not exists pending_replay_epoch text, add column \
         if not exists owner_pipeline text, add column if not exists source_generation text, add \
         column if not exists physical_key text,
         add column if not exists source_relation bigint,
         add column if not exists claim_generation text,
         add column if not exists object_id bigint;"
    );
    sqlx::query(AssertSqlSafe(sql)).execute(pool).await.map_err(|source| {
        classified_error(
            ErrorKind::DestinationQueryFailed,
            "DuckLake replay epoch metadata upgrade failed",
            source,
        )
    })?;

    // The historical replay key preserves spelling and, in flat catalogs,
    // joins components with a dot. Neither property identifies a physical
    // DuckDB table unambiguously. Serialize each component independently.
    let index = format!(
        "create unique index if not exists __etl_replay_physical_key
        on {table_name} (physical_key) where physical_key is not null"
    );
    sqlx::query(AssertSqlSafe(index)).execute(pool).await.map_err(catalog_error)?;
    Ok(())
}

/// Identifies the physical object independently of case or embedded dots.
fn physical_key(table: &DuckLakeTableName) -> String {
    serde_json::to_string(&(
        table.namespace().map(str::to_ascii_lowercase),
        table.schema().to_ascii_lowercase(),
        table.table().to_ascii_lowercase(),
    ))
    .expect("a tuple of identifier strings is serializable")
}

/// Parallel arrays for joining the store's synchronized mappings with catalog
/// ownership in a single query.
pub(super) struct ResumedTables<'a> {
    states: &'a TableStates,
    names: Vec<String>,
    relations: Vec<i64>,
    keys: Vec<String>,
    pending: bool,
}

impl<'a> ResumedTables<'a> {
    /// Keeps the slot check and destination mappings on the same store
    /// snapshot.
    pub(super) fn new(states: &'a TableStates) -> Self {
        Self { states, names: Vec::new(), relations: Vec::new(), keys: Vec::new(), pending: false }
    }

    /// Returns the saved table states used to check slot progress.
    pub(super) fn states(&self) -> &TableStates {
        self.states
    }

    /// Records a table that could receive CDC without another copy.
    pub(super) fn push(&mut self, table: &DuckLakeTableName, relation: TableId, pending: bool) {
        self.names.push(table.id());
        self.relations.push(i64::from(relation.into_inner()));
        self.keys.push(physical_key(table));
        self.pending |= pending;
    }

    /// Whether a new source generation can start without reusing any tables.
    pub(super) fn is_empty(&self) -> bool {
        self.names.is_empty()
    }

    /// Checks handoff positions even if no apply checkpoint exists yet.
    pub(super) fn covers_handoffs(&self, tip: PgLsn) -> bool {
        self.states
            .values()
            .all(|state| !matches!(state, TableState::SyncDone {lsn, ..} if *lsn > tip))
    }

    /// Binds the existing live targets once, preserving any replay progress.
    /// A partial match is rolled back with the entire ownership transaction.
    pub(super) async fn adopt_legacy(
        &self,
        connection: &mut PgConnection,
        schema: &str,
        pipeline_id: &PipelineId,
        generation: &str,
    ) -> EtlResult<()> {
        if self.pending {
            return Err(resync_required());
        }

        let sql = include_str!("adopt_legacy.sql").replace("@schema@", &quote_identifier(schema));
        let adopted = sqlx::query(AssertSqlSafe(sql))
            .bind(&self.names)
            .bind(&self.relations)
            .bind(&self.keys)
            .bind(pipeline_id.as_str())
            .bind(generation)
            .bind(LEGACY_REPLAY_EPOCH)
            .execute(connection)
            .await
            .map_err(catalog_error)?
            .rows_affected();

        if usize::try_from(adopted).ok() != Some(self.names.len()) {
            return Err(resync_required());
        }

        Ok(())
    }
}

/// Claims a destination table before its first copy or reset.
///
/// Replacement requires both the original DuckLake object and the source
/// relation that claimed it. A new source generation may remap OIDs. A missing
/// physical table can still have old replay markers, so the caller starts a
/// fresh epoch even when there is nothing to drop.
pub(super) async fn claim_copy_target(
    pool: &PgPool,
    schema: &str,
    table: &DuckLakeTableName,
    owner: &PipelineId,
    generation: &str,
    relation: TableId,
) -> EtlResult<bool> {
    let epochs = replay_epochs_table_name(schema);
    let schema = quote_identifier(schema);
    let sql = format!(
        r#"with target as (
            select (
                select t.table_id from {schema}.ducklake_table t
                join {schema}.ducklake_schema s on s.schema_id = t.schema_id
                left join {schema}.ducklake_schema parent
                    on parent.schema_id = (to_jsonb(s)->>'parent_schema_id')::bigint
                    and parent.end_snapshot is null
                where lower(t.table_name collate "C") = lower($1 collate "C")
                    and lower(s.schema_name collate "C") = lower($2 collate "C")
                    and lower(parent.schema_name collate "C") is not distinct from lower($3 collate "C")
                    and to_jsonb(parent)->>'parent_schema_id' is null
                    and t.end_snapshot is null and s.end_snapshot is null
            ) as object_id
        ), claimed as (
            insert into {epochs} as e (table_name, replay_epoch, owner_pipeline, physical_key,
                                       source_relation, claim_generation, object_id)
            select $4, $5, $6, $8, $9, $7, object_id from target
            where object_id is null or exists (
                select from {epochs} old where old.table_name = $4 and old.owner_pipeline = $6
                  and old.physical_key = $8 and old.object_id = target.object_id
            )
            on conflict (table_name) do update set
                owner_pipeline = excluded.owner_pipeline,
                physical_key = excluded.physical_key,
                source_relation = excluded.source_relation,
                claim_generation = excluded.claim_generation,
                object_id = excluded.object_id,
                source_generation = null
            where (e.physical_key is null or e.physical_key = excluded.physical_key)
              and (e.owner_pipeline = excluded.owner_pipeline or
                   (e.owner_pipeline is null and excluded.object_id is null))
              and (e.claim_generation is distinct from excluded.claim_generation
                   or e.source_relation = excluded.source_relation)
              and (excluded.object_id is null or e.object_id = excluded.object_id)
            returning table_name
        )
        select object_id is not null from target where exists (select from claimed)"#
    );
    sqlx::query_scalar(AssertSqlSafe(sql))
        .bind(table.table())
        .bind(table.schema())
        .bind(table.namespace())
        .bind(table.id())
        .bind(LEGACY_REPLAY_EPOCH)
        .bind(owner.as_str())
        .bind(generation)
        .bind(physical_key(table))
        .bind(i64::from(relation.into_inner()))
        .fetch_optional(pool)
        .await
        .map_err(catalog_error)?
        .ok_or_else(|| {
            etl_error!(
                ErrorKind::InvalidState,
                "DuckLake copy target belongs to another or unknown owner",
                "Move the existing table aside before resync"
            )
        })
}

/// Marks a snapshot as usable by CDC only after its terminal durability
/// barrier.
pub(super) async fn finish_source_copy(
    pool: &PgPool,
    schema: &str,
    table: &DuckLakeTableName,
    owner: &PipelineId,
    generation: &str,
) -> EtlResult<()> {
    let epochs = replay_epochs_table_name(schema);
    let query = format!(
        "update {epochs} set source_generation = $3 where table_name = $1
        and owner_pipeline = $2 and claim_generation = $3 and object_id is not null and \
         pending_replay_epoch is null"
    );
    let result = sqlx::query(AssertSqlSafe(query))
        .bind(table.id())
        .bind(owner.as_str())
        .bind(generation)
        .execute(pool)
        .await
        .map_err(catalog_error)?;
    if result.rows_affected() != 1 {
        return Err(etl_error!(
            ErrorKind::InvalidState,
            "DuckLake copy completed without a matching replay owner"
        ));
    }
    Ok(())
}

/// Checks every table that could consume CDC without first completing a copy.
/// A store restored independently of the lake may still report Ready for a
/// table whose binding predates the last resynchronization.
pub(super) async fn validate_resumed_tables(
    connection: &mut PgConnection,
    schema: &str,
    owner: &PipelineId,
    generation: &str,
    tables: &ResumedTables<'_>,
) -> EtlResult<()> {
    if tables.is_empty() {
        return Ok(());
    }
    let epochs = replay_epochs_table_name(schema);
    let schema = quote_identifier(schema);
    let sql = format!(
        r#"select exists (select from unnest($1::text[], $4::bigint[], $5::text[]) as target(name, relation, key)
        where not exists (select from {epochs} e
        join {schema}.ducklake_table t on t.table_id = e.object_id and t.end_snapshot is null
        join {schema}.ducklake_schema s on s.schema_id = t.schema_id and s.end_snapshot is null
        left join {schema}.ducklake_schema parent
          on parent.schema_id = (to_jsonb(s)->>'parent_schema_id')::bigint and parent.end_snapshot is null
        where e.table_name = target.name and e.source_relation = target.relation
        and e.physical_key = target.key and to_jsonb(parent)->>'parent_schema_id' is null
        and e.physical_key::jsonb = jsonb_build_array(lower(parent.schema_name collate "C"),
             lower(s.schema_name collate "C"), lower(t.table_name collate "C"))
        and e.owner_pipeline = $2 and e.source_generation = $3 and e.pending_replay_epoch is null))"#
    );
    let stale: bool = sqlx::query_scalar(AssertSqlSafe(sql))
        .bind(&tables.names)
        .bind(owner.as_str())
        .bind(generation)
        .bind(&tables.relations)
        .bind(&tables.keys)
        .fetch_one(connection)
        .await
        .map_err(catalog_error)?;
    if stale {
        return Err(etl_error!(
            ErrorKind::InvalidState,
            "DuckLake resumed table requires a full resync"
        ));
    }
    Ok(())
}

/// Reads the current replay epoch for a table.
pub(super) async fn read_table_replay_epoch(
    pool: &PgPool,
    metadata_schema: &str,
    table_name: &DuckLakeTableName,
) -> EtlResult<String> {
    let epochs_table = replay_epochs_table_name(metadata_schema);
    let sql = format!("select replay_epoch from {epochs_table} where table_name = $1;");
    let table_id = table_name.id();

    let replay_epoch = sqlx::query_scalar::<_, String>(AssertSqlSafe(sql))
        .bind(&table_id)
        .fetch_optional(pool)
        .await
        .map_err(|source| {
            classified_error_with_detail(
                ErrorKind::DestinationQueryFailed,
                "DuckLake replay epoch lookup failed",
                format!("table={table_id}"),
                source,
            )
        })?
        .unwrap_or_else(|| LEGACY_REPLAY_EPOCH.to_owned());

    Ok(replay_epoch)
}

/// Starts or resumes a replay epoch transition and returns its pending value.
pub(super) async fn begin_table_replay_epoch_transition(
    pool: &PgPool,
    metadata_schema: &str,
    table_name: &DuckLakeTableName,
) -> EtlResult<String> {
    let epochs_table = replay_epochs_table_name(metadata_schema);
    let sql = format!(
        r#"insert into {epochs_table} as epochs
             (table_name, replay_epoch, pending_replay_epoch, updated_at)
           values ($1, $2, $3, now())
           on conflict (table_name)
           do update set
             pending_replay_epoch = coalesce(
               epochs.pending_replay_epoch,
               excluded.pending_replay_epoch
             ),
             updated_at = now()
           returning pending_replay_epoch;"#
    );
    let table_id = table_name.id();
    let new_pending_replay_epoch = new_replay_epoch();

    let pending_replay_epoch = sqlx::query_scalar::<_, String>(AssertSqlSafe(sql))
        .bind(&table_id)
        .bind(LEGACY_REPLAY_EPOCH)
        .bind(&new_pending_replay_epoch)
        .fetch_one(pool)
        .await
        .map_err(|source| {
            classified_error_with_detail(
                ErrorKind::DestinationQueryFailed,
                "DuckLake replay epoch transition failed to begin",
                format!("table={table_id}"),
                source,
            )
        })?;

    Ok(pending_replay_epoch)
}

/// Promotes a pending replay epoch after its DuckLake reset commits.
pub(super) async fn complete_table_replay_epoch_transition(
    pool: &PgPool,
    metadata_schema: &str,
    table_name: &DuckLakeTableName,
    pending_replay_epoch: &str,
) -> EtlResult<()> {
    let epochs_table = replay_epochs_table_name(metadata_schema);
    let sql = format!(
        r#"update {epochs_table}
           set replay_epoch = $2, pending_replay_epoch = null, updated_at = now()
           where table_name = $1
             and (
               pending_replay_epoch = $2
               or (pending_replay_epoch is null and replay_epoch = $2)
             )
           returning replay_epoch;"#
    );
    let table_id = table_name.id();

    let completed_replay_epoch = sqlx::query_scalar::<_, String>(AssertSqlSafe(sql))
        .bind(&table_id)
        .bind(pending_replay_epoch)
        .fetch_optional(pool)
        .await
        .map_err(|source| {
            classified_error_with_detail(
                ErrorKind::DestinationQueryFailed,
                "DuckLake replay epoch transition failed to complete",
                format!("table={table_id}"),
                source,
            )
        })?;

    if completed_replay_epoch.is_none() {
        return Err(etl_error!(
            ErrorKind::InvalidState,
            "DuckLake replay epoch transition is inconsistent",
            format!("table={table_id}")
        ));
    }

    Ok(())
}
