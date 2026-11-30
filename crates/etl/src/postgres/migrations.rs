//! Database migrations required by ETL.

use std::sync::LazyLock;

use sqlx::{
    Connection, Executor, PgConnection, migrate::Migrator, postgres::PgConnectOptions, query_scalar,
};
use tracing::debug;

use crate::{
    config::{IntoConnectOptions, PgConnectionConfig, PgConnectionOptions},
    error::{ErrorKind, EtlResult},
    etl_error,
};

/// Application name for ETL migration connections.
const APP_NAME_REPLICATOR_MIGRATIONS: &str = "supabase_etl_replicator_migrations";

/// Connection options for ETL migration queries.
///
/// Uses an extended statement timeout for DDL while keeping bounded lock and
/// idle-in-transaction timeouts from the common Postgres defaults.
static MIGRATION_OPTIONS: LazyLock<PgConnectionOptions> =
    LazyLock::new(|| PgConnectionOptions::builder(APP_NAME_REPLICATOR_MIGRATIONS).build());

/// Advisory lock key that serializes creation of the `etl` schema.
///
/// `create schema if not exists` is not safe to run concurrently: two sessions
/// can both find the schema missing and both insert it into `pg_namespace`, and
/// the second insert fails with a unique violation. ETL holds this
/// transaction-level advisory lock around the statement, so pipelines that
/// start together against a fresh database bootstrap it once. Applications that
/// create the schema themselves while a pipeline may be starting should hold
/// the same lock. Advisory locks are scoped to a database, so the fixed key
/// cannot clash across databases.
pub const ETL_SCHEMA_LOCK_ID: i64 = 0x6574_6c5f_7363_6865;

/// Creates a PostgreSQL connection prepared for ETL migrations.
async fn create_migration_connection(
    connection_config: &PgConnectionConfig,
) -> Result<PgConnection, sqlx::Error> {
    let options: PgConnectOptions = connection_config.with_db(Some(&MIGRATION_OPTIONS));

    let mut conn = PgConnection::connect_with(&options).await?;

    // Suppress routine DDL notices so startup logs stay focused on phase-level
    // events.
    conn.execute("set client_min_messages = warning;").await?;

    // Create the `etl` schema if it doesn't exist. The advisory lock is
    // transaction-level: a concurrent session waits for the commit and then
    // finds the schema in place.
    let mut tx = conn.begin().await?;
    sqlx::query("select pg_advisory_xact_lock($1)")
        .bind(ETL_SCHEMA_LOCK_ID)
        .execute(&mut *tx)
        .await?;
    tx.execute("create schema if not exists etl;").await?;
    tx.commit().await?;

    // Set the `search_path` to `etl` so that the `_sqlx_migrations` metadata
    // table is created inside that schema instead of the public schema.
    conn.execute("set search_path = 'etl';").await?;

    Ok(conn)
}

/// Returns whether the source database is currently a physical standby.
async fn source_database_in_recovery(
    connection_config: &PgConnectionConfig,
) -> Result<bool, sqlx::Error> {
    let options: PgConnectOptions = connection_config.with_db(Some(&MIGRATION_OPTIONS));
    let mut conn = PgConnection::connect_with(&options).await?;

    sqlx::query_scalar("select pg_is_in_recovery()").fetch_one(&mut conn).await
}

/// Returns the migrator for source-side replication helpers.
fn source_migrator() -> Migrator {
    let mut migrator = sqlx::migrate!("./migrations/source");
    // Source and Postgres store migrations intentionally share
    // `etl._sqlx_migrations`. Each migrator must ignore versions owned by the
    // other set while still validating checksums for its own versions.
    migrator.set_ignore_missing(true);
    migrator
}

/// Returns the migrator for [`crate::store::PostgresStore`] tables.
fn postgres_store_migrator() -> Migrator {
    let mut migrator = sqlx::migrate!("./migrations/postgres_store");
    // See [`source_migrator`] for why split migrators use `ignore_missing`.
    migrator.set_ignore_missing(true);
    migrator
}

/// Returns whether every bundled Postgres store migration has completed.
///
/// Reads `etl._sqlx_migrations` without creating it, applying migrations, or
/// acquiring the migration advisory lock. Missing history or an unapplied or
/// unsuccessful store migration returns `false`. Transactional migrations only
/// become visible after commit. Source migrations and versions newer than this
/// library are ignored, so the shared history can serve multiple migration
/// sets.
///
/// This checks migration completion, not schema integrity or checksums.
/// Database errors are returned to the caller. Callers upgrading this library
/// must arrange for its store migrations to run before expecting readiness.
pub async fn postgres_store_migrations_applied(
    connection: &mut PgConnection,
) -> Result<bool, sqlx::Error> {
    let history_exists: bool =
        query_scalar("select pg_catalog.to_regclass('etl._sqlx_migrations') is not null")
            .fetch_one(&mut *connection)
            .await?;
    if !history_exists {
        return Ok(false);
    }

    let versions: Vec<i64> = postgres_store_migrator()
        .iter()
        .filter(|migration| migration.migration_type.is_up_migration())
        .map(|migration| migration.version)
        .collect();

    query_scalar(
        "select count(*) = cardinality($1::bigint[])
         from etl._sqlx_migrations
         where version = any($1::bigint[]) and success",
    )
    .bind(&versions)
    .fetch_one(connection)
    .await
}

/// Runs one ETL migration set against the source database.
async fn run_migration_set(
    connection_config: &PgConnectionConfig,
    migrator: Migrator,
    label: &'static str,
) -> Result<(), sqlx::Error> {
    let mut conn = create_migration_connection(connection_config).await?;

    debug!(migration_set = label, "applying etl migrations");
    migrator.run_direct(None, &mut conn, false).await?;
    debug!(migration_set = label, "etl migrations successfully applied");

    Ok(())
}

/// Runs source-side migrations required by every ETL pipeline.
///
/// These migrations install the `etl` schema, schema snapshot helper functions,
/// and the DDL event trigger used by replication. When the configured source is
/// a physical standby, this function skips migration execution because standby
/// connections are read-only. In that setup, source-side migrations must be
/// applied on the primary and then replayed to the standby before the pipeline
/// starts.
///
/// [`crate::pipeline::Pipeline::start`] runs these migrations automatically.
/// This function is public for applications that want to preflight or pre-apply
/// the source-side setup.
pub async fn run_source_migrations(source_config: &PgConnectionConfig) -> EtlResult<()> {
    let in_recovery = source_database_in_recovery(source_config).await.map_err(|err| {
        etl_error!(
            ErrorKind::SourceConnectionFailed,
            "Failed to inspect source database recovery state",
            source: err
        )
    })?;

    if in_recovery {
        debug!("skipping etl source migrations on standby source database");

        return Ok(());
    }

    run_migration_set(source_config, source_migrator(), "source")
        .await
        .map_err(|err| {
            etl_error!(ErrorKind::SourceError, "Failed to run ETL source migrations", source: err)
        })
}

/// Runs migrations required only by [`crate::store::PostgresStore`].
pub(crate) async fn run_postgres_store_migrations(
    source_config: &PgConnectionConfig,
) -> EtlResult<()> {
    run_migration_set(source_config, postgres_store_migrator(), "postgres_store").await.map_err(
        |err| {
            etl_error!(
                ErrorKind::SourceError,
                "Failed to run Postgres store migrations",
                source: err
            )
        },
    )
}

/// Applies store and source migrations without starting replication.
///
/// Uses the same migration sets and ordering as replicator startup.
/// An optional separate store connection follows the normal pipeline setting.
/// This is intended for stopped pipelines; callers must keep replication
/// stopped until the upgrade completes. Successful completion does not create
/// replication slots, read pipeline state, or access a destination.
pub async fn run_migrations(
    source_config: &PgConnectionConfig,
    store_config: Option<&PgConnectionConfig>,
) -> EtlResult<()> {
    let in_recovery = source_database_in_recovery(source_config).await.map_err(|err| {
        etl_error!(
            ErrorKind::SourceConnectionFailed,
            "Failed to inspect source database recovery state",
            source: err
        )
    })?;

    if in_recovery {
        return Err(etl_error!(
            ErrorKind::SourceError,
            "Cannot run explicit migrations against a standby source; configure the writable \
             primary"
        ));
    }

    run_postgres_store_migrations(store_config.unwrap_or(source_config)).await?;
    run_source_migrations(source_config).await
}
