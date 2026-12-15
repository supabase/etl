//! Postgres fixtures for tests using [`tokio_postgres::Client`].
//!
//! [`PgDatabase::new`] creates an empty database and owns its cleanup.
//! [`PgDatabase::try_connect`] connects to an existing database without taking
//! ownership. Use [`PgDatabase::duplicate`] for a second session in the same
//! database. Keep the owner alive until all sessions finish.

use std::{num::NonZeroI32, time::Duration};

use etl_config::shared::{IntoConnectOptions, PgConnectionConfig};
use pg_escape::quote_identifier;
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use tokio::runtime::Handle;
use tokio_postgres::{
    Client, GenericClient, NoTls, Transaction,
    types::{FromSql, PgLsn, ToSql, Type},
};
use tracing::info;

use crate::{
    requires_version,
    schema::{ColumnSchema, TableId, TableName},
    source::extract_server_version,
    tokio::tls::MakeRustlsConnect,
    version::POSTGRES_15,
};

/// Maximum time to wait for a replication slot to become inactive in tests.
const WAIT_FOR_SLOT_INACTIVE_TIMEOUT: Duration = Duration::from_secs(60);

/// Poll interval for server state that has no notification channel.
const WAL_RETENTION_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Table modification operations for ALTER TABLE statements.
pub enum TableModification<'a> {
    /// Add a new column with specified name and data type.
    AddColumn {
        name: &'a str,
        data_type: &'a str,
    },
    /// Drop an existing column by name.
    DropColumn {
        name: &'a str,
    },
    /// Alter an existing column. The `alteration` field is a SQL fragment
    /// describing how the column should be altered.
    AlterColumn {
        name: &'a str,
        alteration: &'a str,
    },
    /// Rename an existing column.
    RenameColumn {
        old_name: &'a str,
        new_name: &'a str,
    },
    ReplicaIdentity {
        value: &'a str,
    },
}

/// State of a PostgreSQL replication slot.
///
/// Represents the combined existence, activity, and validity state of a
/// replication slot as queried from `pg_replication_slots`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicationSlotState {
    /// Slot exists and is currently active (being used by a replication
    /// connection).
    Active,
    /// Slot exists, is inactive, and is valid for replication.
    Inactive,
    /// Slot exists but has been invalidated (wal_status = 'lost').
    Invalidated,
}

/// Postgres database wrapper for testing operations.
///
/// Provides a unified interface for database operations across different client
/// types with automatic cleanup functionality.
pub struct PgDatabase<G> {
    pub config: PgConnectionConfig,
    pub client: Option<G>,
    server_version: Option<NonZeroI32>,
    destroy_on_drop: bool,
}

impl<G: GenericClient> PgDatabase<G> {
    pub fn server_version(&self) -> Option<NonZeroI32> {
        self.server_version
    }

    /// Creates a Postgres publication for the specified tables with an optional
    /// configuration parameter.
    ///
    /// This method is used for specific cases which should mutate the defaults
    /// when creating a publication which is done only for a small subset of
    /// tests.
    pub async fn create_publication_with_config(
        &self,
        publication_name: &str,
        table_names: &[TableName],
        publish_via_partition_root: bool,
    ) -> Result<(), tokio_postgres::Error> {
        let quoted_publication_name = quote_identifier(publication_name);
        let table_names =
            table_names.iter().map(TableName::as_quoted_identifier).collect::<Vec<_>>();

        let create_publication_query = format!(
            "create publication {} for table {} with (publish_via_partition_root = {})",
            quoted_publication_name,
            table_names.join(", "),
            publish_via_partition_root
        );
        self.client.as_ref().unwrap().execute(&create_publication_query, &[]).await?;

        Ok(())
    }

    /// Creates a Postgres publication for the specified tables.
    pub async fn create_publication(
        &self,
        publication_name: &str,
        table_names: &[TableName],
    ) -> Result<(), tokio_postgres::Error> {
        self.create_publication_with_config(publication_name, table_names, true).await
    }

    pub async fn create_publication_for_all(
        &self,
        publication_name: &str,
        schema: Option<&str>,
    ) -> Result<(), tokio_postgres::Error> {
        let client = self.client.as_ref().unwrap();
        let quoted_publication_name = quote_identifier(publication_name);

        if requires_version!(self.server_version, POSTGRES_15) {
            // PostgreSQL 15+ supports FOR TABLES IN SCHEMA syntax.
            let create_publication_query = match schema {
                Some(schema_name) => format!(
                    "create publication {quoted_publication_name} for tables in schema {} with \
                     (publish_via_partition_root = true)",
                    quote_identifier(schema_name),
                ),
                None => format!(
                    "create publication {quoted_publication_name} for all tables with \
                     (publish_via_partition_root = true)"
                ),
            };

            client.execute(&create_publication_query, &[]).await?;
        } else {
            // PostgreSQL 14 and earlier: create publication and add tables
            // individually
            match schema {
                Some(schema_name) => {
                    let create_pub_query = format!("create publication {quoted_publication_name}");
                    client.execute(&create_pub_query, &[]).await?;

                    let rows = client
                        .query(
                            "select schemaname, tablename from pg_tables where schemaname = $1",
                            &[&schema_name],
                        )
                        .await?;

                    for row in rows {
                        let schema: String = row.get(0);
                        let table: String = row.get(1);
                        let add_table_query = format!(
                            "alter publication {quoted_publication_name} add table {}",
                            TableName::new(schema, table).as_quoted_identifier()
                        );
                        client.execute(&add_table_query, &[]).await?;
                    }
                }
                None => {
                    let create_publication_query = format!(
                        "create publication {quoted_publication_name} for all tables with \
                         (publish_via_partition_root = true)"
                    );
                    client.execute(&create_publication_query, &[]).await?;
                }
            }
        }

        Ok(())
    }

    /// Creates a new table with the given name and column definitions.
    ///
    /// Optionally adds a primary key column named `id` of type `bigserial`.
    /// Returns the Postgres OID of the created table.
    pub async fn create_table(
        &self,
        table_name: TableName,
        add_pk_col: bool,
        columns: &[(&str, &str)], // (column_name, column_type)
    ) -> Result<TableId, tokio_postgres::Error> {
        let columns_str = columns
            .iter()
            .map(|(name, typ)| format!("{name} {typ}"))
            .collect::<Vec<_>>()
            .join(", ");

        let pk_col = if add_pk_col { "id bigserial primary key, " } else { "" };

        let create_table_query =
            format!("create table {} ({pk_col}{columns_str})", table_name.as_quoted_identifier(),);
        self.client.as_ref().unwrap().execute(&create_table_query, &[]).await?;

        let row = self
            .client
            .as_ref()
            .unwrap()
            .query_one(
                "select c.oid from pg_class c join pg_namespace n on n.oid = c.relnamespace where \
                 n.nspname = $1 and c.relname = $2",
                &[&table_name.schema, &table_name.name],
            )
            .await?;

        let table_id: TableId = row.get(0);

        Ok(table_id)
    }

    /// Modifies an existing table using ALTER TABLE operations.
    ///
    /// Applies the specified modifications (add/drop/alter columns) to the
    /// table in a single ALTER TABLE statement.
    pub async fn alter_table(
        &self,
        table_name: TableName,
        modifications: &[TableModification<'_>],
    ) -> Result<(), tokio_postgres::Error> {
        let modifications_str = modifications
            .iter()
            .map(|modification| match modification {
                TableModification::AddColumn { name, data_type } => {
                    format!("add column {name} {data_type}")
                }
                TableModification::DropColumn { name } => {
                    format!("drop column {name}")
                }
                TableModification::AlterColumn { name, alteration } => {
                    format!("alter column {name} {alteration}")
                }
                TableModification::RenameColumn { old_name, new_name } => {
                    format!("rename column {old_name} to {new_name}")
                }
                TableModification::ReplicaIdentity { value } => {
                    format!("replica identity {value}")
                }
            })
            .collect::<Vec<_>>()
            .join(", ");

        let alter_table_query =
            format!("alter table {} {}", table_name.as_quoted_identifier(), modifications_str);
        self.client.as_ref().unwrap().execute(&alter_table_query, &[]).await?;

        Ok(())
    }

    /// Inserts a single row of values into the specified table.
    ///
    /// Takes column names and corresponding values, generating appropriate
    /// parameterized placeholders for the INSERT statement.
    pub async fn insert_values(
        &self,
        table_name: TableName,
        columns: &[&str],
        values: &[&(dyn ToSql + Sync)],
    ) -> Result<u64, tokio_postgres::Error> {
        let columns_str = columns.join(", ");
        let placeholders: Vec<String> = (1..=values.len()).map(|i| format!("${i}")).collect();
        let placeholders_str = placeholders.join(", ");

        let insert_query = format!(
            "insert into {} ({}) values ({})",
            table_name.as_quoted_identifier(),
            columns_str,
            placeholders_str
        );

        self.client.as_ref().unwrap().execute(&insert_query, values).await
    }

    /// Inserts multiple rows using Postgres's `generate_series` function.
    ///
    /// Generates and inserts rows with values created by `generate_series` for
    /// efficient bulk data insertion during testing.
    pub async fn insert_generate_series(
        &self,
        table_name: TableName,
        columns: &[&str],
        start: i64,
        end: i64,
        step: i64,
    ) -> Result<u64, tokio_postgres::Error> {
        let columns_str = columns.join(", ");
        let values = (1..=columns.len())
            .map(|_| format!("generate_series({start}, {end}, {step})"))
            .collect::<Vec<_>>()
            .join(", ");

        let insert_query = format!(
            "insert into {} ({columns_str}) values ({values})",
            table_name.as_quoted_identifier(),
        );

        self.client.as_ref().unwrap().execute(&insert_query, &[]).await
    }

    /// Updates rows in the table with new values.
    ///
    /// Sets the specified columns to new values for rows matching the WHERE
    /// clause. If no WHERE clause is provided, updates all rows in the table.
    /// Returns the number of rows affected.
    pub async fn update_values(
        &self,
        table_name: TableName,
        columns: &[&str],
        values: &[&(dyn ToSql + Sync)],
    ) -> Result<u64, tokio_postgres::Error> {
        let set_clauses: Vec<String> =
            columns.iter().enumerate().map(|(i, col)| format!("{col} = ${}", i + 1)).collect();
        let set_clause = set_clauses.join(", ");

        let update_query =
            format!("update {} set {}", table_name.as_quoted_identifier(), set_clause);

        self.client.as_ref().unwrap().execute(&update_query, values).await
    }

    /// Updates rows in the table with new values that match a WHERE clause.
    ///
    /// Sets the specified columns to new values for rows matching the WHERE
    /// conditions. Returns the number of rows affected.
    pub async fn update_values_where(
        &self,
        table_name: TableName,
        columns: &[&str],
        values: &[&(dyn ToSql + Sync)],
        where_columns: &[&str],
        where_expressions: &[&str],
        where_operator: &str,
    ) -> Result<u64, tokio_postgres::Error> {
        let set_clauses: Vec<String> =
            columns.iter().enumerate().map(|(i, col)| format!("{col} = ${}", i + 1)).collect();
        let set_clause = set_clauses.join(", ");

        let where_clauses: Vec<String> = where_columns
            .iter()
            .zip(where_expressions.iter())
            .map(|(col, val)| format!("{col} = {val}"))
            .collect();
        let where_clause = where_clauses.join(where_operator);

        let update_query = format!(
            "update {} set {} where {}",
            table_name.as_quoted_identifier(),
            set_clause,
            where_clause
        );

        self.client.as_ref().unwrap().execute(&update_query, values).await
    }

    /// Updates rows in the table using raw SQL expressions.
    ///
    /// Sets columns using raw SQL expressions for rows matching the WHERE
    /// conditions. This is useful for updates like `age = age + 100` or
    /// `description = description || '_updated'`. Returns the number of rows
    /// affected.
    pub async fn update_with_expressions(
        &self,
        table_name: TableName,
        set_expressions: &[&str],
        where_columns: &[&str],
        where_expressions: &[&str],
        where_operator: &str,
    ) -> Result<u64, tokio_postgres::Error> {
        let set_clause = set_expressions.join(", ");

        let where_clauses: Vec<String> = where_columns
            .iter()
            .zip(where_expressions.iter())
            .map(|(col, val)| format!("{col} = {val}"))
            .collect();
        let where_clause = where_clauses.join(where_operator);

        let update_query = format!(
            "update {} set {} where {}",
            table_name.as_quoted_identifier(),
            set_clause,
            where_clause
        );

        self.client.as_ref().unwrap().execute(&update_query, &[]).await
    }

    /// Deletes rows from the table based on column conditions.
    ///
    /// Constructs a DELETE statement with WHERE clause using the provided
    /// column names, expressions, and logical operator.
    pub async fn delete_values(
        &self,
        table_name: TableName,
        columns: &[&str],
        expressions: &[&str],
        operator: &str,
    ) -> Result<u64, tokio_postgres::Error> {
        let delete_clauses: Vec<String> = columns
            .iter()
            .zip(expressions.iter())
            .map(|(col, val)| format!("{col} = {val}"))
            .collect();
        let delete_clauses = delete_clauses.join(operator);

        let delete_query =
            format!("delete from {} where {}", table_name.as_quoted_identifier(), delete_clauses);

        self.client.as_ref().unwrap().execute(&delete_query, &[]).await
    }

    /// Queries values from a single column with optional WHERE clause.
    ///
    /// Returns all values from the specified column, optionally filtered by the
    /// provided WHERE condition.
    pub async fn query_table<T>(
        &self,
        table_name: &TableName,
        column: &str,
        where_clause: Option<&str>,
    ) -> Result<Vec<T>, tokio_postgres::Error>
    where
        T: for<'a> FromSql<'a>,
    {
        let where_str = where_clause.map_or(String::new(), |w| format!("where {w}"));
        let query =
            format!("select {} from {} {}", column, table_name.as_quoted_identifier(), where_str);

        let rows = self.client.as_ref().unwrap().query(&query, &[]).await?;
        Ok(rows.iter().map(|row| row.get(0)).collect())
    }

    /// Truncates all data from the specified table.
    ///
    /// Removes all rows from the table while preserving the table structure.
    pub async fn truncate_table(&self, table_name: TableName) -> Result<(), tokio_postgres::Error> {
        let query = format!("truncate table {}", table_name.as_quoted_identifier(),);

        self.client.as_ref().unwrap().execute(&query, &[]).await?;

        Ok(())
    }

    /// Gets the state of a replication slot.
    ///
    /// Queries the `pg_replication_slots` system catalog to determine the
    /// slot's existence, activity, and validity status in a single call.
    ///
    /// Returns `None` if the slot does not exist, otherwise returns the slot
    /// state.
    pub async fn get_replication_slot_state(
        &self,
        slot_name: &str,
    ) -> Result<Option<ReplicationSlotState>, tokio_postgres::Error> {
        let query = "select active, wal_status from pg_replication_slots where slot_name = $1";
        let row = self.client.as_ref().unwrap().query_opt(query, &[&slot_name]).await?;

        let Some(row) = row else {
            return Ok(None);
        };

        let active: bool = row.get(0);
        if active {
            return Ok(Some(ReplicationSlotState::Active));
        }

        // wal_status can be: 'reserved', 'extended', 'unreserved', or 'lost' A
        // slot is invalidated when wal_status is 'lost'
        let wal_status: Option<&str> = row.get(1);
        if wal_status == Some("lost") {
            Ok(Some(ReplicationSlotState::Invalidated))
        } else {
            Ok(Some(ReplicationSlotState::Inactive))
        }
    }

    /// Waits for a replication slot to become inactive.
    ///
    /// Polls the slot status every 100ms until it becomes inactive,
    /// invalidated, or no longer exists. This is useful in tests after shutting
    /// down a pipeline to ensure the slot is released before performing
    /// operations on it.
    ///
    /// # Panics
    ///
    /// Panics if the slot remains active after
    /// [`WAIT_FOR_SLOT_INACTIVE_TIMEOUT`].
    pub async fn wait_for_slot_inactive(&self, slot_name: &str) {
        tokio::time::timeout(WAIT_FOR_SLOT_INACTIVE_TIMEOUT, async {
            while matches!(
                self.get_replication_slot_state(slot_name).await,
                Ok(Some(ReplicationSlotState::Active))
            ) {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "Timed out waiting for replication slot {slot_name} to become inactive after \
                 {WAIT_FOR_SLOT_INACTIVE_TIMEOUT:?}"
            )
        });
    }

    /// Executes arbitrary SQL on the database.
    pub async fn run_sql(&self, sql: &str) -> Result<u64, tokio_postgres::Error> {
        self.client.as_ref().unwrap().execute(sql, &[]).await
    }

    /// Invalidates a replication slot by exceeding the WAL retention limit.
    ///
    /// Allows physical standbys to flush the new WAL before lowering the limit.
    /// Requires a superuser on a disposable test cluster, since the checkpoint
    /// can also invalidate other logical slots that retain old WAL.
    ///
    /// # Errors
    ///
    /// Returns an error if the slot cannot be invalidated safely or the
    /// previous WAL retention setting cannot be restored.
    ///
    /// # Panics
    ///
    /// Panics if the database client has already been removed.
    pub async fn invalidate_slot(&self, slot_name: &str) -> Result<(), String> {
        const INVALIDATION_TIMEOUT: Duration = Duration::from_secs(60);
        const WAL_MARKER: &str = "select pg_create_restore_point('etl_slot_invalidation')";

        let client = self.client.as_ref().unwrap();
        let settings = client
            .query_one(
                "select pg_size_bytes(current_setting('wal_segment_size')) / 1048576,
                        pg_size_bytes(current_setting('wal_keep_size')) /
                            pg_size_bytes(current_setting('wal_segment_size')),
                        setting::bigint,
                        coalesce(sourcefile like '%/postgresql.auto.conf', false)
                 from pg_settings where name = 'max_slot_wal_keep_size'",
                &[],
            )
            .await
            .map_err(|error| format!("Failed to read WAL retention settings: {error}"))?;
        let segment_size_mb: i64 = settings.get(0);
        let wal_keep_segments: i64 = settings.get(1);
        let previous_limit_mb: i64 = settings.get(2);
        let has_system_override: bool = settings.get(3);

        // Keep one segment of headroom for the standbys and advance beyond
        // both that limit and wal_keep_size. A restore point gives each
        // switch a WAL record to flush even on an idle primary.
        let prepare_wal = async {
            for _ in 0..=wal_keep_segments.max(1) {
                client.execute(WAL_MARKER, &[]).await?;
                client.execute("select pg_switch_wal()", &[]).await?;
            }

            let barrier: PgLsn = client.query_one(WAL_MARKER, &[]).await?.get(0);
            while client
                .query_one(
                    "select exists (select 1 from pg_replication_slots
                     where slot_type = 'physical' and restart_lsn < $1)",
                    &[&barrier],
                )
                .await?
                .get(0)
            {
                tokio::time::sleep(WAL_RETENTION_POLL_INTERVAL).await;
            }

            Ok::<_, tokio_postgres::Error>(())
        };
        tokio::time::timeout(INVALIDATION_TIMEOUT, prepare_wal)
            .await
            .map_err(|_| {
                format!(
                    "Timed out preparing WAL and waiting for physical standby slots before \
                     invalidating {slot_name}"
                )
            })?
            .map_err(|error| {
                format!("Failed to prepare WAL or check physical standby progress: {error}")
            })?;

        client
            .execute(&format!("alter system set max_slot_wal_keep_size = {segment_size_mb}"), &[])
            .await
            .map_err(|error| format!("Failed to lower the WAL retention limit: {error}"))?;

        let checkpoint = async {
            self.reload_slot_wal_keep_size(segment_size_mb).await?;
            client
                .execute("checkpoint", &[])
                .await
                .map_err(|error| format!("Failed to checkpoint: {error}"))?;
            Ok(())
        };
        let result = tokio::time::timeout(INVALIDATION_TIMEOUT, checkpoint)
            .await
            .unwrap_or_else(|_| Err(format!("Timed out checkpointing to invalidate {slot_name}")));

        let restore = if has_system_override {
            format!("alter system set max_slot_wal_keep_size = {previous_limit_mb}")
        } else {
            "alter system reset max_slot_wal_keep_size".to_owned()
        };
        client
            .execute(&restore, &[])
            .await
            .map_err(|error| format!("Failed to restore the WAL retention limit: {error}"))?;
        self.reload_slot_wal_keep_size(previous_limit_mb).await?;

        result?;

        let state = self
            .get_replication_slot_state(slot_name)
            .await
            .map_err(|error| format!("Failed to check replication slot {slot_name}: {error}"))?;
        if state != Some(ReplicationSlotState::Invalidated) {
            return Err(format!(
                "Expected replication slot {slot_name} to be invalidated, got {state:?}"
            ));
        }

        Ok(())
    }

    /// Reloads the cluster settings and waits for this connection to see the
    /// new limit.
    async fn reload_slot_wal_keep_size(&self, limit_mb: i64) -> Result<(), String> {
        const RELOAD_TIMEOUT: Duration = Duration::from_secs(5);

        let client = self.client.as_ref().unwrap();
        let reload = async {
            client.execute("select pg_reload_conf()", &[]).await?;
            while client
                .query_one(
                    "select setting::bigint from pg_settings where name = 'max_slot_wal_keep_size'",
                    &[],
                )
                .await?
                .get::<_, i64>(0)
                != limit_mb
            {
                tokio::time::sleep(WAL_RETENTION_POLL_INTERVAL).await;
            }

            Ok::<_, tokio_postgres::Error>(())
        };
        tokio::time::timeout(RELOAD_TIMEOUT, reload)
            .await
            .map_err(|_| {
                format!("Timed out waiting for max_slot_wal_keep_size to become {limit_mb} MB")
            })?
            .map_err(|error| format!("Failed to reload the WAL retention limit: {error}"))
    }
}

impl PgDatabase<Client> {
    /// Creates a new test database with automatic cleanup.
    ///
    /// Creates a new Postgres database and establishes a client connection. The
    /// database will be dropped automatically when this instance is dropped.
    pub async fn new(config: PgConnectionConfig) -> Self {
        let client = create_pg_database(&config).await;

        Self { config, client: Some(client.0), server_version: client.1, destroy_on_drop: true }
    }

    /// Tries to connect to an existing database without taking ownership of it.
    ///
    /// The database is not dropped when this instance is dropped.
    pub async fn try_connect(config: PgConnectionConfig) -> Result<Self, String> {
        let client = try_connect_to_pg_database(&config).await?;

        Ok(Self {
            config,
            client: Some(client.0),
            server_version: client.1,
            destroy_on_drop: false,
        })
    }

    /// Creates a duplicate connection to the same database.
    ///
    /// The creator keeps ownership of database cleanup.
    pub async fn duplicate(&self) -> Self {
        Self::try_connect(self.config.clone()).await.expect("failed to connect to Postgres")
    }

    /// Returns the database server's current flushed WAL position.
    ///
    /// # Errors
    ///
    /// Returns an error if PostgreSQL cannot query the WAL position.
    ///
    /// # Panics
    ///
    /// Panics if the database client has already been removed.
    pub async fn current_wal_flush_lsn(&self) -> Result<PgLsn, tokio_postgres::Error> {
        let row = self
            .client
            .as_ref()
            .unwrap()
            .query_one("select pg_current_wal_flush_lsn()", &[])
            .await?;

        Ok(row.get(0))
    }

    /// Logs a running-transactions snapshot to WAL and returns its position.
    ///
    /// # Errors
    ///
    /// Returns an error if PostgreSQL cannot log the standby snapshot.
    ///
    /// # Panics
    ///
    /// Panics if the database client has already been removed.
    pub async fn log_standby_snapshot(&self) -> Result<PgLsn, tokio_postgres::Error> {
        let row = self
            .client
            .as_ref()
            .unwrap()
            .query_one("select pg_log_standby_snapshot()", &[])
            .await?;

        Ok(row.get(0))
    }

    /// Begins a new database transaction.
    ///
    /// Returns a [`PgDatabase`] wrapping a [`Transaction`] for executing
    /// queries within a transaction context. The transaction must be committed
    /// or rolled back.
    ///
    /// # Panics
    /// Panics if the client is not available or if starting the transaction
    /// fails.
    pub async fn begin_transaction(&mut self) -> PgDatabase<Transaction<'_>> {
        let transaction = self
            .client
            .as_mut()
            .expect("client not available")
            .transaction()
            .await
            .expect("failed to begin transaction");

        PgDatabase {
            config: self.config.clone(),
            client: Some(transaction),
            server_version: self.server_version,
            destroy_on_drop: false,
        }
    }
}

impl PgDatabase<Transaction<'_>> {
    /// Commits the current transaction.
    ///
    /// Finalizes all changes made within the transaction and releases the
    /// transaction.
    ///
    /// This function will not panic on errors - it logs them and continues.
    /// This ensures transaction cleanup doesn't fail unexpectedly.
    pub async fn commit_transaction(mut self) {
        if let Some(client) = self.client.take()
            && let Err(e) = client.commit().await
        {
            eprintln!("warning: failed to commit transaction: {e}");
        }
    }
}

impl<G> Drop for PgDatabase<G> {
    fn drop(&mut self) {
        if self.destroy_on_drop {
            // To use `block_in_place,` we need a multithreaded runtime since
            // when a blocking task is issued, the runtime will offload existing
            // tasks to another worker.
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                tokio::task::block_in_place(move || {
                    Handle::current().block_on(async move { drop_pg_database(&self.config).await });
                });
            }));
        }
    }
}

/// Returns the default ID column schema for test tables.
///
/// Creates a [`ColumnSchema`] for a non-nullable, primary key column named "id"
/// of type `INT8` that is added by default to tables created by [`PgDatabase`].
pub fn id_column_schema() -> ColumnSchema {
    ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1)
}

/// Connects with the TLS mode described by the test database configuration.
async fn connect_with_config(
    config: tokio_postgres::Config,
    pg_connection_config: &PgConnectionConfig,
) -> (Client, Option<NonZeroI32>) {
    try_connect_with_config(config, pg_connection_config)
        .await
        .expect("failed to connect to Postgres")
}

/// Tries to connect with the TLS mode described by the test database
/// configuration.
async fn try_connect_with_config(
    config: tokio_postgres::Config,
    pg_connection_config: &PgConnectionConfig,
) -> Result<(Client, Option<NonZeroI32>), String> {
    if pg_connection_config.tls.enabled {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        let mut root_store = RootCertStore::empty();
        for cert in
            CertificateDer::pem_slice_iter(pg_connection_config.tls.trusted_root_certs.as_bytes())
        {
            let cert = cert.map_err(|error| error.to_string())?;
            root_store.add(cert).map_err(|error| error.to_string())?;
        }

        let tls_config =
            ClientConfig::builder().with_root_certificates(root_store).with_no_client_auth();
        let (client, connection) = config
            .connect(MakeRustlsConnect::new(tls_config))
            .await
            .map_err(|error| error.to_string())?;
        let server_version =
            connection.parameter("server_version").and_then(extract_server_version);

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                info!(error = %e, "connection error");
            }
        });

        Ok((client, server_version))
    } else {
        let (client, connection) =
            config.connect(NoTls).await.map_err(|error| error.to_string())?;
        let server_version =
            connection.parameter("server_version").and_then(extract_server_version);

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                info!(error = %e, "connection error");
            }
        });

        Ok((client, server_version))
    }
}

/// Creates a new Postgres database and returns a connected client.
///
/// Establishes connection to Postgres server, creates a new database, and
/// returns a [`Client`] connected to the newly created database.
///
/// # Panics
/// Panics if connection or database creation fails.
pub async fn create_pg_database(config: &PgConnectionConfig) -> (Client, Option<NonZeroI32>) {
    let admin_config: tokio_postgres::Config = config.without_db(None);
    let (client, _) = connect_with_config(admin_config, config).await;

    client
        .execute(&*format!(r#"create database "{}";"#, config.name), &[])
        .await
        .expect("failed to create database");

    let (client, server_version) = connect_to_pg_database(config).await;

    (client, server_version)
}

/// Connects to an existing Postgres database.
///
/// Establishes a client connection to the database specified in the
/// configuration. Assumes the database already exists.
///
/// # Panics
/// Panics if connection fails.
pub async fn connect_to_pg_database(config: &PgConnectionConfig) -> (Client, Option<NonZeroI32>) {
    let database_config: tokio_postgres::Config = config.with_db(None);
    connect_with_config(database_config, config).await
}

/// Tries to connect to an existing Postgres database.
///
/// Establishes a client connection to the database specified in the
/// configuration. Assumes the database already exists.
pub async fn try_connect_to_pg_database(
    config: &PgConnectionConfig,
) -> Result<(Client, Option<NonZeroI32>), String> {
    let database_config: tokio_postgres::Config = config.with_db(None);
    try_connect_with_config(database_config, config).await
}

/// Drops a Postgres database and cleans up all resources.
///
/// Terminates all active connections, drops replication slots, and removes the
/// database. Used for thorough cleanup of test databases.
///
/// This function will not panic on errors - it logs them and continues. This
/// ensures test cleanup doesn't fail when databases are already gone or
/// connections can't be established.
pub async fn drop_pg_database(config: &PgConnectionConfig) {
    // Connect to the default database
    let admin_config: tokio_postgres::Config = config.without_db(None);
    let client = match try_connect_with_config(admin_config, config).await {
        Ok((client, _)) => client,
        Err(e) => {
            eprintln!("warning: failed to connect to Postgres for cleanup: {e}");
            return;
        }
    };

    // Forcefully terminate any remaining connections to the database
    if let Err(e) = client
        .execute(
            &format!(
                r#"
                select pg_terminate_backend(pg_stat_activity.pid)
                from pg_stat_activity
                where pg_stat_activity.datname = '{}'
                and pid <> pg_backend_pid();"#,
                config.name
            ),
            &[],
        )
        .await
    {
        eprintln!("warning: failed to terminate connections for database {}: {}", config.name, e);
    }

    // Give PostgreSQL time to mark slots as inactive after terminating
    // connections.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Drop any replication slots on this database.
    if let Err(e) = client
        .execute(
            &format!(
                r#"
                select pg_drop_replication_slot(slot_name)
                from pg_replication_slots
                where database = '{}'"#,
                config.name
            ),
            &[],
        )
        .await
    {
        eprintln!("warning: failed to drop replication slots for database {}: {}", config.name, e);
    }

    // Drop the database
    if let Err(e) =
        client.execute(&format!(r#"drop database if exists "{}";"#, config.name), &[]).await
    {
        eprintln!("warning: failed to drop database {}: {}", config.name, e);
    }
}
