//! DuckLake destination tests for copy, CDC, schema recovery, and maintenance.
//!
//! The cases verify durable rows, catalog metadata, and Parquet files directly.
//! The fixture owns the PostgreSQL catalog and removes the printed data path
//! during teardown.
//!
//! ```bash
//! cargo nextest run --locked -p etl-destinations --features ducklake,test-utils \
//!   --test main -E 'test(/^ducklake::destination::/)' --success-output immediate
//! ```

use std::{
    f64::consts::PI,
    num::{NonZeroU16, NonZeroU32, NonZeroU64},
    path::Path,
    sync::Arc,
    time::Duration,
};
#[cfg(feature = "test-utils")]
use std::{
    future::poll_fn,
    sync::{
        LazyLock,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
};

use chrono::NaiveDate;
#[cfg(feature = "test-utils")]
use chrono::{TimeDelta, Utc};
use duckdb::Connection;
use etl::{
    data::{Cell, Date, OldTableRow, PartialTableRow, SizeHint, TableRow, UpdatedTableRow},
    destination::{
        Destination, DestinationTableMetadata, DestinationTableSchema, DestinationWriteStatus,
        TableCopyAttemptId, TableCopyBatchId,
    },
    error::{ErrorKind, EtlResult, Retryability},
    event::{DeleteEvent, Event},
    schema::{
        ColumnSchema, IdentityMask, PgLsn, ReplicatedTableSchema, ReplicationMask, SnapshotId,
        TableId, TableName, TableSchema, Type as PgType,
    },
    store::{DestinationStore, MemoryStore, SchemaStore, StateStore, TableStateLifecycleStore},
    test_utils::destination::{
        drop_table_for_copy as drop_table_for_copy_with_result,
        write_table_rows as write_table_rows_with_status, write_table_rows_with_batch_id,
    },
};
use etl_config::shared::{
    DuckLakeCopyBufferConfig, DuckLakePartitionColumn, DuckLakePartitionTransform, DuckLakeSortBy,
    DuckLakeSortColumn, DuckLakeSortDirection, DuckLakeTablePartitionConfig,
    DuckLakeTablePartitioningConfig, DuckLakeTableSortConfig, DuckLakeTableSortingConfig,
    DuckLakeWriterConfig,
};
use etl_destinations::ducklake::{
    DuckLakeDestination, DuckLakeExternalMaintenanceConfig, DuckLakeTableName, S3Config,
    table_name_to_ducklake_table_name,
};
#[cfg(feature = "test-utils")]
use etl_destinations::ducklake::{
    arm_fail_after_atomic_batch_commit_once_for_tests,
    arm_fail_after_copy_batch_commit_once_for_tests, arm_fail_drop_table_for_copy_once_for_tests,
    arm_fail_pool_refresh_once_for_tests, arm_pause_next_copy_append_for_tests,
    ducklake_staging_table_creations_for_tests, pool_refresh_failure_armed_for_tests,
    release_paused_copy_append_for_tests, reset_drop_table_for_copy_failure_for_tests,
    reset_ducklake_test_hooks, reset_paused_copy_append_for_tests,
    reset_pool_refresh_failure_for_tests, run_external_maintenance_watcher,
};
use etl_maintenance::ducklake::{
    CleanupOldFilesMaintenanceConfig, DuckLakeMaintenanceConfig, ExpireSnapshotsMaintenanceConfig,
    InlineFlushMaintenanceConfig, MergeAdjacentFilesMaintenanceConfig, RedactedDuckDbError,
    RewriteDataFilesMaintenanceConfig, run_maintenance_once,
};
#[cfg(feature = "test-utils")]
use etl_maintenance::{
    ExternalMaintenanceOperationHistory, ExternalMaintenanceOperationPolicy,
    ExternalMaintenanceOperationRequest, ExternalMaintenanceOperationRun,
    ExternalMaintenanceOperations, ExternalMaintenancePause, ExternalMaintenancePausePolicy,
    ExternalMaintenanceReplicatorState, ExternalMaintenanceReplicatorStatus,
    ExternalMaintenanceRequestOutcome, ExternalMaintenanceRun, ExternalMaintenanceState,
    ExternalMaintenanceStore, ExternalMaintenanceWatcherConfig, PostgresExternalMaintenanceStore,
};
use etl_telemetry::tracing::init_test_tracing;
#[cfg(feature = "test-utils")]
use futures::FutureExt;
use pg_escape::{quote_identifier, quote_literal};
#[cfg(feature = "test-utils")]
use sqlx::{postgres::PgPoolOptions, types::Json};
#[cfg(feature = "test-utils")]
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};
use url::Url;

#[cfg(feature = "test-utils")]
use crate::support::ducklake::run_lake_test_on_current_thread;
use crate::support::ducklake::{
    catalog_attach_target, create_test_lake, ducklake_load_sql, open_verification_connection,
    path_to_file_url,
};
#[cfg(feature = "test-utils")]
use crate::support::transaction_pooler::TransactionPoolerGuard;

#[cfg(feature = "test-utils")]
static DUCKLAKE_TEST_HOOKS_GUARD: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(1)));

/// Maintenance store wrapper that can suspend watcher reads after quiescence.
#[cfg(feature = "test-utils")]
#[derive(Clone)]
struct LoadBlockingExternalMaintenanceStore {
    inner: PostgresExternalMaintenanceStore,
    load_blocked: Arc<AtomicBool>,
}

#[cfg(feature = "test-utils")]
impl LoadBlockingExternalMaintenanceStore {
    /// Creates a wrapper with state reads initially enabled.
    fn new(inner: PostgresExternalMaintenanceStore) -> Self {
        Self { inner, load_blocked: Arc::new(AtomicBool::new(false)) }
    }

    /// Makes reads after quiescence remain pending until timeout.
    fn set_load_blocked(&self, blocked: bool) {
        self.load_blocked.store(blocked, Ordering::Relaxed);
    }
}

#[cfg(feature = "test-utils")]
#[async_trait::async_trait]
impl ExternalMaintenanceStore for LoadBlockingExternalMaintenanceStore {
    async fn load_state(&self) -> EtlResult<ExternalMaintenanceState> {
        let state = self.inner.load_state().await?;
        if self.load_blocked.load(Ordering::Relaxed)
            && state
                .replicator
                .as_ref()
                .is_some_and(|status| status.state == ExternalMaintenanceReplicatorState::Quiesced)
        {
            return std::future::pending().await;
        }

        Ok(state)
    }

    async fn request_operations(
        &self,
        request: ExternalMaintenanceOperationRequest,
    ) -> EtlResult<ExternalMaintenanceRequestOutcome> {
        self.inner.request_operations(request).await
    }

    async fn report_replicator_status(
        &self,
        status: ExternalMaintenanceReplicatorStatus,
    ) -> EtlResult<()> {
        self.inner.report_replicator_status(status).await
    }

    async fn clear_replicator_status(&self) -> EtlResult<()> {
        self.inner.clear_replicator_status().await
    }
}

/// Serves controlled maintenance snapshots and records every status without
/// I/O.
///
/// Watcher timer tests use this store while Tokio time is paused so database
/// latency and polling cannot hide intermediate status transitions.
#[cfg(feature = "test-utils")]
#[derive(Clone)]
struct RecordingExternalMaintenanceStore {
    /// The active maintenance run and its pause request.
    state: watch::Receiver<ExternalMaintenanceState>,
    /// Captures reports in order, including transient states.
    reports: mpsc::UnboundedSender<ExternalMaintenanceReplicatorStatus>,
}

#[cfg(feature = "test-utils")]
#[async_trait::async_trait]
impl ExternalMaintenanceStore for RecordingExternalMaintenanceStore {
    async fn load_state(&self) -> EtlResult<ExternalMaintenanceState> {
        Ok(self.state.borrow().clone())
    }

    async fn request_operations(
        &self,
        _request: ExternalMaintenanceOperationRequest,
    ) -> EtlResult<ExternalMaintenanceRequestOutcome> {
        unreachable!("The active run prevents operation requests")
    }

    async fn report_replicator_status(
        &self,
        status: ExternalMaintenanceReplicatorStatus,
    ) -> EtlResult<()> {
        self.reports.send(status).unwrap();
        Ok(())
    }

    async fn clear_replicator_status(&self) -> EtlResult<()> {
        unreachable!("The maintenance state always exists")
    }
}

/// Creates a synthetic composite snapshot ID for tests.
fn test_snapshot_id(commit_lsn: u64, message_lsn: u64) -> SnapshotId {
    SnapshotId::new(PgLsn::from(commit_lsn), PgLsn::from(message_lsn))
}

#[cfg(feature = "test-utils")]
async fn acquire_ducklake_test_hook_guard() -> OwnedSemaphorePermit {
    Arc::clone(&DUCKLAKE_TEST_HOOKS_GUARD).acquire_owned().await.unwrap()
}

/// Direct-call convenience for DuckLake destination tests.
trait DuckLakeDestinationTestExt {
    /// Sends one copy batch through the trait API and waits for durability.
    ///
    /// Buffer-specific tests use [`write_table_rows_with_status`] directly when
    /// they need to observe accepted-but-not-durable rows.
    async fn write_table_rows_for_tests(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        table_rows: Vec<TableRow>,
    ) -> EtlResult<()>;
}

impl<S> DuckLakeDestinationTestExt for DuckLakeDestination<S>
where
    S: DestinationStore,
{
    async fn write_table_rows_for_tests(
        &self,
        replicated_table_schema: &ReplicatedTableSchema,
        table_rows: Vec<TableRow>,
    ) -> EtlResult<()> {
        let copy_complete = table_rows.is_empty();
        write_table_rows_with_status(self, replicated_table_schema, table_rows).await?;
        if !copy_complete {
            write_table_rows_with_status(self, replicated_table_schema, Vec::new()).await?;
        }

        Ok(())
    }
}

fn make_schema(table_id: u32, schema: &str, table: &str) -> TableSchema {
    TableSchema::new(
        TableId::new(table_id),
        TableName::new(schema.to_owned(), table.to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true),
        ],
    )
}

/// Builds a one-column table schema without a primary key.
fn make_schema_without_primary_key(table_id: u32, schema: &str, table: &str) -> TableSchema {
    TableSchema::new(
        TableId::new(table_id),
        TableName::new(schema.to_owned(), table.to_owned()),
        vec![ColumnSchema::new("payload".to_owned(), PgType::TEXT, -1, 1, false)],
    )
}

fn make_schema_with_email(previous_schema: &TableSchema, snapshot_id: u64) -> TableSchema {
    TableSchema::with_snapshot_id(
        previous_schema.id,
        previous_schema.name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true),
            ColumnSchema::new("email".to_owned(), PgType::TEXT, -1, 3, true),
        ],
        test_snapshot_id(snapshot_id, snapshot_id),
    )
}

fn make_rich_schema(table_id: u32) -> TableSchema {
    TableSchema::new(
        TableId::new(table_id),
        TableName::new("public".to_owned(), "rich".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("label".to_owned(), PgType::VARCHAR, -1, 2, true),
            ColumnSchema::new("score".to_owned(), PgType::FLOAT8, -1, 3, true),
            ColumnSchema::new("active".to_owned(), PgType::BOOL, -1, 4, true),
            ColumnSchema::new("birthday".to_owned(), PgType::DATE, -1, 5, true),
        ],
    )
}

fn make_replicated_table_schema(schema: &TableSchema) -> ReplicatedTableSchema {
    ReplicatedTableSchema::all(Arc::new(schema.clone()))
}

/// Opens a verification connection to the same DuckLake catalog.
///
/// Returns `Err` when the catalog cannot be attached (e.g. DuckDB WAL
/// checkpoint mismatch while another connection is still flushing).
fn try_open_lake_conn(catalog: &Url, data: &Url) -> Result<Connection, RedactedDuckDbError> {
    let conn = open_verification_connection();
    let catalog_attach_target = catalog_attach_target(catalog);
    conn.execute_batch(&format!(
        "{} ATTACH {} AS {} (DATA_PATH {}, AUTOMATIC_MIGRATION false);",
        ducklake_load_sql(),
        quote_literal(&format!("ducklake:{catalog_attach_target}")),
        quote_identifier("lake"),
        quote_literal(data.as_str())
    ))
    .map_err(RedactedDuckDbError::from)?;
    Ok(conn)
}

/// Opens a verification connection, panicking on failure.
fn open_lake_conn(catalog: &Url, data: &Url) -> Connection {
    try_open_lake_conn(catalog, data).unwrap()
}

fn lake_table_exists(conn: &Connection, table_name: &DuckLakeTableName) -> bool {
    conn.prepare(&format!("select * from {} limit 0", qualified_lake_table_name(table_name)))
        .is_ok()
}

async fn open_lake_conn_when_tables_visible(
    catalog: &Url,
    data: &Url,
    table_names: &[&DuckLakeTableName],
) -> Connection {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let catalog = catalog.clone();
        let data = data.clone();
        let owned_table_names =
            table_names.iter().map(|table_name| (*table_name).clone()).collect::<Vec<_>>();
        // A concurrent flush can briefly prevent DuckDB from attaching.
        let connection = tokio::task::spawn_blocking(move || {
            let conn = try_open_lake_conn(&catalog, &data).ok()?;
            owned_table_names
                .iter()
                .all(|table_name| lake_table_exists(&conn, table_name))
                .then_some(conn)
        })
        .await
        .unwrap();
        if let Some(conn) = connection {
            return conn;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for DuckLake tables to become visible: {table_names:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Runs verification queries after all requested DuckLake tables are visible.
async fn query_lake_when_tables_visible<T, F>(
    catalog: &Url,
    data: &Url,
    table_names: Vec<DuckLakeTableName>,
    query: F,
) -> T
where
    T: Send + 'static,
    F: FnOnce(&Connection, &[DuckLakeTableName]) -> T + Send + 'static,
{
    let table_name_refs = table_names.iter().collect::<Vec<_>>();
    let conn = open_lake_conn_when_tables_visible(catalog, data, &table_name_refs).await;
    tokio::task::spawn_blocking(move || query(&conn, &table_names)).await.unwrap()
}

/// Counts rows after the requested DuckLake table becomes visible.
async fn count_rows_when_visible(catalog: &Url, data: &Url, table_name: &DuckLakeTableName) -> i64 {
    query_lake_when_tables_visible(catalog, data, vec![table_name.clone()], |conn, table_names| {
        count_rows(conn, &table_names[0])
    })
    .await
}

#[cfg(feature = "test-utils")]
async fn wait_for_replicator_maintenance_state(
    store: &PostgresExternalMaintenanceStore,
    expected: ExternalMaintenanceReplicatorState,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let state = store.load_state().await.unwrap();
        if state.replicator.as_ref().is_some_and(|status| status.state == expected) {
            return;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for replicator maintenance state {expected:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn new_test_destination(
    catalog_url: &Url,
    data_url: &Url,
    store: MemoryStore,
) -> DuckLakeDestination<MemoryStore> {
    new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap()
}

/// Creates a destination with the legacy immediate-copy policy used by tests
/// that do not exercise deferred buffering.
#[expect(clippy::too_many_arguments)]
async fn new_unbuffered_destination<S>(
    catalog_url: Url,
    data_url: Url,
    pool_size: u16,
    s3: Option<S3Config>,
    metadata_schema: Option<String>,
    maintenance_target_file_size: Option<String>,
    expire_snapshots_older_than: Option<String>,
    store: S,
) -> EtlResult<DuckLakeDestination<S>>
where
    S: DestinationStore,
{
    DuckLakeDestination::builder(catalog_url, data_url, NonZeroU16::new(pool_size).unwrap(), store)
        .s3(s3)
        .metadata_schema(metadata_schema)
        .maintenance_target_file_size(maintenance_target_file_size)
        .expire_snapshots_older_than(expire_snapshots_older_than)
        .copy_buffer(DuckLakeCopyBufferConfig {
            enabled: false,
            ..DuckLakeCopyBufferConfig::default()
        })
        .build()
        .await
}

/// Creates a test destination whose COPY calls are durable without a terminal
/// barrier.
async fn new_unbuffered_test_destination(
    catalog_url: &Url,
    data_url: &Url,
    store: MemoryStore,
) -> DuckLakeDestination<MemoryStore> {
    new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap()
}

/// Verifies that deferred layout failures leave copy and CDC writes usable,
/// and that a later write retries a partition change after catalog repair.
async fn assert_pending_layout_failure_does_not_block_writes(sorting: bool) {
    use etl::event::InsertEvent;

    let lake = create_test_lake("pending_layout_failure_keeps_writes").await;
    let schema = make_schema(1, "public", "events");
    let replicated = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let initial = new_test_destination(&lake.catalog_url, &lake.data_url, store.clone()).await;
    initial
        .write_table_rows_for_tests(
            &replicated,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("before".to_owned())])],
        )
        .await
        .unwrap();
    initial.shutdown().await.unwrap();
    drop(initial);

    let catalog = sqlx::PgPool::connect(lake.catalog_url.as_str()).await.unwrap();
    let metadata_schema: String = sqlx::query_scalar(
        "select table_schema from information_schema.tables where table_name = \
         'ducklake_partition_info'",
    )
    .fetch_one(&catalog)
    .await
    .unwrap();
    let prefix = quote_identifier(&metadata_schema);
    let mut builder = DuckLakeDestination::builder(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        NonZeroU16::MIN,
        store.clone(),
    )
    .copy_buffer(DuckLakeCopyBufferConfig { enabled: false, ..Default::default() });
    if sorting {
        builder = builder
            .external_maintenance(DuckLakeExternalMaintenanceConfig::postgres("layout-test"))
            .table_sorting(DuckLakeTableSortingConfig {
                tables: vec![DuckLakeTableSortConfig {
                    schema: "public".to_owned(),
                    table: "events".to_owned(),
                    sort_by: DuckLakeSortBy::Columns {
                        columns: vec![DuckLakeSortColumn {
                            name: "missing".to_owned(),
                            direction: DuckLakeSortDirection::Asc,
                            nulls: None,
                        }],
                    },
                }],
            });
    } else {
        // Reject only partition DDL; the physical table and ordinary catalog
        // writes remain valid, so layout failure cannot mask a row-write error.
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "alter table {prefix}.ducklake_partition_info add constraint \
             test_reject_partition_changes check (false) not valid"
        )))
        .execute(&catalog)
        .await
        .unwrap();
        builder = builder.table_partitioning(DuckLakeTablePartitioningConfig::new(vec![
            DuckLakeTablePartitionConfig::new(
                "public".to_owned(),
                "events".to_owned(),
                vec![DuckLakePartitionColumn::new(
                    "id".to_owned(),
                    DuckLakePartitionTransform::Bucket { count: NonZeroU32::new(8).unwrap() },
                )],
            ),
        ]));
    }
    let destination = builder.build().await.unwrap();
    destination.startup().await.unwrap();

    // Both paths must continue across repeated failures, without requiring a
    // successful layout change before acknowledging the batch.
    for id in [2, 3] {
        destination
            .write_table_rows_for_tests(
                &replicated,
                vec![TableRow::new(vec![Cell::I32(id), Cell::String("copy".to_owned())])],
            )
            .await
            .unwrap();
    }
    for id in [4, 5] {
        destination
            .write_events(vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(u64::try_from(id).unwrap()),
                tx_ordinal: 0,
                replicated_table_schema: replicated.clone(),
                table_row: TableRow::new(vec![Cell::I32(id), Cell::String("cdc".to_owned())]),
            })])
            .await
            .unwrap();
    }
    if !sorting {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "alter table {prefix}.ducklake_partition_info drop constraint \
             test_reject_partition_changes"
        )))
        .execute(&catalog)
        .await
        .unwrap();
        // No restart or hourly pass intervenes: this write must retry the
        // still-pending partition layout and apply it successfully.
        destination
            .write_table_rows_for_tests(
                &replicated,
                vec![TableRow::new(vec![Cell::I32(6), Cell::String("repaired".to_owned())])],
            )
            .await
            .unwrap();
    }
    destination.shutdown().await.unwrap();
    drop(destination);

    let active_partitions: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "select c.transform from {prefix}.ducklake_partition_column c join \
         {prefix}.ducklake_partition_info i using (partition_id, table_id) where i.end_snapshot \
         is null"
    )))
    .fetch_all(&catalog)
    .await
    .unwrap();
    if sorting {
        assert!(active_partitions.is_empty());
    } else {
        assert_eq!(active_partitions, vec!["bucket(8)"]);
    }
    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    assert_eq!(count_rows(&conn, &table_name), if sorting { 5 } else { 6 });
    assert!(
        store.get_destination_table_metadata(replicated.id()).await.unwrap().unwrap().is_applied()
    );
    catalog.close().await;
}

/// Waits for concurrent destination work without allowing a regression to
/// occupy a CI shard indefinitely.
async fn wait_for_concurrent_destination_tasks(tasks: Vec<tokio::task::JoinHandle<EtlResult<()>>>) {
    tokio::time::timeout(Duration::from_secs(30), async {
        for task in tasks {
            task.await.unwrap().unwrap();
        }
    })
    .await
    .unwrap();
}

fn qualified_lake_table_name(table_name: &DuckLakeTableName) -> String {
    let mut parts = vec![quote_identifier("lake").into_owned()];
    if let Some(namespace) = table_name.namespace() {
        parts.push(quote_identifier(namespace).into_owned());
    }
    parts.push(quote_identifier(table_name.schema()).into_owned());
    parts.push(quote_identifier(table_name.table()).into_owned());
    parts.join(".")
}

fn count_rows(conn: &Connection, table_name: &DuckLakeTableName) -> i64 {
    conn.query_row(
        &format!("SELECT COUNT(*) FROM {}", qualified_lake_table_name(table_name)),
        [],
        |r| r.get(0),
    )
    .map_err(RedactedDuckDbError::from)
    .unwrap()
}

fn table_column_names(conn: &Connection, table_name: &DuckLakeTableName) -> Vec<String> {
    conn.prepare(&format!(
        "select column_name from information_schema.columns where table_catalog = {} and \
         table_schema = {} and table_name = {} order by ordinal_position",
        quote_literal("lake"),
        quote_literal(table_name.schema()),
        quote_literal(table_name.table()),
    ))
    .map_err(RedactedDuckDbError::from)
    .unwrap()
    .query_map([], |row| row.get::<_, String>(0))
    .map_err(RedactedDuckDbError::from)
    .unwrap()
    .collect::<Result<Vec<_>, _>>()
    .map_err(RedactedDuckDbError::from)
    .unwrap()
}

fn count_applied_batches(
    conn: &Connection,
    table_name: &DuckLakeTableName,
    batch_kind: &str,
) -> i64 {
    conn.query_row(
        &format!(
            "SELECT COUNT(*) FROM {}.{} WHERE table_name = {} AND batch_kind = {}",
            quote_identifier("lake"),
            quote_identifier("__etl_applied_table_batches"),
            quote_literal(&table_name.id()),
            quote_literal(batch_kind)
        ),
        [],
        |r| r.get(0),
    )
    .map_err(RedactedDuckDbError::from)
    .unwrap()
}

fn count_streaming_progress_rows(conn: &Connection, table_name: &DuckLakeTableName) -> i64 {
    conn.query_row(
        &format!(
            "SELECT COUNT(*) FROM {}.{} WHERE table_name = {}",
            quote_identifier("lake"),
            quote_identifier("__etl_streaming_progress"),
            quote_literal(&table_name.id()),
        ),
        [],
        |r| r.get(0),
    )
    .map_err(RedactedDuckDbError::from)
    .unwrap()
}

fn read_streaming_progress(
    conn: &Connection,
    table_name: &DuckLakeTableName,
) -> Option<(u64, u64)> {
    conn.query_row(
        &format!(
            "SELECT last_commit_lsn, last_tx_ordinal FROM {}.{} WHERE table_name = {} ORDER BY \
             last_commit_lsn DESC, last_tx_ordinal DESC LIMIT 1",
            quote_identifier("lake"),
            quote_identifier("__etl_streaming_progress"),
            quote_literal(&table_name.id()),
        ),
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .ok()
}

fn count_table_files(data: &Path, table_name: &DuckLakeTableName) -> usize {
    let table_dir = data.join(table_name.schema()).join(table_name.table());
    count_files_in_dir(&table_dir)
}

/// Counts table files without blocking the async test runtime.
async fn count_table_files_async(data: &Path, table_name: &DuckLakeTableName) -> usize {
    let data = data.to_owned();
    let table_name = table_name.clone();
    tokio::task::spawn_blocking(move || count_table_files(&data, &table_name)).await.unwrap()
}

fn count_internal_table_files(data: &Path, table_name: &str) -> usize {
    let table_dir = data.join("main").join(table_name);
    count_files_in_dir(&table_dir)
}

fn count_files_in_dir(table_dir: &Path) -> usize {
    match std::fs::read_dir(table_dir) {
        Ok(entries) => {
            entries.filter_map(Result::ok).filter(|entry| entry.path().is_file()).count()
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => 0,
        Err(error) => panic!("table file count query failed: {error}"),
    }
}

fn flush_inlined_rows(conn: &Connection, table_name: &DuckLakeTableName) -> i64 {
    conn.query_row(
        &format!(
            "SELECT COALESCE(SUM(rows_flushed), 0) FROM ducklake_flush_inlined_data({}, \
             schema_name => {}, table_name => {})",
            quote_literal("lake"),
            quote_literal(table_name.schema()),
            quote_literal(table_name.table()),
        ),
        [],
        |r| r.get(0),
    )
    .map_err(RedactedDuckDbError::from)
    .unwrap()
}

/// Makes committed catalog metadata visible to a fresh DuckDB connection.
fn checkpoint_lake(catalog: &Url, data: &Url) {
    let conn = open_lake_conn(catalog, data);
    conn.execute_batch("CHECKPOINT").map_err(RedactedDuckDbError::from).unwrap();
}

/// Connection setup stores the Parquet writer options in the catalog, so files
/// written by the destination use them.
#[tokio::test(flavor = "multi_thread")]
async fn connection_setup_stores_parquet_writer_options() {
    let lake = create_test_lake("parquet_writer_options").await;

    let destination = new_unbuffered_destination(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        MemoryStore::new(),
    )
    .await
    .unwrap();
    destination.shutdown().await.unwrap();

    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    let options: Vec<(String, String)> = conn
        .prepare(
            "select key, value from __ducklake_metadata_lake.ducklake_metadata
             where key in ('parquet_compression', 'parquet_row_group_size_bytes',
                 'parquet_row_group_size', 'parquet_version')
             order by key",
        )
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    // DuckLake normalizes some values (`128MiB` is stored as bytes), so only
    // values it stores verbatim are compared.
    let keys: Vec<&str> = options.iter().map(|(key, _)| key.as_str()).collect();
    assert_eq!(
        keys,
        [
            "parquet_compression",
            "parquet_row_group_size",
            "parquet_row_group_size_bytes",
            "parquet_version"
        ]
    );
    assert_eq!(options[0].1, "zstd");
    assert_eq!(options[1].1, DuckLakeWriterConfig::default().parquet_row_group_size());
}

/// `write_table_rows` inserts rows that can be queried back through the
/// DuckLake catalog using a separate DuckDB connection, retaining format 1.1
/// when creating and reopening the catalog.
#[tokio::test(flavor = "multi_thread")]
async fn write_table_rows_basic() {
    let lake = create_test_lake("write_table_rows_basic").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(1);
    let schema = make_schema(1, "public", "users");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store.clone(),
    )
    .await
    .unwrap();
    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![
                TableRow::new(vec![Cell::I32(1), Cell::String("Alice".to_owned())]),
                TableRow::new(vec![Cell::I32(2), Cell::String("Bob".to_owned())]),
                TableRow::new(vec![Cell::I32(3), Cell::Null]),
            ],
        )
        .await
        .unwrap();

    destination.shutdown().await.unwrap();
    drop(destination);
    assert_eq!(lake.catalog_version().await, "1.1");

    let restarted_destination = new_test_destination(&catalog_url, &data_url, store).await;
    restarted_destination.shutdown().await.unwrap();
    drop(restarted_destination);
    assert_eq!(lake.catalog_version().await, "1.1");

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 3);

    let (id, name): (i32, Option<String>) = conn
        .query_row(
            &format!(
                "SELECT id, name FROM {} WHERE id = 1",
                qualified_lake_table_name(&table_name)
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(id, 1);
    assert_eq!(name.as_deref(), Some("Alice"));
}

/// Separate projects may reuse source OIDs, schema names, LSNs and batch IDs.
#[tokio::test(flavor = "multi_thread")]
async fn namespaced_projects_isolate_copy_cdc_replay_and_truncate() {
    use etl::{event::InsertEvent, schema::PgLsn};

    let lake = create_test_lake("namespaced_projects").await;
    let schema = make_schema(1, "public", "orders");
    let replicated = make_replicated_table_schema(&schema);
    let mut destinations = Vec::new();
    let mut stores = Vec::new();
    for (namespace, label) in [("project_a", "first"), ("project_b", "second")] {
        let store = MemoryStore::new();
        store.store_table_schema(schema.clone()).await.unwrap();
        let destination = DuckLakeDestination::builder(
            lake.catalog_url.clone(),
            lake.data_url.clone(),
            NonZeroU16::MIN,
            store.clone(),
        )
        .table_namespace(Some(namespace.to_owned()))
        .build()
        .await
        .unwrap();
        destination
            .write_table_rows_for_tests(
                &replicated,
                vec![TableRow::new(vec![Cell::I32(1), Cell::String(label.to_owned())])],
            )
            .await
            .unwrap();
        let event = Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(100u64),
            tx_ordinal: 0,
            replicated_table_schema: replicated.clone(),
            table_row: TableRow::new(vec![Cell::I32(2), Cell::String(label.to_owned())]),
        });
        destination.write_events(vec![event.clone()]).await.unwrap();
        destination.write_events(vec![event]).await.unwrap();
        stores.push(store);
        destinations.push(destination);
    }
    let a = DuckLakeTableName::new("public", "orders").with_namespace(Some("project_a".to_owned()));
    let b = DuckLakeTableName::new("public", "orders").with_namespace(Some("project_b".to_owned()));
    let conn =
        open_lake_conn_when_tables_visible(&lake.catalog_url, &lake.data_url, &[&a, &b]).await;
    assert_eq!(count_rows(&conn, &a), 2);
    assert_eq!(count_rows(&conn, &b), 2);
    drop(conn);
    let evolved = make_schema_with_email(&schema, 200);
    stores[0].store_table_schema(evolved.clone()).await.unwrap();
    let evolved = make_replicated_table_schema(&evolved);
    destinations[0]
        .write_events(vec![Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(201u64),
            tx_ordinal: 0,
            replicated_table_schema: evolved.clone(),
            table_row: TableRow::new(vec![
                Cell::I32(3),
                Cell::Null,
                Cell::String("example@test.invalid".to_owned()),
            ]),
        })])
        .await
        .unwrap();
    let conn =
        open_lake_conn_when_tables_visible(&lake.catalog_url, &lake.data_url, &[&a, &b]).await;
    assert!(conn.prepare(&format!("select email from {}", qualified_lake_table_name(&a))).is_ok());
    assert!(conn.prepare(&format!("select email from {}", qualified_lake_table_name(&b))).is_err());
    drop(conn);
    destinations[0].truncate_table(&evolved).await.unwrap();
    for destination in &destinations {
        destination.shutdown().await.unwrap();
    }
    drop(destinations);
    let redirected = DuckLakeDestination::builder(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        NonZeroU16::MIN,
        stores[1].clone(),
    )
    .table_namespace(Some("project_a".to_owned()))
    .build()
    .await
    .unwrap();
    let error = redirected
        .write_events(vec![Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(101u64),
            tx_ordinal: 0,
            replicated_table_schema: replicated.clone(),
            table_row: TableRow::new(vec![Cell::I32(3), Cell::Null]),
        })])
        .await
        .unwrap_err();
    assert!(error.to_string().contains("namespace cannot be changed"));
    redirected.shutdown().await.unwrap();
    let restarted = DuckLakeDestination::builder(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        NonZeroU16::MIN,
        stores[1].clone(),
    )
    .table_namespace(Some("project_b".to_owned()))
    .build()
    .await
    .unwrap();
    restarted
        .write_events(vec![Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(100u64),
            tx_ordinal: 0,
            replicated_table_schema: replicated.clone(),
            table_row: TableRow::new(vec![Cell::I32(2), Cell::String("second".to_owned())]),
        })])
        .await
        .unwrap();
    restarted.shutdown().await.unwrap();
    let conn =
        open_lake_conn_when_tables_visible(&lake.catalog_url, &lake.data_url, &[&a, &b]).await;
    assert_eq!(count_rows(&conn, &a), 0);
    assert_eq!(count_rows(&conn, &b), 2);
}

/// Layout configuration and metadata lookups distinguish identical source
/// tables.
#[tokio::test(flavor = "multi_thread")]
async fn namespaced_projects_reconcile_partitioning_and_sorting_independently() {
    let lake = create_test_lake("namespaced_layouts").await;
    let schema = make_schema(1, "public", "orders");
    let replicated = make_replicated_table_schema(&schema);
    for namespace in ["project_a", "project_b"] {
        let store = MemoryStore::new();
        store.store_table_schema(schema.clone()).await.unwrap();
        let destination = DuckLakeDestination::builder(
            lake.catalog_url.clone(),
            lake.data_url.clone(),
            NonZeroU16::MIN,
            store,
        )
        .table_namespace(Some(namespace.to_owned()))
        .external_maintenance(DuckLakeExternalMaintenanceConfig::postgres("namespace-test"))
        .table_sorting(DuckLakeTableSortingConfig {
            tables: vec![DuckLakeTableSortConfig {
                schema: "public".to_owned(),
                table: "orders".to_owned(),
                sort_by: DuckLakeSortBy::PrimaryKey,
            }],
        })
        .table_partitioning(DuckLakeTablePartitioningConfig::new(vec![
            DuckLakeTablePartitionConfig::new(
                "public".to_owned(),
                "orders".to_owned(),
                vec![DuckLakePartitionColumn::new(
                    "id".to_owned(),
                    DuckLakePartitionTransform::Identity {},
                )],
            ),
        ]))
        .build()
        .await
        .unwrap();
        destination
            .write_table_rows_for_tests(
                &replicated,
                vec![TableRow::new(vec![Cell::I32(1), Cell::Null])],
            )
            .await
            .unwrap();
        destination.shutdown().await.unwrap();
    }

    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    let layouts: Vec<(String, i64, i64, i64)> = conn
        .prepare(
            "select parent.schema_name,
                (select count(*) from __ducklake_metadata_lake.ducklake_partition_info p
                 where p.table_id = t.table_id and p.end_snapshot is null),
                (select count(*) from __ducklake_metadata_lake.ducklake_sort_info i
                 where i.table_id = t.table_id and i.end_snapshot is null),
                (select count(*) from __ducklake_metadata_lake.ducklake_metadata m
                 where m.scope = 'table' and m.scope_id = t.table_id
                 and m.key = 'sort_on_insert' and m.value = 'false')
             from __ducklake_metadata_lake.ducklake_table t
             join __ducklake_metadata_lake.ducklake_schema s using (schema_id)
             join __ducklake_metadata_lake.ducklake_schema parent
                 on parent.schema_id = s.parent_schema_id
             where t.table_name = 'orders' and t.end_snapshot is null
                 and s.end_snapshot is null and parent.end_snapshot is null
             order by parent.schema_name",
        )
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(layouts, vec![("project_a".to_owned(), 1, 1, 1), ("project_b".to_owned(), 1, 1, 1)]);
}

/// Parent setup is idempotent and identifiers are never split at embedded dots.
#[tokio::test(flavor = "multi_thread")]
async fn namespaced_tables_preserve_identifier_components() {
    let lake = create_test_lake("namespaced_identifiers").await;
    let namespace = "project.\"a";
    let store = MemoryStore::new();
    let destination = DuckLakeDestination::builder(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        NonZeroU16::MIN,
        store.clone(),
    )
    .table_namespace(Some(namespace.to_owned()))
    .build()
    .await
    .unwrap();
    for (id, schema_name, name) in
        [(1, "public", "orders"), (2, "Mixed.Schema", "odd\" table"), (3, "public", "other")]
    {
        let schema = make_schema(id, schema_name, name);
        store.store_table_schema(schema.clone()).await.unwrap();
        destination
            .write_table_rows_for_tests(
                &make_replicated_table_schema(&schema),
                vec![TableRow::new(vec![Cell::I32(1), Cell::Null])],
            )
            .await
            .unwrap();
        let table =
            DuckLakeTableName::new(schema_name, name).with_namespace(Some(namespace.to_owned()));
        let conn =
            open_lake_conn_when_tables_visible(&lake.catalog_url, &lake.data_url, &[&table]).await;
        assert_eq!(count_rows(&conn, &table), 1);
    }
    destination.shutdown().await.unwrap();
}

async fn active_partition_values(catalog_url: &Url) -> Vec<String> {
    let metadata = sqlx::PgPool::connect(catalog_url.as_str()).await.unwrap();
    let metadata_schema: String = sqlx::query_scalar(
        "select table_schema from information_schema.tables where table_name = \
         'ducklake_file_partition_value'",
    )
    .fetch_one(&metadata)
    .await
    .unwrap();
    let prefix = quote_identifier(&metadata_schema);
    let values: Vec<(i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "select distinct p.partition_key_index, p.partition_value from \
         {prefix}.ducklake_file_partition_value p join {prefix}.ducklake_data_file f using \
         (data_file_id, table_id) where f.end_snapshot is null order by p.partition_key_index, \
         p.partition_value"
    )))
    .fetch_all(&metadata)
    .await
    .unwrap();
    metadata.close().await;
    values.into_iter().map(|(_, value)| value).collect()
}

/// External maintenance can flush inlined timestamptz calendar partitions
/// using its own DuckDB instance with extension autoload disabled.
#[tokio::test(flavor = "multi_thread")]
async fn maintenance_flushes_timestamptz_day_partitions() {
    let lake = create_test_lake("maintenance_timestamptz_partitions").await;
    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    conn.execute_batch(
        "call ducklake_set_option('lake', 'data_inlining_row_limit', 1000);          create table \
         lake.main.events (id bigint, event_at timestamptz);          alter table \
         lake.main.events set partitioned by (day(event_at));          insert into \
         lake.main.events values (1, '2026-11-04 23:30:00+00'),          (2, '2026-11-05 \
         23:30:00+00');",
    )
    .map_err(RedactedDuckDbError::from)
    .unwrap();
    drop(conn);
    let writer_config = DuckLakeWriterConfig::default();
    let target_file_size = writer_config.target_file_size().to_owned();
    let outcome = run_maintenance_once(DuckLakeMaintenanceConfig {
        catalog_url: lake.catalog_url.clone(),
        catalog_pooler_url: None,
        data_path: lake.data_url.clone(),
        s3: None,
        metadata_schema: None,
        table_namespace: None,
        writer_config,
        inline_flush: InlineFlushMaintenanceConfig { enabled: true, min_inlined_bytes: 0 },
        merge_adjacent_files: MergeAdjacentFilesMaintenanceConfig {
            enabled: false,
            max_compacted_files: 40,
            max_tables_per_run: 1,
            target_file_size,
        },
        rewrite_data_files: RewriteDataFilesMaintenanceConfig {
            enabled: false,
            min_active_data_files: 0,
            max_tables_per_run: 1,
        },
        expire_snapshots: ExpireSnapshotsMaintenanceConfig {
            enabled: false,
            older_than: "7 days".to_owned(),
        },
        cleanup_old_files: CleanupOldFilesMaintenanceConfig { enabled: false },
    })
    .await
    .unwrap();
    assert_eq!(outcome.inline_flush_tables, 1);
    assert_eq!(outcome.inline_flush_rows, 2);
    assert_eq!(active_partition_values(&lake.catalog_url).await, vec!["4", "5"]);
    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    assert_eq!(
        count_rows(&conn, &DuckLakeTableName::new("main".to_owned(), "events".to_owned())),
        2
    );
}

/// Maintenance discovers the PostgreSQL metadata schema through its named
/// DuckDB catalog and flushes inline rows without upgrading an existing 1.0
/// catalog.
#[tokio::test(flavor = "multi_thread")]
async fn maintenance_discovers_metadata_schema_and_flushes_rows() {
    let lake = create_test_lake("maintenance_discovers_metadata_schema_and_flushes_rows").await;
    let conn = open_verification_connection();
    conn.execute_batch(&format!(
        "{} attach {} as lake (data_path {}, ducklake_version '1.0'); create table \
         lake.main.maintenance_rows (id bigint); insert into lake.main.maintenance_rows values \
         (1), (2);",
        ducklake_load_sql(),
        quote_literal(&format!("ducklake:{}", catalog_attach_target(&lake.catalog_url))),
        quote_literal(lake.data_url.as_str()),
    ))
    .map_err(RedactedDuckDbError::from)
    .unwrap();
    drop(conn);
    assert_eq!(lake.catalog_version().await, "1.0");
    let result = DuckLakeDestination::builder(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        NonZeroU16::MIN,
        MemoryStore::new(),
    )
    .table_namespace(Some("project_a".to_owned()))
    .build()
    .await;
    assert!(result.is_err());
    assert_eq!(lake.catalog_version().await, "1.0");

    let writer_config = DuckLakeWriterConfig::default();
    let target_file_size = writer_config.target_file_size().to_owned();
    let outcome = run_maintenance_once(DuckLakeMaintenanceConfig {
        catalog_url: lake.catalog_url.clone(),
        catalog_pooler_url: None,
        data_path: lake.data_url.clone(),
        s3: None,
        metadata_schema: None,
        table_namespace: None,
        writer_config,
        inline_flush: InlineFlushMaintenanceConfig { enabled: true, min_inlined_bytes: 0 },
        merge_adjacent_files: MergeAdjacentFilesMaintenanceConfig {
            enabled: false,
            max_compacted_files: 40,
            max_tables_per_run: 1,
            target_file_size,
        },
        rewrite_data_files: RewriteDataFilesMaintenanceConfig {
            enabled: false,
            min_active_data_files: 0,
            max_tables_per_run: 1,
        },
        expire_snapshots: ExpireSnapshotsMaintenanceConfig {
            enabled: false,
            older_than: "7 days".to_owned(),
        },
        cleanup_old_files: CleanupOldFilesMaintenanceConfig { enabled: false },
    })
    .await
    .unwrap();

    assert_eq!(outcome.inline_flush_tables, 1);
    assert_eq!(outcome.inline_flush_rows, 2);
    assert_eq!(lake.catalog_version().await, "1.0");
    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    let rows: i64 = conn
        .query_row("select count(*) from lake.main.maintenance_rows", [], |row| row.get(0))
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(rows, 2);
}

/// Maintenance selects a parent schema by identity even when leaves repeat.
#[tokio::test(flavor = "multi_thread")]
async fn namespaced_maintenance_only_flushes_selected_project() {
    let lake = create_test_lake("namespaced_maintenance").await;
    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    conn.execute_batch(
        "create schema lake.project_a; create schema lake.project_a.public; create schema \
         lake.project_b; create schema lake.project_b.public; create table \
         lake.project_a.public.orders (id bigint); create table lake.project_b.public.orders (id \
         bigint); insert into lake.project_a.public.orders values (1), (2); insert into \
         lake.project_b.public.orders values (3), (4), (5);",
    )
    .unwrap();
    drop(conn);
    let writer_config = DuckLakeWriterConfig::default();
    let target_file_size = writer_config.target_file_size().to_owned();
    let outcome = run_maintenance_once(DuckLakeMaintenanceConfig {
        catalog_url: lake.catalog_url.clone(),
        data_path: lake.data_url.clone(),
        s3: None,
        metadata_schema: None,
        table_namespace: Some("project_a".to_owned()),
        catalog_pooler_url: None,
        writer_config,
        inline_flush: InlineFlushMaintenanceConfig { enabled: true, min_inlined_bytes: 0 },
        merge_adjacent_files: MergeAdjacentFilesMaintenanceConfig {
            enabled: false,
            max_compacted_files: 40,
            max_tables_per_run: 1,
            target_file_size,
        },
        rewrite_data_files: RewriteDataFilesMaintenanceConfig {
            enabled: false,
            min_active_data_files: 0,
            max_tables_per_run: 1,
        },
        expire_snapshots: ExpireSnapshotsMaintenanceConfig {
            enabled: false,
            older_than: "7 days".to_owned(),
        },
        cleanup_old_files: CleanupOldFilesMaintenanceConfig { enabled: false },
    })
    .await
    .unwrap();

    assert_eq!(outcome.inline_flush_tables, 1);
    assert_eq!(outcome.inline_flush_rows, 2);
    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    let rows: i64 = conn
        .query_row("select count(*) from lake.project_b.public.orders", [], |row| row.get(0))
        .unwrap();
    assert_eq!(rows, 3);
}

/// COPY connections should retain direct-to-Parquet behavior while sharing the
/// catalog.
#[tokio::test(flavor = "multi_thread")]
async fn copy_writes_parquet_and_reuses_attached_catalog() {
    use etl::event::InsertEvent;

    let lake = create_test_lake("shared_instance_copy_writes_parquet").await;
    let schema = make_schema(10_620, "public", "shared_copy");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let destination = DuckLakeDestination::builder(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        NonZeroU16::new(2).unwrap(),
        store,
    )
    .build()
    .await
    .unwrap();

    let status = write_table_rows_with_status(
        &destination,
        &replicated_table_schema,
        vec![TableRow::new(vec![Cell::I32(1), Cell::String("shared".to_owned())])],
    )
    .await
    .unwrap();
    assert_eq!(status, DestinationWriteStatus::Accepted);
    let status = write_table_rows_with_status(&destination, &replicated_table_schema, Vec::new())
        .await
        .unwrap();
    assert_eq!(status, DestinationWriteStatus::Durable);
    destination
        .write_events(vec![Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(10_620_u64),
            tx_ordinal: 0,
            replicated_table_schema: replicated_table_schema.clone(),
            table_row: TableRow::new(vec![Cell::I32(2), Cell::String("streamed".to_owned())]),
        })])
        .await
        .unwrap();

    let conn =
        open_lake_conn_when_tables_visible(&lake.catalog_url, &lake.data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 2);
    assert_eq!(count_table_files(&lake.data_dir, &table_name), 1);
}

/// Small copy batches should write a Parquet file before the caller returns.
#[tokio::test(flavor = "multi_thread")]
async fn write_table_rows_small_batch_writes_parquet_before_return() {
    let lake = create_test_lake("write_table_rows_small_batch_writes_parquet_before_return").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let data = lake.data_dir.clone();

    let _table_id = TableId::new(16);
    let schema = make_schema(16, "public", "copy_flush");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("first".to_owned())])],
        )
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 1);
    assert_eq!(count_applied_batches(&conn, &table_name, "copy"), 1);
    assert_eq!(
        count_table_files(&data, &table_name),
        1,
        "small copy batch should write a Parquet file"
    );
}

/// Buffered COPY should keep accepted rows connection-local until the terminal
/// durability barrier commits one combined Parquet file.
#[tokio::test(flavor = "multi_thread")]
async fn buffered_copy_combines_batches_at_terminal_barrier() {
    let lake = create_test_lake("buffered_copy_combines_batches_at_terminal_barrier").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let data = lake.data_dir.clone();

    let schema = make_schema(160, "public", "buffered_copy_barrier");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let destination =
        DuckLakeDestination::builder(catalog_url.clone(), data_url.clone(), NonZeroU16::MIN, store)
            .copy_buffer(DuckLakeCopyBufferConfig {
                enabled: true,
                target_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
                max_total_bytes: 2 * 1024 * 1024,
            })
            .build()
            .await
            .unwrap();

    for id in 1..=3 {
        let status = write_table_rows_with_status(
            &destination,
            &replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(id), Cell::String(format!("row-{id}"))])],
        )
        .await
        .unwrap();
        assert_eq!(status, DestinationWriteStatus::Accepted);
    }
    assert_eq!(count_table_files_async(&data, &table_name).await, 0);

    let status = write_table_rows_with_status(&destination, &replicated_table_schema, Vec::new())
        .await
        .unwrap();
    assert_eq!(status, DestinationWriteStatus::Durable);

    let (row_count, copy_batch_count, copy_complete_batch_count) = query_lake_when_tables_visible(
        &catalog_url,
        &data_url,
        vec![table_name.clone()],
        |conn, table_names| {
            let table_name = &table_names[0];
            (
                count_rows(conn, table_name),
                count_applied_batches(conn, table_name, "copy"),
                count_applied_batches(conn, table_name, "copy_complete"),
            )
        },
    )
    .await;
    assert_eq!(row_count, 3);
    assert_eq!(copy_batch_count, 3);
    assert_eq!(copy_complete_batch_count, 1);
    assert_eq!(count_table_files_async(&data, &table_name).await, 1);
}

/// Waiting for a second connection-pinned session must not consume the only
/// blocking permit needed by the active session to finish.
#[tokio::test(flavor = "multi_thread")]
async fn buffered_copy_sessions_do_not_self_starve_with_single_connection() {
    let lake =
        create_test_lake("buffered_copy_sessions_do_not_self_starve_with_single_connection").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schema_a = make_schema(166, "public", "buffered_copy_session_a");
    let schema_b = make_schema(167, "public", "buffered_copy_session_b");
    let replicated_schema_a = make_replicated_table_schema(&schema_a);
    let replicated_schema_b = make_replicated_table_schema(&schema_b);
    let table_name_a = table_name_to_ducklake_table_name(&schema_a.name).unwrap();
    let table_name_b = table_name_to_ducklake_table_name(&schema_b.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema_a).await.unwrap();
    store.store_table_schema(schema_b).await.unwrap();
    let destination =
        DuckLakeDestination::builder(catalog_url.clone(), data_url.clone(), NonZeroU16::MIN, store)
            .copy_buffer(DuckLakeCopyBufferConfig {
                enabled: true,
                target_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
                max_total_bytes: 2 * 1024 * 1024,
            })
            .build()
            .await
            .unwrap();

    write_table_rows_with_status(
        &destination,
        &replicated_schema_a,
        vec![TableRow::new(vec![Cell::I32(1), Cell::String("alpha".to_owned())])],
    )
    .await
    .unwrap();

    let mut table_b_write = tokio::spawn({
        let destination = destination.clone();
        let replicated_schema_b = replicated_schema_b.clone();
        async move {
            write_table_rows_with_status(
                &destination,
                &replicated_schema_b,
                vec![TableRow::new(vec![Cell::I32(2), Cell::String("beta".to_owned())])],
            )
            .await
        }
    });

    assert!(tokio::time::timeout(Duration::from_millis(100), &mut table_b_write).await.is_err());
    write_table_rows_with_status(&destination, &replicated_schema_a, Vec::new()).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), table_b_write).await.unwrap().unwrap().unwrap();
    write_table_rows_with_status(&destination, &replicated_schema_b, Vec::new()).await.unwrap();

    let (table_a_row_count, table_b_row_count) = query_lake_when_tables_visible(
        &catalog_url,
        &data_url,
        vec![table_name_a, table_name_b],
        |conn, table_names| (count_rows(conn, &table_names[0]), count_rows(conn, &table_names[1])),
    )
    .await;
    assert_eq!(table_a_row_count, 1);
    assert_eq!(table_b_row_count, 1);
}

/// A single batch larger than the global staging bound must be rejected before
/// it creates a live buffered session.
#[tokio::test(flavor = "multi_thread")]
async fn buffered_copy_rejects_batch_larger_than_global_bound() {
    let lake = create_test_lake("buffered_copy_rejects_batch_larger_than_global_bound").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schema = make_schema(168, "public", "buffered_copy_oversized");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let small_row = TableRow::new(vec![Cell::I32(1), Cell::String("ok".to_owned())]);
    let max_total_bytes = u64::try_from(small_row.size_hint()).unwrap();
    let destination =
        DuckLakeDestination::builder(catalog_url.clone(), data_url.clone(), NonZeroU16::MIN, store)
            .copy_buffer(DuckLakeCopyBufferConfig {
                enabled: true,
                target_bytes: NonZeroU64::new(max_total_bytes).unwrap(),
                max_total_bytes,
            })
            .build()
            .await
            .unwrap();

    let error = write_table_rows_with_status(
        &destination,
        &replicated_table_schema,
        vec![TableRow::new(vec![Cell::I32(2), Cell::String("x".repeat(1024))])],
    )
    .await
    .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ValidationError);

    write_table_rows_with_status(&destination, &replicated_table_schema, vec![small_row])
        .await
        .unwrap();
    assert_eq!(destination.copy_buffer_peak_staged_bytes(), max_total_bytes);
    write_table_rows_with_status(&destination, &replicated_table_schema, Vec::new()).await.unwrap();

    let row_count = count_rows_when_visible(&catalog_url, &data_url, &table_name).await;
    assert_eq!(row_count, 1);
}

/// Abandoning a cancelled append retains its maintenance fence until native
/// work exits. Reset must also wait before replacing the replay epoch.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn buffered_copy_reset_waits_for_cancelled_blocking_append() {
    let _test_hook_guard = acquire_ducklake_test_hook_guard().await;
    reset_paused_copy_append_for_tests();
    let lake = create_test_lake("buffered_copy_reset_waits_for_cancelled_blocking_append").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schema = make_schema(169, "public", "buffered_copy_cancelled_append");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema.clone()).await.unwrap();
    let old_row = TableRow::new(vec![Cell::I32(1), Cell::String("old".to_owned())]);
    let target_bytes = u64::try_from(old_row.size_hint()).unwrap() * 2;
    let destination = DuckLakeDestination::builder(
        catalog_url.clone(),
        data_url.clone(),
        NonZeroU16::new(2).unwrap(),
        store.clone(),
    )
    .copy_buffer(DuckLakeCopyBufferConfig {
        enabled: true,
        target_bytes: NonZeroU64::new(target_bytes).unwrap(),
        max_total_bytes: target_bytes * 2,
    })
    .build()
    .await
    .unwrap();

    write_table_rows_with_status(&destination, &replicated_table_schema, vec![old_row.clone()])
        .await
        .unwrap();
    let append_reached = arm_pause_next_copy_append_for_tests();
    let write_task = tokio::spawn({
        let destination = destination.clone();
        let replicated_table_schema = replicated_table_schema.clone();
        async move {
            destination.write_table_rows_for_tests(&replicated_table_schema, vec![old_row]).await
        }
    });
    append_reached.await.unwrap();
    write_task.abort();
    assert!(write_task.await.unwrap_err().is_cancelled());

    destination.abort_table_copy(schema.id).await;
    let mut maintenance = Box::pin(destination.acquire_external_maintenance_pause());
    let maintenance_waited = maintenance.as_mut().now_or_never().is_none();
    drop(maintenance);

    let mut reset_task = tokio::spawn({
        let destination = destination.clone();
        let replicated_table_schema = replicated_table_schema.clone();
        async move { drop_table_for_copy_with_result(&destination, &replicated_table_schema).await }
    });
    let reset_waited =
        tokio::time::timeout(Duration::from_millis(100), &mut reset_task).await.is_err();
    release_paused_copy_append_for_tests();
    assert!(maintenance_waited);
    assert!(reset_waited);
    tokio::time::timeout(Duration::from_secs(5), reset_task).await.unwrap().unwrap().unwrap();

    store.prepare_table_state_for_copy(schema.id).await.unwrap();
    store.store_table_schema(schema).await.unwrap();
    write_table_rows_with_status(
        &destination,
        &replicated_table_schema,
        vec![TableRow::new(vec![Cell::I32(1), Cell::String("recopied".to_owned())])],
    )
    .await
    .unwrap();
    write_table_rows_with_status(&destination, &replicated_table_schema, Vec::new()).await.unwrap();

    destination.shutdown().await.unwrap();
    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    let rows = conn
        .prepare(&format!("select id, name from {}", qualified_lake_table_name(&table_name)))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .query_map([], |row| Ok((row.get::<_, i32>(0)?, row.get::<_, String>(1)?)))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(rows, vec![(1, "recopied".to_owned())]);
    reset_paused_copy_append_for_tests();
}

/// Native COPY retains maintenance exclusion and shutdown admission after its
/// caller is cancelled. Repeated shutdown remains safe and rejects new work.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn shutdown_waits_for_cancelled_copy_and_rejects_new_work() {
    let _test_hook_guard = acquire_ducklake_test_hook_guard().await;
    reset_paused_copy_append_for_tests();
    let lake = create_test_lake("shutdown_waits_for_cancelled_copy_and_rejects_new_work").await;
    let schema = make_schema(171, "public", "cancelled_copy_shutdown");
    let replicated_schema = make_replicated_table_schema(&schema);
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let destination = DuckLakeDestination::builder(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        NonZeroU16::new(2).unwrap(),
        store,
    )
    .copy_buffer(DuckLakeCopyBufferConfig { enabled: false, ..Default::default() })
    .build()
    .await
    .unwrap();
    let reached = arm_pause_next_copy_append_for_tests();
    let task = tokio::spawn({
        let destination = destination.clone();
        let replicated_schema = replicated_schema.clone();
        async move {
            write_table_rows_with_status(
                &destination,
                &replicated_schema,
                vec![TableRow::new(vec![Cell::I32(1), Cell::String("copy".to_owned())])],
            )
            .await
        }
    });
    reached.await.unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let mut maintenance = Box::pin(destination.acquire_external_maintenance_pause());
    let maintenance_waited = maintenance.as_mut().now_or_never().is_none();
    drop(maintenance);
    let mut shutdown = Box::pin(destination.shutdown());
    let shutdown_waited =
        tokio::time::timeout(Duration::from_millis(100), &mut shutdown).await.is_err();
    release_paused_copy_append_for_tests();
    assert!(maintenance_waited);
    assert!(shutdown_waited);
    tokio::time::timeout(Duration::from_secs(5), shutdown).await.unwrap().unwrap();
    destination.shutdown().await.unwrap();
    let error = write_table_rows_with_status(&destination, &replicated_schema, Vec::new())
        .await
        .unwrap_err();
    assert_eq!(error.description(), Some("DuckLake shutdown requested"));
    reset_paused_copy_append_for_tests();
}

/// Capacity pressure must wait for a cancelled caller's detached append on the
/// blocking pool, then release its retained reservation without stalling.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn buffered_copy_capacity_pressure_waits_for_cancelled_blocking_append() {
    let _test_hook_guard = acquire_ducklake_test_hook_guard().await;
    reset_paused_copy_append_for_tests();
    let lake =
        create_test_lake("buffered_copy_capacity_pressure_waits_for_cancelled_blocking_append")
            .await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schema = make_schema(170, "public", "buffered_copy_cancelled_capacity");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let first_row = TableRow::new(vec![Cell::I32(1), Cell::String("first".to_owned())]);
    let max_total_bytes = u64::try_from(first_row.size_hint()).unwrap();
    let destination =
        DuckLakeDestination::builder(catalog_url.clone(), data_url.clone(), NonZeroU16::MIN, store)
            .copy_buffer(DuckLakeCopyBufferConfig {
                enabled: true,
                target_bytes: NonZeroU64::new(max_total_bytes).unwrap(),
                max_total_bytes,
            })
            .build()
            .await
            .unwrap();

    let append_reached = arm_pause_next_copy_append_for_tests();
    let first_write = tokio::spawn({
        let destination = destination.clone();
        let replicated_table_schema = replicated_table_schema.clone();
        async move {
            write_table_rows_with_status(&destination, &replicated_table_schema, vec![first_row])
                .await
        }
    });
    append_reached.await.unwrap();
    first_write.abort();
    assert!(first_write.await.unwrap_err().is_cancelled());

    let mut second_write = tokio::spawn({
        let destination = destination.clone();
        let replicated_table_schema = replicated_table_schema.clone();
        async move {
            write_table_rows_with_status(
                &destination,
                &replicated_table_schema,
                vec![TableRow::new(vec![Cell::I32(2), Cell::String("other".to_owned())])],
            )
            .await
        }
    });
    assert!(tokio::time::timeout(Duration::from_millis(100), &mut second_write).await.is_err());

    release_paused_copy_append_for_tests();
    tokio::time::timeout(Duration::from_secs(5), second_write).await.unwrap().unwrap().unwrap();
    write_table_rows_with_status(&destination, &replicated_table_schema, Vec::new()).await.unwrap();

    let row_count = count_rows_when_visible(&catalog_url, &data_url, &table_name).await;
    assert_eq!(row_count, 2);
    reset_paused_copy_append_for_tests();
}

/// A queued maintenance pause must not block an existing buffered copy session
/// or unrelated foreground mutations while that session drains.
#[tokio::test(flavor = "multi_thread")]
async fn buffered_copy_continues_while_maintenance_waits_for_session() {
    let lake =
        create_test_lake("buffered_copy_continues_while_maintenance_waits_for_session").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schema = make_schema(164, "public", "buffered_copy_maintenance_wait");
    let unrelated_schema = make_schema(171, "public", "buffered_copy_unrelated_mutation");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let unrelated_replicated_table_schema = make_replicated_table_schema(&unrelated_schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    store.store_table_schema(unrelated_schema).await.unwrap();
    let destination =
        DuckLakeDestination::builder(catalog_url.clone(), data_url.clone(), NonZeroU16::MIN, store)
            .copy_buffer(DuckLakeCopyBufferConfig {
                enabled: true,
                target_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
                max_total_bytes: 2 * 1024 * 1024,
            })
            .build()
            .await
            .unwrap();

    write_table_rows_with_status(
        &destination,
        &unrelated_replicated_table_schema,
        vec![TableRow::new(vec![Cell::I32(1), Cell::String("unrelated".to_owned())])],
    )
    .await
    .unwrap();
    write_table_rows_with_status(&destination, &unrelated_replicated_table_schema, Vec::new())
        .await
        .unwrap();

    let status = write_table_rows_with_status(
        &destination,
        &replicated_table_schema,
        vec![TableRow::new(vec![Cell::I32(1), Cell::String("first".to_owned())])],
    )
    .await
    .unwrap();
    assert_eq!(status, DestinationWriteStatus::Accepted);

    let mut pause_task = tokio::spawn({
        let destination = destination.clone();
        async move { destination.acquire_external_maintenance_pause().await }
    });

    // The existing copy session holds shared session access, so this proves the
    // exclusive maintenance request is waiting for it to drain.
    assert!(tokio::time::timeout(Duration::from_millis(100), &mut pause_task).await.is_err());

    let second_write = tokio::time::timeout(
        Duration::from_secs(1),
        write_table_rows_with_status(
            &destination,
            &replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(2), Cell::String("second".to_owned())])],
        ),
    )
    .await;

    let unrelated_drop = tokio::time::timeout(
        Duration::from_secs(1),
        drop_table_for_copy_with_result(&destination, &unrelated_replicated_table_schema),
    )
    .await;

    assert!(second_write.is_ok());
    assert_eq!(second_write.unwrap().unwrap(), DestinationWriteStatus::Accepted);
    assert!(unrelated_drop.is_ok());
    unrelated_drop.unwrap().unwrap();

    write_table_rows_with_status(&destination, &replicated_table_schema, Vec::new()).await.unwrap();

    let external_pause =
        tokio::time::timeout(Duration::from_secs(5), pause_task).await.unwrap().unwrap();
    let mut blocked_drop = tokio::spawn({
        let destination = destination.clone();
        let replicated_table_schema = replicated_table_schema.clone();
        async move { drop_table_for_copy_with_result(&destination, &replicated_table_schema).await }
    });
    assert!(tokio::time::timeout(Duration::from_millis(100), &mut blocked_drop).await.is_err());
    blocked_drop.abort();
    assert!(blocked_drop.await.unwrap_err().is_cancelled());
    drop(external_pause);

    let row_count = count_rows_when_visible(&catalog_url, &data_url, &table_name).await;
    assert_eq!(row_count, 2);
}

#[cfg(feature = "test-utils")]
async fn check_buffered_copy_expired_maintenance_pause_resumes_watcher(
    catalog_url: Url,
    data_url: Url,
) {
    let run_id = "pipe-1164-buffered-copy-pause";

    let schema = make_schema(165, "public", "buffered_copy_expired_pause");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let destination =
        DuckLakeDestination::builder(catalog_url.clone(), data_url.clone(), NonZeroU16::MIN, store)
            .copy_buffer(DuckLakeCopyBufferConfig {
                enabled: true,
                target_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
                max_total_bytes: 2 * 1024 * 1024,
            })
            .build()
            .await
            .unwrap();

    let status = write_table_rows_with_status(
        &destination,
        &replicated_table_schema,
        vec![TableRow::new(vec![Cell::I32(1), Cell::String("first".to_owned())])],
    )
    .await
    .unwrap();
    assert_eq!(status, DestinationWriteStatus::Accepted);

    // Finish database I/O before pausing Tokio time. The lease uses UTC, so
    // give it ample time to be observed and advance only the queued lock timer.
    tokio::time::pause();
    let requested_at = Utc::now();
    let pause_duration = Duration::from_secs(300);
    let operations = ExternalMaintenanceOperations {
        rewrite_data_files: true,
        ..ExternalMaintenanceOperations::default()
    };
    let (reports, mut reported_statuses) = mpsc::unbounded_channel();
    let (_, state) = watch::channel(ExternalMaintenanceState {
        active_run: Some(ExternalMaintenanceRun {
            run_id: run_id.to_owned(),
            started_at: Some(requested_at),
            operations,
        }),
        pause_request: Some(ExternalMaintenancePause {
            run_id: run_id.to_owned(),
            requested_at: Some(requested_at),
            expires_at: requested_at + TimeDelta::from_std(pause_duration).unwrap(),
        }),
        ..ExternalMaintenanceState::present()
    });
    let watcher_store = RecordingExternalMaintenanceStore { state, reports };
    let mut watcher = Box::pin(run_external_maintenance_watcher(
        destination.clone(),
        watcher_store,
        ExternalMaintenanceWatcherConfig::default(),
    ));

    // Poll through the synchronous store calls until the active copy session
    // blocks the exclusive lock. No elapsed time or database polling is needed.
    assert!(watcher.as_mut().now_or_never().is_none());
    let pausing = reported_statuses.try_recv().unwrap();
    assert_eq!(pausing.state, ExternalMaintenanceReplicatorState::Pausing);
    assert_eq!(pausing.observed_run_id.as_deref(), Some(run_id));
    assert!(reported_statuses.try_recv().is_err());

    tokio::time::advance(pause_duration + Duration::from_secs(1)).await;
    // Let the timer driver process the elapsed deadline before polling again.
    tokio::time::sleep(Duration::ZERO).await;
    assert!(watcher.as_mut().now_or_never().is_none());
    let running = reported_statuses.try_recv().unwrap();
    assert_eq!(running.state, ExternalMaintenanceReplicatorState::Running);
    assert!(running.observed_run_id.is_none());
    assert!(reported_statuses.try_recv().is_err());

    // Do not poll the fixed UTC lease again. Keep the watcher alive so dropping
    // it cannot release a leaked lock request before the copy finishes.
    tokio::time::resume();

    write_table_rows_with_status(
        &destination,
        &replicated_table_schema,
        vec![TableRow::new(vec![Cell::I32(2), Cell::String("second".to_owned())])],
    )
    .await
    .unwrap();
    write_table_rows_with_status(&destination, &replicated_table_schema, Vec::new()).await.unwrap();

    // A new exclusive request must succeed while the original watcher still
    // exists, proving its expired request was removed from the lock queue.
    let pause = tokio::time::timeout(
        Duration::from_secs(10),
        destination.acquire_external_maintenance_pause(),
    )
    .await
    .unwrap();
    drop(pause);
    drop(watcher);

    let row_count = count_rows_when_visible(&catalog_url, &data_url, &table_name).await;
    assert_eq!(row_count, 2);
    drop(destination);
}

/// An external maintenance pause that expires while a buffered copy is active
/// must cancel its queued exclusive lock request.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn buffered_copy_expired_maintenance_pause_resumes_watcher() {
    run_lake_test_on_current_thread(
        "buffered_copy_expired_maintenance_pause_resumes_watcher",
        check_buffered_copy_expired_maintenance_pause_resumes_watcher,
    )
    .await;
}

/// Reaching the configured byte target should flush one window while leaving
/// later rows for the terminal barrier.
#[tokio::test(flavor = "multi_thread")]
async fn buffered_copy_flushes_when_target_bytes_are_reached() {
    let lake = create_test_lake("buffered_copy_flushes_when_target_bytes_are_reached").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let data = lake.data_dir.clone();

    let schema = make_schema(161, "public", "buffered_copy_threshold");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let sample_row = TableRow::new(vec![Cell::I32(1), Cell::String("x".repeat(256))]);
    let target_bytes = u64::try_from(sample_row.size_hint().saturating_mul(2)).unwrap();
    let destination =
        DuckLakeDestination::builder(catalog_url.clone(), data_url.clone(), NonZeroU16::MIN, store)
            .copy_buffer(DuckLakeCopyBufferConfig {
                enabled: true,
                target_bytes: NonZeroU64::new(target_bytes).unwrap(),
                max_total_bytes: target_bytes * 2,
            })
            .build()
            .await
            .unwrap();

    assert_eq!(
        write_table_rows_with_status(&destination, &replicated_table_schema, vec![sample_row],)
            .await
            .unwrap(),
        DestinationWriteStatus::Accepted
    );
    assert_eq!(count_table_files_async(&data, &table_name).await, 0);

    assert_eq!(
        write_table_rows_with_status(
            &destination,
            &replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(2), Cell::String("y".repeat(256))])],
        )
        .await
        .unwrap(),
        DestinationWriteStatus::Accepted
    );
    assert_eq!(count_table_files_async(&data, &table_name).await, 1);

    write_table_rows_with_status(
        &destination,
        &replicated_table_schema,
        vec![TableRow::new(vec![Cell::I32(3), Cell::String("tail".to_owned())])],
    )
    .await
    .unwrap();
    write_table_rows_with_status(&destination, &replicated_table_schema, Vec::new()).await.unwrap();

    let row_count = count_rows_when_visible(&catalog_url, &data_url, &table_name).await;
    assert_eq!(row_count, 3);
    assert_eq!(count_table_files_async(&data, &table_name).await, 2);
}

/// Losing connection-local accepted rows must require a clean table reset and
/// full recopy rather than silently continuing or duplicating committed rows.
#[tokio::test(flavor = "multi_thread")]
async fn buffered_copy_restart_recopies_without_loss_or_duplicates() {
    let lake = create_test_lake("buffered_copy_restart_recopies_without_loss_or_duplicates").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schema = make_schema(162, "public", "buffered_copy_restart");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema.clone()).await.unwrap();
    let copy_buffer = DuckLakeCopyBufferConfig {
        enabled: true,
        target_bytes: NonZeroU64::new(1024 * 1024).unwrap(),
        max_total_bytes: 2 * 1024 * 1024,
    };
    let destination = DuckLakeDestination::builder(
        catalog_url.clone(),
        data_url.clone(),
        NonZeroU16::MIN,
        store.clone(),
    )
    .copy_buffer(copy_buffer)
    .build()
    .await
    .unwrap();

    write_table_rows_with_status(
        &destination,
        &replicated_table_schema,
        vec![TableRow::new(vec![Cell::I32(1), Cell::String("accepted-only".to_owned())])],
    )
    .await
    .unwrap();
    drop(destination);

    let restarted = DuckLakeDestination::builder(
        catalog_url.clone(),
        data_url.clone(),
        NonZeroU16::MIN,
        store.clone(),
    )
    .copy_buffer(copy_buffer)
    .build()
    .await
    .unwrap();
    drop_table_for_copy_with_result(&restarted, &replicated_table_schema).await.unwrap();
    store.prepare_table_state_for_copy(schema.id).await.unwrap();
    store.store_table_schema(schema).await.unwrap();
    write_table_rows_with_status(
        &restarted,
        &replicated_table_schema,
        vec![
            TableRow::new(vec![Cell::I32(1), Cell::String("accepted-only".to_owned())]),
            TableRow::new(vec![Cell::I32(2), Cell::String("second".to_owned())]),
        ],
    )
    .await
    .unwrap();
    write_table_rows_with_status(&restarted, &replicated_table_schema, Vec::new()).await.unwrap();

    let (row_count, distinct_ids) = query_lake_when_tables_visible(
        &catalog_url,
        &data_url,
        vec![table_name],
        |conn, table_names| {
            let table_name = &table_names[0];
            let distinct_ids: i64 = conn
                .query_row(
                    &format!(
                        "select count(distinct id) from {}",
                        qualified_lake_table_name(table_name)
                    ),
                    [],
                    |row| row.get(0),
                )
                .map_err(RedactedDuckDbError::from)
                .unwrap();
            (count_rows(conn, table_name), distinct_ids)
        },
    )
    .await;
    assert_eq!(row_count, 2);
    assert_eq!(distinct_ids, 2);
}

/// A buffered post-commit failure must stay sticky until recovery performs a
/// clean table reset and full recopy.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn buffered_copy_ambiguous_commit_requires_full_recopy() {
    let _test_hook_guard = acquire_ducklake_test_hook_guard().await;
    reset_ducklake_test_hooks();
    reset_drop_table_for_copy_failure_for_tests();
    let lake = create_test_lake("buffered_copy_ambiguous_commit_requires_full_recopy").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schema = make_schema(163, "public", "buffered_copy_ambiguous_commit");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema.clone()).await.unwrap();
    let row = TableRow::new(vec![Cell::I32(1), Cell::String("committed-once".to_owned())]);
    let target_bytes = u64::try_from(row.size_hint()).unwrap();
    let destination = DuckLakeDestination::builder(
        catalog_url.clone(),
        data_url.clone(),
        NonZeroU16::MIN,
        store.clone(),
    )
    .copy_buffer(DuckLakeCopyBufferConfig {
        enabled: true,
        target_bytes: NonZeroU64::new(target_bytes).unwrap(),
        max_total_bytes: target_bytes * 2,
    })
    .build()
    .await
    .unwrap();

    arm_fail_after_copy_batch_commit_once_for_tests(&table_name.id());
    let error =
        write_table_rows_with_status(&destination, &replicated_table_schema, vec![row.clone()])
            .await
            .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DestinationQueryFailed);

    let error =
        write_table_rows_with_status(&destination, &replicated_table_schema, vec![row.clone()])
            .await
            .unwrap_err();
    assert_eq!(error.retryability(), Retryability::Retryable);

    let row_count = count_rows_when_visible(&catalog_url, &data_url, &table_name).await;
    assert_eq!(row_count, 1);

    arm_fail_drop_table_for_copy_once_for_tests();
    let error =
        drop_table_for_copy_with_result(&destination, &replicated_table_schema).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DestinationQueryFailed);
    let error =
        write_table_rows_with_status(&destination, &replicated_table_schema, vec![row.clone()])
            .await
            .unwrap_err();
    assert_eq!(error.retryability(), Retryability::Retryable);

    drop_table_for_copy_with_result(&destination, &replicated_table_schema).await.unwrap();
    store.prepare_table_state_for_copy(schema.id).await.unwrap();
    store.store_table_schema(schema).await.unwrap();
    write_table_rows_with_status(&destination, &replicated_table_schema, vec![row]).await.unwrap();
    write_table_rows_with_status(&destination, &replicated_table_schema, Vec::new()).await.unwrap();

    let (row_count, copy_batch_count) = query_lake_when_tables_visible(
        &catalog_url,
        &data_url,
        vec![table_name],
        |conn, table_names| {
            let table_name = &table_names[0];
            (count_rows(conn, table_name), count_applied_batches(conn, table_name, "copy"))
        },
    )
    .await;
    assert_eq!(row_count, 1);
    // Applied markers retain one entry per replay epoch; physical table rows do
    // not.
    assert_eq!(copy_batch_count, 2);
    reset_ducklake_test_hooks();
    reset_drop_table_for_copy_failure_for_tests();
}

/// Non-Postgres DuckLake catalogs should be rejected up front.
#[tokio::test(flavor = "multi_thread")]
async fn ducklake_rejects_non_postgres_catalog_url() {
    let directory =
        tempfile::Builder::new().prefix("etl_ducklake_non_postgres_catalog_").tempdir().unwrap();
    let file_catalog = directory.path().join("catalog.ducklake");
    let data_dir = directory.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();

    let err = new_unbuffered_destination(
        path_to_file_url(&file_catalog),
        path_to_file_url(&data_dir),
        1,
        None,
        None,
        None,
        None,
        MemoryStore::new(),
    )
    .await
    .err()
    .unwrap();

    assert_eq!(err.kind(), ErrorKind::ConfigError);
}

/// Invalid snapshot-retention intervals should fail during destination
/// initialization.
#[tokio::test(flavor = "multi_thread")]
async fn ducklake_rejects_invalid_expire_snapshots_retention() {
    let lake = create_test_lake("ducklake_rejects_invalid_expire_snapshots_retention").await;

    let err = new_unbuffered_destination(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        1,
        None,
        None,
        None,
        Some("definitely not an interval".to_owned()),
        MemoryStore::new(),
    )
    .await
    .err()
    .unwrap();

    assert_eq!(err.kind(), ErrorKind::ConfigError);
    assert_eq!(
        err.description(),
        Some("DuckLake expire_snapshots_older_than configuration failed")
    );
}

/// Destructive snapshot-retention intervals should fail during destination
/// initialization.
#[tokio::test(flavor = "multi_thread")]
async fn ducklake_rejects_destructive_expire_snapshots_retention() {
    let lake = create_test_lake("ducklake_rejects_destructive_expire_snapshots_retention").await;

    for retention in ["0 seconds", "-1 day", "23 hours", "-1 year 361 days"] {
        let err = new_unbuffered_destination(
            lake.catalog_url.clone(),
            lake.data_url.clone(),
            1,
            None,
            None,
            None,
            Some(retention.to_owned()),
            MemoryStore::new(),
        )
        .await
        .err()
        .unwrap();

        assert_eq!(err.kind(), ErrorKind::ConfigError);
        assert_eq!(
            err.description(),
            Some("DuckLake expire_snapshots_older_than configuration failed")
        );
    }
}

/// Repeated writes should reuse the warm pooled DuckDB connection.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn write_table_rows_reuses_warm_pooled_connection() {
    let _test_hook_guard = acquire_ducklake_test_hook_guard().await;
    reset_ducklake_test_hooks();
    let lake = create_test_lake("write_table_rows_reuses_warm_pooled_connection").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(21);
    let schema = make_schema(21, "public", "pooled_copy");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    assert_eq!(destination.copy_connection_open_count_for_tests(), 1);

    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("first".to_owned())])],
        )
        .await
        .unwrap();
    assert_eq!(destination.copy_connection_open_count_for_tests(), 1);

    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(2), Cell::String("second".to_owned())])],
        )
        .await
        .unwrap();
    assert_eq!(destination.copy_connection_open_count_for_tests(), 1);

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 2);
}

/// A failed write attempt should discard the pooled DuckDB connection and
/// replace it.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn write_table_rows_replaces_broken_pooled_connection_after_retry() {
    let _test_hook_guard = acquire_ducklake_test_hook_guard().await;
    reset_ducklake_test_hooks();
    let lake =
        create_test_lake("write_table_rows_replaces_broken_pooled_connection_after_retry").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(22);
    let schema = make_schema(22, "public", "pooled_retry");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_test_destination(&catalog_url, &data_url, store).await;

    assert_eq!(destination.copy_connection_open_count_for_tests(), 1);

    arm_fail_after_copy_batch_commit_once_for_tests(&table_name.id());
    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("first".to_owned())])],
        )
        .await
        .unwrap();
    assert_eq!(destination.copy_connection_open_count_for_tests(), 2);

    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(2), Cell::String("second".to_owned())])],
        )
        .await
        .unwrap();
    assert_eq!(destination.copy_connection_open_count_for_tests(), 2);

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 2);

    reset_ducklake_test_hooks();
}

/// A post-commit retry should not duplicate table-copy rows.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn write_table_rows_retry_after_post_commit_failure_is_idempotent() {
    let _test_hook_guard = acquire_ducklake_test_hook_guard().await;
    reset_ducklake_test_hooks();
    let lake =
        create_test_lake("write_table_rows_retry_after_post_commit_failure_is_idempotent").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(13);
    let schema = make_schema(13, "public", "copy_retry");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_test_destination(&catalog_url, &data_url, store).await;

    arm_fail_after_copy_batch_commit_once_for_tests(&table_name.id());
    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![
                TableRow::new(vec![Cell::I32(1), Cell::String("alpha".to_owned())]),
                TableRow::new(vec![Cell::I32(2), Cell::String("beta".to_owned())]),
            ],
        )
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 2);
    assert_eq!(count_applied_batches(&conn, &table_name, "copy"), 1);

    reset_ducklake_test_hooks();
}

/// Identical rows in separate copy batches are distinct logical writes.
#[tokio::test(flavor = "multi_thread")]
async fn write_table_rows_preserves_distinct_identical_batches() {
    let lake = create_test_lake("write_table_rows_preserves_distinct_identical_batches").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schema = make_schema_without_primary_key(23, "public", "identical_copy_batches");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    for _ in 0..2 {
        destination
            .write_table_rows_for_tests(
                &replicated_table_schema,
                vec![TableRow::new(vec![Cell::String("identical".to_owned())])],
            )
            .await
            .unwrap();
    }

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 2);
    assert_eq!(count_applied_batches(&conn, &table_name, "copy"), 2);
}

/// Redelivery of one identified copy batch applies its rows only once.
#[tokio::test(flavor = "multi_thread")]
async fn write_table_rows_deduplicates_redelivered_batch_id() {
    let lake = create_test_lake("write_table_rows_deduplicates_redelivered_batch_id").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schema = make_schema_without_primary_key(24, "public", "redelivered_copy_batch");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();
    let batch_id = TableCopyBatchId::new(TableCopyAttemptId::from_u128(1), 0);

    for _ in 0..2 {
        write_table_rows_with_batch_id(
            &destination,
            &replicated_table_schema,
            batch_id,
            vec![TableRow::new(vec![Cell::String("identical".to_owned())])],
        )
        .await
        .unwrap();
    }
    write_table_rows_with_status(&destination, &replicated_table_schema, Vec::new()).await.unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 1);
    assert_eq!(count_applied_batches(&conn, &table_name, "copy"), 1);
}

/// Concurrent same-table copy batches should serialize cleanly and remain
/// exact.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_same_table_copy_batches_complete() {
    init_test_tracing();
    let lake = create_test_lake("concurrent_same_table_copy_batches_complete").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(14);
    let schema = make_schema(14, "public", "parallel_copy");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = Arc::new(
        new_unbuffered_destination(
            catalog_url.clone(),
            data_url.clone(),
            1,
            None,
            None,
            None,
            None,
            store,
        )
        .await
        .unwrap(),
    );

    // Create the replay marker table ahead of the concurrent scenario so this
    // test isolates same-table serialization behavior rather than first-use
    // marker-table initialization.
    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(-1), Cell::String("seed".to_owned())])],
        )
        .await
        .unwrap();
    destination.truncate_table(&replicated_table_schema).await.unwrap();

    let first_batch: Vec<TableRow> = (0..50)
        .map(|id| TableRow::new(vec![Cell::I32(id), Cell::String(format!("first-{id}"))]))
        .collect();
    let second_batch: Vec<TableRow> = (50..100)
        .map(|id| TableRow::new(vec![Cell::I32(id), Cell::String(format!("second-{id}"))]))
        .collect();

    let task_a = {
        let destination = Arc::clone(&destination);
        let replicated_table_schema = replicated_table_schema.clone();
        tokio::spawn(async move {
            destination.write_table_rows_for_tests(&replicated_table_schema, first_batch).await
        })
    };
    let task_b = {
        let destination = Arc::clone(&destination);
        let replicated_table_schema = replicated_table_schema.clone();
        tokio::spawn(async move {
            destination.write_table_rows_for_tests(&replicated_table_schema, second_batch).await
        })
    };

    wait_for_concurrent_destination_tasks(vec![task_a, task_b]).await;

    destination.shutdown().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;

    // Compare the replay markers and Parquet files to distinguish a rolled-back
    // batch from a catalog snapshot that lost rows.
    let rows = count_rows(&conn, &table_name);
    let markers = count_applied_batches(&conn, &table_name, "copy");

    let data_path = data_url.to_file_path().unwrap();
    let parquet_glob = format!("{}/**/*.parquet", data_path.display());
    let parquet_rows: i64 = conn
        .query_row(
            &format!("SELECT COUNT(*) FROM read_parquet({})", quote_literal(&parquet_glob)),
            [],
            |r| r.get(0),
        )
        .unwrap_or(-1);

    let marker_counts_by_epoch: Vec<i64> = {
        let sql = format!(
            "SELECT COUNT(*) AS marker_count FROM {}.{} WHERE table_name = {} AND batch_kind = {} \
             GROUP BY COALESCE(replay_epoch, {}) ORDER BY marker_count",
            quote_identifier("lake"),
            quote_identifier("__etl_applied_table_batches"),
            quote_literal(&table_name.id()),
            quote_literal("copy"),
            quote_literal("__legacy__"),
        );
        let mut stmt = conn.prepare(&sql).map_err(RedactedDuckDbError::from).unwrap();
        stmt.query_map([], |row| row.get::<_, i64>(0))
            .map_err(RedactedDuckDbError::from)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .map_err(RedactedDuckDbError::from)
            .unwrap()
    };

    let marker_detail: Vec<(String, String, Option<u64>, Option<u64>)> = {
        let sql = format!(
            "SELECT COALESCE(replay_epoch, {}), batch_id, first_start_lsn, last_commit_lsn FROM \
             {}.{} WHERE table_name = {} AND batch_kind = {}",
            quote_literal("__legacy__"),
            quote_identifier("lake"),
            quote_identifier("__etl_applied_table_batches"),
            quote_literal(&table_name.id()),
            quote_literal("copy"),
        );
        let mut stmt = conn.prepare(&sql).map_err(RedactedDuckDbError::from).unwrap();
        stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<u64>>(2)?,
                row.get::<_, Option<u64>>(3)?,
            ))
        })
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap()
    };

    eprintln!(
        "[concurrent_same_table_copy_batches_complete] diagnostics:\n  catalog rows      : \
         {rows}\n  applied markers   : {markers}\n  parquet rows      : {parquet_rows}\n  marker \
         counts/epoch: {marker_counts_by_epoch:?}\n  marker detail     : {marker_detail:?}"
    );

    // The seed write before truncate remains as an old-epoch marker until
    // maintenance cleanup. The two concurrent copy batches should land in the
    // same current epoch.
    assert_eq!(
        (rows, markers, marker_counts_by_epoch.as_slice()),
        (100, 3, [1, 2].as_slice()),
        "expected rows = 100 with one retained old marker and two current markers, got rows = \
         {rows}, markers = {markers}; parquet rows = {parquet_rows}, marker counts/epoch = \
         {marker_counts_by_epoch:?}, marker detail = {marker_detail:?}"
    );
}

/// `write_table_rows` with an empty slice still creates the table schema.
#[tokio::test(flavor = "multi_thread")]
async fn write_table_rows_empty_creates_table() {
    let lake = create_test_lake("write_table_rows_empty").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(2);
    let schema = make_schema(2, "public", "events");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();
    destination.write_table_rows_for_tests(&replicated_table_schema, vec![]).await.unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 0, "table should exist but be empty");
}

/// Fresh COPY and stored mappings cannot modify or drop shared replay helpers.
#[tokio::test(flavor = "multi_thread")]
async fn replay_helpers_reject_copy_and_reset() {
    let lake = create_test_lake("replay_helpers_reject_copy_and_reset").await;
    let store = MemoryStore::new();
    let destination = new_test_destination(&lake.catalog_url, &lake.data_url, store.clone()).await;
    let unrelated_table = DuckLakeTableName::new("public", "example");

    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    conn.execute_batch(
        "insert into lake.main.__etl_streaming_progress values ('public.example', '__legacy__', \
         10, 1, current_timestamp); insert into lake.main.__etl_applied_table_batches values \
         ('public.example', '__legacy__', 'example-batch', 'copy', 1, 10, current_timestamp);",
    )
    .map_err(RedactedDuckDbError::from)
    .unwrap();
    drop(conn);

    for (id, table) in [(1, "__etl_streaming_progress"), (2, "__etl_applied_table_batches")] {
        let source = make_schema(id, "main", table);
        let replicated = make_replicated_table_schema(&source);

        let error = destination.write_table_rows(&replicated, None, vec![]).await.unwrap_err();

        assert_eq!(error.kind(), ErrorKind::DestinationTableNameInvalid);
        assert_eq!(error.retryability(), Retryability::Permanent);
        assert!(store.get_destination_table_metadata(source.id).await.unwrap().is_none());

        // A safe source name does not make the stored target safe.
        let source = make_schema(id, "public", "ordinary_source");
        let replicated = make_replicated_table_schema(&source);
        store.store_table_schema(source.clone()).await.unwrap();
        let metadata = DestinationTableMetadata::new_creating(
            DuckLakeTableName::new("main", table).to_metadata_id().unwrap(),
            source.snapshot_id,
            replicated.replication_mask().clone(),
        );
        store.store_destination_table_metadata(source.id, metadata.clone()).await.unwrap();

        let reset = drop_table_for_copy_with_result(&destination, &replicated).await;

        // Check helper rows first so deletion is the primary failure.
        let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
        assert_eq!(count_applied_batches(&conn, &unrelated_table, "copy"), 1);
        assert_eq!(read_streaming_progress(&conn, &unrelated_table), Some((10, 1)));
        drop(conn);

        let error = reset.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DestinationTableNameInvalid);
        assert_eq!(error.retryability(), Retryability::Permanent);
        assert_eq!(store.get_destination_table_metadata(source.id).await.unwrap(), Some(metadata));
    }

    let error = destination.startup().await.unwrap_err();

    assert_eq!(error.kind(), ErrorKind::DestinationTableNameInvalid);
    assert_eq!(error.retryability(), Retryability::Permanent);

    destination.shutdown().await.unwrap();
}

/// `truncate_table` deletes all rows while leaving the table schema intact.
#[tokio::test(flavor = "multi_thread")]
async fn truncate_clears_rows() {
    let lake = create_test_lake("truncate_clears_rows").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(3);
    let schema = make_schema(3, "public", "logs");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();
    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![
                TableRow::new(vec![Cell::I32(1), Cell::String("first".to_owned())]),
                TableRow::new(vec![Cell::I32(2), Cell::String("second".to_owned())]),
            ],
        )
        .await
        .unwrap();
    destination.truncate_table(&replicated_table_schema).await.unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 0, "table should be empty after truncate");

    let col_count: i64 = conn
        .query_row(
            &format!(
                "SELECT COUNT(*) FROM information_schema.columns WHERE table_catalog = {} AND \
                 table_schema = {} AND table_name = {}",
                quote_literal("lake"),
                quote_literal(table_name.schema()),
                quote_literal(table_name.table()),
            ),
            [],
            |r| r.get(0),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(col_count, 2, "table should still have 2 columns after truncate");
}

/// Truncation should rotate replay state so the same rows can be copied again.
#[tokio::test(flavor = "multi_thread")]
async fn truncate_rotates_replay_state_for_recopy() {
    let lake = create_test_lake("truncate_rotates_replay_state_for_recopy").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(15);
    let schema = make_schema(15, "public", "recopy_logs");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    let rows = vec![
        TableRow::new(vec![Cell::I32(1), Cell::String("first".to_owned())]),
        TableRow::new(vec![Cell::I32(2), Cell::String("second".to_owned())]),
    ];

    destination.write_table_rows_for_tests(&replicated_table_schema, rows.clone()).await.unwrap();
    destination.truncate_table(&replicated_table_schema).await.unwrap();
    destination.write_table_rows_for_tests(&replicated_table_schema, rows).await.unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 2);
    assert_eq!(count_applied_batches(&conn, &table_name, "copy"), 2);
}

/// `write_events` applies inserts, updates, and deletes to the current table
/// state.
#[tokio::test(flavor = "multi_thread")]
async fn write_events() {
    use etl::{
        event::{DeleteEvent, InsertEvent, UpdateEvent},
        schema::PgLsn,
    };
    let lake = create_test_lake("write_events").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(4);
    let schema = make_schema(4, "public", "products");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = DuckLakeDestination::builder(
        catalog_url.clone(),
        data_url.clone(),
        NonZeroU16::new(4).unwrap(),
        store,
    )
    .build()
    .await
    .unwrap();

    let lsn = PgLsn::from(100u64);
    destination
        .write_events(vec![
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 0,
                replicated_table_schema: replicated_table_schema.clone(),
                table_row: TableRow::new(vec![Cell::I32(1), Cell::String("Widget".to_owned())]),
            }),
            Event::Update(UpdateEvent {
                commit_lsn: lsn,
                tx_ordinal: 1,
                replicated_table_schema: replicated_table_schema.clone(),
                updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("Gadget".to_owned()),
                ])),
                old_table_row: None,
            }),
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 2,
                replicated_table_schema: replicated_table_schema.clone(),
                table_row: TableRow::new(vec![Cell::I32(2), Cell::String("Spare".to_owned())]),
            }),
            Event::Delete(DeleteEvent {
                commit_lsn: lsn,
                tx_ordinal: 3,
                replicated_table_schema: replicated_table_schema.clone(),
                old_table_row: Some(OldTableRow::Full(TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("Spare".to_owned()),
                ]))),
            }),
        ])
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 1);

    let (id, name): (i32, String) = conn
        .query_row(
            &format!("SELECT id, name FROM {}", qualified_lake_table_name(&table_name)),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(id, 1);
    assert_eq!(name, "Gadget");
}

/// `write_events` preserves row/schema pairing when a single destination batch
/// contains DML for multiple schema versions of the same table.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_splits_same_table_batch_by_replicated_schema() {
    use etl::{event::InsertEvent, schema::PgLsn};

    let lake = create_test_lake("write_events_splits_same_table_batch_by_replicated_schema").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let old_schema = make_schema(47, "public", "schema_segmented_products");
    let new_schema = make_schema_with_email(&old_schema, 200);
    let old_replicated_table_schema = make_replicated_table_schema(&old_schema);
    let new_replicated_table_schema = make_replicated_table_schema(&new_schema);
    let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(old_schema).await.unwrap();
    store.store_table_schema(new_schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    destination
        .write_events(vec![
            Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(100_u64),
                tx_ordinal: 0,
                replicated_table_schema: old_replicated_table_schema,
                table_row: TableRow::new(vec![Cell::I32(1), Cell::String("Before DDL".to_owned())]),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(201_u64),
                tx_ordinal: 0,
                replicated_table_schema: new_replicated_table_schema,
                table_row: TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("After DDL".to_owned()),
                    Cell::String("after@example.com".to_owned()),
                ]),
            }),
        ])
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    let mut statement = conn
        .prepare(&format!(
            "select id, name, email from {} order by id",
            qualified_lake_table_name(&table_name)
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, i32>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?))
        })
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();

    assert_eq!(
        rows,
        vec![
            (1, "Before DDL".to_owned(), None),
            (2, "After DDL".to_owned(), Some("after@example.com".to_owned())),
        ]
    );
}

/// `write_events` recovers interrupted DDL before handling a relation event.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_recovers_applying_metadata_before_relation_event() {
    use etl::event::{InsertEvent, RelationEvent};

    let lake =
        create_test_lake("write_events_recovers_applying_metadata_before_relation_event").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let old_schema = make_schema(41, "public", "recover_relation");
    let new_schema = TableSchema::with_snapshot_id(
        old_schema.id,
        old_schema.name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true),
            ColumnSchema::new("email".to_owned(), PgType::TEXT, -1, 3, true),
        ],
        test_snapshot_id(42_u64, 42_u64),
    );
    let old_replicated_table_schema = make_replicated_table_schema(&old_schema);
    let new_replicated_table_schema = make_replicated_table_schema(&new_schema);
    let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(old_schema.clone()).await.unwrap();
    store.store_table_schema(new_schema.clone()).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store.clone(),
    )
    .await
    .unwrap();

    destination
        .write_table_rows_for_tests(
            &old_replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".to_owned())])],
        )
        .await
        .unwrap();

    let applying_metadata = DestinationTableMetadata::new_applied(
        table_name.to_metadata_id().unwrap(),
        old_schema.snapshot_id,
        old_replicated_table_schema.replication_mask().clone(),
    )
    .with_schema_change(
        new_schema.snapshot_id,
        new_replicated_table_schema.replication_mask().clone(),
    )
    .unwrap();
    store.store_destination_table_metadata(old_schema.id, applying_metadata).await.unwrap();

    let lsn = PgLsn::from(42_u64);
    destination
        .write_events(vec![
            Event::Relation(RelationEvent {
                replicated_table_schema: new_replicated_table_schema.clone(),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 1,
                replicated_table_schema: new_replicated_table_schema.clone(),
                table_row: TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("Bob".to_owned()),
                    Cell::String("bob@example.com".to_owned()),
                ]),
            }),
        ])
        .await
        .unwrap();

    let metadata = store.get_destination_table_metadata(old_schema.id).await.unwrap().unwrap();
    assert!(metadata.is_applied());
    assert_eq!(metadata.snapshot_id(), new_schema.snapshot_id);

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    let mut statement = conn
        .prepare(&format!(
            "select id, name, email from {} order by id",
            qualified_lake_table_name(&table_name)
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, i32>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?))
        })
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();

    assert_eq!(
        rows,
        vec![
            (1, "Alice".to_owned(), None),
            (2, "Bob".to_owned(), Some("bob@example.com".to_owned())),
        ]
    );
}

/// Relation-driven `Applying` recovery requires the exact recorded target.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_rejects_mismatched_relation_before_applying_recovery() {
    use etl::event::RelationEvent;

    let lake =
        create_test_lake("write_events_rejects_mismatched_relation_before_applying_recovery").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let old_schema = make_schema(57, "public", "mismatched_recovery_relation");
    let target_schema = make_schema_with_email(&old_schema, 200);
    let old_replicated_table_schema = make_replicated_table_schema(&old_schema);
    let target_replicated_table_schema = make_replicated_table_schema(&target_schema);
    let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(old_schema.clone()).await.unwrap();
    store.store_table_schema(target_schema.clone()).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store.clone(),
    )
    .await
    .unwrap();

    destination
        .write_table_rows_for_tests(
            &old_replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".to_owned())])],
        )
        .await
        .unwrap();

    let applying_metadata = DestinationTableMetadata::new_applied(
        table_name.to_metadata_id().unwrap(),
        old_schema.snapshot_id,
        old_replicated_table_schema.replication_mask().clone(),
    )
    .with_schema_change(
        target_schema.snapshot_id,
        target_replicated_table_schema.replication_mask().clone(),
    )
    .unwrap();
    store.store_destination_table_metadata(old_schema.id, applying_metadata.clone()).await.unwrap();

    let error = destination
        .write_events(vec![Event::Relation(RelationEvent {
            replicated_table_schema: old_replicated_table_schema,
        })])
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DestinationSchemaRewind);
    assert_eq!(
        store.get_destination_table_metadata(old_schema.id).await.unwrap(),
        Some(applying_metadata)
    );

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(table_column_names(&conn, &table_name), vec!["id", "name"]);
}

/// Replay skips a stale relation and durable row prefix, but rejects new work
/// against the stale schema.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_skips_applied_stale_prefix_and_rejects_pending_stale_row() {
    use etl::event::{InsertEvent, RelationEvent};

    let lake =
        create_test_lake("write_events_skips_applied_stale_prefix_and_rejects_pending_stale_row")
            .await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let old_schema = make_schema(56, "public", "stale_relation");
    let new_schema = make_schema_with_email(&old_schema, 100);
    let old_replicated_table_schema = make_replicated_table_schema(&old_schema);
    let new_replicated_table_schema = make_replicated_table_schema(&new_schema);
    let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(old_schema.clone()).await.unwrap();
    store.store_table_schema(new_schema.clone()).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store.clone(),
    )
    .await
    .unwrap();

    destination
        .write_table_rows_for_tests(
            &old_replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".to_owned())])],
        )
        .await
        .unwrap();
    destination
        .write_events(vec![
            Event::Relation(RelationEvent {
                replicated_table_schema: new_replicated_table_schema.clone(),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(101_u64),
                tx_ordinal: 0,
                replicated_table_schema: new_replicated_table_schema.clone(),
                table_row: TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("Bob".to_owned()),
                    Cell::String("bob@example.com".to_owned()),
                ]),
            }),
        ])
        .await
        .unwrap();

    destination
        .write_events(vec![
            Event::Relation(RelationEvent {
                replicated_table_schema: old_replicated_table_schema.clone(),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(101_u64),
                tx_ordinal: 0,
                replicated_table_schema: old_replicated_table_schema.clone(),
                table_row: TableRow::new(vec![Cell::I32(3), Cell::String("replayed".to_owned())]),
            }),
        ])
        .await
        .unwrap();

    let error = destination
        .write_events(vec![
            Event::Relation(RelationEvent {
                replicated_table_schema: old_replicated_table_schema.clone(),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(102_u64),
                tx_ordinal: 0,
                replicated_table_schema: old_replicated_table_schema,
                table_row: TableRow::new(vec![Cell::I32(4), Cell::String("pending".to_owned())]),
            }),
        ])
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DestinationSchemaRewind);

    let metadata = store.get_destination_table_metadata(old_schema.id).await.unwrap().unwrap();
    assert!(metadata.is_applied());
    assert_eq!(metadata.snapshot_id(), new_schema.snapshot_id);

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    let mut statement = conn
        .prepare(&format!(
            "select id, name, email from {} order by id",
            qualified_lake_table_name(&table_name)
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, i32>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?))
        })
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, "Alice".to_owned(), None),
            (2, "Bob".to_owned(), Some("bob@example.com".to_owned())),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn write_events_applies_defaulted_schema_change() {
    use etl::event::{InsertEvent, RelationEvent};

    let lake = create_test_lake("write_events_applies_defaulted_schema_change").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let old_schema = make_schema(43, "public", "defaulted_schema");
    let new_schema = TableSchema::with_snapshot_id(
        old_schema.id,
        old_schema.name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true),
            ColumnSchema::new("status".to_owned(), PgType::TEXT, -1, 3, true)
                .with_default_expression("'new'::text".to_owned()),
            ColumnSchema::new("score".to_owned(), PgType::INT4, -1, 4, true)
                .with_default_expression("15".to_owned()),
            ColumnSchema::new("active".to_owned(), PgType::BOOL, -1, 5, true)
                .with_default_expression("true".to_owned()),
        ],
        test_snapshot_id(44_u64, 44_u64),
    );
    let old_replicated_table_schema = make_replicated_table_schema(&old_schema);
    let new_replicated_table_schema = make_replicated_table_schema(&new_schema);
    let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(old_schema.clone()).await.unwrap();
    store.store_table_schema(new_schema.clone()).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store.clone(),
    )
    .await
    .unwrap();

    destination
        .write_table_rows_for_tests(
            &old_replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".to_owned())])],
        )
        .await
        .unwrap();

    let initial_metadata = DestinationTableMetadata::new_applied(
        table_name.to_metadata_id().unwrap(),
        old_schema.snapshot_id,
        old_replicated_table_schema.replication_mask().clone(),
    );
    store.store_destination_table_metadata(old_schema.id, initial_metadata).await.unwrap();

    let lsn = PgLsn::from(44_u64);
    destination
        .write_events(vec![
            Event::Relation(RelationEvent {
                replicated_table_schema: new_replicated_table_schema.clone(),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 1,
                replicated_table_schema: new_replicated_table_schema.clone(),
                table_row: TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("Bob".to_owned()),
                    Cell::String("new".to_owned()),
                    Cell::I32(15),
                    Cell::Bool(true),
                ]),
            }),
        ])
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    let mut rows_statement = conn
        .prepare(&format!(
            "select id, name, status, score, active from {} order by id",
            qualified_lake_table_name(&table_name)
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    let rows = rows_statement
        .query_map([], |row| {
            Ok((
                row.get::<_, i32>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<i32>>(3)?,
                row.get::<_, Option<bool>>(4)?,
            ))
        })
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();

    // DuckLake records supported add-time defaults as metadata without
    // rewriting existing data files.
    assert_eq!(
        rows,
        vec![
            (1, "Alice".to_owned(), Some("new".to_owned()), Some(15), Some(true)),
            (2, "Bob".to_owned(), Some("new".to_owned()), Some(15), Some(true)),
        ]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn write_events_reveals_publication_column_nullable_without_default() {
    use etl::event::{InsertEvent, RelationEvent};

    let lake =
        create_test_lake("write_events_reveals_publication_column_nullable_without_default").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let columns = || {
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true),
            ColumnSchema::new("status".to_owned(), PgType::TEXT, -1, 3, false)
                .with_default_expression("'pending'::text".to_owned()),
        ]
    };
    let old_schema = TableSchema::with_snapshot_id(
        TableId::new(59),
        TableName::new("public".to_owned(), "publication_default".to_owned()),
        columns(),
        test_snapshot_id(59, 59),
    );
    let new_schema = TableSchema::with_snapshot_id(
        old_schema.id,
        old_schema.name.clone(),
        columns(),
        test_snapshot_id(60, 60),
    );
    let old_replicated_table_schema = ReplicatedTableSchema::from_mask(
        Arc::new(old_schema.clone()),
        ReplicationMask::from_bytes(vec![1, 1, 0]),
    );
    let new_replicated_table_schema = ReplicatedTableSchema::from_mask(
        Arc::new(new_schema.clone()),
        ReplicationMask::from_bytes(vec![1, 1, 1]),
    );
    let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(old_schema.clone()).await.unwrap();
    store.store_table_schema(new_schema.clone()).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store.clone(),
    )
    .await
    .unwrap();
    destination
        .write_table_rows_for_tests(
            &old_replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".to_owned())])],
        )
        .await
        .unwrap();
    store
        .store_destination_table_metadata(
            old_schema.id,
            DestinationTableMetadata::new_applied(
                table_name.to_metadata_id().unwrap(),
                old_schema.snapshot_id,
                old_replicated_table_schema.replication_mask().clone(),
            ),
        )
        .await
        .unwrap();

    destination
        .write_events(vec![
            Event::Relation(RelationEvent {
                replicated_table_schema: new_replicated_table_schema.clone(),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(60_u64),
                tx_ordinal: 0,
                replicated_table_schema: new_replicated_table_schema,
                table_row: TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("Bob".to_owned()),
                    Cell::String("pending".to_owned()),
                ]),
            }),
        ])
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    let rows = conn
        .prepare(&format!(
            "select id, status from {} order by id",
            qualified_lake_table_name(&table_name)
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .query_map([], |row| Ok((row.get::<_, i32>(0)?, row.get::<_, Option<String>>(1)?)))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(rows, vec![(1, None), (2, Some("pending".to_owned()))]);

    let (is_nullable, column_default): (String, Option<String>) = conn
        .query_row(
            &format!(
                "select is_nullable, column_default from information_schema.columns where \
                 table_catalog = {} and table_schema = {} and table_name = {} and column_name = {}",
                quote_literal("lake"),
                quote_literal(table_name.schema()),
                quote_literal(table_name.table()),
                quote_literal("status"),
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(is_nullable, "YES");
    // DuckDB 2.0.1 reports a column without a default as SQL NULL, not the
    // string "NULL".
    assert_eq!(column_default, None);
}

/// Applied metadata does not repair an externally modified DuckLake table, and
/// the write stops for an operator instead of retrying.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_does_not_reconcile_missing_columns_after_applied_metadata() {
    use etl::event::{InsertEvent, RelationEvent};

    let lake =
        create_test_lake("write_events_does_not_reconcile_missing_columns_after_applied_metadata")
            .await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let old_schema = make_schema(42, "public", "reconcile_applied");
    let new_schema = TableSchema::with_snapshot_id(
        old_schema.id,
        old_schema.name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true),
            ColumnSchema::new("email".to_owned(), PgType::TEXT, -1, 3, true),
        ],
        test_snapshot_id(43_u64, 43_u64),
    );
    let old_replicated_table_schema = make_replicated_table_schema(&old_schema);
    let new_replicated_table_schema = make_replicated_table_schema(&new_schema);
    let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(old_schema.clone()).await.unwrap();
    store.store_table_schema(new_schema.clone()).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store.clone(),
    )
    .await
    .unwrap();

    destination
        .write_table_rows_for_tests(
            &old_replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".to_owned())])],
        )
        .await
        .unwrap();

    let applied_metadata = DestinationTableMetadata::new_applied(
        table_name.to_metadata_id().unwrap(),
        new_schema.snapshot_id,
        new_replicated_table_schema.replication_mask().clone(),
    );
    store.store_destination_table_metadata(old_schema.id, applied_metadata).await.unwrap();

    let lsn = PgLsn::from(43_u64);
    let error = destination
        .write_events(vec![
            Event::Relation(RelationEvent {
                replicated_table_schema: new_replicated_table_schema.clone(),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 1,
                replicated_table_schema: new_replicated_table_schema.clone(),
                table_row: TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("Bob".to_owned()),
                    Cell::String("bob@example.com".to_owned()),
                ]),
            }),
        ])
        .await
        .unwrap_err();

    assert_eq!(error.retryability(), Retryability::Permanent);

    let metadata = store.get_destination_table_metadata(old_schema.id).await.unwrap().unwrap();
    assert!(metadata.is_applied());
    assert_eq!(metadata.snapshot_id(), new_schema.snapshot_id);

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(table_column_names(&conn, &table_name), vec!["id", "name"]);
    let row_count: i64 = conn
        .query_row(
            &format!("select count(*) from {}", qualified_lake_table_name(&table_name)),
            [],
            |row| row.get(0),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(row_count, 1);
}

/// Drop-plus-add with the same column name should behave like a type-changing
/// replacement while preserving replay safety.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_supports_drop_and_add_same_column_name() {
    use etl::event::{InsertEvent, RelationEvent};

    let lake = create_test_lake("write_events_supports_drop_and_add_same_column_name").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let old_schema = TableSchema::new(
        TableId::new(47),
        TableName::new("public".to_owned(), "replace_column_type".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true),
            ColumnSchema::new("status".to_owned(), PgType::TEXT, -1, 3, true),
        ],
    );
    let new_schema = TableSchema::with_snapshot_id(
        old_schema.id,
        old_schema.name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true),
            ColumnSchema::new("status".to_owned(), PgType::INT4, -1, 4, true),
        ],
        test_snapshot_id(48_u64, 48_u64),
    );
    let old_replicated_table_schema = make_replicated_table_schema(&old_schema);
    let new_replicated_table_schema = make_replicated_table_schema(&new_schema);
    let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(old_schema.clone()).await.unwrap();
    store.store_table_schema(new_schema.clone()).await.unwrap();

    let destination = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    destination
        .write_table_rows_for_tests(
            &old_replicated_table_schema,
            vec![TableRow::new(vec![
                Cell::I32(1),
                Cell::String("Alice".to_owned()),
                Cell::String("old-status".to_owned()),
            ])],
        )
        .await
        .unwrap();

    let lsn = PgLsn::from(48_u64);
    destination
        .write_events(vec![
            Event::Relation(RelationEvent {
                replicated_table_schema: new_replicated_table_schema.clone(),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 1,
                replicated_table_schema: new_replicated_table_schema.clone(),
                table_row: TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("Bob".to_owned()),
                    Cell::I32(7),
                ]),
            }),
        ])
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    let columns = table_column_names(&conn, &table_name);
    assert!(!columns.iter().any(|column| column.starts_with("supabase_etl_ducklake_dropped_")));
    assert!(columns.contains(&"status".to_owned()));

    let mut statement = conn
        .prepare(&format!(
            "select id, name, status from {} order by id",
            qualified_lake_table_name(&table_name)
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, i32>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<i32>>(2)?))
        })
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();

    assert_eq!(rows, vec![(1, "Alice".to_owned(), None), (2, "Bob".to_owned(), Some(7))]);
}

/// Replacing the same column name multiple times should not leave physical
/// tombstones or block later replacements.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_supports_repeated_drop_and_add_same_column_name() {
    use etl::event::{InsertEvent, RelationEvent};

    let lake =
        create_test_lake("write_events_supports_repeated_drop_and_add_same_column_name").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let text_schema = TableSchema::new(
        TableId::new(49),
        TableName::new("public".to_owned(), "replace_column_twice".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("status".to_owned(), PgType::TEXT, -1, 2, true),
        ],
    );
    let int_schema = TableSchema::with_snapshot_id(
        text_schema.id,
        text_schema.name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("status".to_owned(), PgType::INT4, -1, 3, true),
        ],
        test_snapshot_id(50_u64, 50_u64),
    );
    let final_text_schema = TableSchema::with_snapshot_id(
        text_schema.id,
        text_schema.name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("status".to_owned(), PgType::TEXT, -1, 4, true),
        ],
        test_snapshot_id(51_u64, 51_u64),
    );
    let text_replicated_table_schema = make_replicated_table_schema(&text_schema);
    let int_replicated_table_schema = make_replicated_table_schema(&int_schema);
    let final_text_replicated_table_schema = make_replicated_table_schema(&final_text_schema);
    let table_name = table_name_to_ducklake_table_name(&text_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(text_schema.clone()).await.unwrap();
    store.store_table_schema(int_schema.clone()).await.unwrap();
    store.store_table_schema(final_text_schema.clone()).await.unwrap();

    let destination = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    destination
        .write_table_rows_for_tests(
            &text_replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("old".to_owned())])],
        )
        .await
        .unwrap();

    let int_lsn = PgLsn::from(50_u64);
    destination
        .write_events(vec![
            Event::Relation(RelationEvent {
                replicated_table_schema: int_replicated_table_schema.clone(),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: int_lsn,
                tx_ordinal: 1,
                replicated_table_schema: int_replicated_table_schema.clone(),
                table_row: TableRow::new(vec![Cell::I32(2), Cell::I32(7)]),
            }),
        ])
        .await
        .unwrap();

    let text_lsn = PgLsn::from(51_u64);
    destination
        .write_events(vec![
            Event::Relation(RelationEvent {
                replicated_table_schema: final_text_replicated_table_schema.clone(),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: text_lsn,
                tx_ordinal: 1,
                replicated_table_schema: final_text_replicated_table_schema.clone(),
                table_row: TableRow::new(vec![Cell::I32(3), Cell::String("ready".to_owned())]),
            }),
        ])
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    let columns = table_column_names(&conn, &table_name);
    assert!(!columns.iter().any(|column| column.starts_with("supabase_etl_ducklake_dropped_")));
    assert_eq!(columns, vec!["id", "status"]);

    let mut statement = conn
        .prepare(&format!(
            "select id, status from {} order by id",
            qualified_lake_table_name(&table_name)
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    let rows = statement
        .query_map([], |row| Ok((row.get::<_, i32>(0)?, row.get::<_, Option<String>>(1)?)))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();

    assert_eq!(rows, vec![(1, None), (2, None), (3, Some("ready".to_owned()))]);
}

/// Active source columns that happen to use the tombstone prefix must still be
/// writable.
#[tokio::test(flavor = "multi_thread")]
async fn write_table_rows_preserves_active_column_with_tombstone_prefix() {
    let lake =
        create_test_lake("write_table_rows_preserves_active_column_with_tombstone_prefix").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schema = TableSchema::new(
        TableId::new(52),
        TableName::new("public".to_owned(), "active_tombstone_prefix".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new(
                "supabase_etl_ducklake_dropped_business".to_owned(),
                PgType::TEXT,
                -1,
                2,
                true,
            ),
        ],
    );
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let destination = new_test_destination(&catalog_url, &data_url, MemoryStore::new()).await;
    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("kept".to_owned())])],
        )
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    let value: String = conn
        .query_row(
            &format!(
                "select {} from {} where id = 1",
                quote_identifier("supabase_etl_ducklake_dropped_business"),
                qualified_lake_table_name(&table_name)
            ),
            [],
            |row| row.get(0),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();

    assert_eq!(value, "kept");
}

/// Restart trusts `Applied` metadata and leaves external schema changes alone;
/// the write stops for an operator instead of retrying.
#[tokio::test(flavor = "multi_thread")]
async fn startup_after_restart_does_not_reconcile_applied_metadata_missing_columns() {
    let lake = create_test_lake(
        "startup_after_restart_does_not_reconcile_applied_metadata_missing_columns",
    )
    .await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let old_schema = make_schema(43, "public", "restart_applied");
    let new_schema = make_schema_with_email(&old_schema, 44);
    let old_replicated_table_schema = make_replicated_table_schema(&old_schema);
    let new_replicated_table_schema = make_replicated_table_schema(&new_schema);
    let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(old_schema.clone()).await.unwrap();
    store.store_table_schema(new_schema.clone()).await.unwrap();

    let destination = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    destination
        .write_table_rows_for_tests(
            &old_replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".to_owned())])],
        )
        .await
        .unwrap();

    let applied_metadata = DestinationTableMetadata::new_applied(
        table_name.to_metadata_id().unwrap(),
        new_schema.snapshot_id,
        new_replicated_table_schema.replication_mask().clone(),
    );
    store.store_destination_table_metadata(old_schema.id, applied_metadata).await.unwrap();

    destination.shutdown().await.unwrap();
    drop(destination);

    let restarted_destination =
        new_unbuffered_test_destination(&catalog_url, &data_url, store.clone()).await;
    restarted_destination.startup().await.unwrap();
    let error = restarted_destination
        .write_table_rows_for_tests(
            &new_replicated_table_schema,
            vec![TableRow::new(vec![
                Cell::I32(2),
                Cell::String("Bob".to_owned()),
                Cell::String("bob@example.com".to_owned()),
            ])],
        )
        .await
        .unwrap_err();

    assert_eq!(error.retryability(), Retryability::Permanent);

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(table_column_names(&conn, &table_name), vec!["id", "name"]);
}

/// Startup should recover an interrupted schema change left in `Applying`.
#[tokio::test(flavor = "multi_thread")]
async fn startup_after_restart_recovers_applying_schema_change() {
    let lake = create_test_lake("startup_after_restart_recovers_applying_schema_change").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let old_schema = make_schema(44, "public", "restart_applying_change");
    let new_schema = make_schema_with_email(&old_schema, 45);
    let old_replicated_table_schema = make_replicated_table_schema(&old_schema);
    let new_replicated_table_schema = make_replicated_table_schema(&new_schema);
    let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(old_schema.clone()).await.unwrap();
    store.store_table_schema(new_schema.clone()).await.unwrap();

    let destination = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    destination
        .write_table_rows_for_tests(
            &old_replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".to_owned())])],
        )
        .await
        .unwrap();

    let applying_metadata = DestinationTableMetadata::new_applied(
        table_name.to_metadata_id().unwrap(),
        old_schema.snapshot_id,
        old_replicated_table_schema.replication_mask().clone(),
    )
    .with_schema_change(
        new_schema.snapshot_id,
        new_replicated_table_schema.replication_mask().clone(),
    )
    .unwrap();
    store.store_destination_table_metadata(old_schema.id, applying_metadata).await.unwrap();

    destination.shutdown().await.unwrap();
    drop(destination);

    let restarted_destination = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    restarted_destination.startup().await.unwrap();

    let metadata = store.get_destination_table_metadata(old_schema.id).await.unwrap().unwrap();
    assert!(metadata.is_applied());
    assert_eq!(metadata.snapshot_id(), new_schema.snapshot_id);

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(table_column_names(&conn, &table_name), vec!["id", "name", "email"]);
}

/// Startup recovery must use the recorded previous mask when only the
/// publication projection changed.
#[tokio::test(flavor = "multi_thread")]
async fn startup_after_restart_recovers_publication_mask_expansion() {
    use etl::event::InsertEvent;

    let lake = create_test_lake("startup_after_restart_recovers_publication_mask_expansion").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let columns = vec![
        ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true),
        ColumnSchema::new("status".to_owned(), PgType::TEXT, -1, 3, false)
            .with_default_expression("'pending'::text".to_owned()),
    ];
    let previous_schema = TableSchema::with_snapshot_id(
        TableId::new(65),
        TableName::new("public".to_owned(), "restart_mask_expansion".to_owned()),
        columns.clone(),
        test_snapshot_id(100, 100),
    );
    let target_schema = TableSchema::with_snapshot_id(
        previous_schema.id,
        previous_schema.name.clone(),
        columns,
        test_snapshot_id(200, 200),
    );
    let previous_mask = ReplicationMask::from_bytes(vec![1, 1, 0]);
    let target_mask = ReplicationMask::from_bytes(vec![1, 1, 1]);
    let previous_replicated_schema =
        ReplicatedTableSchema::from_mask(Arc::new(previous_schema.clone()), previous_mask.clone());
    let target_replicated_schema =
        ReplicatedTableSchema::from_mask(Arc::new(target_schema.clone()), target_mask.clone());
    let table_name = table_name_to_ducklake_table_name(&previous_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(previous_schema.clone()).await.unwrap();
    store.store_table_schema(target_schema.clone()).await.unwrap();

    let destination = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    destination
        .write_table_rows_for_tests(
            &previous_replicated_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".to_owned())])],
        )
        .await
        .unwrap();

    let applying_metadata = DestinationTableMetadata::new_applied(
        table_name.to_metadata_id().unwrap(),
        previous_schema.snapshot_id,
        previous_mask,
    )
    .with_schema_change(target_schema.snapshot_id, target_mask.clone())
    .unwrap();
    store.store_destination_table_metadata(previous_schema.id, applying_metadata).await.unwrap();

    destination.shutdown().await.unwrap();
    drop(destination);

    let restarted_destination = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    restarted_destination.startup().await.unwrap();
    restarted_destination
        .write_events(vec![Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(200_u64),
            tx_ordinal: 0,
            replicated_table_schema: target_replicated_schema,
            table_row: TableRow::new(vec![
                Cell::I32(2),
                Cell::String("Bob".to_owned()),
                Cell::String("pending".to_owned()),
            ]),
        })])
        .await
        .unwrap();
    restarted_destination.shutdown().await.unwrap();

    let metadata = store.get_destination_table_metadata(previous_schema.id).await.unwrap().unwrap();
    assert!(metadata.is_applied());
    assert_eq!(metadata.snapshot_id(), target_schema.snapshot_id);
    assert_eq!(metadata.replication_mask(), &target_mask);
    assert!(matches!(metadata.table_schema(), DestinationTableSchema::Applied { .. }));

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    let rows = conn
        .prepare(&format!(
            "select id, status from {} order by id",
            qualified_lake_table_name(&table_name)
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .query_map([], |row| Ok((row.get::<_, i32>(0)?, row.get::<_, Option<String>>(1)?)))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(rows, vec![(1, None), (2, Some("pending".to_owned()))]);

    let (is_nullable, column_default): (String, Option<String>) = conn
        .query_row(
            &format!(
                "select is_nullable, column_default from information_schema.columns where \
                 table_catalog = {} and table_schema = {} and table_name = {} and column_name = {}",
                quote_literal("lake"),
                quote_literal(table_name.schema()),
                quote_literal(table_name.table()),
                quote_literal("status"),
            ),
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(is_nullable, "YES");
    // DuckDB 2.0.1 reports a column without a default as SQL NULL, not the
    // string "NULL".
    assert_eq!(column_default, None);
}

/// Startup should recover when the target rename column already exists and a
/// stale old physical column is still present.
#[tokio::test(flavor = "multi_thread")]
async fn startup_after_restart_drops_stale_rename_source_when_target_exists() {
    let lake =
        create_test_lake("startup_after_restart_drops_stale_rename_source_when_target_exists")
            .await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let old_schema = TableSchema::new(
        TableId::new(53),
        TableName::new("public".to_owned(), "restart_stale_rename_source".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("ddl_col_4_1".to_owned(), PgType::TEXT, -1, 4, true),
        ],
    );
    let new_schema = TableSchema::with_snapshot_id(
        old_schema.id,
        old_schema.name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("ddl_col_4_0".to_owned(), PgType::TEXT, -1, 4, true),
        ],
        test_snapshot_id(54_u64, 54_u64),
    );
    let old_replicated_table_schema = make_replicated_table_schema(&old_schema);
    let new_replicated_table_schema = make_replicated_table_schema(&new_schema);
    let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(old_schema.clone()).await.unwrap();
    store.store_table_schema(new_schema.clone()).await.unwrap();

    let destination = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    destination
        .write_table_rows_for_tests(
            &old_replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("existing".to_owned())])],
        )
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    conn.execute_batch(&format!(
        "alter table {} add column {} varchar;
         update {} set {} = {};",
        qualified_lake_table_name(&table_name),
        quote_identifier("ddl_col_4_0"),
        qualified_lake_table_name(&table_name),
        quote_identifier("ddl_col_4_0"),
        quote_identifier("ddl_col_4_1"),
    ))
    .map_err(RedactedDuckDbError::from)
    .unwrap();
    drop(conn);

    let applying_metadata = DestinationTableMetadata::new_applied(
        table_name.to_metadata_id().unwrap(),
        old_schema.snapshot_id,
        old_replicated_table_schema.replication_mask().clone(),
    )
    .with_schema_change(
        new_schema.snapshot_id,
        new_replicated_table_schema.replication_mask().clone(),
    )
    .unwrap();
    store.store_destination_table_metadata(old_schema.id, applying_metadata).await.unwrap();

    destination.shutdown().await.unwrap();
    drop(destination);

    let restarted_destination = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    restarted_destination.startup().await.unwrap();
    restarted_destination
        .write_table_rows_for_tests(
            &new_replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(2), Cell::String("new".to_owned())])],
        )
        .await
        .unwrap();

    let metadata = store.get_destination_table_metadata(old_schema.id).await.unwrap().unwrap();
    assert!(metadata.is_applied());
    assert_eq!(metadata.snapshot_id(), new_schema.snapshot_id);

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(table_column_names(&conn, &table_name), vec!["id", "ddl_col_4_0"]);

    let mut statement = conn
        .prepare(&format!(
            "select id, ddl_col_4_0 from {} order by id",
            qualified_lake_table_name(&table_name)
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    let rows = statement
        .query_map([], |row| Ok((row.get::<_, i32>(0)?, row.get::<_, String>(1)?)))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();

    assert_eq!(rows, vec![(1, "existing".to_owned()), (2, "new".to_owned())]);
}

/// Startup recovery fails closed when the exact previous schema was pruned.
#[tokio::test(flavor = "multi_thread")]
async fn startup_after_restart_rejects_applying_schema_change_with_pruned_previous_schema() {
    let lake = create_test_lake(
        "startup_after_restart_rejects_applying_schema_change_with_pruned_previous_schema",
    )
    .await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let old_schema = make_schema(46, "public", "restart_pruned_previous_schema");
    let missing_previous_snapshot_id = test_snapshot_id(47_u64, 47_u64);
    let new_schema = make_schema_with_email(&old_schema, 48);
    let old_replicated_table_schema = make_replicated_table_schema(&old_schema);
    let new_replicated_table_schema = make_replicated_table_schema(&new_schema);
    let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(old_schema.clone()).await.unwrap();
    store.store_table_schema(new_schema.clone()).await.unwrap();

    let destination = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    destination
        .write_table_rows_for_tests(
            &old_replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".to_owned())])],
        )
        .await
        .unwrap();

    let applying_metadata = DestinationTableMetadata::new_applied(
        table_name.to_metadata_id().unwrap(),
        missing_previous_snapshot_id,
        old_replicated_table_schema.replication_mask().clone(),
    )
    .with_schema_change(
        new_schema.snapshot_id,
        new_replicated_table_schema.replication_mask().clone(),
    )
    .unwrap();
    store.store_destination_table_metadata(old_schema.id, applying_metadata).await.unwrap();

    destination.shutdown().await.unwrap();
    drop(destination);

    let restarted_destination = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    let error = restarted_destination.startup().await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidState);
    assert!(error.to_string().contains("DuckLake schema recovery previous schema not found"));

    let metadata = store.get_destination_table_metadata(old_schema.id).await.unwrap().unwrap();
    assert!(metadata.is_applying());
    assert_eq!(metadata.snapshot_id(), new_schema.snapshot_id);
    assert!(matches!(
        metadata.table_schema(),
        DestinationTableSchema::Applying { previous_snapshot_id, .. }
            if *previous_snapshot_id == missing_previous_snapshot_id
    ));
    assert_eq!(metadata.replication_mask(), new_replicated_table_schema.replication_mask());

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(table_column_names(&conn, &table_name), vec!["id", "name"]);
}

/// Startup should recover an interrupted initial table creation.
#[tokio::test(flavor = "multi_thread")]
async fn startup_after_restart_recovers_creating_metadata() {
    let lake = create_test_lake("startup_after_restart_recovers_creating_metadata").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let base_schema = make_schema(45, "public", "restart_creating");
    let schema = make_schema_with_email(&base_schema, 46);
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema.clone()).await.unwrap();
    let creating_metadata = DestinationTableMetadata::new_creating(
        table_name.to_metadata_id().unwrap(),
        schema.snapshot_id,
        replicated_table_schema.replication_mask().clone(),
    );
    store.store_destination_table_metadata(schema.id, creating_metadata).await.unwrap();

    let restarted_destination = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    restarted_destination.startup().await.unwrap();

    let metadata = store.get_destination_table_metadata(schema.id).await.unwrap().unwrap();
    assert!(metadata.is_applied());
    assert_eq!(metadata.snapshot_id(), schema.snapshot_id);

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(table_column_names(&conn, &table_name), vec!["id", "name", "email"]);
}

/// Restart trusts `Applied` metadata, and ordinary writes surface a missing
/// table that stops for an operator instead of retrying.
#[tokio::test(flavor = "multi_thread")]
async fn startup_after_restart_does_not_recreate_missing_applied_table() {
    let lake = create_test_lake("startup_after_restart_rejects_missing_applied_table").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schema = make_schema(46, "public", "restart_missing_applied");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema.clone()).await.unwrap();
    store
        .store_destination_table_metadata(
            schema.id,
            DestinationTableMetadata::new_applied(
                table_name.to_metadata_id().unwrap(),
                schema.snapshot_id,
                replicated_table_schema.replication_mask().clone(),
            ),
        )
        .await
        .unwrap();

    let destination = new_unbuffered_test_destination(&catalog_url, &data_url, store).await;
    destination.startup().await.unwrap();
    let error = destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".to_owned())])],
        )
        .await
        .unwrap_err();

    assert_eq!(error.retryability(), Retryability::Permanent);
}

/// Small CDC batches should remain inlined after the caller returns.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_small_batch_stays_inlined_after_return() {
    use etl::{event::InsertEvent, schema::PgLsn};
    let lake = create_test_lake("write_events_small_batch_stays_inlined_after_return").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let data = lake.data_dir.clone();

    let _table_id = TableId::new(17);
    let schema = make_schema(17, "public", "cdc_flush");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    let lsn = PgLsn::from(700u64);
    destination
        .write_events(vec![Event::Insert(InsertEvent {
            commit_lsn: lsn,
            tx_ordinal: 0,
            replicated_table_schema: replicated_table_schema.clone(),
            table_row: TableRow::new(vec![Cell::I32(1), Cell::String("created".to_owned())]),
        })])
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 1);
    assert_eq!(count_applied_batches(&conn, &table_name, "mutation"), 0);
    assert_eq!(count_streaming_progress_rows(&conn, &table_name), 1);
    assert_eq!(
        count_table_files(&data, &table_name),
        0,
        "small CDC batch should remain inlined until background maintenance"
    );
}

/// `write_events` keeps update events with old rows on the current-state path.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_with_old_row_update() {
    use etl::{
        event::{InsertEvent, UpdateEvent},
        schema::PgLsn,
    };
    let lake = create_test_lake("write_events_with_old_row_update").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(8);
    let schema = make_schema(8, "public", "inventory");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    let lsn = PgLsn::from(200u64);
    destination
        .write_events(vec![
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 0,
                replicated_table_schema: replicated_table_schema.clone(),
                table_row: TableRow::new(vec![Cell::I32(1), Cell::String("Widget".to_owned())]),
            }),
            Event::Update(UpdateEvent {
                commit_lsn: lsn,
                tx_ordinal: 1,
                replicated_table_schema: replicated_table_schema.clone(),
                updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("Gadget".to_owned()),
                ])),
                old_table_row: Some(OldTableRow::Full(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("Widget".to_owned()),
                ]))),
            }),
        ])
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 1);

    let (id, name): (i32, String) = conn
        .query_row(
            &format!("SELECT id, name FROM {}", qualified_lake_table_name(&table_name)),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(id, 1);
    assert_eq!(name, "Gadget");
}

/// Partial update rows should execute through DuckLake and preserve the latest
/// value when the same row is updated multiple times in order.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_with_partial_updates() {
    use etl::event::UpdateEvent;

    let lake = create_test_lake("write_events_with_partial_updates").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schema = make_schema(37, "public", "partial_inventory");
    let replicated_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    destination
        .write_table_rows_for_tests(
            &replicated_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("seed".to_owned())])],
        )
        .await
        .unwrap();

    let lsn = PgLsn::from(425u64);
    destination
        .write_events(vec![
            Event::Update(UpdateEvent {
                commit_lsn: lsn,
                tx_ordinal: 0,
                replicated_table_schema: replicated_schema.clone(),
                updated_table_row: UpdatedTableRow::Partial(PartialTableRow::new(
                    2,
                    TableRow::new(vec![Cell::I32(1), Cell::String("grown".to_owned())]),
                    vec![],
                )),
                old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(1)]))),
            }),
            Event::Update(UpdateEvent {
                commit_lsn: lsn,
                tx_ordinal: 1,
                replicated_table_schema: replicated_schema.clone(),
                updated_table_row: UpdatedTableRow::Partial(PartialTableRow::new(
                    2,
                    TableRow::new(vec![Cell::I32(1), Cell::String("ripe".to_owned())]),
                    vec![],
                )),
                old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(1)]))),
            }),
        ])
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 1);
    assert_eq!(count_streaming_progress_rows(&conn, &table_name), 1);
    assert_eq!(read_streaming_progress(&conn, &table_name), Some((425, 1)));

    let name: String = conn
        .query_row(
            &format!("SELECT name FROM {} WHERE id = 1", qualified_lake_table_name(&table_name)),
            [],
            |r| r.get(0),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(name, "ripe");
}

/// Missing replica identity should fail mutations clearly instead of silently
/// skipping them.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_without_replica_identity_rejects_mutations() {
    use etl::event::UpdateEvent;

    let lake = create_test_lake("write_events_without_replica_identity_rejects_mutations").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let table_schema = Arc::new(make_schema(40, "public", "missing_identity_inventory"));
    let replicated_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicationMask::all(&table_schema),
        IdentityMask::from_bytes(vec![0, 0]),
    );
    let table_name = table_name_to_ducklake_table_name(&table_schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(table_schema.as_ref().clone()).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    destination
        .write_table_rows_for_tests(
            &replicated_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("seed".to_owned())])],
        )
        .await
        .unwrap();

    let update_lsn = PgLsn::from(450u64);
    let update_error = destination
        .write_events(vec![Event::Update(UpdateEvent {
            commit_lsn: update_lsn,
            tx_ordinal: 0,
            replicated_table_schema: replicated_schema.clone(),
            updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                Cell::I32(1),
                Cell::String("grown".to_owned()),
            ])),
            old_table_row: None,
        })])
        .await
        .unwrap_err();
    assert_eq!(update_error.kind(), ErrorKind::SourceReplicaIdentityError);
    assert_eq!(update_error.description(), Some("DuckLake update requires a replica identity"));

    let delete_lsn = PgLsn::from(451u64);
    let delete_error = destination
        .write_events(vec![Event::Delete(DeleteEvent {
            commit_lsn: delete_lsn,
            tx_ordinal: 0,
            replicated_table_schema: replicated_schema.clone(),
            old_table_row: None,
        })])
        .await
        .unwrap_err();
    assert_eq!(delete_error.kind(), ErrorKind::SourceReplicaIdentityError);
    assert_eq!(delete_error.description(), Some("DuckLake delete requires a replica identity"));

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 1);
    let name: String = conn
        .query_row(
            &format!("SELECT name FROM {} WHERE id = 1", qualified_lake_table_name(&table_name)),
            [],
            |r| r.get(0),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(name, "seed");
}

/// Times each CDC write separately on a fresh Postgres catalog. Only the
/// destination call is timed. Zero files selects inline data.
async fn measure_delete_writes(sample: usize, files: i32, sizes: impl IntoIterator<Item = u64>) {
    use std::time::Instant;

    const ROWS: i32 = 100_000;

    let lake = create_test_lake("bulk_deletes").await;
    let schema = make_schema(1, "public", "bulk_deletes");
    let replicated = make_replicated_table_schema(&schema);
    let name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let table = qualified_lake_table_name(&name);
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let destination = new_test_destination(&lake.catalog_url, &lake.data_url, store).await;
    destination.write_table_rows_for_tests(&replicated, Vec::new()).await.unwrap();

    {
        let conn =
            open_lake_conn_when_tables_visible(&lake.catalog_url, &lake.data_url, &[&name]).await;
        let limit = if files == 0 { ROWS + 1 } else { 0 };
        conn.execute_batch(&format!(
            "call lake.set_option('data_inlining_row_limit', {limit}, schema => 'public', \
             table_name => 'bulk_deletes')"
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap();
        // Separate commits force one file per range when inlining is off.
        let chunks = files.max(1);
        for chunk in 0..chunks {
            let start = chunk * ROWS / chunks;
            let end = (chunk + 1) * ROWS / chunks;
            conn.execute_batch(&format!(
                "insert into {table} select i, 'payload' from range({start}, {end}) r(i)"
            ))
            .map_err(RedactedDuckDbError::from)
            .unwrap();
        }
        assert_eq!(count_rows(&conn, &name), i64::from(ROWS));
        assert_eq!(count_table_files(&lake.data_dir, &name), usize::try_from(files).unwrap());
    }

    // A stride coprime to ROWS gives disjoint keys even across writes.
    let mut expected = vec![true; usize::try_from(ROWS).unwrap()];
    let mut key = i32::try_from(sample).unwrap();
    let mut progress = None;
    for (index, count) in sizes.into_iter().enumerate() {
        let lsn = 200 + u64::try_from(index).unwrap();
        let events = (0..count)
            .map(|tx_ordinal| {
                key = (key + 7919) % ROWS;
                assert!(std::mem::take(&mut expected[usize::try_from(key).unwrap()]));
                Event::Delete(DeleteEvent {
                    commit_lsn: PgLsn::from(lsn),
                    tx_ordinal,
                    replicated_table_schema: replicated.clone(),
                    old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(key)]))),
                })
            })
            .collect();

        let start = Instant::now();
        destination.write_events(events).await.unwrap();
        let elapsed = start.elapsed();
        progress = Some((lsn, count - 1));
        println!(
            "sample={sample} files={files} write={index} keys={count} us={}",
            elapsed.as_micros()
        );
    }
    destination.shutdown().await.unwrap();

    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    assert_eq!(read_streaming_progress(&conn, &name), progress);
    let mut statement = conn
        .prepare(&format!("select id from {table} order by id"))
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    let remaining = statement
        .query_map([], |row| row.get::<_, usize>(0))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert!(remaining.into_iter().eq((0..expected.len()).filter(|&i| expected[i])));
    let commits = count_streaming_progress_rows(&conn, &name);
    println!("sample={sample} files={files} commits={commits}");
}

/// Measures cold writes just above the mixed cap, then steady-state writes
/// on three layouts. Discard write zero in the warm runs. Rotating the sizes
/// varies which writes encounter the most existing delete files.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "manual DuckLake throughput comparison"]
async fn benchmark_bulk_deletes() {
    println!("cold writes");
    for sample in 0..9 {
        measure_delete_writes(sample, 16, [17]).await;
    }

    println!("warm writes");
    for sample in 0..5 {
        let mut sizes = [16, 17, 32, 64, 128, 512, 2048];
        let offset = 2 * sample % sizes.len();
        sizes.rotate_left(offset);
        for files in [0, 1, 16] {
            measure_delete_writes(sample, files, [16].into_iter().chain(sizes)).await;
        }
    }
}

/// Times one source transaction deleting the full table.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "manual DuckLake large transaction comparison"]
async fn benchmark_large_deletes() {
    for files in [0, 1] {
        measure_delete_writes(0, files, [100_000]).await;
    }
}

/// A replay can arrive with different batch boundaries after a smaller
/// prefix was committed. Retry a lost acknowledgement of the larger suffix.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn staged_delete_replays_only_uncommitted_keys() {
    use etl::event::InsertEvent;

    let _guard = acquire_ducklake_test_hook_guard().await;
    reset_ducklake_test_hooks();
    let lake = create_test_lake("staged_delete_replay").await;
    let schema = make_schema(1, "public", "staged_delete_replay");
    let replicated = make_replicated_table_schema(&schema);
    let name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let destination = new_test_destination(&lake.catalog_url, &lake.data_url, store.clone()).await;
    let rows = (0..65)
        .map(|key| TableRow::new(vec![Cell::I32(key), Cell::String("payload".to_owned())]))
        .collect();
    destination.write_table_rows_for_tests(&replicated, rows).await.unwrap();

    let deletes = |count: i32| {
        (0..count)
            .map(|key| {
                Event::Delete(DeleteEvent {
                    commit_lsn: PgLsn::from(200_u64),
                    tx_ordinal: u64::try_from(key).unwrap(),
                    replicated_table_schema: replicated.clone(),
                    old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(key)]))),
                })
            })
            .collect()
    };
    destination.write_events(deletes(16)).await.unwrap();
    destination.shutdown().await.unwrap();

    // Reusing a deleted key must leave the later insert intact, even on replay.
    let mut replay = deletes(65);
    replay.push(Event::Insert(InsertEvent {
        commit_lsn: PgLsn::from(200_u64),
        tx_ordinal: 65,
        replicated_table_schema: replicated.clone(),
        table_row: TableRow::new(vec![Cell::I32(42), Cell::String("new".to_owned())]),
    }));
    let restarted = new_test_destination(&lake.catalog_url, &lake.data_url, store).await;
    arm_fail_after_atomic_batch_commit_once_for_tests(&name.id());
    restarted.write_events(replay.clone()).await.unwrap();
    restarted.write_events(replay).await.unwrap();
    restarted.shutdown().await.unwrap();
    reset_ducklake_test_hooks();

    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    assert_eq!(count_streaming_progress_rows(&conn, &name), 3);
    assert_eq!(read_streaming_progress(&conn, &name), Some((200, 65)));
    assert_eq!(count_rows(&conn, &name), 1);
    let survivor: i32 = conn
        .query_row(&format!("select id from {}", qualified_lake_table_name(&name)), [], |row| {
            row.get(0)
        })
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(survivor, 42);
}

/// Replaying the same CDC batch should be a no-op after the progress row is
/// committed.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_replay_is_idempotent() {
    use etl::{
        event::{InsertEvent, UpdateEvent},
        schema::PgLsn,
    };

    let lake = create_test_lake("write_events_replay_is_idempotent").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(9);
    let schema = make_schema(9, "public", "orders");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    let lsn = PgLsn::from(300u64);
    let batch = vec![
        Event::Insert(InsertEvent {
            commit_lsn: lsn,
            tx_ordinal: 0,
            replicated_table_schema: replicated_table_schema.clone(),
            table_row: TableRow::new(vec![Cell::I32(1), Cell::String("draft".to_owned())]),
        }),
        Event::Update(UpdateEvent {
            commit_lsn: lsn,
            tx_ordinal: 1,
            replicated_table_schema: replicated_table_schema.clone(),
            updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                Cell::I32(1),
                Cell::String("paid".to_owned()),
            ])),
            old_table_row: Some(OldTableRow::Full(TableRow::new(vec![
                Cell::I32(1),
                Cell::String("draft".to_owned()),
            ]))),
        }),
        Event::Insert(InsertEvent {
            commit_lsn: lsn,
            tx_ordinal: 2,
            replicated_table_schema: replicated_table_schema.clone(),
            table_row: TableRow::new(vec![Cell::I32(2), Cell::String("temp".to_owned())]),
        }),
        Event::Delete(DeleteEvent {
            commit_lsn: lsn,
            tx_ordinal: 3,
            replicated_table_schema: replicated_table_schema.clone(),
            old_table_row: Some(OldTableRow::Full(TableRow::new(vec![
                Cell::I32(2),
                Cell::String("temp".to_owned()),
            ]))),
        }),
    ];

    destination.write_events(batch.clone()).await.unwrap();
    destination.write_events(batch).await.unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 1);
    assert_eq!(count_applied_batches(&conn, &table_name, "mutation"), 0);
    assert_eq!(count_streaming_progress_rows(&conn, &table_name), 1);

    let (id, name): (i32, String) = conn
        .query_row(
            &format!("SELECT id, name FROM {}", qualified_lake_table_name(&table_name)),
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(id, 1);
    assert_eq!(name, "paid");
}

/// Streaming progress must compare transaction ordinals when commit LSNs match.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_same_commit_lsn_higher_tx_ordinal_still_applies() {
    use etl::event::{InsertEvent, UpdateEvent};
    let lake =
        create_test_lake("write_events_same_commit_lsn_higher_tx_ordinal_still_applies").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(18);
    let schema = make_schema(18, "public", "tx_ordinal_progress");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    let lsn = PgLsn::from(350u64);
    destination
        .write_events(vec![Event::Insert(InsertEvent {
            commit_lsn: lsn,
            tx_ordinal: 0,
            replicated_table_schema: replicated_table_schema.clone(),
            table_row: TableRow::new(vec![Cell::I32(1), Cell::String("queued".to_owned())]),
        })])
        .await
        .unwrap();
    destination
        .write_events(vec![Event::Update(UpdateEvent {
            commit_lsn: lsn,
            tx_ordinal: 1,
            replicated_table_schema: replicated_table_schema.clone(),
            updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                Cell::I32(1),
                Cell::String("posted".to_owned()),
            ])),
            old_table_row: Some(OldTableRow::Full(TableRow::new(vec![
                Cell::I32(1),
                Cell::String("queued".to_owned()),
            ]))),
        })])
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 1);
    assert_eq!(read_streaming_progress(&conn, &table_name), Some((350, 1)));

    let name: String = conn
        .query_row(
            &format!("SELECT name FROM {} WHERE id = 1", qualified_lake_table_name(&table_name)),
            [],
            |r| r.get(0),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(name, "posted");
}

/// Restart replays should drop already-applied events before rebatching larger
/// overlaps.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_restart_overlap_rebatches_only_pending_suffix() {
    use etl::event::InsertEvent;
    let lake = create_test_lake("write_events_restart_overlap_rebatches_only_pending_suffix").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(19);
    let schema = make_schema(19, "public", "restart_overlap_progress");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store.clone(),
    )
    .await
    .unwrap();

    destination
        .write_events(
            (0..8)
                .map(|idx| {
                    let lsn = PgLsn::from(400u64 + idx as u64);
                    Event::Insert(InsertEvent {
                        commit_lsn: lsn,
                        tx_ordinal: 0,
                        replicated_table_schema: replicated_table_schema.clone(),
                        table_row: TableRow::new(vec![
                            Cell::I32(idx + 1),
                            Cell::String(format!("name-{}", idx + 1)),
                        ]),
                    })
                })
                .collect(),
        )
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(flush_inlined_rows(&conn, &table_name), 8);
    drop(conn);
    destination.shutdown().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    destination
        .write_events(
            (3..16)
                .map(|idx| {
                    let lsn = PgLsn::from(400u64 + idx as u64);
                    Event::Insert(InsertEvent {
                        commit_lsn: lsn,
                        tx_ordinal: 0,
                        replicated_table_schema: replicated_table_schema.clone(),
                        table_row: TableRow::new(vec![
                            Cell::I32(idx + 1),
                            Cell::String(format!("name-{}", idx + 1)),
                        ]),
                    })
                })
                .collect(),
        )
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 16);
    assert_eq!(count_streaming_progress_rows(&conn, &table_name), 2);
    assert_eq!(read_streaming_progress(&conn, &table_name), Some((415, 0)));

    let names: Vec<String> = conn
        .prepare(&format!(
            "SELECT name FROM {} ORDER BY id",
            qualified_lake_table_name(&table_name)
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .query_map([], |row| row.get(0))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(names.len(), 16);
    assert_eq!(names[0], "name-1");
    assert_eq!(names[15], "name-16");
}

/// A replacement pause must refresh both pools before admitting another gate
/// holder.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn external_maintenance_replacement_refreshes_pools_before_releasing_pause() {
    let _test_hook_guard = acquire_ducklake_test_hook_guard().await;
    let lake = create_test_lake("external_maintenance_replacement_refreshes_pools").await;
    let destination = DuckLakeDestination::builder(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        NonZeroU16::MIN,
        MemoryStore::new(),
    )
    .build()
    .await
    .unwrap();

    let requested_at = Utc::now();
    let mut state = ExternalMaintenanceState {
        active_run: Some(ExternalMaintenanceRun {
            run_id: "first".to_owned(),
            started_at: Some(requested_at),
            operations: ExternalMaintenanceOperations {
                inline_flush: true,
                ..ExternalMaintenanceOperations::default()
            },
        }),
        pause_request: Some(ExternalMaintenancePause {
            run_id: "first".to_owned(),
            requested_at: Some(requested_at),
            expires_at: requested_at + TimeDelta::minutes(5),
        }),
        ..ExternalMaintenanceState::present()
    };
    let (state_tx, state_rx) = watch::channel(state.clone());
    let (reports, mut statuses) = mpsc::unbounded_channel();
    let config = ExternalMaintenanceWatcherConfig {
        poll_interval: Duration::from_millis(10),
        ..ExternalMaintenanceWatcherConfig::default()
    };
    let mut watcher = Box::pin(run_external_maintenance_watcher(
        destination.clone(),
        RecordingExternalMaintenanceStore { state: state_rx, reports },
        config,
    ));

    assert!(watcher.as_mut().now_or_never().is_none());
    assert_eq!(statuses.try_recv().unwrap().state, ExternalMaintenanceReplicatorState::Pausing);
    let quiesced = statuses.try_recv().unwrap();
    assert_eq!(quiesced.state, ExternalMaintenanceReplicatorState::Quiesced);
    assert_eq!(quiesced.observed_run_id.as_deref(), Some("first"));

    // Publish the previous success and replacement together, as seen by a
    // watcher that missed the intermediate clear.
    state.last_successful_operations.inline_flush = Some(ExternalMaintenanceOperationRun {
        run_id: Some("first".to_owned()),
        completed_at: Utc::now(),
    });
    state.active_run.as_mut().unwrap().run_id = "replacement".to_owned();
    state.pause_request.as_mut().unwrap().run_id = "replacement".to_owned();
    arm_fail_pool_refresh_once_for_tests();
    state_tx.send(state).unwrap();

    tokio::time::timeout(
        Duration::from_secs(10),
        poll_fn(|cx| {
            assert!(watcher.as_mut().poll(cx).is_pending());

            if pool_refresh_failure_armed_for_tests() && statuses.is_empty() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        }),
    )
    .await
    .unwrap();

    assert!(!pool_refresh_failure_armed_for_tests());
    assert!(statuses.try_recv().is_err());

    // Queue a competing gate holder before retrying. It can acquire both gates
    // only once the old pause releases them, and before the replacement does.
    let mut intervening_pause = Box::pin(destination.acquire_external_maintenance_pause());
    assert!(intervening_pause.as_mut().now_or_never().is_none());

    let watcher = tokio::spawn(watcher);
    let intervening_pause =
        tokio::time::timeout(Duration::from_secs(10), intervening_pause).await.unwrap();

    assert_eq!(destination.streaming_connection_open_count_for_tests(), 2);
    assert_eq!(destination.copy_connection_open_count_for_tests(), 2);

    drop(intervening_pause);

    let [running, pausing, quiesced] = tokio::time::timeout(Duration::from_secs(10), async {
        [
            statuses.recv().await.unwrap(),
            statuses.recv().await.unwrap(),
            statuses.recv().await.unwrap(),
        ]
    })
    .await
    .unwrap();
    assert_eq!(running.state, ExternalMaintenanceReplicatorState::Running);
    assert_eq!(pausing.state, ExternalMaintenanceReplicatorState::Pausing);
    assert_eq!(quiesced.state, ExternalMaintenanceReplicatorState::Quiesced);
    assert_eq!(quiesced.observed_run_id.as_deref(), Some("replacement"));

    watcher.abort();
    assert!(watcher.await.unwrap_err().is_cancelled());
    destination.shutdown().await.unwrap();
}

/// Pool refresh must survive a transient failure and an unreadable maintenance
/// store without resuming streaming on stale connections.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn external_inline_flush_retries_pool_refresh_before_replication_resumes() {
    use etl::event::InsertEvent;

    let _test_hook_guard = acquire_ducklake_test_hook_guard().await;
    reset_ducklake_test_hooks();
    reset_pool_refresh_failure_for_tests();
    let lake = create_test_lake("external_inline_flush_retries_pool_refresh").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let pipeline_id = "03dg2o5teb2eucxr9ggh3uie6";
    let run_id = "pipe-1047-inline-flush";

    let schema = make_schema(1047, "public", "inline_flush_pool_replacement");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination =
        DuckLakeDestination::builder(catalog_url.clone(), data_url.clone(), NonZeroU16::MIN, store)
            .build()
            .await
            .unwrap();

    destination
        .write_events(
            (0..8)
                .map(|idx| {
                    Event::Insert(InsertEvent {
                        commit_lsn: PgLsn::from(1_047_000_u64 + idx as u64),
                        tx_ordinal: 0,
                        replicated_table_schema: replicated_table_schema.clone(),
                        table_row: TableRow::new(vec![
                            Cell::I32(idx + 1),
                            Cell::String(format!("before-{}", idx + 1)),
                        ]),
                    })
                })
                .collect(),
        )
        .await
        .unwrap();

    assert_eq!(destination.streaming_connection_open_count_for_tests(), 1);
    assert_eq!(destination.copy_connection_open_count_for_tests(), 1);

    let coordination_pool =
        PgPoolOptions::new().max_connections(2).connect(catalog_url.as_str()).await.unwrap();
    let coordination_store =
        PostgresExternalMaintenanceStore::new(pipeline_id, coordination_pool.clone());
    coordination_store.ensure_schema().await.unwrap();
    coordination_store
        .ensure_pipeline_state(
            ExternalMaintenancePausePolicy::default(),
            ExternalMaintenanceOperationPolicy::default(),
        )
        .await
        .unwrap();
    let watcher_store = LoadBlockingExternalMaintenanceStore::new(coordination_store.clone());

    let watcher = tokio::spawn(run_external_maintenance_watcher(
        destination.clone(),
        watcher_store.clone(),
        ExternalMaintenanceWatcherConfig {
            poll_interval: Duration::from_millis(10),
            request_cooldown: Duration::ZERO,
            store_timeout: Duration::from_millis(100),
            inline_flush_min_inlined_bytes: u64::MAX,
            rewrite_data_files_min_active_data_files: i64::MAX,
        },
    ));

    let now = Utc::now();
    let operations = ExternalMaintenanceOperations {
        inline_flush: true,
        ..ExternalMaintenanceOperations::default()
    };
    sqlx::query(
        "update etl.external_maintenance_state set active_run = $2, pause_request = $3, \
         operation_request = null, updated_at = now() where pipeline_id = $1",
    )
    .bind(pipeline_id)
    .bind(Json(ExternalMaintenanceRun {
        run_id: run_id.to_owned(),
        started_at: Some(now),
        operations,
    }))
    .bind(Json(ExternalMaintenancePause {
        run_id: run_id.to_owned(),
        requested_at: Some(now),
        expires_at: now + TimeDelta::minutes(5),
    }))
    .execute(&coordination_pool)
    .await
    .unwrap();

    wait_for_replicator_maintenance_state(
        &coordination_store,
        ExternalMaintenanceReplicatorState::Quiesced,
    )
    .await;

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(flush_inlined_rows(&conn, &table_name), 8);
    drop(conn);

    let completed_at = Utc::now();
    let successful_operations = ExternalMaintenanceOperationHistory {
        inline_flush: Some(ExternalMaintenanceOperationRun {
            run_id: Some(run_id.to_owned()),
            completed_at,
        }),
        ..ExternalMaintenanceOperationHistory::default()
    };
    arm_fail_pool_refresh_once_for_tests();
    sqlx::query(
        "update etl.external_maintenance_state set active_run = null, pause_request = null, \
         last_successful_operations = $2, last_completed_at = $3, updated_at = now() where \
         pipeline_id = $1",
    )
    .bind(pipeline_id)
    .bind(Json(successful_operations))
    .bind(completed_at)
    .execute(&coordination_pool)
    .await
    .unwrap();

    wait_for_replicator_maintenance_state(
        &coordination_store,
        ExternalMaintenanceReplicatorState::Running,
    )
    .await;

    assert!(!pool_refresh_failure_armed_for_tests());

    destination
        .write_events(
            (8..16)
                .map(|idx| {
                    Event::Insert(InsertEvent {
                        commit_lsn: PgLsn::from(1_047_000_u64 + idx as u64),
                        tx_ordinal: 0,
                        replicated_table_schema: replicated_table_schema.clone(),
                        table_row: TableRow::new(vec![
                            Cell::I32(idx + 1),
                            Cell::String(format!("after-{}", idx + 1)),
                        ]),
                    })
                })
                .collect(),
        )
        .await
        .unwrap();

    assert_eq!(destination.streaming_connection_open_count_for_tests(), 2);
    assert_eq!(destination.copy_connection_open_count_for_tests(), 2);

    // Arm the store outage before requesting the pause so verification I/O
    // cannot consume its lifetime before the watcher sees the outage.
    watcher_store.set_load_blocked(true);
    let second_run_id = "pipe-1047-inline-flush-store-timeout";
    let second_requested_at = Utc::now();
    sqlx::query(
        "update etl.external_maintenance_state set active_run = $2, pause_request = $3, \
         operation_request = null, updated_at = now() where pipeline_id = $1",
    )
    .bind(pipeline_id)
    .bind(Json(ExternalMaintenanceRun {
        run_id: second_run_id.to_owned(),
        started_at: Some(second_requested_at),
        operations,
    }))
    .bind(Json(ExternalMaintenancePause {
        run_id: second_run_id.to_owned(),
        requested_at: Some(second_requested_at),
        expires_at: second_requested_at + TimeDelta::seconds(1),
    }))
    .execute(&coordination_pool)
    .await
    .unwrap();

    wait_for_replicator_maintenance_state(
        &coordination_store,
        ExternalMaintenanceReplicatorState::Quiesced,
    )
    .await;

    wait_for_replicator_maintenance_state(
        &coordination_store,
        ExternalMaintenanceReplicatorState::Running,
    )
    .await;
    watcher_store.set_load_blocked(false);

    assert_eq!(destination.streaming_connection_open_count_for_tests(), 3);
    assert_eq!(destination.copy_connection_open_count_for_tests(), 3);

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 16);
    assert_eq!(read_streaming_progress(&conn, &table_name), Some((1_047_015, 0)));

    watcher.abort();
    assert!(watcher.await.unwrap_err().is_cancelled());
    destination.shutdown().await.unwrap();
}

/// A mixed mutation batch should reuse one temp staging table for multiple
/// upserts.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn write_events_reuses_one_staging_table_per_atomic_batch() {
    use etl::event::{InsertEvent, UpdateEvent};

    let _test_hook_guard = acquire_ducklake_test_hook_guard().await;
    reset_ducklake_test_hooks();
    let lake = create_test_lake("write_events_reuses_one_staging_table_per_atomic_batch").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(19);
    let schema = make_schema(19, "public", "staging_reuse");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    let lsn = PgLsn::from(360u64);
    destination
        .write_events(vec![
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 0,
                replicated_table_schema: replicated_table_schema.clone(),
                table_row: TableRow::new(vec![Cell::I32(1), Cell::String("before".to_owned())]),
            }),
            Event::Update(UpdateEvent {
                commit_lsn: lsn,
                tx_ordinal: 1,
                replicated_table_schema: replicated_table_schema.clone(),
                updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("after".to_owned()),
                ])),
                old_table_row: Some(OldTableRow::Full(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("before".to_owned()),
                ]))),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 2,
                replicated_table_schema: replicated_table_schema.clone(),
                table_row: TableRow::new(vec![Cell::I32(2), Cell::String("tail".to_owned())]),
            }),
        ])
        .await
        .unwrap();

    assert_eq!(ducklake_staging_table_creations_for_tests(&table_name.id()), 1);

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 2);

    let rows = conn
        .prepare(&format!(
            "SELECT id, name FROM {} ORDER BY id",
            qualified_lake_table_name(&table_name)
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .query_map([], |row| Ok((row.get::<_, i32>(0)?, row.get::<_, String>(1)?)))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(rows, vec![(1, "after".to_owned()), (2, "tail".to_owned())]);

    reset_ducklake_test_hooks();
}

/// COPY writes replicated rows to Parquet while keeping helper markers inline.
#[tokio::test(flavor = "multi_thread")]
async fn copy_writes_table_parquet_and_inlines_applied_batch() {
    let lake = create_test_lake("copy_writes_table_parquet_and_inlines_applied_batch").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let data = lake.data_dir.clone();

    let _table_id = TableId::new(13);
    let schema = make_schema(13, "public", "audit");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("created".to_owned())])],
        )
        .await
        .unwrap();
    destination.write_table_rows_for_tests(&replicated_table_schema, Vec::new()).await.unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 1);
    assert_eq!(count_applied_batches(&conn, &table_name, "copy"), 1);
    assert_eq!(count_applied_batches(&conn, &table_name, "copy_complete"), 1);
    assert_eq!(count_table_files(&data, &table_name), 1);
    assert_eq!(count_internal_table_files(&data, "__etl_applied_table_batches"), 0);
}

/// Primitive array COPY preserves values across DuckDB vector boundaries and
/// Parquet readback.
#[tokio::test(flavor = "multi_thread")]
async fn copy_persists_primitive_arrays_across_arrow_chunks() {
    use duckdb::types::Value;
    use etl::data::ArrayCell;

    // Exceed two vectors of the pinned DuckDB build (2048 rows each).
    const ROW_COUNT: i32 = 4_105;

    let lake = create_test_lake("copy_primitive_arrays").await;
    let schema = TableSchema::new(
        TableId::new(10_621),
        TableName::new("public".to_owned(), "primitive_arrays".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("flags".to_owned(), PgType::BOOL_ARRAY, -1, 2, false),
            ColumnSchema::new("small".to_owned(), PgType::INT2_ARRAY, -1, 3, false),
            ColumnSchema::new("regular".to_owned(), PgType::INT4_ARRAY, -1, 4, false),
            ColumnSchema::new("large".to_owned(), PgType::INT8_ARRAY, -1, 5, false),
            ColumnSchema::new("oids".to_owned(), PgType::OID_ARRAY, -1, 6, false),
            ColumnSchema::new("singles".to_owned(), PgType::FLOAT4_ARRAY, -1, 7, false),
            ColumnSchema::new("doubles".to_owned(), PgType::FLOAT8_ARRAY, -1, 8, true),
        ],
    );
    let replicated = make_replicated_table_schema(&schema);
    let table = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let destination = new_unbuffered_destination(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    let rows = (0..ROW_COUNT)
        .map(|id| {
            let flags = match id % 3 {
                0 => vec![],
                1 => vec![None],
                _ => vec![Some(true), None, Some(false)],
            };
            let doubles = if id % 2 == 0 {
                Cell::Null
            } else {
                Cell::Array(ArrayCell::F64(vec![Some(f64::from(id)), None]))
            };
            TableRow::new(vec![
                Cell::I32(id),
                Cell::Array(ArrayCell::Bool(flags)),
                Cell::Array(ArrayCell::I16(vec![Some(i16::MIN), Some(i16::MAX)])),
                Cell::Array(ArrayCell::I32(vec![Some(i32::MIN), Some(id), Some(i32::MAX)])),
                Cell::Array(ArrayCell::I64(vec![Some(i64::MIN), Some(i64::MAX)])),
                Cell::Array(ArrayCell::U32(vec![Some(0), None, Some(u32::MAX)])),
                Cell::Array(ArrayCell::F32(vec![Some(1.5), None, Some(-0.5)])),
                doubles,
            ])
        })
        .collect();

    destination.write_table_rows_for_tests(&replicated, rows).await.unwrap();
    destination.shutdown().await.unwrap();

    let conn =
        open_lake_conn_when_tables_visible(&lake.catalog_url, &lake.data_url, &[&table]).await;
    let target = qualified_lake_table_name(&table);
    let mut statement = conn
        .prepare(&format!(
            "select id, flags, small, regular, large, oids, singles, doubles, typeof(oids) from \
             {target} order by id"
        ))
        .unwrap();
    let mut rows = statement.query([]).unwrap();

    assert!(count_table_files(&lake.data_dir, &table) > 0);
    for id in 0..ROW_COUNT {
        let row = rows.next().unwrap().unwrap();
        let flags = match id % 3 {
            0 => vec![],
            1 => vec![Value::Null],
            _ => vec![Value::Boolean(true), Value::Null, Value::Boolean(false)],
        };
        let doubles = if id % 2 == 0 {
            Value::Null
        } else {
            Value::List(vec![Value::Double(f64::from(id)), Value::Null])
        };
        let expected = [
            Value::Int(id),
            Value::List(flags),
            Value::List(vec![Value::SmallInt(i16::MIN), Value::SmallInt(i16::MAX)]),
            Value::List(vec![Value::Int(i32::MIN), Value::Int(id), Value::Int(i32::MAX)]),
            Value::List(vec![Value::BigInt(i64::MIN), Value::BigInt(i64::MAX)]),
            Value::List(vec![Value::UBigInt(0), Value::Null, Value::UBigInt(u64::from(u32::MAX))]),
            Value::List(vec![Value::Float(1.5), Value::Null, Value::Float(-0.5)]),
            doubles,
        ];
        for (column, expected) in expected.into_iter().enumerate() {
            assert_eq!(row.get::<_, Value>(column).unwrap(), expected, "row {id}, column {column}");
        }
        assert_eq!(row.get::<_, String>(8).unwrap(), "UBIGINT[]");
    }
    assert!(rows.next().unwrap().is_none());
}

/// Mixed table batches remain correct when multiple tables are written
/// concurrently in one flush, without creating progress Parquet files.
#[tokio::test(flavor = "multi_thread")]
async fn write_events_mixed_multi_table_batches() {
    use etl::{
        event::{DeleteEvent, InsertEvent, UpdateEvent},
        schema::PgLsn,
    };
    let lake = create_test_lake("write_events_mixed_multi_table_batches").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();
    let data = lake.data_dir.clone();

    let _table_id_a = TableId::new(10);
    let _table_id_b = TableId::new(11);
    let schema_a = make_schema(10, "public", "alpha_events");
    let schema_b = make_schema(11, "public", "beta_events");
    let replicated_table_schema_a = make_replicated_table_schema(&schema_a);
    let replicated_table_schema_b = make_replicated_table_schema(&schema_b);
    let table_name_a = table_name_to_ducklake_table_name(&schema_a.name).unwrap();
    let table_name_b = table_name_to_ducklake_table_name(&schema_b.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema_a).await.unwrap();
    store.store_table_schema(schema_b).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        4,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    let lsn = PgLsn::from(400u64);
    destination
        .write_events(vec![
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 0,
                replicated_table_schema: replicated_table_schema_a.clone(),
                table_row: TableRow::new(vec![Cell::I32(1), Cell::String("a-one".to_owned())]),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 1,
                replicated_table_schema: replicated_table_schema_b.clone(),
                table_row: TableRow::new(vec![Cell::I32(1), Cell::String("b-one".to_owned())]),
            }),
            Event::Update(UpdateEvent {
                commit_lsn: lsn,
                tx_ordinal: 2,
                replicated_table_schema: replicated_table_schema_a.clone(),
                updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("a-one-updated".to_owned()),
                ])),
                old_table_row: Some(OldTableRow::Full(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("a-one".to_owned()),
                ]))),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 3,
                replicated_table_schema: replicated_table_schema_b.clone(),
                table_row: TableRow::new(vec![Cell::I32(2), Cell::String("b-two".to_owned())]),
            }),
            Event::Delete(DeleteEvent {
                commit_lsn: lsn,
                tx_ordinal: 4,
                replicated_table_schema: replicated_table_schema_b.clone(),
                old_table_row: Some(OldTableRow::Full(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("b-one".to_owned()),
                ]))),
            }),
        ])
        .await
        .unwrap();

    destination.shutdown().await.unwrap();
    drop(destination);
    checkpoint_lake(&catalog_url, &data_url);

    let conn = open_lake_conn_when_tables_visible(
        &catalog_url,
        &data_url,
        &[&table_name_a, &table_name_b],
    )
    .await;
    assert_eq!(count_rows(&conn, &table_name_a), 1);
    assert_eq!(count_rows(&conn, &table_name_b), 1);
    assert_eq!(count_applied_batches(&conn, &table_name_a, "mutation"), 0);
    assert_eq!(count_applied_batches(&conn, &table_name_b, "mutation"), 0);
    assert_eq!(count_streaming_progress_rows(&conn, &table_name_a), 1);
    assert_eq!(count_streaming_progress_rows(&conn, &table_name_b), 1);
    assert_eq!(count_internal_table_files(&data, "__etl_streaming_progress"), 0);

    let name_a: String = conn
        .query_row(
            &format!("SELECT name FROM {} WHERE id = 1", qualified_lake_table_name(&table_name_a)),
            [],
            |r| r.get(0),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    let name_b: String = conn
        .query_row(
            &format!("SELECT name FROM {} WHERE id = 2", qualified_lake_table_name(&table_name_b)),
            [],
            |r| r.get(0),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();

    assert_eq!(name_a, "a-one-updated");
    assert_eq!(name_b, "b-two");
}

/// A post-commit retry should replay a truncate batch without resurrecting
/// pre-truncate rows.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn write_events_truncate_retry_after_post_commit_failure_is_idempotent() {
    use etl::{
        event::{InsertEvent, TruncateEvent},
        schema::PgLsn,
    };

    let _test_hook_guard = acquire_ducklake_test_hook_guard().await;
    reset_ducklake_test_hooks();
    let lake =
        create_test_lake("write_events_truncate_retry_after_post_commit_failure_is_idempotent")
            .await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(16);
    let schema = make_schema(16, "public", "truncate_retries");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![
                TableRow::new(vec![Cell::I32(1), Cell::String("before-1".to_owned())]),
                TableRow::new(vec![Cell::I32(2), Cell::String("before-2".to_owned())]),
            ],
        )
        .await
        .unwrap();

    arm_fail_after_atomic_batch_commit_once_for_tests(&table_name.id());

    let lsn = PgLsn::from(800u64);
    destination
        .write_events(vec![
            Event::Truncate(TruncateEvent {
                commit_lsn: lsn,
                tx_ordinal: 0,
                options: 0,
                truncated_tables: vec![replicated_table_schema.clone()],
            }),
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 1,
                replicated_table_schema: replicated_table_schema.clone(),
                table_row: TableRow::new(vec![
                    Cell::I32(3),
                    Cell::String("after-truncate".to_owned()),
                ]),
            }),
        ])
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 1);
    assert_eq!(count_applied_batches(&conn, &table_name, "truncate"), 0);
    assert_eq!(count_applied_batches(&conn, &table_name, "mutation"), 0);
    assert_eq!(count_streaming_progress_rows(&conn, &table_name), 2);
    assert_eq!(read_streaming_progress(&conn, &table_name), Some((800, 1)));

    let name: String = conn
        .query_row(
            &format!("SELECT name FROM {} WHERE id = 3", qualified_lake_table_name(&table_name)),
            [],
            |r| r.get(0),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(name, "after-truncate");

    reset_ducklake_test_hooks();
}

/// A post-commit retry should detect the streaming progress row and avoid
/// double-applying rows.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn write_events_retry_after_post_commit_failure_is_idempotent() {
    use etl::{
        event::{DeleteEvent, InsertEvent, UpdateEvent},
        schema::PgLsn,
    };

    let _test_hook_guard = acquire_ducklake_test_hook_guard().await;
    reset_ducklake_test_hooks();
    let lake = create_test_lake("write_events_retry_after_post_commit_failure_is_idempotent").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(12);
    let schema = make_schema(12, "public", "payments");
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    arm_fail_after_atomic_batch_commit_once_for_tests(&table_name.id());

    let lsn = PgLsn::from(500u64);
    destination
        .write_events(vec![
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 0,
                replicated_table_schema: replicated_table_schema.clone(),
                table_row: TableRow::new(vec![Cell::I32(1), Cell::String("queued".to_owned())]),
            }),
            Event::Update(UpdateEvent {
                commit_lsn: lsn,
                tx_ordinal: 1,
                replicated_table_schema: replicated_table_schema.clone(),
                updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("posted".to_owned()),
                ])),
                old_table_row: Some(OldTableRow::Full(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("queued".to_owned()),
                ]))),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 2,
                replicated_table_schema: replicated_table_schema.clone(),
                table_row: TableRow::new(vec![Cell::I32(2), Cell::String("tmp".to_owned())]),
            }),
            Event::Delete(DeleteEvent {
                commit_lsn: lsn,
                tx_ordinal: 3,
                replicated_table_schema: replicated_table_schema.clone(),
                old_table_row: Some(OldTableRow::Full(TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("tmp".to_owned()),
                ]))),
            }),
        ])
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), 1);
    assert_eq!(count_applied_batches(&conn, &table_name, "mutation"), 0);
    assert_eq!(count_streaming_progress_rows(&conn, &table_name), 1);
    assert_eq!(read_streaming_progress(&conn, &table_name), Some((500, 3)));

    let name: String = conn
        .query_row(
            &format!("SELECT name FROM {} WHERE id = 1", qualified_lake_table_name(&table_name)),
            [],
            |r| r.get(0),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(name, "posted");

    reset_ducklake_test_hooks();
}

/// Concurrent async callers should serialize cleanly behind one DuckDB slot.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_writes_with_single_slot_complete() {
    let lake = create_test_lake("concurrent_writes_single_slot").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id_a = TableId::new(6);
    let _table_id_b = TableId::new(7);
    let schema_a = make_schema(6, "public", "alpha");
    let schema_b = make_schema(7, "public", "beta");
    let replicated_table_schema_a = make_replicated_table_schema(&schema_a);
    let replicated_table_schema_b = make_replicated_table_schema(&schema_b);
    let table_name_a = table_name_to_ducklake_table_name(&schema_a.name).unwrap();
    let table_name_b = table_name_to_ducklake_table_name(&schema_b.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema_a).await.unwrap();
    store.store_table_schema(schema_b).await.unwrap();

    let destination = Arc::new(
        new_unbuffered_destination(
            catalog_url.clone(),
            data_url.clone(),
            1,
            None,
            None,
            None,
            None,
            store,
        )
        .await
        .unwrap(),
    );

    let rows_a: Vec<TableRow> = (0..50)
        .map(|i| TableRow::new(vec![Cell::I32(i), Cell::String(format!("alpha-{i}"))]))
        .collect();
    let rows_b: Vec<TableRow> = (0..50)
        .map(|i| TableRow::new(vec![Cell::I32(i), Cell::String(format!("beta-{i}"))]))
        .collect();

    let task_a = {
        let destination = Arc::clone(&destination);
        let replicated_table_schema_a = replicated_table_schema_a.clone();
        tokio::spawn(async move {
            destination.write_table_rows_for_tests(&replicated_table_schema_a, rows_a).await
        })
    };
    let task_b = {
        let destination = Arc::clone(&destination);
        let replicated_table_schema_b = replicated_table_schema_b.clone();
        tokio::spawn(async move {
            destination.write_table_rows_for_tests(&replicated_table_schema_b, rows_b).await
        })
    };

    wait_for_concurrent_destination_tasks(vec![task_a, task_b]).await;

    let conn = open_lake_conn_when_tables_visible(
        &catalog_url,
        &data_url,
        &[&table_name_a, &table_name_b],
    )
    .await;
    assert_eq!(count_rows(&conn, &table_name_a), 50);
    assert_eq!(count_rows(&conn, &table_name_b), 50);
}

/// Concurrent first writes with the production default pool size should not
/// expose DuckLake catalog transaction conflicts.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_first_writes_with_default_pool_complete() {
    let lake = create_test_lake("concurrent_first_writes_default_pool").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schemas = (0..8)
        .map(|index| make_schema(100 + index, "public", &format!("table_{index}")))
        .collect::<Vec<_>>();
    let replicated_table_schemas =
        schemas.iter().map(make_replicated_table_schema).collect::<Vec<_>>();
    let table_names = schemas
        .iter()
        .map(|schema| table_name_to_ducklake_table_name(&schema.name).unwrap())
        .collect::<Vec<_>>();

    let store = MemoryStore::new();
    for schema in schemas {
        store.store_table_schema(schema).await.unwrap();
    }

    let destination = Arc::new(
        new_unbuffered_destination(
            catalog_url.clone(),
            data_url.clone(),
            4,
            None,
            None,
            None,
            None,
            store,
        )
        .await
        .unwrap(),
    );

    let mut tasks = Vec::new();
    for (index, replicated_table_schema) in replicated_table_schemas.into_iter().enumerate() {
        let destination = Arc::clone(&destination);
        tasks.push(tokio::spawn(async move {
            let rows = (0..25)
                .map(|id| {
                    TableRow::new(vec![
                        Cell::I32(id),
                        Cell::String(format!("table-{index}-row-{id}")),
                    ])
                })
                .collect::<Vec<_>>();

            destination.write_table_rows_for_tests(&replicated_table_schema, rows).await
        }));
    }

    wait_for_concurrent_destination_tasks(tasks).await;

    let visible_table_names = table_names.iter().collect::<Vec<_>>();
    let conn =
        open_lake_conn_when_tables_visible(&catalog_url, &data_url, &visible_table_names).await;

    for table_name in table_names {
        assert_eq!(count_rows(&conn, &table_name), 25);
    }
}

/// Concurrent table truncations with the production default pool size should
/// not expose DuckLake catalog transaction conflicts.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_truncates_with_default_pool_complete() {
    let lake = create_test_lake("concurrent_truncates_default_pool").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let schemas = (0..8)
        .map(|index| make_schema(200 + index, "public", &format!("truncate_table_{index}")))
        .collect::<Vec<_>>();
    let replicated_table_schemas =
        schemas.iter().map(make_replicated_table_schema).collect::<Vec<_>>();
    let table_names = schemas
        .iter()
        .map(|schema| table_name_to_ducklake_table_name(&schema.name).unwrap())
        .collect::<Vec<_>>();

    let store = MemoryStore::new();
    for schema in schemas {
        store.store_table_schema(schema).await.unwrap();
    }

    let destination = Arc::new(
        new_unbuffered_destination(
            catalog_url.clone(),
            data_url.clone(),
            4,
            None,
            None,
            None,
            None,
            store,
        )
        .await
        .unwrap(),
    );

    for (index, replicated_table_schema) in replicated_table_schemas.iter().enumerate() {
        let row_id = i32::try_from(index).unwrap();
        destination
            .write_table_rows_for_tests(
                replicated_table_schema,
                vec![TableRow::new(vec![
                    Cell::I32(row_id),
                    Cell::String(format!("truncate-table-{index}")),
                ])],
            )
            .await
            .unwrap();
    }

    let visible_table_names = table_names.iter().collect::<Vec<_>>();
    let conn =
        open_lake_conn_when_tables_visible(&catalog_url, &data_url, &visible_table_names).await;
    drop(conn);

    let mut tasks = Vec::new();
    for replicated_table_schema in replicated_table_schemas {
        let destination = Arc::clone(&destination);
        tasks.push(tokio::spawn(async move {
            destination.truncate_table(&replicated_table_schema).await
        }));
    }

    wait_for_concurrent_destination_tasks(tasks).await;
}

/// Verifies that common Postgres types survive the write → read cycle.
#[tokio::test(flavor = "multi_thread")]
async fn type_mapping_round_trip() {
    let lake = create_test_lake("type_mapping").await;
    let catalog_url = lake.catalog_url.clone();
    let data_url = lake.data_url.clone();

    let _table_id = TableId::new(5);
    let schema = make_rich_schema(5);
    let replicated_table_schema = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();
    destination
        .write_table_rows_for_tests(
            &replicated_table_schema,
            vec![TableRow::new(vec![
                Cell::I32(42),
                Cell::String("hello".to_owned()),
                Cell::F64(PI),
                Cell::Bool(true),
                Cell::Date(Date::Value(NaiveDate::from_ymd_opt(2024, 6, 15).unwrap())),
            ])],
        )
        .await
        .unwrap();

    let conn = open_lake_conn_when_tables_visible(&catalog_url, &data_url, &[&table_name]).await;
    let row: (i32, String, f64, bool, String) = conn
        .query_row(
            &format!(
                "SELECT id, label, score, active, CAST(birthday AS VARCHAR) FROM {}",
                qualified_lake_table_name(&table_name)
            ),
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
        .map_err(RedactedDuckDbError::from)
        .unwrap();

    assert_eq!(row.0, 42);
    assert_eq!(row.1, "hello");
    assert!((row.2 - PI).abs() < 1e-9);
    assert!(row.3);
    assert_eq!(row.4, "2024-06-15");
}

/// Keeps credentials out of verification panics while preserving the DuckDB
/// error.
#[test]
fn verification_query_errors_redact_credentials() {
    let conn = Connection::open_in_memory().unwrap();
    conn.execute_batch("attach ':memory:' as lake").unwrap();
    let table_name = DuckLakeTableName::new("main", "password='placeholder-password'");
    let sql = format!("SELECT COUNT(*) FROM {}", qualified_lake_table_name(&table_name));
    let error = conn.query_row(&sql, [], |row| row.get::<_, i64>(0)).unwrap_err();
    assert!(error.to_string().contains("placeholder-password"));

    let panic =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| count_rows(&conn, &table_name)))
            .unwrap_err();

    let message = panic.downcast_ref::<String>().unwrap();
    assert!(!message.contains("placeholder-password"));
    assert!(message.contains("[redacted]"));
    assert!(message.contains("Catalog Error"));
}

/// One value stored and deleted by [`assert_full_identity_deletes_match`].
type DeleteCase = (&'static str, PgType, i32, Cell);

/// Stores every case on three write paths and deletes each row by its full
/// image, returning the cases whose rows survived as `(path, case)`.
///
/// The table has one nullable column per case. Each row sets its own case's
/// column and leaves the rest NULL, so every delete also matches NULL columns.
/// Rows are written by copy, by streaming then flushing to Parquet, and by
/// streaming inline. Write paths are chosen per batch, so callers group cases
/// that share a path.
async fn surviving_full_identity_deletes(
    catalog_url: &Url,
    data_url: &Url,
    table_id: u32,
    table: &str,
    cases: &[DeleteCase],
) -> Vec<(&'static str, &'static str)> {
    use etl::event::InsertEvent;

    const PATHS: [&str; 3] = ["copied", "flushed", "inlined"];

    let mut columns = vec![ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false)];
    for (index, (case, pg_type, typmod, _)) in cases.iter().enumerate() {
        let ordinal = i32::try_from(index).unwrap() + 2;
        columns.push(ColumnSchema::new(
            (*case).to_owned(),
            pg_type.clone(),
            *typmod,
            ordinal,
            true,
        ));
    }
    let schema = TableSchema::new(
        TableId::new(table_id),
        TableName::new("public".to_owned(), table.to_owned()),
        columns,
    );
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let replicated = ReplicatedTableSchema::from_masks(
        Arc::new(schema.clone()),
        ReplicationMask::all(&schema),
        IdentityMask::from_bytes(vec![1; cases.len() + 1]),
    );
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let destination = new_unbuffered_destination(
        catalog_url.clone(),
        data_url.clone(),
        1,
        None,
        None,
        None,
        None,
        store,
    )
    .await
    .unwrap();

    let row = |path: usize, case: usize| {
        let mut values = vec![Cell::Null; cases.len() + 1];
        values[0] = Cell::I32(i32::try_from(path * 1_000 + case).unwrap());
        values[case + 1] = cases[case].3.clone();
        TableRow::new(values)
    };
    let inserts = |path: usize, commit_lsn: u64| {
        (0..cases.len())
            .map(|case| {
                Event::Insert(InsertEvent {
                    commit_lsn: PgLsn::from(commit_lsn),
                    tx_ordinal: u64::try_from(case).unwrap(),
                    replicated_table_schema: replicated.clone(),
                    table_row: row(path, case),
                })
            })
            .collect::<Vec<_>>()
    };

    let copied = (0..cases.len()).map(|case| row(0, case)).collect();
    destination.write_table_rows_for_tests(&replicated, copied).await.unwrap();
    destination.write_events(inserts(1, 100)).await.unwrap();
    let conn = open_lake_conn_when_tables_visible(catalog_url, data_url, &[&table_name]).await;
    assert_eq!(flush_inlined_rows(&conn, &table_name), i64::try_from(cases.len()).unwrap());
    drop(conn);
    destination.write_events(inserts(2, 200)).await.unwrap();

    let conn = open_lake_conn_when_tables_visible(catalog_url, data_url, &[&table_name]).await;
    assert_eq!(count_rows(&conn, &table_name), i64::try_from(PATHS.len() * cases.len()).unwrap());
    drop(conn);

    let deletes = (0..PATHS.len())
        .flat_map(|path| (0..cases.len()).map(move |case| (path, case)))
        .enumerate()
        .map(|(ordinal, (path, case))| {
            Event::Delete(DeleteEvent {
                commit_lsn: PgLsn::from(300u64),
                tx_ordinal: u64::try_from(ordinal).unwrap(),
                replicated_table_schema: replicated.clone(),
                old_table_row: Some(OldTableRow::Full(row(path, case))),
            })
        })
        .collect();
    destination.write_events(deletes).await.unwrap();

    let conn = open_lake_conn_when_tables_visible(catalog_url, data_url, &[&table_name]).await;
    let mut statement = conn
        .prepare(&format!("SELECT id FROM {} ORDER BY id", qualified_lake_table_name(&table_name)))
        .unwrap();
    let surviving_ids: Vec<i32> =
        statement.query_map([], |r| r.get(0)).unwrap().map(Result::unwrap).collect();
    destination.shutdown().await.unwrap();

    surviving_ids
        .into_iter()
        .map(|id| {
            let id = usize::try_from(id).unwrap();
            (PATHS[id / 1_000], cases[id % 1_000].0)
        })
        .collect()
}

/// Returns the Postgres `numeric(precision, scale)` type modifier.
fn numeric_typmod(precision: i32, scale: i32) -> i32 {
    ((precision << 16) | scale) + 4
}

fn numeric_schema(modifier: i32, snapshot: u64) -> TableSchema {
    TableSchema::with_snapshot_id(
        TableId::new(42),
        TableName::new("public".to_owned(), "payments".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("note".to_owned(), PgType::TEXT, -1, 2, true),
            ColumnSchema::new("amount".to_owned(), PgType::NUMERIC, modifier, 3, true),
        ],
        test_snapshot_id(snapshot, snapshot),
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn numeric_nan_in_decimal_reports_column_on_copy_and_streaming() {
    use etl::{
        data::PgNumeric,
        event::{InsertEvent, UpdateEvent},
    };

    let lake = create_test_lake("numeric_nan_decimal").await;
    let schema = numeric_schema(numeric_typmod(10, 2), 1);
    let table = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let replicated = make_replicated_table_schema(&schema);
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let row = || TableRow::new(vec![Cell::I32(1), Cell::Null, Cell::Numeric(PgNumeric::NaN)]);
    let buffered = DuckLakeDestination::builder(
        lake.catalog_url.clone(),
        lake.data_url.clone(),
        NonZeroU16::MIN,
        store.clone(),
    )
    .copy_buffer(DuckLakeCopyBufferConfig { enabled: true, ..Default::default() })
    .build()
    .await
    .unwrap();
    let buffered_error =
        buffered.write_table_rows_for_tests(&replicated, vec![row()]).await.unwrap_err();
    buffered.shutdown().await.unwrap();
    drop(buffered);

    let destination =
        new_unbuffered_test_destination(&lake.catalog_url, &lake.data_url, store).await;
    let copy_error =
        destination.write_table_rows_for_tests(&replicated, vec![row()]).await.unwrap_err();
    let streaming_error = destination
        .write_events(vec![Event::Insert(InsertEvent {
            commit_lsn: PgLsn::from(2_u64),
            tx_ordinal: 0,
            replicated_table_schema: replicated.clone(),
            table_row: row(),
        })])
        .await
        .unwrap_err();
    // The unchanged TOAST column is absent from the new row image.
    let update_error = destination
        .write_events(vec![Event::Update(UpdateEvent {
            commit_lsn: PgLsn::from(2_u64),
            tx_ordinal: 0,
            replicated_table_schema: replicated,
            old_table_row: None,
            updated_table_row: UpdatedTableRow::Partial(PartialTableRow::new(
                3,
                TableRow::new(vec![Cell::I32(1), Cell::Numeric(PgNumeric::NaN)]),
                vec![1],
            )),
        })])
        .await
        .unwrap_err();
    destination.shutdown().await.unwrap();

    for error in [buffered_error, copy_error, streaming_error, update_error] {
        assert_eq!(error.kind(), ErrorKind::UnsupportedValueInDestination);
        assert_eq!(error.retryability(), Retryability::Permanent);
        let detail = error.detail().unwrap();
        assert!(detail.contains("received NaN"));
        assert!(detail.contains("payments"));
        assert!(detail.contains("amount"));
        assert!(detail.contains("DECIMAL(10,2)"));
        assert!(detail.contains("initial sync"));
    }
    let conn =
        open_lake_conn_when_tables_visible(&lake.catalog_url, &lake.data_url, &[&table]).await;
    assert_eq!(count_rows(&conn, &table), 0);
    assert_eq!(count_applied_batches(&conn, &table, "copy"), 0);
    assert_eq!(read_streaming_progress(&conn, &table), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn numeric_infinities_fail_in_decimal_after_relaxing_source_precision() {
    use etl::{
        data::PgNumeric,
        event::{InsertEvent, RelationEvent},
    };

    let lake = create_test_lake("numeric_infinities").await;
    let original = numeric_schema(numeric_typmod(10, 2), 1);
    let relaxed = numeric_schema(-1, 2);
    let store = MemoryStore::new();
    store.store_table_schema(original.clone()).await.unwrap();
    store.store_table_schema(relaxed.clone()).await.unwrap();
    let destination =
        new_unbuffered_test_destination(&lake.catalog_url, &lake.data_url, store).await;
    let row = |id, value| TableRow::new(vec![Cell::I32(id), Cell::Null, Cell::Numeric(value)]);

    destination
        .write_table_rows_for_tests(
            &make_replicated_table_schema(&original),
            vec![row(1, "1.25".parse().unwrap())],
        )
        .await
        .unwrap();

    // Postgres now accepts infinities, but DuckLake still has DECIMAL(10,2).
    let replicated = make_replicated_table_schema(&relaxed);
    destination
        .write_events(vec![Event::Relation(RelationEvent {
            replicated_table_schema: replicated.clone(),
        })])
        .await
        .unwrap();

    for value in [PgNumeric::PositiveInfinity, PgNumeric::NegativeInfinity] {
        let expected = format!("received {value}");
        let error = destination
            .write_events(vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(3_u64),
                tx_ordinal: 0,
                replicated_table_schema: replicated.clone(),
                table_row: row(2, value),
            })])
            .await
            .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::UnsupportedValueInDestination);
        assert_eq!(error.retryability(), Retryability::Permanent);
        let detail = error.detail().unwrap();
        assert!(detail.contains(&expected));
        assert!(detail.contains("DECIMAL(10,2)"));
    }

    destination.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn numeric_nan_survives_tightening_source_precision_on_varchar() {
    use etl::{
        data::PgNumeric,
        event::{InsertEvent, RelationEvent},
    };

    let lake = create_test_lake("numeric_nan_varchar").await;
    let original = numeric_schema(-1, 1);
    let constrained = numeric_schema(numeric_typmod(10, 2), 2);
    let table = table_name_to_ducklake_table_name(&original.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(original.clone()).await.unwrap();
    store.store_table_schema(constrained.clone()).await.unwrap();
    let destination =
        new_unbuffered_test_destination(&lake.catalog_url, &lake.data_url, store).await;
    let row = |id| TableRow::new(vec![Cell::I32(id), Cell::Null, Cell::Numeric(PgNumeric::NaN)]);
    destination
        .write_table_rows_for_tests(&make_replicated_table_schema(&original), vec![row(1)])
        .await
        .unwrap();

    // DuckLake leaves the physical column unchanged on source type changes.
    let replicated = make_replicated_table_schema(&constrained);
    destination
        .write_events(vec![
            Event::Relation(RelationEvent { replicated_table_schema: replicated.clone() }),
            Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(3_u64),
                tx_ordinal: 0,
                replicated_table_schema: replicated,
                table_row: row(2),
            }),
        ])
        .await
        .unwrap();
    destination.shutdown().await.unwrap();

    let conn =
        open_lake_conn_when_tables_visible(&lake.catalog_url, &lake.data_url, &[&table]).await;
    let sql = format!(
        "select count(*) from {} where typeof(amount) = 'VARCHAR' and amount = 'NaN'",
        qualified_lake_table_name(&table)
    );
    assert_eq!(conn.query_row(&sql, [], |row| row.get::<_, i64>(0)).unwrap(), 2);
}

/// FULL-identity deletes compare every column with a SQL literal, while rows
/// are stored by Arrow (copy), the DuckDB appender (streaming), or SQL
/// literals (fallback cases such as infinities and `24:00`). DuckLake does not
/// check affected rows, so a literal that does not equal its stored value would
/// leave the row behind silently.
#[tokio::test(flavor = "multi_thread")]
async fn full_identity_delete_matches_stored_value_on_every_write_path() {
    use chrono::{DateTime, FixedOffset, NaiveDate, NaiveTime, Utc};
    use etl::data::{ArrayCell, PgNumeric, PgTime, PgTimeTz, Timestamp};

    let lake = create_test_lake("full_identity_delete_matches_stored_value").await;

    let json = |text: &str| Cell::Json(serde_json::from_str(text).unwrap());
    let numeric = |text: &str| Cell::Numeric(text.parse::<PgNumeric>().unwrap());
    let date = |year, month, day| NaiveDate::from_ymd_opt(year, month, day).unwrap();
    let time = |hour, minute, second, micros| {
        NaiveTime::from_hms_micro_opt(hour, minute, second, micros).unwrap()
    };
    let timestamp = |year, micros| {
        Cell::Timestamp(Timestamp::Value(date(year, 2, 1).and_time(time(12, 34, 56, micros))))
    };
    let timestamptz = |year, micros| {
        let naive = date(year, 2, 1).and_time(time(12, 34, 56, micros));
        Cell::TimestampTz(Timestamp::Value(DateTime::<Utc>::from_naive_utc_and_offset(naive, Utc)))
    };
    let timetz = |offset_secs| {
        Cell::TimeTz(PgTimeTz::new(
            time(1, 2, 3, 456_789),
            FixedOffset::east_opt(offset_secs).unwrap(),
        ))
    };

    // Copied through Arrow and streamed through the DuckDB appender.
    let arrow_cases: Vec<DeleteCase> = vec![
        ("f4_tenth", PgType::FLOAT4, -1, Cell::F32(0.1)),
        ("f4_tiny", PgType::FLOAT4, -1, Cell::F32(1e-30)),
        ("f4_nan", PgType::FLOAT4, -1, Cell::F32(f32::NAN)),
        ("f4_negative_zero", PgType::FLOAT4, -1, Cell::F32(-0.0)),
        ("f4_max", PgType::FLOAT4, -1, Cell::F32(f32::MAX)),
        ("f8_17_digits", PgType::FLOAT8, -1, Cell::F64(123456.78901234567)),
        ("f8_tiny", PgType::FLOAT8, -1, Cell::F64(1e-30)),
        ("f8_sum", PgType::FLOAT8, -1, Cell::F64(0.1 + 0.2)),
        ("f8_nan", PgType::FLOAT8, -1, Cell::F64(f64::NAN)),
        ("f8_negative_zero", PgType::FLOAT8, -1, Cell::F64(-0.0)),
        ("f8_max", PgType::FLOAT8, -1, Cell::F64(f64::MAX)),
        ("f8_subnormal", PgType::FLOAT8, -1, Cell::F64(5e-324)),
        ("f8_small", PgType::FLOAT8, -1, Cell::F64(1.2345e-25)),
        ("numeric_nan", PgType::NUMERIC, -1, numeric("NaN")),
        ("numeric_infinity", PgType::NUMERIC, -1, numeric("Infinity")),
        ("numeric_negative_infinity", PgType::NUMERIC, -1, numeric("-Infinity")),
        ("wide_numeric_nan", PgType::NUMERIC, numeric_typmod(39, 2), numeric("NaN")),
        ("numeric_10_2", PgType::NUMERIC, numeric_typmod(10, 2), numeric("1.10")),
        ("numeric_10_2_min", PgType::NUMERIC, numeric_typmod(10, 2), numeric("-99999999.99")),
        ("numeric_5_5", PgType::NUMERIC, numeric_typmod(5, 5), numeric("0.12345")),
        (
            "numeric_38_0",
            PgType::NUMERIC,
            numeric_typmod(38, 0),
            numeric("99999999999999999999999999999999999999"),
        ),
        ("numeric_unconstrained", PgType::NUMERIC, -1, numeric("1.100")),
        ("date_bc", PgType::DATE, -1, Cell::Date(Date::Value(date(-43, 2, 1)))),
        ("date_far_future", PgType::DATE, -1, Cell::Date(Date::Value(date(12023, 2, 1)))),
        ("timestamp_micros", PgType::TIMESTAMP, -1, timestamp(2026, 123_456)),
        ("timestamp_bc", PgType::TIMESTAMP, -1, timestamp(-43, 1)),
        ("timestamp_far_future", PgType::TIMESTAMP, -1, timestamp(12023, 999_999)),
        ("timestamptz_micros", PgType::TIMESTAMPTZ, -1, timestamptz(2026, 123_456)),
        ("timestamptz_bc", PgType::TIMESTAMPTZ, -1, timestamptz(-43, 1)),
        ("timestamptz_far_future", PgType::TIMESTAMPTZ, -1, timestamptz(12023, 999_999)),
        ("time_micros", PgType::TIME, -1, Cell::Time(PgTime::Value(time(23, 59, 59, 999_999)))),
        ("timetz_east", PgType::TIMETZ, -1, timetz(5 * 3600 + 1800)),
        ("timetz_west", PgType::TIMETZ, -1, timetz(-8 * 3600)),
        ("text_escapes", PgType::TEXT, -1, Cell::String("a\\b'c\n\t".to_owned())),
        ("bytea", PgType::BYTEA, -1, Cell::Bytes(vec![0, 1, 255, b'\\', b'\''])),
    ];
    // JSON columns rule out Arrow, so copy and streaming both use the appender.
    let json_cases: Vec<DeleteCase> = vec![
        ("json_exponent", PgType::JSONB, -1, json(r#"{"a":1e-7}"#)),
        ("json_float", PgType::JSONB, -1, json(r#"{"a":1.0}"#)),
        ("json_control", PgType::JSONB, -1, json(r#"{"s":"\u001f"}"#)),
        ("json_big_integer", PgType::JSONB, -1, json(r#"{"n":12345678901234567890123}"#)),
        ("json_key_order", PgType::JSONB, -1, json(r#"{"b":1,"a":2}"#)),
        ("json_unicode", PgType::JSONB, -1, json(r#"{"s":"é😀"}"#)),
    ];
    let float8_array_case = (
        "float8_array",
        PgType::FLOAT8_ARRAY,
        -1,
        Cell::Array(ArrayCell::F64(vec![Some(f64::NAN), None, Some(-0.0), Some(1e-30)])),
    );

    // Infinities and 24:00 force SQL literals for the entire COPY batch.
    let sql_literal_cases: Vec<DeleteCase> = vec![
        ("date_infinity", PgType::DATE, -1, Cell::Date(Date::PosInfinity)),
        ("timestamp_infinity", PgType::TIMESTAMP, -1, Cell::Timestamp(Timestamp::PosInfinity)),
        (
            "timestamptz_negative_infinity",
            PgType::TIMESTAMPTZ,
            -1,
            Cell::TimestampTz(Timestamp::NegInfinity),
        ),
        ("time_end_of_day", PgType::TIME, -1, Cell::Time(PgTime::EndOfDay)),
        float8_array_case.clone(),
    ];
    // COPY uses Arrow for this group, while the CDC inserts use SQL literals.
    let arrow_array_cases = [float8_array_case];

    let mut surviving = Vec::new();
    for (table_id, table, cases) in [
        (900, "full_identity_arrow", arrow_cases.as_slice()),
        (901, "full_identity_json", json_cases.as_slice()),
        (902, "full_identity_sql_literal", sql_literal_cases.as_slice()),
        (903, "full_identity_arrow_array", &arrow_array_cases),
    ] {
        let table_survivors = surviving_full_identity_deletes(
            &lake.catalog_url,
            &lake.data_url,
            table_id,
            table,
            cases,
        )
        .await;
        surviving.extend(table_survivors.into_iter().map(|(path, case)| (table, path, case)));
    }

    assert!(surviving.is_empty(), "deletes left rows behind (table, path, case): {surviving:?}");
}

/// Partition changes survive restart and preserve rows and historical files.
#[tokio::test(flavor = "multi_thread")]
async fn partition_layout_reconciles_without_rewriting_historical_files() {
    let lake = create_test_lake("partition_layout_reconciles").await;
    let schema = make_schema(1, "public", "events");
    let replicated = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let mut previous_files = Vec::<String>::new();
    for (index, keys) in [
        Some(vec![DuckLakePartitionColumn::new(
            "id".to_owned(),
            DuckLakePartitionTransform::Identity {},
        )]),
        Some(vec![DuckLakePartitionColumn::new(
            "id".to_owned(),
            DuckLakePartitionTransform::Bucket { count: NonZeroU32::new(8).unwrap() },
        )]),
        None,
        None,
        Some(Vec::new()),
    ]
    .into_iter()
    .enumerate()
    {
        let config = DuckLakeTablePartitioningConfig::new(
            keys.clone()
                .map(|keys| {
                    vec![DuckLakeTablePartitionConfig::new(
                        "public".to_owned(),
                        "events".to_owned(),
                        keys,
                    )]
                })
                .unwrap_or_default(),
        );
        let destination = DuckLakeDestination::builder(
            lake.catalog_url.clone(),
            lake.data_url.clone(),
            NonZeroU16::MIN,
            store.clone(),
        )
        .copy_buffer(DuckLakeCopyBufferConfig { enabled: false, ..Default::default() })
        .external_maintenance(if matches!(index, 1 | 3) {
            DuckLakeExternalMaintenanceConfig::postgres("layout-test")
        } else {
            DuckLakeExternalMaintenanceConfig::disabled()
        })
        .table_sorting(DuckLakeTableSortingConfig {
            tables: match index {
                1 => vec![DuckLakeTableSortConfig {
                    schema: "public".to_owned(),
                    table: "events".to_owned(),
                    sort_by: DuckLakeSortBy::Columns {
                        columns: vec![DuckLakeSortColumn {
                            name: "name".to_owned(),
                            direction: DuckLakeSortDirection::Desc,
                            nulls: None,
                        }],
                    },
                }],
                3 => vec![DuckLakeTableSortConfig {
                    schema: "public".to_owned(),
                    table: "events".to_owned(),
                    sort_by: DuckLakeSortBy::PrimaryKey,
                }],
                4 => vec![DuckLakeTableSortConfig {
                    schema: "public".to_owned(),
                    table: "events".to_owned(),
                    sort_by: DuckLakeSortBy::None,
                }],
                _ => vec![],
            },
        })
        .table_partitioning(config)
        .build()
        .await
        .unwrap();
        destination.startup().await.unwrap();
        // A distinct copy attempt writes an additional row without dropping the
        // existing table.
        destination
            .write_table_rows_for_tests(
                &replicated,
                vec![TableRow::new(vec![
                    Cell::I32(i32::try_from(index).unwrap()),
                    Cell::String("example".to_owned()),
                ])],
            )
            .await
            .unwrap();
        destination.shutdown().await.unwrap();
        drop(destination);
        let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
        if index == 0 {
            conn.execute_batch("alter table lake.public.events set sorted by (id)").unwrap();
        }
        assert_eq!(count_rows(&conn, &table_name), i64::try_from(index + 1).unwrap());
        let metadata = sqlx::PgPool::connect(lake.catalog_url.as_str()).await.unwrap();
        let metadata_schema: String = sqlx::query_scalar(
            "select table_schema from information_schema.tables where table_name = \
             'ducklake_partition_info'",
        )
        .fetch_one(&metadata)
        .await
        .unwrap();
        let prefix = quote_identifier(&metadata_schema);
        let active: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "select p.transform from {prefix}.ducklake_partition_column p join \
             {prefix}.ducklake_partition_info i using (partition_id, table_id) where \
             i.end_snapshot is null order by p.partition_key_index"
        )))
        .fetch_all(&metadata)
        .await
        .unwrap();
        assert_eq!(
            active,
            match index {
                0 => vec!["identity"],
                1..=3 => vec!["bucket(8)"],
                _ => vec![],
            }
        );
        let files: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "select path from {prefix}.ducklake_data_file where end_snapshot is null order by path"
        )))
        .fetch_all(&metadata)
        .await
        .unwrap();
        let sorts: Vec<(String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "select e.expression, e.sort_direction from {prefix}.ducklake_sort_expression e join \
             {prefix}.ducklake_sort_info i using(sort_id, table_id) where i.end_snapshot is null \
             order by e.sort_key_index"
        )))
        .fetch_all(&metadata)
        .await
        .unwrap();
        if index == 4 {
            assert!(sorts.is_empty());
        } else {
            assert_eq!(sorts.len(), 1);
            assert!(sorts[0].0.contains(if matches!(index, 1 | 2) { "name" } else { "id" }));
            assert_eq!(sorts[0].1, if matches!(index, 1 | 2) { "DESC" } else { "ASC" });
        }
        metadata.close().await;
        assert!(previous_files.iter().all(|path| files.contains(path)));
        assert!(!files.is_empty());
        previous_files = files;
    }
}

/// Invalid transforms fail before a write is acknowledged and remain retryable
/// after correction.
#[tokio::test(flavor = "multi_thread")]
async fn partition_layout_rejects_unreplicated_and_incompatible_columns() {
    for (column, transform) in [
        ("missing", DuckLakePartitionTransform::Identity {}),
        ("name", DuckLakePartitionTransform::Year {}),
    ] {
        let lake = create_test_lake("partition_layout_rejects_columns").await;
        let schema = make_schema(1, "public", "events");
        let replicated = make_replicated_table_schema(&schema);
        let store = MemoryStore::new();
        store.store_table_schema(schema).await.unwrap();
        let config = DuckLakeTablePartitioningConfig::new(vec![DuckLakeTablePartitionConfig::new(
            "public".to_owned(),
            "events".to_owned(),
            vec![DuckLakePartitionColumn::new(column.to_owned(), transform)],
        )]);
        let destination = DuckLakeDestination::builder(
            lake.catalog_url.clone(),
            lake.data_url.clone(),
            NonZeroU16::MIN,
            store.clone(),
        )
        .table_partitioning(config.clone())
        .build()
        .await
        .unwrap();
        let error = destination
            .write_table_rows_for_tests(
                &replicated,
                vec![TableRow::new(vec![Cell::I32(1), Cell::String("example".to_owned())])],
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigError);
        destination.shutdown().await.unwrap();
        drop(destination);
        let pending = DuckLakeDestination::builder(
            lake.catalog_url.clone(),
            lake.data_url.clone(),
            NonZeroU16::MIN,
            store.clone(),
        )
        .table_partitioning(config)
        .build()
        .await
        .unwrap();
        assert_eq!(pending.startup().await.unwrap_err().kind(), ErrorKind::ConfigError);
        pending.shutdown().await.unwrap();
        drop(pending);
        let corrected = DuckLakeDestination::builder(
            lake.catalog_url.clone(),
            lake.data_url.clone(),
            NonZeroU16::MIN,
            store,
        )
        .table_partitioning(DuckLakeTablePartitioningConfig::new(vec![
            DuckLakeTablePartitionConfig::new(
                "public".to_owned(),
                "events".to_owned(),
                vec![DuckLakePartitionColumn::new(
                    "id".to_owned(),
                    DuckLakePartitionTransform::Identity {},
                )],
            ),
        ]))
        .build()
        .await
        .unwrap();
        corrected.startup().await.unwrap();
        corrected
            .write_table_rows_for_tests(
                &replicated,
                vec![TableRow::new(vec![Cell::I32(1), Cell::String("example".to_owned())])],
            )
            .await
            .unwrap();
        corrected.shutdown().await.unwrap();
        let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
        assert_eq!(
            count_rows(&conn, &DuckLakeTableName::new("public".to_owned(), "events".to_owned())),
            1
        );
    }
}

/// Every allowlisted calendar transform executes against the bundled DuckLake
/// extension, including columns that need SQL identifier escaping.
#[tokio::test(flavor = "multi_thread")]
async fn partition_layout_applies_calendar_transforms_with_quoted_columns() {
    for pg_type in [PgType::TIMESTAMP, PgType::TIMESTAMPTZ] {
        let lake = create_test_lake("partition_layout_calendar").await;
        let column = "occurred \"at\"".to_owned();
        let schema = TableSchema::new(
            TableId::new(1),
            TableName::new("public".to_owned(), "events".to_owned()),
            vec![ColumnSchema::new(column.clone(), pg_type.clone(), -1, 1, false)],
        );
        let replicated = make_replicated_table_schema(&schema);
        let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
        let store = MemoryStore::new();
        store.store_table_schema(schema).await.unwrap();
        let keys = [
            DuckLakePartitionTransform::Year {},
            DuckLakePartitionTransform::Month {},
            DuckLakePartitionTransform::Day {},
            DuckLakePartitionTransform::Hour {},
        ]
        .into_iter()
        .map(|transform| DuckLakePartitionColumn::new(column.clone(), transform))
        .collect();
        let destination = DuckLakeDestination::builder(
            lake.catalog_url.clone(),
            lake.data_url.clone(),
            NonZeroU16::MIN,
            store,
        )
        .copy_buffer(DuckLakeCopyBufferConfig { enabled: false, ..Default::default() })
        .table_partitioning(DuckLakeTablePartitioningConfig::new(vec![
            DuckLakeTablePartitionConfig::new("public".to_owned(), "events".to_owned(), keys),
        ]))
        .build()
        .await
        .unwrap();
        let timestamp =
            NaiveDate::from_ymd_opt(2026, 11, 4).unwrap().and_hms_opt(23, 30, 0).unwrap();
        destination
            .write_table_rows_for_tests(
                &replicated,
                vec![TableRow::new(vec![if pg_type == PgType::TIMESTAMPTZ {
                    Cell::TimestampTz(etl::data::Timestamp::Value(timestamp.and_utc()))
                } else {
                    Cell::Timestamp(etl::data::Timestamp::Value(timestamp))
                }])],
            )
            .await
            .unwrap();
        destination.shutdown().await.unwrap();
        let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
        assert_eq!(count_rows(&conn, &table_name), 1);
        assert_eq!(active_partition_values(&lake.catalog_url).await, vec!["2026", "11", "4", "23"]);
    }
}

/// Calendar partitioning of timestamptz preserves CDC against files copied
/// before the layout change, including updates that move between partitions.
#[tokio::test(flavor = "multi_thread")]
async fn partition_layout_timestamptz_preserves_copied_rows_during_cdc() {
    use etl::{
        data::Timestamp,
        event::{InsertEvent, UpdateEvent},
        schema::PgLsn,
    };

    let lake = create_test_lake("partition_layout_timestamptz_cdc").await;
    let schema = TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "events".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("event_at".to_owned(), PgType::TIMESTAMPTZ, -1, 2, false),
        ],
    );
    let replicated = make_replicated_table_schema(&schema);
    let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();
    let row = |id, day| {
        let timestamp = NaiveDate::from_ymd_opt(2026, 11, day)
            .unwrap()
            .and_hms_opt(23, 30, 0)
            .unwrap()
            .and_utc();
        TableRow::new(vec![Cell::I32(id), Cell::TimestampTz(Timestamp::Value(timestamp))])
    };
    let build = || {
        DuckLakeDestination::builder(
            lake.catalog_url.clone(),
            lake.data_url.clone(),
            NonZeroU16::MIN,
            store.clone(),
        )
        .copy_buffer(DuckLakeCopyBufferConfig { enabled: false, ..Default::default() })
    };
    let original = build().build().await.unwrap();
    original
        .write_table_rows_for_tests(&replicated, vec![row(1, 4), row(2, 4), row(3, 4)])
        .await
        .unwrap();
    original.shutdown().await.unwrap();
    drop(original);

    let destination = build()
        .table_partitioning(DuckLakeTablePartitioningConfig::new(vec![
            DuckLakeTablePartitionConfig::new(
                "public".to_owned(),
                "events".to_owned(),
                vec![DuckLakePartitionColumn::new(
                    "event_at".to_owned(),
                    DuckLakePartitionTransform::Day {},
                )],
            ),
        ]))
        .build()
        .await
        .unwrap();
    destination.startup().await.unwrap();
    let lsn = PgLsn::from(100_u64);
    destination
        .write_events(vec![
            Event::Update(UpdateEvent {
                commit_lsn: lsn,
                tx_ordinal: 0,
                replicated_table_schema: replicated.clone(),
                updated_table_row: UpdatedTableRow::Full(row(1, 5)),
                old_table_row: None,
            }),
            Event::Delete(DeleteEvent {
                commit_lsn: lsn,
                tx_ordinal: 1,
                replicated_table_schema: replicated.clone(),
                old_table_row: Some(OldTableRow::Full(row(2, 4))),
            }),
            Event::Insert(InsertEvent {
                commit_lsn: lsn,
                tx_ordinal: 2,
                replicated_table_schema: replicated.clone(),
                table_row: row(4, 6),
            }),
        ])
        .await
        .unwrap();
    destination.shutdown().await.unwrap();
    drop(destination);
    let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
    let rows: Vec<(i32, String)> = conn
        .prepare(&format!(
            "select id, cast(event_at at time zone 'UTC' as varchar) from {} order by id",
            qualified_lake_table_name(&table_name)
        ))
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        rows,
        vec![
            (1, "2026-11-05 23:30:00".to_owned()),
            (3, "2026-11-04 23:30:00".to_owned()),
            (4, "2026-11-06 23:30:00".to_owned()),
        ]
    );
}

/// Stale rules preserve active partitions after renames and type changes,
/// while native errors such as dropping a partition key still propagate.
#[tokio::test(flavor = "multi_thread")]
async fn partition_layout_handles_source_schema_changes() {
    use etl::event::{InsertEvent, RelationEvent};

    for (change, recover_pending) in [
        ("rename", false),
        ("rename", true),
        ("drop", false),
        ("drop", true),
        ("retype", false),
        ("retype", true),
    ] {
        let lake = create_test_lake("partition_layout_source_changes").await;
        let old_schema = TableSchema::new(
            TableId::new(1),
            TableName::new("public".to_owned(), "events".to_owned()),
            vec![
                ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
                ColumnSchema::new("name".to_owned(), PgType::TIMESTAMP, -1, 2, true),
            ],
        );
        let mut columns = vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
        ];
        if change != "drop" {
            columns.push(ColumnSchema::new(
                if change == "rename" { "label" } else { "name" }.to_owned(),
                if change == "retype" { PgType::TEXT } else { PgType::TIMESTAMP },
                -1,
                2,
                true,
            ));
        }
        let new_schema = TableSchema::with_snapshot_id(
            old_schema.id,
            old_schema.name.clone(),
            columns,
            test_snapshot_id(100, 100),
        );
        let old_replicated = make_replicated_table_schema(&old_schema);
        let new_replicated = make_replicated_table_schema(&new_schema);
        let table_name = table_name_to_ducklake_table_name(&old_schema.name).unwrap();
        let store = MemoryStore::new();
        store.store_table_schema(old_schema.clone()).await.unwrap();
        store.store_table_schema(new_schema.clone()).await.unwrap();
        let config = DuckLakeTablePartitioningConfig::new(vec![DuckLakeTablePartitionConfig::new(
            "public".to_owned(),
            "events".to_owned(),
            vec![DuckLakePartitionColumn::new(
                "name".to_owned(),
                DuckLakePartitionTransform::Year {},
            )],
        )]);
        let build = || {
            DuckLakeDestination::builder(
                lake.catalog_url.clone(),
                lake.data_url.clone(),
                NonZeroU16::MIN,
                store.clone(),
            )
            .copy_buffer(DuckLakeCopyBufferConfig { enabled: false, ..Default::default() })
            .table_partitioning(config.clone())
            .build()
        };
        let timestamp =
            NaiveDate::from_ymd_opt(2026, 11, 4).unwrap().and_hms_opt(15, 30, 0).unwrap();
        let mut destination = build().await.unwrap();
        destination
            .write_table_rows_for_tests(
                &old_replicated,
                vec![TableRow::new(vec![
                    Cell::I32(1),
                    Cell::Timestamp(etl::data::Timestamp::Value(timestamp)),
                ])],
            )
            .await
            .unwrap();

        let result = if recover_pending {
            let metadata =
                store.get_destination_table_metadata(old_schema.id).await.unwrap().unwrap();
            store
                .store_destination_table_metadata(
                    old_schema.id,
                    metadata
                        .with_schema_change(
                            new_schema.snapshot_id,
                            new_replicated.replication_mask().clone(),
                        )
                        .unwrap(),
                )
                .await
                .unwrap();
            destination.shutdown().await.unwrap();
            drop(destination);
            destination = build().await.unwrap();
            destination.startup().await
        } else {
            destination
                .write_events(vec![Event::Relation(RelationEvent {
                    replicated_table_schema: new_replicated.clone(),
                })])
                .await
        };
        if change == "drop" {
            // DuckLake itself rejects dropping an active partition key. The
            // stale-rule fallback must not swallow this physical DDL error.
            assert_eq!(result.unwrap_err().kind(), ErrorKind::DestinationQueryFailed);
            let metadata =
                store.get_destination_table_metadata(old_schema.id).await.unwrap().unwrap();
            assert!(metadata.is_pending());
            destination.shutdown().await.unwrap();
            continue;
        }
        result.unwrap();
        let metadata = store.get_destination_table_metadata(old_schema.id).await.unwrap().unwrap();
        assert!(metadata.is_applied());
        assert_eq!(metadata.snapshot_id(), new_schema.snapshot_id);
        destination.shutdown().await.unwrap();
        drop(destination);

        let restarted = build().await.unwrap();
        restarted.startup().await.unwrap();
        let mut row = vec![Cell::I32(2)];
        match change {
            "rename" => row.push(Cell::Timestamp(etl::data::Timestamp::Value(timestamp))),
            "retype" => row.push(Cell::String("2026-11-04 15:30:00".to_owned())),
            _ => {}
        }
        restarted
            .write_events(vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(101_u64),
                tx_ordinal: 0,
                replicated_table_schema: new_replicated,
                table_row: TableRow::new(row),
            })])
            .await
            .unwrap();
        restarted.shutdown().await.unwrap();
        drop(restarted);
        let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
        assert_eq!(count_rows(&conn, &table_name), 2);
        assert_eq!(
            table_column_names(&conn, &table_name),
            match change {
                "rename" => vec!["id", "label"],
                _ => vec!["id", "name"],
            }
        );
        let partition_columns: Vec<String> = conn
            .prepare(
                "select c.column_name from __ducklake_metadata_lake.ducklake_partition_column p \
                 join __ducklake_metadata_lake.ducklake_partition_info i using (partition_id, \
                 table_id) join __ducklake_metadata_lake.ducklake_column c using (table_id, \
                 column_id) where i.end_snapshot is null and c.end_snapshot is null",
            )
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(
            partition_columns,
            match change {
                "rename" => vec!["label"],
                _ => vec!["name"],
            }
        );
    }
}

/// Invalid sort configuration on an applied table does not block its writes.
#[tokio::test(flavor = "multi_thread")]
async fn pending_sorting_failure_does_not_block_writes() {
    assert_pending_layout_failure_does_not_block_writes(true).await;
}

/// Native partition DDL failures stay retryable without blocking row writes.
#[tokio::test(flavor = "multi_thread")]
async fn pending_partition_failure_does_not_block_writes() {
    assert_pending_layout_failure_does_not_block_writes(false).await;
}

/// Physical schema errors still fail writes to the affected table, and its
/// pending layout is retried once that physical schema is repaired.
#[tokio::test(flavor = "multi_thread")]
async fn startup_layout_failure_is_isolated_and_retried() {
    for sorting in [false, true] {
        let lake = create_test_lake("startup_layout_failure_isolated").await;
        let healthy = make_schema(1, "public", "healthy");
        let broken = make_schema(2, "public", "broken");
        let healthy_replicated = make_replicated_table_schema(&healthy);
        let broken_replicated = make_replicated_table_schema(&broken);
        let store = MemoryStore::new();
        store.store_table_schema(healthy).await.unwrap();
        store.store_table_schema(broken).await.unwrap();
        let initial = new_test_destination(&lake.catalog_url, &lake.data_url, store.clone()).await;
        for schema in [&healthy_replicated, &broken_replicated] {
            initial
                .write_table_rows_for_tests(
                    schema,
                    vec![TableRow::new(vec![Cell::I32(1), Cell::String("before".to_owned())])],
                )
                .await
                .unwrap();
        }
        initial.shutdown().await.unwrap();
        drop(initial);
        {
            let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
            conn.execute_batch("alter table lake.public.broken rename name to other").unwrap();
        }

        let mut builder = DuckLakeDestination::builder(
            lake.catalog_url.clone(),
            lake.data_url.clone(),
            NonZeroU16::MIN,
            store,
        )
        .copy_buffer(DuckLakeCopyBufferConfig { enabled: false, ..Default::default() });
        if sorting {
            builder = builder
                .external_maintenance(DuckLakeExternalMaintenanceConfig::postgres("layout-test"))
                .table_sorting(DuckLakeTableSortingConfig {
                    tables: vec![DuckLakeTableSortConfig {
                        schema: "public".to_owned(),
                        table: "broken".to_owned(),
                        sort_by: DuckLakeSortBy::Columns {
                            columns: vec![DuckLakeSortColumn {
                                name: "name".to_owned(),
                                direction: DuckLakeSortDirection::Asc,
                                nulls: None,
                            }],
                        },
                    }],
                });
        } else {
            builder = builder.table_partitioning(DuckLakeTablePartitioningConfig::new(vec![
                DuckLakeTablePartitionConfig::new(
                    "public".to_owned(),
                    "broken".to_owned(),
                    vec![DuckLakePartitionColumn::new(
                        "name".to_owned(),
                        DuckLakePartitionTransform::Identity {},
                    )],
                ),
            ]));
        }
        let destination = builder.build().await.unwrap();
        destination.startup().await.unwrap();
        destination
            .write_table_rows_for_tests(
                &healthy_replicated,
                vec![TableRow::new(vec![Cell::I32(2), Cell::String("after".to_owned())])],
            )
            .await
            .unwrap();
        let error = destination
            .write_table_rows_for_tests(
                &broken_replicated,
                vec![TableRow::new(vec![Cell::I32(2), Cell::String("after".to_owned())])],
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DestinationQueryFailed);
        {
            let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
            conn.execute_batch("alter table lake.public.broken rename other to name").unwrap();
        }
        destination
            .write_table_rows_for_tests(
                &broken_replicated,
                vec![TableRow::new(vec![Cell::I32(2), Cell::String("after".to_owned())])],
            )
            .await
            .unwrap();
        destination.shutdown().await.unwrap();
        drop(destination);
        let conn = open_lake_conn(&lake.catalog_url, &lake.data_url);
        for table in ["healthy", "broken"] {
            assert_eq!(
                count_rows(&conn, &DuckLakeTableName::new("public".to_owned(), table.to_owned())),
                2
            );
        }
        let info_table = if sorting { "ducklake_sort_info" } else { "ducklake_partition_info" };
        let active_layouts: i64 = conn
            .query_row(
                &format!(
                    "select count(*) from __ducklake_metadata_lake.{info_table} where \
                     end_snapshot is null"
                ),
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(active_layouts, 1);
    }
}

#[cfg(feature = "test-utils")]
async fn check_periodic_layout_reconciliation(catalog_url: Url, data_url: Url) {
    let store = MemoryStore::new();
    let mut schemas = Vec::new();
    for (id, name) in [(1, "events"), (2, "broken"), (3, "unmanaged")] {
        let schema = make_schema(id, "public", name);
        schemas.push(make_replicated_table_schema(&schema));
        store.store_table_schema(schema).await.unwrap();
    }
    let initial = new_test_destination(&catalog_url, &data_url, store.clone()).await;
    for schema in &schemas {
        initial
            .write_table_rows_for_tests(
                schema,
                vec![TableRow::new(vec![Cell::I32(1), Cell::String("example".to_owned())])],
            )
            .await
            .unwrap();
    }
    initial.shutdown().await.unwrap();
    drop(initial);
    {
        let conn = open_lake_conn(&catalog_url, &data_url);
        conn.execute_batch(
            "alter table lake.public.broken rename id to other; alter table lake.public.unmanaged \
             set partitioned by (id)",
        )
        .unwrap();
    }
    let destination = DuckLakeDestination::builder(
        catalog_url.clone(),
        data_url.clone(),
        NonZeroU16::MIN,
        store.clone(),
    )
    .external_maintenance(DuckLakeExternalMaintenanceConfig::postgres("layout-test"))
    .table_sorting(DuckLakeTableSortingConfig {
        tables: vec![DuckLakeTableSortConfig {
            schema: "public".to_owned(),
            table: "events".to_owned(),
            sort_by: DuckLakeSortBy::PrimaryKey,
        }],
    })
    .table_partitioning(DuckLakeTablePartitioningConfig::new(
        ["events", "broken", "pending"]
            .into_iter()
            .map(|table| {
                DuckLakeTablePartitionConfig::new(
                    "public".to_owned(),
                    table.to_owned(),
                    vec![DuckLakePartitionColumn::new(
                        "id".to_owned(),
                        DuckLakePartitionTransform::Bucket { count: NonZeroU32::new(8).unwrap() },
                    )],
                )
            })
            .collect(),
    ))
    .build()
    .await
    .unwrap();
    destination.startup().await.unwrap();
    let pending_schema = make_schema(4, "public", "pending");
    let pending_replicated = make_replicated_table_schema(&pending_schema);
    let pending_table = table_name_to_ducklake_table_name(&pending_schema.name).unwrap();
    store.store_table_schema(pending_schema.clone()).await.unwrap();
    store
        .store_destination_table_metadata(
            pending_schema.id,
            DestinationTableMetadata::new_creating(
                pending_table.to_metadata_id().unwrap(),
                pending_schema.snapshot_id,
                pending_replicated.replication_mask().clone(),
            ),
        )
        .await
        .unwrap();
    {
        let conn = open_lake_conn(&catalog_url, &data_url);
        conn.execute_batch(
            "alter table lake.public.events reset partitioned by; alter table lake.public.events \
             reset sorted by",
        )
        .unwrap();
    }
    // Advance only the timer boundary; database I/O below uses normal time.
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60 * 60 + 61)).await;
    tokio::time::resume();

    let metadata = sqlx::PgPool::connect(catalog_url.as_str()).await.unwrap();
    let metadata_schema: String = sqlx::query_scalar(
        "select table_schema from information_schema.tables where table_name = \
         'ducklake_partition_info'",
    )
    .fetch_one(&metadata)
    .await
    .unwrap();
    let prefix = quote_identifier(&metadata_schema);
    // Wait on the catalog effect of the real background task; no foreground
    // write or explicit reconciliation call can repair the drift in this phase.
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let matched: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
                "select exists(select 1 from {prefix}.ducklake_table t join \
                 {prefix}.ducklake_partition_info p using(table_id) join \
                 {prefix}.ducklake_sort_info s using(table_id) where t.table_name = 'events' and \
                 t.end_snapshot is null and p.end_snapshot is null and s.end_snapshot is null)"
            )))
            .fetch_one(&metadata)
            .await
            .unwrap();
            if matched {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    {
        let conn = open_lake_conn(&catalog_url, &data_url);
        conn.execute_batch("alter table lake.public.broken rename other to id").unwrap();
    }
    destination.reconcile_table_layouts_for_tests().await.unwrap();
    let snapshot_sql = format!("select max(snapshot_id) from {prefix}.ducklake_snapshot");
    let before: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(snapshot_sql.clone()))
        .fetch_one(&metadata)
        .await
        .unwrap();
    destination.reconcile_table_layouts_for_tests().await.unwrap();
    let after: i64 =
        sqlx::query_scalar(sqlx::AssertSqlSafe(snapshot_sql)).fetch_one(&metadata).await.unwrap();
    assert_eq!(before, after);
    destination.shutdown().await.unwrap();
    drop(destination);

    let partitions: Vec<(String, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "select t.table_name, c.transform from {prefix}.ducklake_table t join \
         {prefix}.ducklake_partition_info p using(table_id) join \
         {prefix}.ducklake_partition_column c using(partition_id, table_id) where t.end_snapshot \
         is null and p.end_snapshot is null order by t.table_name"
    )))
    .fetch_all(&metadata)
    .await
    .unwrap();
    assert_eq!(
        partitions,
        vec![
            ("broken".to_owned(), "bucket(8)".to_owned()),
            ("events".to_owned(), "bucket(8)".to_owned()),
            ("unmanaged".to_owned(), "identity".to_owned()),
        ]
    );
    let conn = open_lake_conn(&catalog_url, &data_url);
    assert!(
        store
            .get_destination_table_metadata(pending_schema.id)
            .await
            .unwrap()
            .unwrap()
            .is_pending()
    );
    let pending_exists: bool = conn
        .query_row(
            "select exists(select 1 from duckdb_tables() where database_name = 'lake' and \
             table_name = 'pending')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert!(!pending_exists);
    for schema in schemas {
        let table = table_name_to_ducklake_table_name(schema.name()).unwrap();
        assert_eq!(count_rows(&conn, &table), 1);
        assert!(
            store.get_destination_table_metadata(schema.id()).await.unwrap().unwrap().is_applied()
        );
    }
    metadata.close().await;
}

/// The hourly task repairs both layouts without writes or resets, isolates a
/// broken table, preserves unmanaged layouts, and leaves matching catalogs
/// alone.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn periodic_layout_reconciliation_repairs_drift_without_resetting_tables() {
    run_lake_test_on_current_thread(
        "periodic_layout_reconciliation",
        check_periodic_layout_reconciliation,
    )
    .await;
}

/// Exercises pooled metadata and direct replay/coordination routing through a
/// strict protocol guard.
#[cfg(feature = "test-utils")]
async fn catalog_pooler_roundtrip(direct: Url, writer: Url, pooler: Url, test_coordination: bool) {
    let _permit = acquire_ducklake_test_hook_guard().await;
    reset_ducklake_test_hooks();
    let guard = TransactionPoolerGuard::start(&pooler).await;
    let pooler = guard.url().clone();
    let directory = tempfile::tempdir().unwrap();
    let data = path_to_file_url(directory.path());
    let metadata_schema = format!("pooler_{}", uuid::Uuid::new_v4().simple());
    let pipeline_id = format!("pooler_{}", uuid::Uuid::new_v4().simple());
    let coordination_pool =
        PgPoolOptions::new().max_connections(1).connect(direct.as_str()).await.unwrap();
    let coordination_store =
        PostgresExternalMaintenanceStore::new(pipeline_id.clone(), coordination_pool.clone());
    let schema = make_schema(1, "public", "pooler_rows");
    let replicated = make_replicated_table_schema(&schema);
    let table = table_name_to_ducklake_table_name(&schema.name).unwrap();
    let store = MemoryStore::new();
    store.store_table_schema(schema).await.unwrap();

    let verify = || {
        let conn = open_verification_connection();
        conn.execute_batch(&format!(
            "{} attach {} as lake (data_path {}, metadata_schema {}); checkpoint lake;",
            ducklake_load_sql(),
            quote_literal(&format!("ducklake:{}", catalog_attach_target(&direct))),
            quote_literal(data.as_str()),
            quote_literal(&metadata_schema),
        ))
        .map_err(RedactedDuckDbError::from)
        .unwrap();
        conn
    };

    let builder = DuckLakeDestination::builder(
        writer.clone(),
        data.clone(),
        NonZeroU16::new(2).unwrap(),
        store.clone(),
    )
    .catalog_pooler_url(Some(pooler.clone()))
    .metadata_schema(Some(metadata_schema.clone()))
    .external_maintenance(if test_coordination {
        DuckLakeExternalMaintenanceConfig::postgres(pipeline_id)
    } else {
        DuckLakeExternalMaintenanceConfig::disabled()
    })
    .copy_buffer(DuckLakeCopyBufferConfig { enabled: false, ..Default::default() });

    // Configured layouts require external maintenance. Exercise their direct
    // routing in coordination mode without changing the metrics-only mode.
    let builder = if test_coordination {
        builder
            .table_sorting(DuckLakeTableSortingConfig {
                tables: vec![DuckLakeTableSortConfig {
                    schema: "public".to_owned(),
                    table: "pooler_rows".to_owned(),
                    sort_by: DuckLakeSortBy::PrimaryKey,
                }],
            })
            .table_partitioning(DuckLakeTablePartitioningConfig::new(vec![
                DuckLakeTablePartitionConfig::new(
                    "public".to_owned(),
                    "pooler_rows".to_owned(),
                    vec![DuckLakePartitionColumn::new(
                        "id".to_owned(),
                        DuckLakePartitionTransform::Bucket { count: NonZeroU32::new(8).unwrap() },
                    )],
                ),
            ]))
    } else {
        builder
    };
    let destination = builder.build().await.unwrap();

    if test_coordination {
        // Let the watcher create and migrate its own coordination schema. A
        // pooled coordination connection would be rejected by the
        // protocol guard.
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if coordination_store.load_state().await.is_ok_and(|state| state.exists) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
    }

    // Retry an acknowledged-on-the-server commit without duplicating its rows.
    arm_fail_after_copy_batch_commit_once_for_tests(&table.id());
    destination
        .write_table_rows_for_tests(
            &replicated,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("first".to_owned())])],
        )
        .await
        .unwrap();
    let conn = verify();
    assert_eq!(count_rows(&conn, &table), 1);
    assert_eq!(count_applied_batches(&conn, &table, "copy"), 1);
    drop(conn);
    destination.truncate_table(&replicated).await.unwrap();
    destination
        .write_table_rows_for_tests(
            &replicated,
            vec![TableRow::new(vec![Cell::I32(2), Cell::String("second".to_owned())])],
        )
        .await
        .unwrap();
    // Background catalog reads must actually use the pooler, while the copy
    // retry and replay reset above must keep their epoch queries direct.
    // With coordination, the maintenance watcher reads pooled metadata on its
    // own. Without it, only the metrics sampler does, so run one sampler pass
    // instead of waiting for its periodic tick.
    if !test_coordination {
        destination.sample_metrics_for_tests().await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(60), guard.wait_for_prepared_query()).await.unwrap();
    destination.shutdown().await.unwrap();
    drop(destination);
    reset_ducklake_test_hooks();
    assert_eq!(guard.replay_epoch_queries(), 0, "replay bookkeeping must bypass the pooler");
    assert_eq!(guard.layout_queries(), 0, "foreground DDL must bypass the pooler");
    let metadata_queries_before_maintenance = guard.prepared_queries();

    let writer_config = DuckLakeWriterConfig::default();
    let target_file_size = writer_config.target_file_size().to_owned();
    run_maintenance_once(DuckLakeMaintenanceConfig {
        catalog_url: writer.clone(),
        catalog_pooler_url: Some(pooler.clone()),
        data_path: data.clone(),
        s3: None,
        metadata_schema: Some(metadata_schema.clone()),
        table_namespace: None,
        writer_config,
        inline_flush: InlineFlushMaintenanceConfig { enabled: true, min_inlined_bytes: 0 },
        merge_adjacent_files: MergeAdjacentFilesMaintenanceConfig {
            enabled: true,
            max_compacted_files: 40,
            max_tables_per_run: 8,
            target_file_size,
        },
        rewrite_data_files: RewriteDataFilesMaintenanceConfig {
            enabled: false,
            min_active_data_files: 40,
            max_tables_per_run: 8,
        },
        expire_snapshots: ExpireSnapshotsMaintenanceConfig {
            enabled: true,
            older_than: "7 days".to_owned(),
        },
        cleanup_old_files: CleanupOldFilesMaintenanceConfig { enabled: false },
    })
    .await
    .unwrap();

    assert!(
        guard.prepared_queries() > metadata_queries_before_maintenance,
        "maintenance discovery must use the pooler"
    );

    let restarted = DuckLakeDestination::builder(writer, data.clone(), NonZeroU16::MIN, store)
        .catalog_pooler_url(Some(pooler))
        .metadata_schema(Some(metadata_schema.clone()))
        .build()
        .await
        .unwrap();
    restarted.shutdown().await.unwrap();
    drop(restarted);

    let conn = verify();
    let rows: Vec<(i32, String)> = conn
        .prepare(&format!("select id, name from {} order by id", qualified_lake_table_name(&table)))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
        .map_err(RedactedDuckDbError::from)
        .unwrap()
        .collect::<Result<_, _>>()
        .map_err(RedactedDuckDbError::from)
        .unwrap();
    assert_eq!(rows, vec![(2, "second".to_owned())]);
    drop(conn);
    coordination_pool.close().await;
    guard.shutdown().await;
}

/// Exercises catalog metadata routing, replay, checkpointing, and maintenance
/// against a real transaction pooler. Both URLs must name one disposable
/// catalog.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires TESTS_DUCKLAKE_DIRECT_URL and TESTS_DUCKLAKE_POOLER_URL"]
async fn transaction_pooler_catalog_roundtrip() {
    let direct = Url::parse(&std::env::var("TESTS_DUCKLAKE_DIRECT_URL").unwrap()).unwrap();
    let pooler = Url::parse(&std::env::var("TESTS_DUCKLAKE_POOLER_URL").unwrap()).unwrap();
    let writer = if std::env::var_os("TESTS_DUCKLAKE_POOLED_WRITER").is_some() {
        pooler.clone()
    } else {
        direct.clone()
    };
    // The pooled-writer experiment changes catalog_url itself; its
    // session-dependent coordination path remains outside this experiment.
    let test_coordination = writer == direct;
    catalog_pooler_roundtrip(direct, writer, pooler, test_coordination).await;
}

/// Covers transaction-pooler protocol safety in the regular Postgres suite.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn catalog_metadata_pins_backend_and_keeps_replay_and_coordination_direct() {
    let lake = create_test_lake("catalog_pooler_protocol").await;
    catalog_pooler_roundtrip(
        lake.catalog_url.clone(),
        lake.catalog_url.clone(),
        lake.catalog_url.clone(),
        true,
    )
    .await;
}

/// Covers the pooled-writer experiment's metrics-only metadata path without
/// requiring a real pooler for the writer.
#[cfg(feature = "test-utils")]
#[tokio::test(flavor = "multi_thread")]
async fn catalog_metadata_without_coordination_samples_metrics_through_pooler() {
    let lake = create_test_lake("catalog_pooler_metrics").await;
    catalog_pooler_roundtrip(
        lake.catalog_url.clone(),
        lake.catalog_url.clone(),
        lake.catalog_url.clone(),
        false,
    )
    .await;
}
