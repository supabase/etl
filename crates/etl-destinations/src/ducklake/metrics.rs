use std::{
    collections::HashSet,
    sync::{Arc, Once},
};

use chrono::Utc;
use etl::error::{ErrorKind, EtlResult};
#[cfg(feature = "test-utils")]
use etl::etl_error;
use etl_maintenance::ducklake::{
    DuckLakeMetadataPool, RedactedDuckDbError, table_namespace_filter,
};
use metrics::{Unit, describe_counter, describe_gauge, describe_histogram, gauge, histogram};
use parking_lot::Mutex;
use pg_escape::{quote_identifier, quote_literal};
use sqlx::AssertSqlSafe;
#[cfg(feature = "test-utils")]
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Duration, Instant, MissedTickBehavior};
use tokio_util::task::AbortOnDropHandle;
use tracing::warn;

use crate::{
    ducklake::{
        DuckLakeTableName, LAKE_CATALOG, client::format_query_error_detail,
        inline_size::DuckLakePendingInlineSizeSampler,
    },
    retry::classified_error_with_detail,
};

static REGISTER_METRICS: Once = Once::new();

/// Files smaller than this are usually too small to be efficient in object
/// storage.
pub(super) const SMALL_FILE_SIZE_BYTES: i64 = 5_000_000; // 5MB
/// Frequency of background DuckLake metrics sampling.
const METRICS_POLL_INTERVAL: Duration = Duration::from_secs(30);

pub(crate) const ETL_DUCKLAKE_POOL_SIZE: &str = "etl_ducklake_pool_size";
pub(crate) const ETL_DUCKLAKE_BLOCKING_SLOT_WAIT_SECONDS: &str =
    "etl_ducklake_blocking_slot_wait_seconds";
pub(crate) const ETL_DUCKLAKE_POOL_CHECKOUT_WAIT_SECONDS: &str =
    "etl_ducklake_pool_checkout_wait_seconds";
pub(crate) const ETL_DUCKLAKE_BLOCKING_OPERATION_DURATION_SECONDS: &str =
    "etl_ducklake_blocking_operation_duration_seconds";
pub(crate) const ETL_DUCKLAKE_BATCH_COMMIT_DURATION_SECONDS: &str =
    "etl_ducklake_batch_commit_duration_seconds";
pub(crate) const ETL_DUCKLAKE_BATCH_PREPARED_MUTATIONS: &str =
    "etl_ducklake_batch_prepared_mutations";
pub(crate) const ETL_DUCKLAKE_UPSERT_ROWS: &str = "etl_ducklake_upsert_rows";
pub(crate) const ETL_DUCKLAKE_DELETE_PREDICATES: &str = "etl_ducklake_delete_predicates";
pub(crate) const ETL_DUCKLAKE_INLINE_FLUSH_ROWS: &str = "etl_ducklake_inline_flush_rows";
pub(crate) const ETL_DUCKLAKE_INLINE_FLUSH_DURATION_SECONDS: &str =
    "etl_ducklake_inline_flush_duration_seconds";
pub(crate) const ETL_DUCKLAKE_RETRIES_TOTAL: &str = "etl_ducklake_retries_total";
/// Attempts to bind an unowned legacy pipeline to its current source.
pub(super) const ETL_DUCKLAKE_LEGACY_ADOPTION_ATTEMPTS_TOTAL: &str =
    "etl_ducklake_legacy_adoption_attempts_total";
/// Legacy ownership transactions committed successfully.
pub(super) const ETL_DUCKLAKE_LEGACY_ADOPTIONS_TOTAL: &str = "etl_ducklake_legacy_adoptions_total";
/// Transitions from pooled catalog reads to the direct catalog connection.
pub(super) const ETL_DUCKLAKE_CATALOG_POOLER_FALLBACKS_TOTAL: &str =
    "etl_ducklake_catalog_pooler_fallbacks_total";
pub(crate) const ETL_DUCKLAKE_FAILED_BATCHES_TOTAL: &str = "etl_ducklake_failed_batches_total";
pub(crate) const ETL_DUCKLAKE_REPLAYED_BATCHES_TOTAL: &str = "etl_ducklake_replayed_batches_total";
pub(crate) const ETL_DUCKLAKE_EXTERNAL_MAINTENANCE_PAUSE_DURATION_SECONDS: &str =
    "etl_ducklake_external_maintenance_pause_duration_seconds";
pub(crate) const ETL_DUCKLAKE_EXTERNAL_MAINTENANCE_PAUSE_ACTIVE: &str =
    "etl_ducklake_external_maintenance_pause_active";
pub(crate) const ETL_DUCKLAKE_EXTERNAL_MAINTENANCE_TRIGGERED_TOTAL: &str =
    "etl_ducklake_external_maintenance_triggered_total";
pub(crate) const ETL_DUCKLAKE_TABLE_ACTIVE_DATA_FILES: &str =
    "etl_ducklake_table_active_data_files";
pub(crate) const ETL_DUCKLAKE_TABLE_ACTIVE_DATA_BYTES: &str =
    "etl_ducklake_table_active_data_bytes";
pub(crate) const ETL_DUCKLAKE_TABLE_ACTIVE_INLINED_DATA_BYTES: &str =
    "etl_ducklake_table_active_inlined_data_bytes";
pub(crate) const ETL_DUCKLAKE_TABLE_ACTIVE_DATA_FILE_AVG_SIZE_BYTES: &str =
    "etl_ducklake_table_active_data_file_avg_size_bytes";
pub(crate) const ETL_DUCKLAKE_TABLE_SMALL_FILE_RATIO: &str = "etl_ducklake_table_small_file_ratio";
pub(crate) const ETL_DUCKLAKE_TABLE_ACTIVE_DELETE_FILES: &str =
    "etl_ducklake_table_active_delete_files";
pub(crate) const ETL_DUCKLAKE_TABLE_ACTIVE_DELETE_BYTES: &str =
    "etl_ducklake_table_active_delete_bytes";
pub(crate) const ETL_DUCKLAKE_TABLE_DELETED_ROW_RATIO: &str =
    "etl_ducklake_table_deleted_row_ratio";
pub(crate) const ETL_DUCKLAKE_ACTIVE_DATA_FILES_TOTAL: &str =
    "etl_ducklake_active_data_files_total";
pub(crate) const ETL_DUCKLAKE_SNAPSHOTS_TOTAL: &str = "etl_ducklake_snapshots_total";
pub(crate) const ETL_DUCKLAKE_OLDEST_SNAPSHOT_AGE_SECONDS: &str =
    "etl_ducklake_oldest_snapshot_age_seconds";
pub(crate) const ETL_DUCKLAKE_FILES_SCHEDULED_FOR_DELETION_TOTAL: &str =
    "etl_ducklake_files_scheduled_for_deletion_total";
pub(crate) const ETL_DUCKLAKE_FILES_SCHEDULED_FOR_DELETION_BYTES: &str =
    "etl_ducklake_files_scheduled_for_deletion_bytes";
pub(crate) const ETL_DUCKLAKE_OLDEST_SCHEDULED_DELETION_AGE_SECONDS: &str =
    "etl_ducklake_oldest_scheduled_deletion_age_seconds";

pub(crate) const BATCH_KIND_LABEL: &str = "batch_kind";
pub(crate) const TABLE_LABEL: &str = "table";
pub(crate) const SUB_BATCH_KIND_LABEL: &str = "sub_batch_kind";
pub(crate) const PREPARED_ROWS_KIND_LABEL: &str = "prepared_rows_kind";
pub(crate) const DELETE_ORIGIN_LABEL: &str = "delete_origin";
pub(crate) const RETRY_SCOPE_LABEL: &str = "retry_scope";
pub(crate) const MAINTENANCE_OPERATION_LABEL: &str = "operation";
pub(crate) const MAINTENANCE_REASON_LABEL: &str = "reason";
pub(crate) const MAINTENANCE_OUTCOME_LABEL: &str = "outcome";

/// Shared state for the background DuckLake metrics sampler.
pub(super) struct DuckLakeMetricsSampler {
    pub(super) handle: Mutex<Option<AbortOnDropHandle<()>>>,
    /// Requests for an immediate pass, each answered once the pass completes.
    #[cfg(feature = "test-utils")]
    sample_requests: mpsc::UnboundedSender<oneshot::Sender<()>>,
}

impl DuckLakeMetricsSampler {
    /// Runs one pass on the spawned sampler task and waits for it to finish.
    ///
    /// Tests use this instead of waiting out [`METRICS_POLL_INTERVAL`]; the
    /// pass runs on the same task and pool as a timer-driven pass.
    #[cfg(feature = "test-utils")]
    pub(super) async fn sample_now_for_tests(&self) -> EtlResult<()> {
        let (completed_tx, completed_rx) = oneshot::channel();
        let stopped = || {
            etl_error!(
                ErrorKind::InvalidState,
                "DuckLake metrics sampler is not running",
                "The sampler task stopped before completing the requested pass"
            )
        };
        self.sample_requests.send(completed_tx).map_err(|_| stopped())?;
        completed_rx.await.map_err(|_| stopped())
    }
}

/// Aggregated storage health sampled for one DuckLake table.
#[derive(Clone, Debug)]
pub(super) struct DuckLakeTableStorageMetrics {
    pub(super) active_data_files: i64,
    pub(super) active_data_bytes: i64,
    pub(super) small_data_files: i64,
    pub(super) active_data_rows: i64,
    pub(super) active_delete_files: i64,
    pub(super) active_delete_bytes: i64,
    pub(super) deleted_rows: i64,
}

impl DuckLakeTableStorageMetrics {
    /// Returns the average active data-file size in bytes.
    pub(super) fn average_data_file_size_bytes(&self) -> f64 {
        if self.active_data_files > 0 {
            self.active_data_bytes.max(0) as f64 / self.active_data_files as f64
        } else {
            0.0
        }
    }

    /// Returns the ratio of active data files smaller than the shared 5 MiB
    /// floor.
    pub(super) fn small_file_ratio(&self) -> f64 {
        if self.active_data_files > 0 {
            self.small_data_files.max(0) as f64 / self.active_data_files as f64
        } else {
            0.0
        }
    }

    /// Returns the ratio of deleted rows to active data-file rows.
    pub(super) fn deleted_row_ratio(&self) -> f64 {
        if self.active_data_rows > 0 {
            self.deleted_rows.max(0) as f64 / self.active_data_rows as f64
        } else {
            0.0
        }
    }
}

/// Global maintenance backlog sampled from the DuckLake catalog.
pub(super) struct DuckLakeCatalogMaintenanceMetrics {
    pub(super) active_data_files_total: i64,
    pub(super) snapshots_total: i64,
    pub(super) oldest_snapshot_age_seconds: i64,
    pub(super) files_scheduled_for_deletion_total: i64,
    pub(super) files_scheduled_for_deletion_bytes: i64,
    pub(super) oldest_scheduled_deletion_age_seconds: i64,
}

/// Registers DuckLake metrics once per process.
pub(crate) fn register_metrics() {
    REGISTER_METRICS.call_once(|| {
        describe_gauge!(
            ETL_DUCKLAKE_POOL_SIZE,
            Unit::Count,
            "Configured size of each warm DuckLake connection pool."
        );

        describe_histogram!(
            ETL_DUCKLAKE_BLOCKING_SLOT_WAIT_SECONDS,
            Unit::Seconds,
            "Time spent waiting for a DuckLake blocking slot."
        );
        describe_histogram!(
            ETL_DUCKLAKE_POOL_CHECKOUT_WAIT_SECONDS,
            Unit::Seconds,
            "Time spent waiting to check out a DuckLake connection from the pool."
        );
        describe_histogram!(
            ETL_DUCKLAKE_BLOCKING_OPERATION_DURATION_SECONDS,
            Unit::Seconds,
            "Time spent executing a DuckLake blocking operation after checkout."
        );
        describe_histogram!(
            ETL_DUCKLAKE_BATCH_COMMIT_DURATION_SECONDS,
            Unit::Seconds,
            "End-to-end duration of a committed DuckLake atomic batch, labeled by batch_kind and \
             sub_batch_kind."
        );
        describe_histogram!(
            ETL_DUCKLAKE_BATCH_PREPARED_MUTATIONS,
            Unit::Count,
            "Prepared mutation statements per committed DuckLake atomic batch, labeled by \
             batch_kind and sub_batch_kind."
        );
        describe_histogram!(
            ETL_DUCKLAKE_UPSERT_ROWS,
            Unit::Count,
            "Rows included in one DuckLake upsert statement, labeled by batch_kind and \
             prepared_rows_kind."
        );
        describe_histogram!(
            ETL_DUCKLAKE_DELETE_PREDICATES,
            Unit::Count,
            "Predicates included in one DuckLake delete statement, labeled by batch_kind and \
             delete_origin."
        );
        describe_histogram!(
            ETL_DUCKLAKE_INLINE_FLUSH_ROWS,
            Unit::Count,
            "Rows materialized by ducklake_flush_inlined_data, labeled by result."
        );
        describe_histogram!(
            ETL_DUCKLAKE_INLINE_FLUSH_DURATION_SECONDS,
            Unit::Seconds,
            "Duration of ducklake_flush_inlined_data, labeled by result."
        );
        describe_counter!(
            ETL_DUCKLAKE_RETRIES_TOTAL,
            Unit::Count,
            "Retry attempts for DuckLake write paths, labeled by batch_kind and retry_scope."
        );
        describe_counter!(
            ETL_DUCKLAKE_LEGACY_ADOPTION_ATTEMPTS_TOTAL,
            Unit::Count,
            "Attempts to adopt an existing DuckLake pipeline on first startup, including retries."
        );
        describe_counter!(
            ETL_DUCKLAKE_LEGACY_ADOPTIONS_TOTAL,
            Unit::Count,
            "Committed first-time DuckLake replay ownership upgrades."
        );
        describe_counter!(
            ETL_DUCKLAKE_CATALOG_POOLER_FALLBACKS_TOTAL,
            Unit::Count,
            "DuckLake replicator metadata readers that switched to the direct catalog after a \
             pooler read failed, counted once per destination instance."
        );
        describe_counter!(
            ETL_DUCKLAKE_FAILED_BATCHES_TOTAL,
            Unit::Count,
            "DuckLake batch executions that still failed after retries, labeled by batch_kind and \
             retry_scope."
        );
        describe_counter!(
            ETL_DUCKLAKE_REPLAYED_BATCHES_TOTAL,
            Unit::Count,
            "DuckLake batches skipped because an applied marker already existed, labeled by \
             batch_kind."
        );
        describe_histogram!(
            ETL_DUCKLAKE_EXTERNAL_MAINTENANCE_PAUSE_DURATION_SECONDS,
            Unit::Seconds,
            "Duration that DuckLake foreground ingestion was paused for an external maintenance \
             run, labeled by operation and outcome."
        );
        describe_gauge!(
            ETL_DUCKLAKE_EXTERNAL_MAINTENANCE_PAUSE_ACTIVE,
            Unit::Count,
            "External DuckLake maintenance foreground-ingestion pause current state (0 or 1), \
             labeled by operation."
        );
        describe_counter!(
            ETL_DUCKLAKE_EXTERNAL_MAINTENANCE_TRIGGERED_TOTAL,
            Unit::Count,
            "External DuckLake maintenance operations requested by the replicator after catalog \
             sampling, labeled by operation and reason."
        );

        describe_histogram!(
            ETL_DUCKLAKE_TABLE_ACTIVE_DATA_FILES,
            Unit::Count,
            "Sampled active data-file count for one DuckLake table from the background metrics \
             task."
        );
        describe_histogram!(
            ETL_DUCKLAKE_TABLE_ACTIVE_DATA_BYTES,
            Unit::Bytes,
            "Sampled active data bytes for one DuckLake table from the background metrics task."
        );
        describe_gauge!(
            ETL_DUCKLAKE_TABLE_ACTIVE_INLINED_DATA_BYTES,
            Unit::Bytes,
            "Sampled active inlined data bytes for one DuckLake table from the background metrics \
             task."
        );
        describe_histogram!(
            ETL_DUCKLAKE_TABLE_ACTIVE_DATA_FILE_AVG_SIZE_BYTES,
            Unit::Bytes,
            "Sampled average active data-file size for one DuckLake table from the background \
             metrics task."
        );
        describe_histogram!(
            ETL_DUCKLAKE_TABLE_SMALL_FILE_RATIO,
            "Sampled ratio of active data files smaller than 5 MiB for one DuckLake table from \
             the background metrics task."
        );
        describe_histogram!(
            ETL_DUCKLAKE_TABLE_ACTIVE_DELETE_FILES,
            Unit::Count,
            "Sampled active delete-file count for one DuckLake table from the background metrics \
             task."
        );
        describe_histogram!(
            ETL_DUCKLAKE_TABLE_ACTIVE_DELETE_BYTES,
            Unit::Bytes,
            "Sampled active delete-file bytes for one DuckLake table from the background metrics \
             task."
        );
        describe_histogram!(
            ETL_DUCKLAKE_TABLE_DELETED_ROW_RATIO,
            "Sampled ratio of active deleted rows to active data-file rows for one DuckLake table \
             from the background metrics task."
        );

        describe_gauge!(
            ETL_DUCKLAKE_ACTIVE_DATA_FILES_TOTAL,
            Unit::Count,
            "Current total number of active data files in the DuckLake catalog."
        );
        describe_gauge!(
            ETL_DUCKLAKE_SNAPSHOTS_TOTAL,
            Unit::Count,
            "Current number of snapshots in the DuckLake catalog."
        );
        describe_gauge!(
            ETL_DUCKLAKE_OLDEST_SNAPSHOT_AGE_SECONDS,
            Unit::Seconds,
            "Age in seconds of the oldest snapshot in the DuckLake catalog."
        );
        describe_gauge!(
            ETL_DUCKLAKE_FILES_SCHEDULED_FOR_DELETION_TOTAL,
            Unit::Count,
            "Current number of files scheduled for deletion."
        );
        describe_gauge!(
            ETL_DUCKLAKE_FILES_SCHEDULED_FOR_DELETION_BYTES,
            Unit::Bytes,
            "Current total bytes of files scheduled for deletion."
        );
        describe_gauge!(
            ETL_DUCKLAKE_OLDEST_SCHEDULED_DELETION_AGE_SECONDS,
            Unit::Seconds,
            "Age in seconds of the oldest file waiting in files_scheduled_for_deletion."
        );
    });
}

/// Spawns the periodic DuckLake sampler task on the shared metadata pool.
pub(super) fn spawn_ducklake_metrics_sampler(
    metadata_schema: String,
    metadata_pg_pool: DuckLakeMetadataPool,
    applied_tables: Arc<Mutex<HashSet<DuckLakeTableName>>>,
) -> DuckLakeMetricsSampler {
    #[cfg(feature = "test-utils")]
    let (sample_requests, sample_request_rx) = mpsc::unbounded_channel();
    let handle = AbortOnDropHandle::new(tokio::spawn(run_ducklake_metrics_sampler(
        metadata_schema,
        metadata_pg_pool,
        applied_tables,
        #[cfg(feature = "test-utils")]
        sample_request_rx,
    )));

    DuckLakeMetricsSampler {
        handle: Mutex::new(handle.into()),
        #[cfg(feature = "test-utils")]
        sample_requests,
    }
}

/// Periodically samples DuckLake metadata from PostgreSQL.
async fn run_ducklake_metrics_sampler(
    metadata_schema: String,
    metadata_pg_pool: DuckLakeMetadataPool,
    applied_tables: Arc<Mutex<HashSet<DuckLakeTableName>>>,
    #[cfg(feature = "test-utils")] mut sample_requests: mpsc::UnboundedReceiver<
        oneshot::Sender<()>,
    >,
) {
    let mut interval =
        tokio::time::interval_at(Instant::now() + METRICS_POLL_INTERVAL, METRICS_POLL_INTERVAL);
    interval.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let inline_sampler =
        DuckLakePendingInlineSizeSampler::new(metadata_schema.clone(), metadata_pg_pool.clone());

    loop {
        #[cfg(feature = "test-utils")]
        let completed = tokio::select! {
            _ = interval.tick() => None,

            Some(completed) = sample_requests.recv() => Some(completed),
        };
        #[cfg(not(feature = "test-utils"))]
        interval.tick().await;

        sample_ducklake_metrics_once(
            &metadata_pg_pool,
            &metadata_schema,
            &applied_tables,
            &inline_sampler,
        )
        .await;

        // The requester may have stopped waiting; the pass still counts.
        #[cfg(feature = "test-utils")]
        if let Some(completed) = completed {
            let _ = completed.send(());
        }
    }
}

/// Records catalog and per-table metrics once, logging each failed sample.
async fn sample_ducklake_metrics_once(
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    applied_tables: &Mutex<HashSet<DuckLakeTableName>>,
    inline_sampler: &DuckLakePendingInlineSizeSampler,
) {
    if let Err(error) = record_catalog_maintenance_metrics(metadata_pg_pool, metadata_schema).await
    {
        warn!(error = %error, "ducklake catalog maintenance metrics collection failed");
    }

    let table_names = {
        let cache = applied_tables.lock();
        cache.iter().cloned().collect::<Vec<_>>()
    };

    for table_name in table_names {
        if let Err(error) =
            record_table_storage_metrics(metadata_pg_pool, metadata_schema, table_name.clone())
                .await
        {
            warn!(
                table = %table_name,
                error = %error,
                "ducklake table storage metrics collection failed"
            );
        }

        if let Err(error) = inline_sampler.sample_table(&table_name).await {
            warn!(
                table = %table_name,
                error = %error,
                "ducklake table active inlined data metrics collection failed"
            );
        }
    }
}

/// Samples storage health for one table without affecting the write path.
async fn record_table_storage_metrics(
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    table_name: DuckLakeTableName,
) -> EtlResult<()> {
    let metrics =
        query_table_storage_metrics(metadata_pg_pool, metadata_schema, &table_name).await?;
    let DuckLakeTableStorageMetrics {
        active_data_files,
        active_data_bytes,
        active_delete_files,
        active_delete_bytes,
        ..
    } = &metrics;
    let active_data_files = (*active_data_files).max(0) as f64;
    let active_data_bytes = (*active_data_bytes).max(0) as f64;
    let active_delete_files = (*active_delete_files).max(0) as f64;
    let active_delete_bytes = (*active_delete_bytes).max(0) as f64;
    let small_file_ratio = metrics.small_file_ratio();
    let average_data_file_size_bytes = metrics.average_data_file_size_bytes();
    let deleted_row_ratio = metrics.deleted_row_ratio();

    histogram!(ETL_DUCKLAKE_TABLE_ACTIVE_DATA_FILES).record(active_data_files);
    histogram!(ETL_DUCKLAKE_TABLE_ACTIVE_DATA_BYTES).record(active_data_bytes);
    histogram!(ETL_DUCKLAKE_TABLE_ACTIVE_DATA_FILE_AVG_SIZE_BYTES)
        .record(average_data_file_size_bytes);
    histogram!(ETL_DUCKLAKE_TABLE_SMALL_FILE_RATIO).record(small_file_ratio);
    histogram!(ETL_DUCKLAKE_TABLE_ACTIVE_DELETE_FILES).record(active_delete_files);
    histogram!(ETL_DUCKLAKE_TABLE_ACTIVE_DELETE_BYTES).record(active_delete_bytes);
    histogram!(ETL_DUCKLAKE_TABLE_DELETED_ROW_RATIO).record(deleted_row_ratio);

    Ok(())
}

/// Samples global snapshot and deletion backlog gauges.
async fn record_catalog_maintenance_metrics(
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
) -> EtlResult<()> {
    let metrics = query_catalog_maintenance_metrics(metadata_pg_pool, metadata_schema).await?;
    let DuckLakeCatalogMaintenanceMetrics {
        active_data_files_total,
        snapshots_total,
        oldest_snapshot_age_seconds,
        files_scheduled_for_deletion_total,
        files_scheduled_for_deletion_bytes,
        oldest_scheduled_deletion_age_seconds,
    } = metrics;
    gauge!(ETL_DUCKLAKE_ACTIVE_DATA_FILES_TOTAL).set(active_data_files_total.max(0) as f64);
    gauge!(ETL_DUCKLAKE_SNAPSHOTS_TOTAL).set(snapshots_total.max(0) as f64);
    gauge!(ETL_DUCKLAKE_OLDEST_SNAPSHOT_AGE_SECONDS).set(oldest_snapshot_age_seconds.max(0) as f64);
    gauge!(ETL_DUCKLAKE_FILES_SCHEDULED_FOR_DELETION_TOTAL)
        .set(files_scheduled_for_deletion_total.max(0) as f64);
    gauge!(ETL_DUCKLAKE_FILES_SCHEDULED_FOR_DELETION_BYTES)
        .set(files_scheduled_for_deletion_bytes.max(0) as f64);
    gauge!(ETL_DUCKLAKE_OLDEST_SCHEDULED_DELETION_AGE_SECONDS)
        .set(oldest_scheduled_deletion_age_seconds.max(0) as f64);

    Ok(())
}

/// Returns table-level storage health from the DuckLake metadata tables.
pub(super) async fn query_table_storage_metrics(
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
    table_name: &DuckLakeTableName,
) -> EtlResult<DuckLakeTableStorageMetrics> {
    let sql = table_storage_metrics_query(metadata_schema);
    let (
        active_data_files,
        active_data_bytes,
        small_data_files,
        active_data_rows,
        active_delete_files,
        active_delete_bytes,
        deleted_rows,
    ): (i64, i64, i64, i64, i64, i64, i64) = metadata_pg_pool
        .read("table_storage_metrics", (sql, table_name), |connection, (sql, table_name)| {
            Box::pin(
                sqlx::query_as(AssertSqlSafe(sql.as_str()))
                    .persistent(false)
                    .bind(table_name.schema())
                    .bind(table_name.table())
                    .bind(table_name.namespace())
                    .fetch_one(connection),
            )
        })
        .await
        .map_err(|source| {
            classified_error_with_detail(
                ErrorKind::DestinationQueryFailed,
                "DuckLake table storage metrics query failed",
                format!("table={table_name}, metadata_schema={metadata_schema}"),
                source,
            )
        })?;

    Ok(DuckLakeTableStorageMetrics {
        active_data_files,
        active_data_bytes,
        small_data_files,
        active_data_rows,
        active_delete_files,
        active_delete_bytes,
        deleted_rows,
    })
}

/// Returns global maintenance backlog metrics from the DuckLake metadata
/// tables.
pub(super) async fn query_catalog_maintenance_metrics(
    metadata_pg_pool: &DuckLakeMetadataPool,
    metadata_schema: &str,
) -> EtlResult<DuckLakeCatalogMaintenanceMetrics> {
    let sql = catalog_maintenance_metrics_query(metadata_schema);
    let now_epoch_ms = Utc::now().timestamp_millis();
    let (
        active_data_files_total,
        snapshots_total,
        oldest_snapshot_epoch_ms,
        files_scheduled_for_deletion_total,
        files_scheduled_for_deletion_bytes,
        oldest_scheduled_deletion_epoch_ms,
    ): (i64, i64, Option<i64>, i64, i64, Option<i64>) = metadata_pg_pool
        .read("catalog_maintenance_metrics", sql, |connection, sql| {
            Box::pin(
                sqlx::query_as(AssertSqlSafe(sql.as_str())).persistent(false).fetch_one(connection),
            )
        })
        .await
        .map_err(|source| {
            classified_error_with_detail(
                ErrorKind::DestinationQueryFailed,
                "DuckLake catalog maintenance metrics query failed",
                format!("metadata_schema={metadata_schema}"),
                source,
            )
        })?;

    Ok(DuckLakeCatalogMaintenanceMetrics {
        active_data_files_total,
        snapshots_total,
        oldest_snapshot_age_seconds: epoch_age_seconds(now_epoch_ms, oldest_snapshot_epoch_ms),
        files_scheduled_for_deletion_total,
        files_scheduled_for_deletion_bytes,
        oldest_scheduled_deletion_age_seconds: epoch_age_seconds(
            now_epoch_ms,
            oldest_scheduled_deletion_epoch_ms,
        ),
    })
}

/// Returns the SQL query used to sample table-level storage health.
fn table_storage_metrics_query(metadata_schema: &str) -> String {
    let namespace_filter = table_namespace_filter(metadata_schema);
    let metadata_schema = quote_identifier(metadata_schema);
    let ducklake_schema = quote_identifier("ducklake_schema");
    let ducklake_table = quote_identifier("ducklake_table");
    let ducklake_data_file = quote_identifier("ducklake_data_file");
    let ducklake_delete_file = quote_identifier("ducklake_delete_file");

    format!(
        r#"WITH target_table AS (
             SELECT t.table_id
             FROM {metadata_schema}.{ducklake_table} AS t
             JOIN {metadata_schema}.{ducklake_schema} AS s ON s.schema_id = t.schema_id
             WHERE t.end_snapshot IS NULL
               AND s.end_snapshot IS NULL
               AND s.schema_name = $1
               AND t.table_name = $2
               AND {namespace_filter}
             LIMIT 1
         ),
         data_stats AS (
             SELECT
                 COUNT(*)::BIGINT AS active_data_files,
                 COALESCE(SUM(file_size_bytes), 0)::BIGINT AS active_data_bytes,
                 COALESCE(SUM(CASE WHEN file_size_bytes < {SMALL_FILE_SIZE_BYTES} THEN 1 ELSE 0 END), 0)::BIGINT AS small_data_files,
                 COALESCE(SUM(record_count), 0)::BIGINT AS active_data_rows
             FROM {metadata_schema}.{ducklake_data_file}
             WHERE end_snapshot IS NULL AND table_id = (SELECT table_id FROM target_table)
         ),
         delete_stats AS (
             SELECT
                 COUNT(*)::BIGINT AS active_delete_files,
                 COALESCE(SUM(file_size_bytes), 0)::BIGINT AS active_delete_bytes,
                 COALESCE(SUM(delete_count), 0)::BIGINT AS deleted_rows
             FROM {metadata_schema}.{ducklake_delete_file}
             WHERE end_snapshot IS NULL AND table_id = (SELECT table_id FROM target_table)
         )
         SELECT
             active_data_files,
             active_data_bytes,
             small_data_files,
             active_data_rows,
             active_delete_files,
             active_delete_bytes,
             deleted_rows
         FROM data_stats CROSS JOIN delete_stats;"#
    )
}

/// Returns the SQL query used to sample global DuckLake catalog backlog.
fn catalog_maintenance_metrics_query(metadata_schema: &str) -> String {
    let metadata_schema = quote_identifier(metadata_schema);
    let ducklake_data_file = quote_identifier("ducklake_data_file");
    let ducklake_snapshot = quote_identifier("ducklake_snapshot");
    let ducklake_files_scheduled_for_deletion =
        quote_identifier("ducklake_files_scheduled_for_deletion");

    format!(
        r#"WITH active_data_file_stats AS (
             SELECT COUNT(*)::BIGINT AS active_data_files_total
             FROM {metadata_schema}.{ducklake_data_file}
             WHERE end_snapshot IS NULL
         ),
         snapshot_stats AS (
             SELECT
                 COUNT(*)::BIGINT AS snapshots_total,
                 MIN((EXTRACT(EPOCH FROM snapshot_time) * 1000)::BIGINT) AS oldest_snapshot_epoch_ms
             FROM {metadata_schema}.{ducklake_snapshot}
         ),
         scheduled_deletion_stats AS (
             SELECT
                 COUNT(*)::BIGINT AS files_scheduled_for_deletion_total,
                 COALESCE(SUM(data_files.file_size_bytes), 0)::BIGINT AS files_scheduled_for_deletion_bytes,
                 MIN((EXTRACT(EPOCH FROM scheduled.schedule_start) * 1000)::BIGINT) AS oldest_scheduled_deletion_epoch_ms
             FROM {metadata_schema}.{ducklake_files_scheduled_for_deletion} AS scheduled
             LEFT JOIN {metadata_schema}.{ducklake_data_file} AS data_files USING (data_file_id)
         )
         SELECT
             active_data_files_total,
             snapshots_total,
             oldest_snapshot_epoch_ms,
             files_scheduled_for_deletion_total,
             files_scheduled_for_deletion_bytes,
             oldest_scheduled_deletion_epoch_ms
         FROM active_data_file_stats
         CROSS JOIN snapshot_stats
         CROSS JOIN scheduled_deletion_stats;"#
    )
}

fn epoch_age_seconds(now_epoch_ms: i64, oldest_epoch_ms: Option<i64>) -> i64 {
    oldest_epoch_ms.map_or(0, |epoch_ms| now_epoch_ms.saturating_sub(epoch_ms) / 1_000)
}

/// Resolves the schema name that DuckLake uses inside its hidden metadata
/// catalog.
pub(super) fn resolve_ducklake_metadata_schema_blocking(
    conn: &duckdb::Connection,
) -> EtlResult<String> {
    let metadata_catalog = format!("__ducklake_metadata_{LAKE_CATALOG}");
    let sql = format!(
        r#"SELECT table_schema
           FROM information_schema.tables
           WHERE table_catalog = {}
             AND table_name = 'ducklake_snapshot'
           ORDER BY CASE
               WHEN table_schema = 'main' THEN 0
               WHEN table_schema = 'ducklake' THEN 1
               ELSE 2
           END,
           table_schema
           LIMIT 1;"#,
        quote_literal(&metadata_catalog),
    );
    conn.query_row(&sql, [], |row| row.get::<_, String>(0)).map_err(|err| {
        classified_error_with_detail(
            ErrorKind::DestinationQueryFailed,
            "DuckLake metadata schema query failed",
            format_query_error_detail(&sql),
            RedactedDuckDbError::from(err),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_storage_metrics_query_qualifies_metadata_tables() {
        let sql = table_storage_metrics_query("duck'lake");

        assert!(sql.contains("ducklake_table"));
        assert!(sql.contains("ducklake_data_file"));
        assert!(sql.contains("ducklake_delete_file"));
        assert!(sql.contains(r#""duck'lake""#));
        assert!(sql.contains("s.schema_name = $1"));
        assert!(sql.contains("t.table_name = $2"));
    }

    #[test]
    fn catalog_maintenance_metrics_query_qualifies_metadata_tables() {
        let sql = catalog_maintenance_metrics_query("duck'lake");

        assert!(sql.contains("ducklake_data_file"));
        assert!(sql.contains("ducklake_snapshot"));
        assert!(sql.contains("ducklake_files_scheduled_for_deletion"));
        assert!(sql.contains(r#""duck'lake""#));
    }
}
