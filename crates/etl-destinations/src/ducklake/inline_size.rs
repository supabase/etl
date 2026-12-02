use etl::error::{ErrorKind, EtlResult};
use etl_maintenance::ducklake::{DuckLakeMetadataPool, pending_inline_data_bytes_query};
use metrics::gauge;
use sqlx::AssertSqlSafe;

use crate::{
    ducklake::{
        DuckLakeTableName,
        metrics::{ETL_DUCKLAKE_TABLE_ACTIVE_INLINED_DATA_BYTES, TABLE_LABEL},
    },
    retry::classified_error,
};

/// Pending inlined bytes sampled from the Postgres DuckLake catalog.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(super) struct DuckLakePendingInlineDataSizes {
    pub(super) inlined_bytes: u64,
}

/// Postgres-backed sampler for DuckLake inlined catalog table sizes.
#[derive(Clone)]
pub(super) struct DuckLakePendingInlineSizeSampler {
    metadata_schema: String,
    pool: DuckLakeMetadataPool,
}

impl DuckLakePendingInlineSizeSampler {
    /// Builds a sampler backed by the shared DuckLake metadata pool.
    pub(super) fn new(metadata_schema: String, pool: DuckLakeMetadataPool) -> Self {
        Self { metadata_schema, pool }
    }

    /// Samples pending inlined bytes for one DuckLake table.
    pub(super) async fn sample_table(
        &self,
        table_name: &DuckLakeTableName,
    ) -> EtlResult<DuckLakePendingInlineDataSizes> {
        let sql = pending_inline_data_bytes_query(&self.metadata_schema);
        let inlined_bytes: i64 = self
            .pool
            .read("inline_size", (sql, table_name), |connection, (sql, table_name)| {
                Box::pin(
                    sqlx::query_scalar(AssertSqlSafe(sql.as_str()))
                        .persistent(false)
                        .bind(table_name.schema())
                        .bind(table_name.table())
                        .bind(table_name.namespace())
                        .fetch_one(connection),
                )
            })
            .await
            .map_err(|source| {
                classified_error(
                    ErrorKind::DestinationQueryFailed,
                    "DuckLake inline-size sampler query failed",
                    source,
                )
            })?;
        Ok(record_pending_inline_data_sizes(inlined_bytes, &table_name.metric_label()))
    }
}

/// Records sampled pending inlined bytes for one table.
fn record_pending_inline_data_sizes(
    inlined_bytes: i64,
    table_name: &str,
) -> DuckLakePendingInlineDataSizes {
    let inlined_bytes = inlined_bytes.max(0) as u64;
    gauge!(ETL_DUCKLAKE_TABLE_ACTIVE_INLINED_DATA_BYTES, TABLE_LABEL => table_name.to_owned())
        .set(inlined_bytes as f64);
    DuckLakePendingInlineDataSizes { inlined_bytes }
}

#[cfg(test)]
#[path = "inline_size_test.rs"]
mod tests;
