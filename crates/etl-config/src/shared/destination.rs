use std::{
    collections::HashSet,
    num::{NonZeroU16, NonZeroU64},
};

use secrecy::SecretString;
use serde::{Deserialize, Serialize};
#[cfg(feature = "utoipa")]
use utoipa::ToSchema;

use crate::{
    clickhouse::ClickHouseUrl,
    shared::{
        DuckLakeTablePartitioningConfig, Validate, ValidationError,
        validate_ducklake_table_namespace,
    },
};

const fn default_connection_pool_size() -> NonZeroU16 {
    DestinationConfig::DEFAULT_CONNECTION_POOL_SIZE
}

const fn default_ducklake_pool_size() -> NonZeroU16 {
    DestinationConfig::DEFAULT_DUCKLAKE_POOL_SIZE
}

/// Default DuckLake target data-file size.
pub const DEFAULT_DUCKLAKE_TARGET_FILE_SIZE: &str = "256MiB";
/// Default DuckLake Parquet row-group byte limit.
pub const DEFAULT_DUCKLAKE_PARQUET_ROW_GROUP_SIZE_BYTES: &str = "128MiB";
/// Default DuckLake Parquet row-group row limit.
pub const DEFAULT_DUCKLAKE_PARQUET_ROW_GROUP_SIZE: &str = "2500000";

/// DuckLake writer options shared by replication and external maintenance.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DuckLakeWriterConfig {
    target_file_size: Option<String>,
    parquet_row_group_size_bytes: Option<String>,
    parquet_row_group_size: Option<String>,
}

impl DuckLakeWriterConfig {
    /// Creates DuckLake writer configuration from optional overrides.
    pub fn new(
        target_file_size: Option<String>,
        parquet_row_group_size_bytes: Option<String>,
        parquet_row_group_size: Option<String>,
    ) -> Self {
        Self { target_file_size, parquet_row_group_size_bytes, parquet_row_group_size }
    }

    /// Returns the configured target data-file size or its default.
    pub fn target_file_size(&self) -> &str {
        self.target_file_size.as_deref().unwrap_or(DEFAULT_DUCKLAKE_TARGET_FILE_SIZE)
    }

    /// Returns the configured Parquet row-group byte limit or its default.
    pub fn parquet_row_group_size_bytes(&self) -> &str {
        self.parquet_row_group_size_bytes
            .as_deref()
            .unwrap_or(DEFAULT_DUCKLAKE_PARQUET_ROW_GROUP_SIZE_BYTES)
    }

    /// Returns the configured Parquet row-group row limit or its default.
    pub fn parquet_row_group_size(&self) -> &str {
        self.parquet_row_group_size.as_deref().unwrap_or(DEFAULT_DUCKLAKE_PARQUET_ROW_GROUP_SIZE)
    }
}

/// Per-table creation options for BigQuery destinations.
///
/// Applied only when a table is created or recreated (first replication, a
/// replication state reset, or a source `TRUNCATE`), never to a table that
/// already exists.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
pub struct BigQueryTableOptionsConfig {
    /// Source tables whose BigQuery counterparts use custom physical layouts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tables: Vec<BigQueryTableOptions>,
}

impl BigQueryTableOptionsConfig {
    /// Returns whether no table creation options are configured.
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }
}

impl Validate for BigQueryTableOptionsConfig {
    fn validate(&self) -> Result<(), ValidationError> {
        // Keep this limited to ETL-owned invariants. BigQuery validates
        // destination-specific column rules and limits when it executes DDL.
        let mut table_ids = HashSet::with_capacity(self.tables.len());

        for (table_index, table) in self.tables.iter().enumerate() {
            let table_field = format!("table_options.tables[{table_index}]");

            if !table_ids.insert(table.table_id) {
                return Err(ValidationError::InvalidFieldValue {
                    field: format!("{table_field}.table_id"),
                    constraint: format!(
                        "must be unique; table id {} is configured more than once",
                        table.table_id
                    ),
                });
            }

            if table.partition_by.is_none() && table.cluster_by.is_empty() {
                return Err(ValidationError::InvalidFieldValue {
                    field: table_field,
                    constraint: "must configure partition_by, cluster_by, or both".to_owned(),
                });
            }

            if let Some(partition_by) = &table.partition_by {
                validate_bigquery_partition_by(partition_by, &table_field)?;
            }

            for (column_index, column) in table.cluster_by.iter().enumerate() {
                validate_bigquery_column_name(
                    column,
                    &format!("{table_field}.cluster_by[{column_index}]"),
                )?;
            }
        }

        Ok(())
    }
}

/// Validates one BigQuery partitioning configuration.
fn validate_bigquery_partition_by(
    partition_by: &BigQueryPartitionBy,
    table_field: &str,
) -> Result<(), ValidationError> {
    match partition_by {
        BigQueryPartitionBy::TimeColumn { column, .. } => {
            validate_bigquery_column_name(column, &format!("{table_field}.partition_by.column"))
        }
        BigQueryPartitionBy::IntegerRange { column, start, end, interval } => {
            validate_bigquery_column_name(column, &format!("{table_field}.partition_by.column"))?;

            if start >= end {
                return Err(ValidationError::InvalidFieldValue {
                    field: format!("{table_field}.partition_by.end"),
                    constraint: "must be greater than partition_by.start".to_owned(),
                });
            }

            if *interval <= 0 {
                return Err(ValidationError::InvalidFieldValue {
                    field: format!("{table_field}.partition_by.interval"),
                    constraint: "must be greater than 0".to_owned(),
                });
            }

            Ok(())
        }
        BigQueryPartitionBy::IngestionTime { .. } => Ok(()),
    }
}

/// Validates that an ETL table option names a column.
fn validate_bigquery_column_name(column: &str, field: &str) -> Result<(), ValidationError> {
    if column.is_empty() {
        return Err(ValidationError::InvalidFieldValue {
            field: field.to_owned(),
            constraint: "must not be empty".to_owned(),
        });
    }

    Ok(())
}

/// BigQuery creation options for one source table.
///
/// At least one of [`Self::partition_by`] or [`Self::cluster_by`] must be
/// configured.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
pub struct BigQueryTableOptions {
    /// Source PostgreSQL table OID, stable across renames for the relation's
    /// lifetime.
    pub table_id: u32,
    /// Optional BigQuery partitioning configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition_by: Option<BigQueryPartitionBy>,
    /// Ordered BigQuery clustering columns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub cluster_by: Vec<String>,
}

/// Supported BigQuery table partitioning strategies.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BigQueryPartitionBy {
    /// Partition by a replicated `DATE`, `TIMESTAMP`, or `DATETIME` column.
    TimeColumn {
        /// Source column name.
        column: String,
        /// Partition granularity.
        #[serde(default)]
        granularity: BigQueryTimePartitionGranularity,
    },
    /// Partition by ranges of a replicated integer column.
    IntegerRange {
        /// Source column name.
        column: String,
        /// Inclusive start of the first partition range.
        start: i64,
        /// Exclusive end of the last partition range.
        end: i64,
        /// Width of each partition range.
        interval: i64,
    },
    /// Partition by the time at which BigQuery ingests each row.
    IngestionTime {
        /// Partition granularity.
        #[serde(default)]
        granularity: BigQueryTimePartitionGranularity,
    },
}

/// Time granularity for BigQuery time-based partitioning.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum BigQueryTimePartitionGranularity {
    /// Hourly partitions.
    Hour,
    /// Daily partitions.
    #[default]
    Day,
    /// Monthly partitions.
    Month,
    /// Yearly partitions.
    Year,
}

/// Table engine used by the ClickHouse destination when creating replicated
/// tables.
///
/// `ReplacingMergeTree` (default) gives current-state reads via `FINAL` and
/// reclaims deleted rows on `OPTIMIZE ... FINAL CLEANUP`. `MergeTree` is an
/// append-only event-log layout retained for PK-less source tables. It stores
/// source ordering in `cdc_lsn` and `cdc_tx_ordinal`.
///
/// Applied only when a table is created or recreated. ClickHouse cannot alter a
/// table's engine, so a mismatch against an existing table is a write error,
/// not a silent no-op.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum ClickHouseEngine {
    MergeTree,
    #[default]
    ReplacingMergeTree,
}

impl ClickHouseEngine {
    /// The literal engine name ClickHouse uses in `system.tables.engine` and in
    /// `CREATE TABLE ... ENGINE = <name>(...)`. Distinct from the snake_case
    /// form used in YAML / CLI (`merge_tree`, `replacing_merge_tree`).
    pub const fn as_clickhouse_str(self) -> &'static str {
        match self {
            ClickHouseEngine::MergeTree => "MergeTree",
            ClickHouseEngine::ReplacingMergeTree => "ReplacingMergeTree",
        }
    }

    /// Minimum ClickHouse server `(major, minor)` required to support this
    /// engine, or `None` if any version works.
    ///
    /// `ReplacingMergeTree` requires >= 23.5 because earlier versions reject
    /// the `(version, is_deleted)` argument pair we emit.
    pub const fn min_server_version(self) -> Option<(u32, u32)> {
        match self {
            ClickHouseEngine::MergeTree => None,
            ClickHouseEngine::ReplacingMergeTree => Some((23, 5)),
        }
    }
}

/// Runtime backend used for DuckLake external maintenance coordination.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum DuckLakeMaintenanceMode {
    #[default]
    Disabled,
    Kubernetes,
    Postgres,
}

/// Experimental buffering configuration for DuckLake initial-copy writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
pub struct DuckLakeCopyBufferConfig {
    /// Whether initial-copy batches are staged before being committed.
    #[serde(default = "DuckLakeCopyBufferConfig::default_enabled")]
    pub enabled: bool,
    /// Approximate staged row bytes that trigger one DuckLake commit.
    ///
    /// The default is 256 MiB (268,435,456 bytes).
    #[serde(default = "DuckLakeCopyBufferConfig::default_target_bytes")]
    #[cfg_attr(feature = "utoipa", schema(value_type = u64))]
    pub target_bytes: NonZeroU64,
    /// Maximum approximate staged row bytes accepted across all copied tables.
    ///
    /// The default is 1 GiB (1,073,741,824 bytes). The hard maximum is one byte
    /// below 4 GiB because byte reservations use a `u32` permit count.
    #[serde(default = "DuckLakeCopyBufferConfig::default_max_total_bytes")]
    pub max_total_bytes: u64,
}

impl DuckLakeCopyBufferConfig {
    /// Default staged byte target for one buffered DuckLake commit: 256 MiB.
    pub const DEFAULT_TARGET_BYTES: NonZeroU64 = NonZeroU64::new(256 * 1024 * 1024).unwrap();
    /// Default process-wide byte limit for accepted DuckLake copy rows: 1 GiB.
    pub const DEFAULT_MAX_TOTAL_BYTES: u64 = 1024 * 1024 * 1024;

    /// Returns whether buffered initial-copy writes are enabled by default.
    const fn default_enabled() -> bool {
        true
    }

    /// Returns the default staged byte target for one buffered commit.
    const fn default_target_bytes() -> NonZeroU64 {
        Self::DEFAULT_TARGET_BYTES
    }

    /// Returns the default process-wide byte limit for buffered copy rows.
    const fn default_max_total_bytes() -> u64 {
        Self::DEFAULT_MAX_TOTAL_BYTES
    }

    /// Returns whether this configuration matches the default policy.
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

impl Default for DuckLakeCopyBufferConfig {
    fn default() -> Self {
        Self {
            enabled: Self::default_enabled(),
            target_bytes: Self::DEFAULT_TARGET_BYTES,
            max_total_bytes: Self::DEFAULT_MAX_TOTAL_BYTES,
        }
    }
}

impl Validate for DuckLakeCopyBufferConfig {
    fn validate(&self) -> Result<(), ValidationError> {
        if self.max_total_bytes < self.target_bytes.get() {
            return Err(ValidationError::InvalidFieldValue {
                field: "copy_buffer.max_total_bytes".to_owned(),
                constraint: "must be greater than or equal to copy_buffer.target_bytes".to_owned(),
            });
        }

        if self.max_total_bytes > u64::from(u32::MAX) {
            return Err(ValidationError::InvalidFieldValue {
                field: "copy_buffer.max_total_bytes".to_owned(),
                constraint: format!("must be less than or equal to {}", u32::MAX),
            });
        }

        Ok(())
    }
}

/// Per-table sort-order configuration for DuckLake destinations.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
pub struct DuckLakeTableSortingConfig {
    /// Source tables whose DuckLake counterparts should have a sort order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tables: Vec<DuckLakeTableSortConfig>,
}

impl DuckLakeTableSortingConfig {
    /// Returns whether no table sort orders are configured.
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty()
    }
}

impl Validate for DuckLakeTableSortingConfig {
    fn validate(&self) -> Result<(), ValidationError> {
        let mut table_keys = HashSet::with_capacity(self.tables.len());

        for (table_index, table) in self.tables.iter().enumerate() {
            let key = (table.schema.as_str(), table.table.as_str());

            if !table_keys.insert(key) {
                return Err(ValidationError::InvalidFieldValue {
                    field: format!("table_sorting.tables[{table_index}]"),
                    constraint: format!(
                        "must be unique; table {}.{} is configured more than once",
                        table.schema, table.table
                    ),
                });
            }
        }

        Ok(())
    }
}

/// Sort-order configuration for one source table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
pub struct DuckLakeTableSortConfig {
    /// Source PostgreSQL schema name.
    pub schema: String,
    /// Source PostgreSQL table name.
    pub table: String,
    /// Columns used by the DuckLake sort order.
    pub sort_by: DuckLakeSortBy,
}

/// Selector used to resolve a DuckLake table's sort columns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DuckLakeSortBy {
    /// Explicitly remove this table's sort order.
    None,

    /// Use the explicitly configured columns in their listed order.
    Columns {
        /// Ordered sort columns.
        columns: Vec<DuckLakeSortColumn>,
    },
    /// Use the source PostgreSQL primary-key columns in key-definition order.
    PrimaryKey,
}

/// One column in an explicit DuckLake sort order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
pub struct DuckLakeSortColumn {
    /// Source column name.
    pub name: String,
    /// Sort direction.
    #[serde(default)]
    pub direction: DuckLakeSortDirection,
    /// Optional null placement. DuckLake's default is used when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nulls: Option<DuckLakeSortNulls>,
}

/// Direction of a DuckLake sort column.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum DuckLakeSortDirection {
    /// Sort values in ascending order.
    #[default]
    Asc,
    /// Sort values in descending order.
    Desc,
}

/// Null placement for a DuckLake sort column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "utoipa", derive(ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum DuckLakeSortNulls {
    /// Place null values before non-null values.
    First,
    /// Place null values after non-null values.
    Last,
}

/// Supported product destination kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DestinationKind {
    /// Google BigQuery destination.
    BigQuery,
    /// ClickHouse destination.
    ClickHouse,
    /// DuckLake destination.
    Ducklake,
    /// Snowflake destination.
    Snowflake,
}

impl DestinationKind {
    /// Returns the stable destination name used in metrics and tags.
    pub const fn as_str(self) -> &'static str {
        match self {
            DestinationKind::BigQuery => "bigquery",
            DestinationKind::ClickHouse => "clickhouse",
            DestinationKind::Ducklake => "ducklake",
            DestinationKind::Snowflake => "snowflake",
        }
    }
}

/// Configuration for supported ETL data destinations.
///
/// Specifies the destination type and its associated configuration parameters.
/// Each variant corresponds to a different supported destination system.
///
/// This intentionally does not implement [`Serialize`] to avoid accidentally
/// leaking secrets in the config into serialized forms.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "snake_case")]
#[expect(
    clippy::large_enum_variant,
    reason = "One configuration is stored per pipeline; keep the existing unboxed config API"
)]
pub enum DestinationConfig {
    /// Google BigQuery destination configuration.
    ///
    /// Use this variant to configure a BigQuery destination, including project
    /// and dataset identifiers, service account credentials, and optional
    /// staleness settings.
    BigQuery {
        /// Google Cloud project identifier.
        project_id: String,
        /// BigQuery dataset identifier.
        dataset_id: String,
        /// Service account key for authenticating with BigQuery.
        service_account_key: SecretString,
        /// Maximum staleness in minutes for BigQuery CDC reads.
        ///
        /// If not set, the default staleness behavior is used. See
        /// <https://cloud.google.com/bigquery/docs/change-data-capture#create-max-staleness>.
        /// Applied only when the physical table is created or recreated;
        /// changing it does not affect a table that already exists.
        max_staleness_mins: Option<u16>,
        /// Size of the BigQuery Storage Write API connection pool.
        ///
        /// Controls the number of concurrent connections maintained in the pool
        /// for writing to BigQuery. The maximum number of inflight requests is
        /// calculated as `connection_pool_size * 100`, clamped to 100,000.
        ///
        /// A higher connection pool size allows more parallel writes but
        /// consumes more resources. Sizes above 1,000 add connections without
        /// raising the inflight request limit.
        #[serde(default = "default_connection_pool_size")]
        connection_pool_size: NonZeroU16,
        /// Per-table partitioning and clustering, applied only when the
        /// physical table is created or recreated.
        #[serde(default, skip_serializing_if = "BigQueryTableOptionsConfig::is_empty")]
        table_options: BigQueryTableOptionsConfig,
    },
    #[serde(rename = "clickhouse")]
    ClickHouse {
        /// ClickHouse HTTP(S) endpoint URL. Credentials must not be embedded
        /// in it; use `user` and `password`.
        url: ClickHouseUrl,
        /// ClickHouse user name
        user: String,
        /// ClickHouse password (omit for passwordless access)
        password: Option<SecretString>,
        /// ClickHouse target database
        database: String,
        /// Table engine used for replicated tables. Defaults to
        /// `ReplacingMergeTree`; set to `merge_tree` for the append-only
        /// event-log layout. Applied only when a table is created or recreated;
        /// changing it does not affect a table that already exists.
        #[serde(default)]
        engine: ClickHouseEngine,
    },
    Ducklake {
        /// Direct PostgreSQL catalog URL used by DuckDB writers.
        catalog_url: SecretString,
        /// Optional transaction-pooler URL for background SQLx metadata
        /// queries. Uses `catalog_url` when absent or after a pooled read
        /// fails. Destination replay bookkeeping and Postgres
        /// maintenance coordination always use `catalog_url`.
        #[serde(default)]
        catalog_pooler_url: Option<SecretString>,
        /// DuckLake data path.
        data_path: String,
        /// Size of the DuckDB connection pool.
        #[serde(default = "default_ducklake_pool_size")]
        pool_size: NonZeroU16,
        /// Optional S3-compatible storage access key ID.
        s3_access_key_id: Option<SecretString>,
        /// Optional S3-compatible storage secret access key.
        s3_secret_access_key: Option<SecretString>,
        /// Optional S3-compatible storage region.
        s3_region: Option<String>,
        /// Optional S3-compatible storage endpoint.
        s3_endpoint: Option<String>,
        /// Optional S3 URL style.
        s3_url_style: Option<String>,
        /// Optional S3 SSL toggle.
        s3_use_ssl: Option<bool>,
        /// PostgreSQL schema for catalog tables such as `ducklake_snapshot`.
        /// Omit to use the catalog default. This leaves source names intact.
        metadata_schema: Option<String>,
        /// Immutable source namespace above each replicated schema.
        /// ASCII letters must be lowercase; omission preserves the flat layout.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        table_namespace: Option<String>,
        /// Optional DuckLake maintenance target file size.
        maintenance_target_file_size: Option<String>,
        /// Optional Parquet row-group byte limit.
        parquet_row_group_size_bytes: Option<String>,
        /// Optional Parquet row-group row limit.
        parquet_row_group_size: Option<String>,
        /// Optional DuckLake snapshot-retention interval.
        expire_snapshots_older_than: Option<String>,
        /// External maintenance coordination backend.
        #[serde(default)]
        maintenance_mode: DuckLakeMaintenanceMode,
        /// Experimental initial-copy buffering configuration.
        #[serde(default, skip_serializing_if = "DuckLakeCopyBufferConfig::is_default")]
        copy_buffer: DuckLakeCopyBufferConfig,
        /// Optional per-table sort orders applied during DuckLake maintenance.
        #[serde(default, skip_serializing_if = "DuckLakeTableSortingConfig::is_empty")]
        table_sorting: DuckLakeTableSortingConfig,
        /// Explicit per-table partition specifications; omitted tables are
        /// preserved.
        #[serde(default, skip_serializing_if = "DuckLakeTablePartitioningConfig::is_empty")]
        table_partitioning: DuckLakeTablePartitioningConfig,
    },
    Snowflake {
        /// Snowflake account identifier in "ORGNAME-ACCOUNTNAME" format.
        account_id: String,
        /// Snowflake user with RSA public key configured.
        user: String,
        /// RSA private key in PEM format (PKCS#8 or PKCS#1).
        private_key: SecretString,
        /// Optional passphrase for encrypted private key.
        private_key_passphrase: Option<SecretString>,
        /// Target database name.
        database: String,
        /// Target schema name.
        schema: String,
        /// Snowflake role.
        role: Option<String>,
    },
}

impl DestinationConfig {
    /// Default connection pool size for BigQuery destinations.
    pub const DEFAULT_CONNECTION_POOL_SIZE: NonZeroU16 = NonZeroU16::new(4).unwrap();
    /// Default connection pool size for DuckLake destinations.
    pub const DEFAULT_DUCKLAKE_POOL_SIZE: NonZeroU16 = NonZeroU16::new(4).unwrap();

    /// Returns the destination kind represented by this config.
    pub fn kind(&self) -> DestinationKind {
        match self {
            DestinationConfig::BigQuery { .. } => DestinationKind::BigQuery,
            DestinationConfig::ClickHouse { .. } => DestinationKind::ClickHouse,
            DestinationConfig::Ducklake { .. } => DestinationKind::Ducklake,
            DestinationConfig::Snowflake { .. } => DestinationKind::Snowflake,
        }
    }
}

impl Validate for DestinationConfig {
    fn validate(&self) -> Result<(), ValidationError> {
        match self {
            DestinationConfig::BigQuery { table_options, .. } => table_options.validate(),
            DestinationConfig::Ducklake {
                copy_buffer,
                table_sorting,
                table_partitioning,
                table_namespace,
                ..
            } => {
                copy_buffer.validate()?;
                validate_ducklake_table_namespace(table_namespace.as_deref())?;
                table_sorting.validate()?;
                table_partitioning.validate()
            }
            DestinationConfig::ClickHouse { .. } | DestinationConfig::Snowflake { .. } => Ok(()),
        }
    }
}

/// Same as [`DestinationConfig`] but without secrets. This type implements
/// [`Serialize`] because it does not contains secrets so is safe to serialize.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DestinationConfigWithoutSecrets {
    /// Google BigQuery destination configuration.
    ///
    /// Use this variant to configure a BigQuery destination, including project
    /// and dataset identifiers, service account credentials, and optional
    /// staleness settings.
    BigQuery {
        /// Google Cloud project identifier.
        project_id: String,
        /// BigQuery dataset identifier.
        dataset_id: String,
        /// Maximum staleness in minutes for BigQuery CDC reads.
        ///
        /// If not set, the default staleness behavior is used. See
        /// <https://cloud.google.com/bigquery/docs/change-data-capture#create-max-staleness>.
        /// Applied only when the physical table is created or recreated;
        /// changing it does not affect a table that already exists.
        #[serde(skip_serializing_if = "Option::is_none")]
        max_staleness_mins: Option<u16>,
        /// Size of the BigQuery Storage Write API connection pool.
        ///
        /// Controls the number of concurrent connections maintained in the pool
        /// for writing to BigQuery. The maximum number of inflight requests is
        /// calculated as `connection_pool_size * 100`, clamped to 100,000.
        ///
        /// A higher connection pool size allows more parallel writes but
        /// consumes more resources. Sizes above 1,000 add connections without
        /// raising the inflight request limit.
        #[serde(default = "default_connection_pool_size")]
        connection_pool_size: NonZeroU16,
        /// Per-table partitioning and clustering, applied only when the
        /// physical table is created or recreated.
        #[serde(default, skip_serializing_if = "BigQueryTableOptionsConfig::is_empty")]
        table_options: BigQueryTableOptionsConfig,
    },
    #[serde(rename = "clickhouse")]
    ClickHouse {
        /// ClickHouse HTTP(S) endpoint URL, guaranteed free of credentials.
        url: ClickHouseUrl,
        /// ClickHouse user name
        user: String,
        /// ClickHouse target database
        database: String,
        /// Table engine used for replicated tables. Defaults to
        /// `ReplacingMergeTree`; set to `merge_tree` for the append-only
        /// event-log layout. Applied only when a table is created or recreated;
        /// changing it does not affect a table that already exists.
        #[serde(default)]
        engine: ClickHouseEngine,
    },
    Ducklake {
        /// DuckLake data path.
        data_path: String,
        /// Size of the DuckDB connection pool.
        #[serde(default = "default_ducklake_pool_size")]
        pool_size: NonZeroU16,
        /// Optional S3-compatible storage region.
        s3_region: Option<String>,
        /// Optional S3-compatible storage endpoint.
        s3_endpoint: Option<String>,
        /// Optional S3 URL style.
        s3_url_style: Option<String>,
        /// Optional S3 SSL toggle.
        s3_use_ssl: Option<bool>,
        /// PostgreSQL schema for catalog tables such as `ducklake_snapshot`.
        /// Omit to use the catalog default. This leaves source names intact.
        metadata_schema: Option<String>,
        /// Immutable source namespace above each replicated schema.
        /// ASCII letters must be lowercase; omission preserves the flat layout.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        table_namespace: Option<String>,
        /// Optional DuckLake maintenance target file size.
        maintenance_target_file_size: Option<String>,
        /// Optional Parquet row-group byte limit.
        parquet_row_group_size_bytes: Option<String>,
        /// Optional Parquet row-group row limit.
        parquet_row_group_size: Option<String>,
        /// Optional DuckLake snapshot-retention interval.
        expire_snapshots_older_than: Option<String>,
        /// External maintenance coordination backend.
        #[serde(default)]
        maintenance_mode: DuckLakeMaintenanceMode,
        /// Experimental initial-copy buffering configuration.
        #[serde(default, skip_serializing_if = "DuckLakeCopyBufferConfig::is_default")]
        copy_buffer: DuckLakeCopyBufferConfig,
        /// Optional per-table sort orders applied during DuckLake maintenance.
        #[serde(default, skip_serializing_if = "DuckLakeTableSortingConfig::is_empty")]
        table_sorting: DuckLakeTableSortingConfig,
        /// Explicit per-table partition specifications; omitted tables are
        /// preserved.
        #[serde(default, skip_serializing_if = "DuckLakeTablePartitioningConfig::is_empty")]
        table_partitioning: DuckLakeTablePartitioningConfig,
    },
    Snowflake {
        /// Snowflake account identifier in "ORGNAME-ACCOUNTNAME" format.
        account_id: String,
        /// Snowflake user with RSA public key configured.
        user: String,
        /// Target database name.
        database: String,
        /// Target schema name.
        schema: String,
        /// Snowflake role.
        #[serde(skip_serializing_if = "Option::is_none")]
        role: Option<String>,
    },
}

impl Validate for DestinationConfigWithoutSecrets {
    fn validate(&self) -> Result<(), ValidationError> {
        match self {
            DestinationConfigWithoutSecrets::BigQuery { table_options, .. } => {
                table_options.validate()
            }
            DestinationConfigWithoutSecrets::Ducklake {
                copy_buffer,
                table_sorting,
                table_partitioning,
                table_namespace,
                ..
            } => {
                copy_buffer.validate()?;
                validate_ducklake_table_namespace(table_namespace.as_deref())?;
                table_sorting.validate()?;
                table_partitioning.validate()
            }
            DestinationConfigWithoutSecrets::ClickHouse { .. }
            | DestinationConfigWithoutSecrets::Snowflake { .. } => Ok(()),
        }
    }
}

impl From<DestinationConfig> for DestinationConfigWithoutSecrets {
    fn from(value: DestinationConfig) -> Self {
        match value {
            DestinationConfig::BigQuery {
                project_id,
                dataset_id,
                service_account_key: _,
                max_staleness_mins,
                connection_pool_size,
                table_options,
            } => DestinationConfigWithoutSecrets::BigQuery {
                project_id,
                dataset_id,
                max_staleness_mins,
                connection_pool_size,
                table_options,
            },
            DestinationConfig::ClickHouse { url, user, password: _, database, engine } => {
                DestinationConfigWithoutSecrets::ClickHouse { url, user, database, engine }
            }
            DestinationConfig::Ducklake {
                catalog_url: _,
                catalog_pooler_url: _,
                data_path,
                pool_size,
                s3_access_key_id: _,
                s3_secret_access_key: _,
                s3_region,
                s3_endpoint,
                s3_url_style,
                s3_use_ssl,
                metadata_schema,
                table_namespace,
                maintenance_target_file_size,
                parquet_row_group_size_bytes,
                parquet_row_group_size,
                expire_snapshots_older_than,
                maintenance_mode,
                copy_buffer,
                table_sorting,
                table_partitioning,
            } => DestinationConfigWithoutSecrets::Ducklake {
                data_path,
                pool_size,
                s3_region,
                s3_endpoint,
                s3_url_style,
                s3_use_ssl,
                metadata_schema,
                table_namespace,
                maintenance_target_file_size,
                parquet_row_group_size_bytes,
                parquet_row_group_size,
                expire_snapshots_older_than,
                maintenance_mode,
                copy_buffer,
                table_sorting,
                table_partitioning,
            },
            DestinationConfig::Snowflake {
                account_id,
                user,
                private_key: _,
                private_key_passphrase: _,
                database,
                schema,
                role,
            } => DestinationConfigWithoutSecrets::Snowflake {
                account_id,
                user,
                database,
                schema,
                role,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{from_value, json};

    use super::*;

    /// Omitted pool sizes keep their defaults and explicit nonzero sizes are
    /// preserved, in both public configuration forms.
    #[test]
    fn destination_pool_sizes_default_and_accept_nonzero_values() {
        for (pool_size, expected_bigquery, expected_ducklake) in [
            (None, DestinationConfig::DEFAULT_CONNECTION_POOL_SIZE.get(), 4),
            (Some(1), 1, 1),
            (Some(32), 32, 32),
        ] {
            let mut bigquery = json!({
                "big_query": {
                    "project_id": "placeholder-project",
                    "dataset_id": "placeholder_dataset",
                    "service_account_key": "{}"
                }
            });
            let mut ducklake = json!({
                "ducklake": {
                    "catalog_url": "postgres://placeholder@catalog.example.com/catalog",
                    "data_path": "s3://example-bucket/"
                }
            });
            if let Some(pool_size) = pool_size {
                bigquery["big_query"]["connection_pool_size"] = json!(pool_size);
                ducklake["ducklake"]["pool_size"] = json!(pool_size);
            }

            let DestinationConfig::BigQuery { connection_pool_size, .. } =
                from_value(bigquery.clone()).unwrap()
            else {
                panic!("expected a BigQuery destination");
            };
            let DestinationConfig::Ducklake { pool_size: ducklake_pool_size, .. } =
                from_value(ducklake.clone()).unwrap()
            else {
                panic!("expected a DuckLake destination");
            };

            assert_eq!(connection_pool_size.get(), expected_bigquery);
            assert_eq!(ducklake_pool_size.get(), expected_ducklake);
            from_value::<DestinationConfigWithoutSecrets>(bigquery).unwrap();
            from_value::<DestinationConfigWithoutSecrets>(ducklake).unwrap();
        }
    }

    /// A zero pool size cannot be represented, so both public configuration
    /// forms reject it while deserializing.
    #[test]
    fn destination_pool_sizes_reject_zero() {
        let bigquery = json!({
            "big_query": {
                "project_id": "placeholder-project",
                "dataset_id": "placeholder_dataset",
                "service_account_key": "{}",
                "connection_pool_size": 0
            }
        });
        let ducklake = json!({
            "ducklake": {
                "catalog_url": "postgres://placeholder@catalog.example.com/catalog",
                "data_path": "s3://example-bucket/",
                "pool_size": 0
            }
        });

        for value in [bigquery, ducklake] {
            from_value::<DestinationConfig>(value.clone()).unwrap_err();
            from_value::<DestinationConfigWithoutSecrets>(value).unwrap_err();
        }
    }

    /// Both public configuration forms reject namespace case aliases.
    #[test]
    fn ducklake_configs_validate_namespace_case() {
        for namespace in [None, Some("projecta"), Some("ProjectA")] {
            let config: DestinationConfig = from_value(json!({
                "ducklake": {
                    "catalog_url": "postgres://placeholder@catalog.example.com/catalog",
                    "data_path": "s3://example-bucket/",
                    "table_namespace": namespace
                }
            }))
            .unwrap();
            let expected_valid = namespace != Some("ProjectA");
            assert_eq!(config.validate().is_ok(), expected_valid);
            assert_eq!(
                DestinationConfigWithoutSecrets::from(config).validate().is_ok(),
                expected_valid
            );
        }
    }

    #[test]
    fn ducklake_writer_config_resolves_defaults_and_overrides() {
        let defaults = DuckLakeWriterConfig::default();
        assert_eq!(defaults.target_file_size(), "256MiB");
        assert_eq!(defaults.parquet_row_group_size_bytes(), "128MiB");
        assert_eq!(defaults.parquet_row_group_size(), "2500000");

        let configured = DuckLakeWriterConfig::new(
            Some("64MB".to_owned()),
            Some("32MB".to_owned()),
            Some("500000".to_owned()),
        );
        assert_eq!(configured.target_file_size(), "64MB");
        assert_eq!(configured.parquet_row_group_size_bytes(), "32MB");
        assert_eq!(configured.parquet_row_group_size(), "500000");
    }

    /// Existing configs stay valid and pooler credentials remain
    /// secret-bearing.
    #[test]
    fn ducklake_catalog_pooler_url_is_optional_and_redacted() {
        let mut json = serde_json::json!({"ducklake": {
            "catalog_url": "postgres://placeholder@direct.example.com/catalog",
            "data_path": "s3://example-bucket/"
        }});
        for pooler in [None, Some("postgres://placeholder@pooler.example.com:6543/catalog")] {
            json["ducklake"]["catalog_pooler_url"] = serde_json::json!(pooler);
            let config: DestinationConfig = serde_json::from_value(json.clone()).unwrap();
            assert!(!format!("{config:?}").contains("pooler.example.com"));
            let DestinationConfig::Ducklake { catalog_pooler_url, .. } = config else {
                unreachable!();
            };
            assert_eq!(catalog_pooler_url.is_some(), pooler.is_some());
        }
        json["ducklake"].as_object_mut().unwrap().remove("catalog_pooler_url");
        let config: DestinationConfig = serde_json::from_value(json).unwrap();
        assert!(matches!(config, DestinationConfig::Ducklake { catalog_pooler_url: None, .. }));
    }

    #[test]
    fn ducklake_without_secrets_omits_catalog_url() {
        let config = DestinationConfig::Ducklake {
            catalog_url: "postgres://user:pass@localhost:5432/ducklake_catalog".to_owned().into(),
            catalog_pooler_url: Some("postgres://placeholder@pooler.example.com/catalog".into()),
            data_path: "s3://bucket/path".to_owned(),
            pool_size: DestinationConfig::DEFAULT_DUCKLAKE_POOL_SIZE,
            s3_access_key_id: None,
            s3_secret_access_key: None,
            s3_region: None,
            s3_endpoint: None,
            s3_url_style: None,
            s3_use_ssl: None,
            metadata_schema: None,
            table_namespace: None,
            maintenance_target_file_size: None,
            parquet_row_group_size_bytes: None,
            parquet_row_group_size: None,
            expire_snapshots_older_than: None,
            maintenance_mode: DuckLakeMaintenanceMode::Kubernetes,
            copy_buffer: DuckLakeCopyBufferConfig::default(),
            table_partitioning: DuckLakeTablePartitioningConfig::default(),
            table_sorting: DuckLakeTableSortingConfig {
                tables: vec![DuckLakeTableSortConfig {
                    schema: "public".to_owned(),
                    table: "events".to_owned(),
                    sort_by: DuckLakeSortBy::PrimaryKey,
                }],
            },
        };

        let without_secrets = DestinationConfigWithoutSecrets::from(config);
        let json = serde_json::to_value(without_secrets).unwrap();
        let serialized = json.to_string();

        assert!(!serialized.contains("catalog_url"));
        assert!(!serialized.contains("catalog_pooler_url"));
        assert!(!serialized.contains("pooler.example.com"));
        assert!(!serialized.contains("user:pass"));
        assert_eq!(
            json["ducklake"]["table_sorting"]["tables"][0]["sort_by"]["kind"],
            "primary_key"
        );
    }

    #[test]
    fn clickhouse_config_rejects_credentials_embedded_in_url() {
        let json = serde_json::json!({
            "clickhouse": {
                "url": "https://alice:s3cr3t@clickhouse.example:8443",
                "user": "alice",
                "password": "s3cr3t",
                "database": "default"
            }
        });

        let err = serde_json::from_value::<DestinationConfig>(json).unwrap_err().to_string();
        assert!(err.contains("must not embed credentials"));
        assert!(!err.contains("s3cr3t"));
    }

    #[test]
    fn clickhouse_without_secrets_serializes_only_the_credential_free_url() {
        let config: DestinationConfig = serde_json::from_value(serde_json::json!({
            "clickhouse": {
                "url": "https://clickhouse.example:8443/proxy",
                "user": "alice",
                "password": "s3cr3t",
                "database": "default"
            }
        }))
        .unwrap();

        let serialized = serde_json::to_value(DestinationConfigWithoutSecrets::from(config))
            .unwrap()
            .to_string();

        assert!(serialized.contains("https://clickhouse.example:8443/proxy"));
        assert!(!serialized.contains("s3cr3t"));
        assert!(!serialized.contains("password"));
    }

    #[test]
    fn ducklake_table_sorting_deserializes_column_and_primary_key_modes() {
        let config: DuckLakeTableSortingConfig = serde_json::from_value(serde_json::json!({
            "tables": [
                {
                    "schema": "public",
                    "table": "events",
                    "sort_by": {
                        "kind": "columns",
                        "columns": [
                            {
                                "name": "tenant_id"
                            },
                            {
                                "name": "created_at",
                                "direction": "desc",
                                "nulls": "first"
                            }
                        ]
                    }
                },
                {
                    "schema": "public",
                    "table": "accounts",
                    "sort_by": {
                        "kind": "primary_key"
                    }
                }
            ]
        }))
        .unwrap();

        assert_eq!(config.tables.len(), 2);
        let DuckLakeSortBy::Columns { columns } = &config.tables[0].sort_by else {
            panic!("Expected explicit columns");
        };
        assert_eq!(columns[0].direction, DuckLakeSortDirection::Asc);
        assert_eq!(columns[0].nulls, None);
        assert_eq!(columns[1].direction, DuckLakeSortDirection::Desc);
        assert_eq!(columns[1].nulls, Some(DuckLakeSortNulls::First));
        assert_eq!(config.tables[1].sort_by, DuckLakeSortBy::PrimaryKey);
    }

    #[test]
    fn ducklake_copy_buffer_is_enabled_by_default() {
        let config: DuckLakeCopyBufferConfig =
            serde_json::from_value(serde_json::json!({})).unwrap();

        assert_eq!(config, DuckLakeCopyBufferConfig::default());
        assert!(config.enabled);
    }

    #[test]
    fn ducklake_copy_buffer_validates_bounds() {
        let target_bytes = |bytes: u64| NonZeroU64::new(bytes).unwrap();

        DuckLakeCopyBufferConfig {
            enabled: true,
            target_bytes: target_bytes(256),
            max_total_bytes: 1024,
        }
        .validate()
        .unwrap();

        let ValidationError::InvalidFieldValue { field, .. } = (DuckLakeCopyBufferConfig {
            enabled: true,
            target_bytes: target_bytes(1024),
            max_total_bytes: 256,
        })
        .validate()
        .unwrap_err();
        assert_eq!(field, "copy_buffer.max_total_bytes");

        let ValidationError::InvalidFieldValue { field, .. } = DuckLakeCopyBufferConfig {
            enabled: true,
            target_bytes: target_bytes(1),
            max_total_bytes: u64::from(u32::MAX) + 1,
        }
        .validate()
        .unwrap_err();
        assert_eq!(field, "copy_buffer.max_total_bytes");
    }

    /// A zero staged byte target cannot be represented, so it fails while
    /// deserializing.
    #[test]
    fn ducklake_copy_buffer_rejects_zero_target_bytes() {
        serde_json::from_str::<DuckLakeCopyBufferConfig>(r#"{"target_bytes":0}"#).unwrap_err();
    }

    #[test]
    fn ducklake_table_sorting_rejects_duplicate_tables() {
        let config = DuckLakeTableSortingConfig {
            tables: vec![
                DuckLakeTableSortConfig {
                    schema: "public".to_owned(),
                    table: "events".to_owned(),
                    sort_by: DuckLakeSortBy::PrimaryKey,
                },
                DuckLakeTableSortConfig {
                    schema: "public".to_owned(),
                    table: "events".to_owned(),
                    sort_by: DuckLakeSortBy::Columns { columns: vec![] },
                },
            ],
        };

        config.validate().unwrap_err();
    }

    #[test]
    fn bigquery_table_options_deserialize_typed_partitioning_and_clustering() {
        let config: BigQueryTableOptionsConfig = serde_json::from_value(serde_json::json!({
            "tables": [
                {
                    "table_id": 16384,
                    "partition_by": {
                        "kind": "time_column",
                        "column": "created_at",
                        "granularity": "month"
                    },
                    "cluster_by": ["tenant_id", "event_type"]
                },
                {
                    "table_id": 16385,
                    "partition_by": {
                        "kind": "integer_range",
                        "column": "id",
                        "start": 0,
                        "end": 1000,
                        "interval": 100
                    }
                },
                {
                    "table_id": 16386,
                    "cluster_by": ["tenant_id"]
                }
            ]
        }))
        .unwrap();

        assert_eq!(config.tables.len(), 3);
        assert_eq!(config.tables[0].table_id, 16384);
        assert_eq!(
            config.tables[0].partition_by,
            Some(BigQueryPartitionBy::TimeColumn {
                column: "created_at".to_owned(),
                granularity: BigQueryTimePartitionGranularity::Month,
            })
        );
        assert_eq!(config.tables[0].cluster_by, ["tenant_id", "event_type"]);
        assert_eq!(
            config.tables[1].partition_by,
            Some(BigQueryPartitionBy::IntegerRange {
                column: "id".to_owned(),
                start: 0,
                end: 1000,
                interval: 100,
            })
        );
        assert_eq!(config.tables[1].table_id, 16385);
        assert!(config.tables[1].cluster_by.is_empty());
        assert_eq!(config.tables[2].table_id, 16386);
        assert_eq!(config.tables[2].partition_by, None);
        assert_eq!(config.tables[2].cluster_by, ["tenant_id"]);

        let serialized = serde_json::to_value(&config).unwrap();
        assert!(serialized["tables"][1].get("cluster_by").is_none());
        assert!(serialized["tables"][2].get("partition_by").is_none());
    }

    #[test]
    fn empty_bigquery_table_options_use_the_default_layout() {
        let config: BigQueryTableOptionsConfig =
            serde_json::from_value(serde_json::json!({})).unwrap();

        assert!(config.is_empty());
        assert_eq!(serde_json::to_value(config).unwrap(), serde_json::json!({}));
    }

    #[test]
    fn bigquery_table_options_validate_etl_owned_invariants() {
        let table = |table_id, partition_by, cluster_by: &[&str]| BigQueryTableOptions {
            table_id,
            partition_by,
            cluster_by: cluster_by.iter().map(|column| (*column).to_owned()).collect(),
        };
        let config = |tables| BigQueryTableOptionsConfig { tables };

        let valid = config(vec![
            table(
                1,
                Some(BigQueryPartitionBy::IntegerRange {
                    column: "id".to_owned(),
                    start: 0,
                    end: 100,
                    interval: 10,
                }),
                &[],
            ),
            table(2, None, &["tenant_id"]),
        ]);
        valid.validate().unwrap();

        let invalid = [
            (config(vec![table(1, None, &[])]), "table_options.tables[0]"),
            (
                config(vec![table(1, None, &["id"]), table(1, None, &["tenant_id"])]),
                "table_options.tables[1].table_id",
            ),
            (
                config(vec![table(
                    1,
                    Some(BigQueryPartitionBy::TimeColumn {
                        column: String::new(),
                        granularity: BigQueryTimePartitionGranularity::Day,
                    }),
                    &[],
                )]),
                "table_options.tables[0].partition_by.column",
            ),
            (config(vec![table(1, None, &[""])]), "table_options.tables[0].cluster_by[0]"),
            (
                config(vec![table(
                    1,
                    Some(BigQueryPartitionBy::IntegerRange {
                        column: "id".to_owned(),
                        start: 100,
                        end: 100,
                        interval: 10,
                    }),
                    &[],
                )]),
                "table_options.tables[0].partition_by.end",
            ),
            (
                config(vec![table(
                    1,
                    Some(BigQueryPartitionBy::IntegerRange {
                        column: "id".to_owned(),
                        start: 0,
                        end: 100,
                        interval: 0,
                    }),
                    &[],
                )]),
                "table_options.tables[0].partition_by.interval",
            ),
        ];

        for (config, expected_field) in invalid {
            let ValidationError::InvalidFieldValue { field, .. } = config.validate().unwrap_err();
            assert_eq!(field, expected_field);
        }
    }

    /// Retired destination configurations must fail before a pipeline can
    /// start.
    #[test]
    fn retired_destination_configs_are_rejected() {
        for value in [
            serde_json::json!({
                "iceberg": {
                    "rest": {
                        "catalog_uri": "https://example.com/catalog",
                        "warehouse_name": "example-warehouse",
                        "namespace": "public",
                        "s3_access_key_id": "placeholder-access-key",
                        "s3_secret_access_key": "placeholder-secret-key",
                        "s3_endpoint": "https://example.com/storage"
                    }
                }
            }),
            serde_json::json!({
                "iceberg": {
                    "supabase": {
                        "project_ref": "example-project",
                        "warehouse_name": "example-warehouse",
                        "namespace": "public",
                        "catalog_token": "placeholder-token",
                        "s3_access_key_id": "placeholder-access-key",
                        "s3_secret_access_key": "placeholder-secret-key",
                        "s3_region": "example-region"
                    }
                }
            }),
        ] {
            let error = serde_json::from_value::<DestinationConfig>(value.clone()).unwrap_err();
            assert!(error.to_string().contains("unknown variant `iceberg`"));
            let error =
                serde_json::from_value::<DestinationConfigWithoutSecrets>(value).unwrap_err();
            assert!(error.to_string().contains("unknown variant `iceberg`"));
        }
    }

    /// Retired destination names cannot select a pipeline destination.
    #[test]
    fn retired_destination_kind_is_rejected() {
        let error = serde_json::from_str::<DestinationKind>("\"iceberg\"").unwrap_err();
        assert!(error.to_string().contains("unknown variant `iceberg`"));
    }

    #[test]
    fn destination_kind_names_match_metrics_labels() {
        assert_eq!(DestinationKind::BigQuery.as_str(), "bigquery");
        assert_eq!(DestinationKind::ClickHouse.as_str(), "clickhouse");
        assert_eq!(DestinationKind::Ducklake.as_str(), "ducklake");
        assert_eq!(DestinationKind::Snowflake.as_str(), "snowflake");
    }
}
