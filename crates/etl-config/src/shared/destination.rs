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
        /// Direct DuckLake catalog URL used by DuckDB writers.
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
        /// Optional metadata schema for DuckLake metadata tables.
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
        /// Optional metadata schema for DuckLake metadata tables.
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
#[path = "destination_test.rs"]
mod tests;
