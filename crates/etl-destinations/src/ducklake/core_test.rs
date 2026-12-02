use std::{
    env,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, Ordering},
    time::Instant,
};

use duckdb::{Config, Connection};
use etl::{
    config::{PgConnectionConfig, TcpKeepaliveConfig},
    data::{Cell, PartialTableRow, TableRow},
    destination::{TableCopyAttemptId, TableCopyBatchId},
    schema::{
        ColumnMetadataChange, ColumnSchema, IdentityMask, ReplicationMask, SchemaDiff, TableSchema,
        Type as PgType,
    },
    store::{MemoryStore, SchemaStore},
};
use etl_maintenance::ducklake::{
    CleanupOldFilesMaintenanceConfig, DuckLakeMaintenanceConfig, ExpireSnapshotsMaintenanceConfig,
    InlineFlushMaintenanceConfig, MergeAdjacentFilesMaintenanceConfig,
    RewriteDataFilesMaintenanceConfig, flush_table_inlined_data, run_maintenance_once,
};
use etl_postgres::{
    test_utils::{local_tls_config_from_env, test_database_port_from_env},
    tokio::test_utils::PgDatabase,
};
use jiff::civil::date;
use pg_escape::{quote_identifier, quote_literal};
use tempfile::TempDir;
use tokio_postgres::Client;
use url::Url;
use uuid::Uuid;

use super::*;
use crate::ducklake::{
    LAKE_CATALOG,
    config::catalog_conninfo_from_url,
    metrics::{query_catalog_maintenance_metrics, query_table_storage_metrics},
};

const POSTGRES_SCANNER_EXTENSION_FILE: &str = "postgres_scanner.duckdb_extension";

/// Returns a unique table-copy batch ID for direct unit-test calls.
fn test_table_copy_batch_id() -> TableCopyBatchId {
    static NEXT_BATCH_ID: AtomicU64 = AtomicU64::new(0);

    let batch_id = NEXT_BATCH_ID.fetch_add(1, Ordering::Relaxed);
    TableCopyBatchId::new(TableCopyAttemptId::from_u128(1), batch_id)
}

#[test]
fn copy_data_inlining_errors_keep_their_cause_classification() {
    let table_name = DuckLakeTableName::new("public", "users");
    let timeout = crate::ducklake::client::duckdb_blocking_timeout_error(
        Duration::from_secs(1),
        "query_execution",
    );
    let rejected = classified_error(
        ErrorKind::DestinationQueryFailed,
        "Synthetic DuckLake inlining failure",
        RedactedDuckDbError::from(
            duckdb::Connection::open_in_memory()
                .unwrap()
                .execute_batch("call missing_procedure()")
                .unwrap_err(),
        ),
    );

    let error = classify_copy_data_inlining_error(&table_name, 1_000_000, timeout);
    assert_eq!(error.retryability(), Retryability::Retryable);

    let error = classify_copy_data_inlining_error(&table_name, 1_000_000, rejected);
    assert_eq!(error.retryability(), Retryability::Permanent);

    let shutdown_error = crate::ducklake::client::ducklake_shutdown_requested_error();
    let error = classify_copy_data_inlining_error(&table_name, 1_000_000, shutdown_error);
    assert!(is_ducklake_shutdown_requested_error(&error));
}

/// Keeps compaction from competing with batches that are creating Parquet
/// files during an initial copy.
#[test]
fn file_maintenance_is_deferred_during_copy() {
    assert_eq!(file_maintenance_reason(true, 41, 0.0, 40), None);
    assert_eq!(file_maintenance_reason(true, 1, 0.98, 40), None);
    assert_eq!(file_maintenance_reason(true, 41, 0.98, 40), None);
}

/// Preserves the strict file-count threshold independently of deletion
/// pressure.
#[test]
fn file_maintenance_preserves_file_count_threshold() {
    assert_eq!(file_maintenance_reason(false, 40, 0.0, 40), None);
    assert_eq!(
        file_maintenance_reason(false, 41, 0.0, 40),
        Some(DataFileRewriteReason::ActiveDataFiles)
    );
    assert_eq!(
        file_maintenance_reason(false, 41, 0.98, 40),
        Some(DataFileRewriteReason::ActiveDataFiles)
    );
}

/// Requests rewrites for heavily deleted files even in a small table.
#[test]
fn file_maintenance_requests_heavily_deleted_small_tables() {
    for (files, ratio) in [(1, 0.98), (2, 0.96), (1, 1.0)] {
        assert_eq!(
            file_maintenance_reason(false, files, ratio, 40),
            Some(DataFileRewriteReason::DeletedRowRatio)
        );
    }
    assert_eq!(file_maintenance_reason(false, 1, 0.95, 40), None);
    assert_eq!(file_maintenance_reason(false, 1, 0.0, 40), None);
    assert_eq!(file_maintenance_reason(false, 0, 1.0, 40), None);
}

/// Disabled rewrites must not repeatedly request operations that cannot
/// remove deletes.
#[test]
fn file_maintenance_policy_skips_deleted_rows_when_rewrites_are_disabled() {
    let policy = ExternalMaintenanceOperationPolicy {
        rewrite_data_files_enabled: false,
        ..ExternalMaintenanceOperationPolicy::default()
    };
    for files in [1, 2] {
        let sample =
            ExternalMaintenanceOperationSample::for_file_metrics(false, files, 0.98, 40, policy);

        assert!(sample.operations.is_empty());
        assert_eq!(sample.rewrite_data_files_reason, None);
    }
}

/// Merging still resolves excessive file counts when rewrites are disabled.
#[test]
fn file_maintenance_policy_preserves_merges_when_rewrites_are_disabled() {
    let policy = ExternalMaintenanceOperationPolicy {
        rewrite_data_files_enabled: false,
        ..ExternalMaintenanceOperationPolicy::default()
    };
    let sample = ExternalMaintenanceOperationSample::for_file_metrics(false, 41, 0.98, 40, policy);

    assert_eq!(
        sample.operations,
        ExternalMaintenanceOperations {
            merge_adjacent_files: true,
            cleanup_old_files: true,
            ..ExternalMaintenanceOperations::default()
        }
    );
    assert_eq!(sample.rewrite_data_files_reason, None);
}

/// A disabled deletion-pressure trigger must not stop sampling before a
/// valid merge trigger.
#[test]
fn file_maintenance_policy_keeps_sampling_after_disabled_rewrite() {
    let policy = ExternalMaintenanceOperationPolicy {
        rewrite_data_files_enabled: false,
        ..ExternalMaintenanceOperationPolicy::default()
    };
    let selected_files = [(1, 0.98), (41, 0.0)].into_iter().find_map(|(files, ratio)| {
        let sample =
            ExternalMaintenanceOperationSample::for_file_metrics(false, files, ratio, 40, policy);
        (!sample.operations.is_empty()).then_some(files)
    });

    assert_eq!(selected_files, Some(41));
}

/// Enabled rewrites retain their dependent operations and trigger reason.
#[test]
fn file_maintenance_policy_preserves_enabled_rewrites() {
    let sample = ExternalMaintenanceOperationSample::for_file_metrics(
        false,
        1,
        0.98,
        40,
        ExternalMaintenanceOperationPolicy::default(),
    );

    assert_eq!(
        sample.operations,
        ExternalMaintenanceOperations {
            merge_adjacent_files: true,
            rewrite_data_files: true,
            cleanup_old_files: true,
            ..ExternalMaintenanceOperations::default()
        }
    );
    assert_eq!(sample.rewrite_data_files_reason, Some(DataFileRewriteReason::DeletedRowRatio));
}

/// Rewrite selection respects independent operation flags and initial-copy
/// deferral.
#[test]
fn file_maintenance_policy_preserves_operation_flags_and_copy_deferral() {
    let policy = ExternalMaintenanceOperationPolicy {
        merge_adjacent_files_enabled: false,
        cleanup_old_files_enabled: false,
        ..ExternalMaintenanceOperationPolicy::default()
    };
    let sample = ExternalMaintenanceOperationSample::for_file_metrics(false, 1, 0.98, 40, policy);
    assert_eq!(
        sample.operations,
        ExternalMaintenanceOperations {
            rewrite_data_files: true,
            ..ExternalMaintenanceOperations::default()
        }
    );
    assert_eq!(sample.rewrite_data_files_reason, Some(DataFileRewriteReason::DeletedRowRatio));

    for (files, ratio) in [(1, 0.98), (41, 0.0)] {
        let sample = ExternalMaintenanceOperationSample::for_file_metrics(
            true,
            files,
            ratio,
            40,
            ExternalMaintenanceOperationPolicy::default(),
        );
        assert!(sample.operations.is_empty());
        assert!(sample.copy_phase_active);
        assert_eq!(sample.rewrite_data_files_reason, None);
    }
}

#[test]
fn invalidated_connection_pools_return_destination_connection_error() {
    let pools = DuckLakePoolHandle { current: ParkingLotRwLock::new(None) };

    for result in [pools.streaming(), pools.copy()] {
        let Err(error) = result else {
            panic!("invalidated DuckLake pool handle should not return a pool");
        };
        assert_eq!(error.kind(), ErrorKind::DestinationConnectionFailed);
        assert_eq!(error.description(), Some("DuckLake connection pools are unavailable"));
    }
}

/// Trigger sampling must agree with DuckDB's `now() - interval` cutoff for
/// every interval startup validation accepts, including out-of-order,
/// repeated, mixed-sign, and calendar units at month ends and leap days.
#[test]
fn expire_snapshots_retention_matches_duckdb_cutoff() {
    let conn = Connection::open_in_memory().unwrap();

    for now in [date(2026, 3, 31).at(12, 0, 0, 0), date(2024, 2, 29).at(0, 30, 0, 0)] {
        for value in [
            "7 days",
            "12 hours 1 day",
            "1 day 02:00:00",
            "1 day 1 day",
            "2 days -12 hours",
            "1 month",
            "1 month -2 days",
            "1 year",
            "1 year 2 months -3 days 04:05:06",
        ] {
            let retention: ExpireSnapshotsRetention = conn
                .query_row(&validate_expire_snapshots_older_than_sql(value), [], |row| row.get(1))
                .unwrap();
            let expected: i64 = conn
                .query_row(
                    "select cast(epoch(cast(?1 as timestamp)) - epoch(cast(?1 as timestamp) - \
                     cast(?2 as interval)) as bigint)",
                    [now.to_string(), value.to_owned()],
                    |row| row.get(0),
                )
                .unwrap();

            assert_eq!(retention.seconds_before(now), Some(expected), "{now} - {value}");
        }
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

fn ducklake_table_name() -> DuckLakeTableName {
    DuckLakeTableName::new("public", "users")
}

#[test]
fn primary_key_sorting_uses_key_definition_order() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("tenant_id".to_owned(), PgType::INT4, -1, 1, false)
                .with_primary_key(2),
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 2, false).with_primary_key(1),
        ],
    ));
    let replicated_table_schema = ReplicatedTableSchema::all(table_schema);
    let table_name = ducklake_table_name();
    let sorting = index_table_sorting_config(DuckLakeTableSortingConfig {
        tables: vec![etl_config::shared::DuckLakeTableSortConfig {
            schema: "public".to_owned(),
            table: "users".to_owned(),
            sort_by: DuckLakeSortBy::PrimaryKey,
        }],
    })
    .unwrap();

    let columns = resolve_table_sort_columns(&sorting, &table_name, &replicated_table_schema)
        .unwrap()
        .unwrap();

    assert_eq!(
        columns.iter().map(|column| column.name.as_str()).collect::<Vec<_>>(),
        vec!["id", "tenant_id"]
    );
    assert!(columns.iter().all(|column| {
        column.direction == DuckLakeSortDirection::Asc && column.nulls.is_none()
    }));
}

#[test]
fn explicit_sorting_rejects_unreplicated_columns() {
    let table_schema = Arc::new(make_schema(1, "public", "users"));
    let replicated_table_schema =
        ReplicatedTableSchema::from_mask(table_schema, ReplicationMask::from_bytes(vec![1, 0]));
    let table_name = ducklake_table_name();
    let sorting = index_table_sorting_config(DuckLakeTableSortingConfig {
        tables: vec![etl_config::shared::DuckLakeTableSortConfig {
            schema: "public".to_owned(),
            table: "users".to_owned(),
            sort_by: DuckLakeSortBy::Columns {
                columns: vec![DuckLakeSortColumn {
                    name: "name".to_owned(),
                    direction: DuckLakeSortDirection::Desc,
                    nulls: Some(DuckLakeSortNulls::First),
                }],
            },
        }],
    })
    .unwrap();

    let error =
        resolve_table_sort_columns(&sorting, &table_name, &replicated_table_schema).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::ConfigError);
    assert!(error.to_string().contains("not replicated"));
}

#[test]
fn active_sort_order_comparison_uses_ducklake_defaults() {
    let active = vec![ActiveDuckLakeSortColumn {
        expression: r#""id""#.to_owned(),
        direction: "ASC".to_owned(),
        null_order: "NULLS_LAST".to_owned(),
    }];
    let desired = vec![DuckLakeSortColumn {
        name: "id".to_owned(),
        direction: DuckLakeSortDirection::Asc,
        nulls: None,
    }];

    assert!(active_sort_order_matches(&active, &desired));
}

#[tokio::test]
async fn table_sorting_requires_external_maintenance() {
    let sorting = DuckLakeTableSortingConfig {
        tables: vec![etl_config::shared::DuckLakeTableSortConfig {
            schema: "public".to_owned(),
            table: "users".to_owned(),
            sort_by: DuckLakeSortBy::PrimaryKey,
        }],
    };

    let error = DuckLakeDestination::new_with_table_sorting_and_external_maintenance(
        Url::parse("postgres://localhost/ducklake").unwrap(),
        Url::parse("file:///tmp/ducklake").unwrap(),
        NonZeroU16::MIN,
        None,
        None,
        None,
        None,
        sorting,
        DuckLakeExternalMaintenanceConfig::disabled(),
        MemoryStore::new(),
    )
    .await
    .err()
    .unwrap();

    assert_eq!(error.kind(), ErrorKind::ConfigError);
}

fn make_alternative_identity_schema() -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(2),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("email".to_owned(), PgType::TEXT, -1, 2, false),
            ColumnSchema::new("payload".to_owned(), PgType::TEXT, -1, 3, true),
        ],
    ));

    ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicationMask::all(&table_schema),
        IdentityMask::from_bytes(vec![0, 1, 0]),
    )
}

fn make_missing_identity_schema() -> ReplicatedTableSchema {
    let table_schema = Arc::new(make_schema(3, "public", "users"));

    ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicationMask::all(&table_schema),
        IdentityMask::from_bytes(vec![0, 0]),
    )
}

fn rename_change(old_name: &str, new_name: &str, ordinal_position: i32) -> ColumnMetadataChange {
    let before_column_schema =
        ColumnSchema::new(old_name.to_owned(), PgType::TEXT, -1, ordinal_position, true);
    let after_column_schema =
        ColumnSchema::new(new_name.to_owned(), PgType::TEXT, -1, ordinal_position, true);

    ColumnMetadataChange::between(&before_column_schema, &after_column_schema).unwrap()
}

fn default_change(
    name: &str,
    ordinal_position: i32,
    old_expression: Option<&str>,
    new_expression: Option<&str>,
) -> ColumnMetadataChange {
    let before_column_schema =
        ColumnSchema::new(name.to_owned(), PgType::TEXT, -1, ordinal_position, true)
            .with_default_expression_option(old_expression.map(ToOwned::to_owned));
    let after_column_schema =
        ColumnSchema::new(name.to_owned(), PgType::TEXT, -1, ordinal_position, true)
            .with_default_expression_option(new_expression.map(ToOwned::to_owned));

    ColumnMetadataChange::between(&before_column_schema, &after_column_schema).unwrap()
}

fn shared_schema_plan<I, S, J, T>(
    diff: SchemaDiff,
    current_column_names: I,
    target_column_names: J,
) -> SchemaPlan
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
    J: IntoIterator<Item = T>,
    T: Into<String>,
{
    let current_column_names = current_column_names.into_iter().map(Into::into).collect();
    let target_column_names = target_column_names.into_iter().map(Into::into).collect();

    diff.plan_for_column_names(
        current_column_names,
        target_column_names,
        DUCKLAKE_COLUMN_NAME_MAPPING,
    )
    .unwrap()
}

fn plan_ducklake_schema_ddl(
    table_name: &DuckLakeTableName,
    column_names: Vec<String>,
    plan: &SchemaPlan,
) -> EtlResult<DuckLakeSchemaDdlPlan> {
    plan_ducklake_schema_ddl_with_nullability(table_name, column_names, HashSet::new(), plan)
}

#[test]
fn ducklake_nullability_relaxation_is_idempotent_against_physical_state() {
    let before = ColumnSchema::new("value".to_owned(), PgType::TEXT, -1, 1, false);
    let after = ColumnSchema::new("value".to_owned(), PgType::TEXT, -1, 1, true);
    let change = ColumnMetadataChange::between(&before, &after).unwrap();
    let plan = shared_schema_plan(
        SchemaDiff::new(Vec::new(), Vec::new(), vec![change]),
        ["value"],
        ["value"],
    );

    let old_state = plan_ducklake_schema_ddl_with_nullability(
        &ducklake_table_name(),
        vec!["value".to_owned()],
        HashSet::new(),
        &plan,
    )
    .unwrap();
    let target_state = plan_ducklake_schema_ddl_with_nullability(
        &ducklake_table_name(),
        vec!["value".to_owned()],
        HashSet::from(["value".to_owned()]),
        &plan,
    )
    .unwrap();

    assert_eq!(
        old_state.statements,
        vec![DuckLakeSchemaDdlStatement {
            sql: r#"alter table "lake"."public"."users" alter column "value" drop not null"#
                .to_owned(),
            error_description: "DuckLake alter table drop not null failed",
        }]
    );
    assert!(target_state.statements.is_empty());
}

#[test]
fn key_row_from_updated_partial_row_uses_alternative_identity_columns() {
    let replicated_table_schema = make_alternative_identity_schema();
    let partial_row = PartialTableRow::new(
        3,
        TableRow::new(vec![Cell::I32(1), Cell::String("alice@example.com".to_owned())]),
        vec![2],
    );

    let key_row = DuckLakeDestination::<MemoryStore>::key_row_from_updated_partial_row(
        &replicated_table_schema,
        &partial_row,
    )
    .unwrap();

    assert_eq!(key_row, TableRow::new(vec![Cell::String("alice@example.com".to_owned())]));
}

#[test]
fn key_row_from_updated_partial_row_rejects_missing_replica_identity() {
    let replicated_table_schema = make_missing_identity_schema();
    let partial_row = PartialTableRow::new(
        2,
        TableRow::new(vec![Cell::I32(1), Cell::String("alice".to_owned())]),
        vec![],
    );

    let error = DuckLakeDestination::<MemoryStore>::key_row_from_updated_partial_row(
        &replicated_table_schema,
        &partial_row,
    )
    .unwrap_err();

    assert_eq!(error.kind(), ErrorKind::SourceReplicaIdentityError);
    assert_eq!(error.description(), Some("DuckLake update requires a replica identity"));
}

#[test]
fn plan_ducklake_schema_ddl_renames_before_adding_reused_source_name() {
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(
            vec![ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 3, true)],
            Vec::new(),
            vec![rename_change("name", "full_name", 2)],
        ),
        ["id", "name"],
        ["id", "full_name", "name"],
    );

    let plan = plan_ducklake_schema_ddl(
        &ducklake_table_name(),
        vec!["id".to_owned(), "name".to_owned()],
        &shared_plan,
    )
    .unwrap();
    let statement_sql: Vec<_> =
        plan.statements.iter().map(|statement| statement.sql.clone()).collect();

    assert_eq!(
        statement_sql,
        vec![
            r#"alter table "lake"."public"."users" rename column "name" to "full_name""#,
            r#"alter table "lake"."public"."users" add column "name" varchar"#,
        ]
    );
    assert_eq!(plan.column_names, vec!["id", "full_name", "name"]);
}

#[test]
fn plan_ducklake_schema_ddl_applies_rename_cycle_for_each_physical_order() {
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(
            Vec::new(),
            Vec::new(),
            vec![rename_change("a", "b", 1), rename_change("b", "a", 2)],
        ),
        ["a", "b"],
        ["b", "a"],
    );

    for (physical_column_names, expected_column_names) in [
        (vec!["a".to_owned(), "b".to_owned()], vec!["b", "a"]),
        (vec!["b".to_owned(), "a".to_owned()], vec!["a", "b"]),
    ] {
        let plan =
            plan_ducklake_schema_ddl(&ducklake_table_name(), physical_column_names, &shared_plan)
                .unwrap();
        let statement_sql: Vec<_> =
            plan.statements.iter().map(|statement| statement.sql.clone()).collect();

        assert_eq!(
            statement_sql,
            vec![
                r#"alter table "lake"."public"."users" rename column "a" to "supabase_etl_ddl_tmp_column_1_0""#,
                r#"alter table "lake"."public"."users" rename column "b" to "a""#,
                r#"alter table "lake"."public"."users" rename column "supabase_etl_ddl_tmp_column_1_0" to "b""#,
            ]
        );
        assert_eq!(plan.column_names, expected_column_names);
    }
}

#[test]
fn plan_ducklake_schema_ddl_skips_planned_type_change() {
    let before_column_schema = ColumnSchema::new("value".to_owned(), PgType::INT4, -1, 1, true);
    let after_column_schema = ColumnSchema::new("value".to_owned(), PgType::INT8, -1, 1, true);
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(
            Vec::new(),
            Vec::new(),
            vec![
                ColumnMetadataChange::between(&before_column_schema, &after_column_schema).unwrap(),
            ],
        ),
        ["value"],
        ["value"],
    );

    let plan =
        plan_ducklake_schema_ddl(&ducklake_table_name(), vec!["value".to_owned()], &shared_plan)
            .unwrap();

    assert!(plan.statements.is_empty());
    assert_eq!(plan.column_names, ["value"]);
}

#[test]
fn ducklake_schema_plan_recovery_rejects_rename_cycle_without_durable_marker() {
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(
            Vec::new(),
            Vec::new(),
            vec![rename_change("a", "b", 1), rename_change("b", "a", 2)],
        ),
        ["a", "b"],
        ["b", "a"],
    );

    let error =
        ensure_ducklake_schema_plan_recoverable(&ducklake_table_name(), &shared_plan).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::InvalidState);
}

#[test]
fn plan_ducklake_schema_ddl_adds_column_with_supported_default() {
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(
            vec![
                ColumnSchema::new("status".to_owned(), PgType::TEXT, -1, 3, true)
                    .with_default_expression("'pending'::text".to_owned()),
            ],
            Vec::new(),
            Vec::new(),
        ),
        ["id", "name"],
        ["id", "name", "status"],
    );

    let plan = plan_ducklake_schema_ddl(
        &ducklake_table_name(),
        vec!["id".to_owned(), "name".to_owned()],
        &shared_plan,
    )
    .unwrap();
    let statement_sql: Vec<_> =
        plan.statements.iter().map(|statement| statement.sql.clone()).collect();

    assert_eq!(
        statement_sql,
        vec![
            r#"alter table "lake"."public"."users" add column "status" varchar default 'pending'"#
        ]
    );
    assert_eq!(plan.column_names, vec!["id", "name", "status"]);
}

#[test]
fn plan_ducklake_schema_ddl_restores_future_default_after_addition_and_replay() {
    for (future_default, restoration) in [
        (Some("2"), r#"alter table "lake"."public"."users" alter column "score" set default 2"#),
        (None, r#"alter table "lake"."public"."users" alter column "score" drop default"#),
        (
            Some("nextval('score_seq'::regclass)"),
            r#"alter table "lake"."public"."users" alter column "score" drop default"#,
        ),
    ] {
        // GIVEN: an added column whose add-time value differs from its
        // final source default.
        let column = ColumnSchema::new("score".to_owned(), PgType::INT4, -1, 2, true)
            .with_default_expression_option(future_default.map(ToOwned::to_owned))
            .with_missing_value_expression(Some("1".to_owned()));
        let shared_plan = shared_schema_plan(
            SchemaDiff::new(vec![column], Vec::new(), Vec::new()),
            ["id"],
            ["id", "score"],
        );

        for already_added in [false, true] {
            // WHEN: DuckLake plans the DDL on initial apply and on replay
            // after column add.
            let names = if already_added { vec!["id", "score"] } else { vec!["id"] };
            let plan = plan_ducklake_schema_ddl(
                &ducklake_table_name(),
                names.into_iter().map(ToOwned::to_owned).collect(),
                &shared_plan,
            )
            .unwrap();

            // THEN: it installs or drops the final default, and only adds
            // the column if absent.
            let sql: Vec<_> =
                plan.statements.iter().map(|statement| statement.sql.as_str()).collect();
            let expected = if already_added {
                vec![restoration]
            } else {
                vec![
                    r#"alter table "lake"."public"."users" add column "score" integer default 1"#,
                    restoration,
                ]
            };

            assert_eq!(sql, expected);
        }
    }
}

#[test]
fn plan_ducklake_schema_ddl_omits_redundant_set_default_when_rendered_defaults_match() {
    // GIVEN: an added column whose missing value and cast default render
    // identically.
    let column = ColumnSchema::new("status".to_owned(), PgType::TEXT, -1, 2, true)
        .with_default_expression("'hello'::text".to_owned())
        .with_missing_value_expression(Some("'hello'".to_owned()));
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(vec![column], Vec::new(), Vec::new()),
        ["id"],
        ["id", "status"],
    );

    // WHEN: DuckLake plans the column addition.
    let plan =
        plan_ducklake_schema_ddl(&ducklake_table_name(), vec!["id".to_owned()], &shared_plan)
            .unwrap();

    // THEN: only ADD COLUMN is emitted without a redundant SET DEFAULT.
    let sql: Vec<_> = plan.statements.iter().map(|statement| statement.sql.as_str()).collect();
    assert_eq!(
        sql,
        vec![r#"alter table "lake"."public"."users" add column "status" varchar default 'hello'"#]
    );
}

#[test]
fn plan_ducklake_schema_ddl_adds_publication_column_nullable_without_default() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("status".to_owned(), PgType::TEXT, -1, 2, false)
                .with_default_expression("'pending'::text".to_owned()),
        ],
    ));
    let before = ReplicatedTableSchema::from_mask(
        Arc::clone(&table_schema),
        ReplicationMask::from_bytes(vec![1, 0]),
    );
    let after =
        ReplicatedTableSchema::from_mask(table_schema, ReplicationMask::from_bytes(vec![1, 1]));
    let shared_plan = before.plan_schema_change(&after, DUCKLAKE_COLUMN_NAME_MAPPING).unwrap();

    let plan =
        plan_ducklake_schema_ddl(&ducklake_table_name(), vec!["id".to_owned()], &shared_plan)
            .unwrap();

    assert_eq!(
        plan.statements.iter().map(|statement| statement.sql.as_str()).collect::<Vec<_>>(),
        [r#"alter table "lake"."public"."users" add column "status" varchar"#]
    );
    assert_eq!(plan.column_names, vec!["id", "status"]);
}

#[test]
fn plan_ducklake_schema_ddl_drops_previous_default_without_rechecking_support() {
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(
            Vec::new(),
            Vec::new(),
            vec![default_change("status", 3, Some("array['unsupported']::text[]"), None)],
        ),
        ["id", "name", "status"],
        ["id", "name", "status"],
    );

    let plan = plan_ducklake_schema_ddl(
        &ducklake_table_name(),
        vec!["id".to_owned(), "name".to_owned(), "status".to_owned()],
        &shared_plan,
    )
    .unwrap();

    assert_eq!(
        plan.statements.iter().map(|statement| statement.sql.as_str()).collect::<Vec<_>>(),
        [r#"alter table "lake"."public"."users" alter column "status" drop default"#]
    );
    assert_eq!(plan.column_names, vec!["id", "name", "status"]);
}

#[test]
fn plan_ducklake_schema_ddl_drops_before_setting_replacement_default() {
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(
            Vec::new(),
            Vec::new(),
            vec![default_change(
                "status",
                3,
                Some("array['unsupported']::text[]"),
                Some("'queued'::text"),
            )],
        ),
        ["id", "name", "status"],
        ["id", "name", "status"],
    );

    let plan = plan_ducklake_schema_ddl(
        &ducklake_table_name(),
        vec!["id".to_owned(), "name".to_owned(), "status".to_owned()],
        &shared_plan,
    )
    .unwrap();

    assert_eq!(
        plan.statements.iter().map(|statement| statement.sql.as_str()).collect::<Vec<_>>(),
        [
            r#"alter table "lake"."public"."users" alter column "status" drop default"#,
            r#"alter table "lake"."public"."users" alter column "status" set default 'queued'"#,
        ]
    );
    assert_eq!(plan.column_names, vec!["id", "name", "status"]);
}

#[test]
fn plan_ducklake_schema_ddl_skips_replayed_rename_with_reused_source_name() {
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(
            vec![ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 3, true)],
            Vec::new(),
            vec![rename_change("name", "full_name", 2)],
        ),
        ["id", "name"],
        ["id", "full_name", "name"],
    );

    let plan = plan_ducklake_schema_ddl(
        &ducklake_table_name(),
        vec!["id".to_owned(), "full_name".to_owned(), "name".to_owned()],
        &shared_plan,
    )
    .unwrap();

    assert!(plan.statements.is_empty());
    assert_eq!(plan.column_names, vec!["id", "full_name", "name"]);
}

#[test]
fn plan_ducklake_schema_ddl_skips_replayed_rename_with_source_name_as_rename_target() {
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(
            Vec::new(),
            Vec::new(),
            vec![rename_change("name", "full_name", 2), rename_change("email", "name", 3)],
        ),
        ["id", "name", "email"],
        ["id", "full_name", "name"],
    );

    let plan = plan_ducklake_schema_ddl(
        &ducklake_table_name(),
        vec!["id".to_owned(), "full_name".to_owned(), "name".to_owned()],
        &shared_plan,
    )
    .unwrap();

    assert!(plan.statements.is_empty());
    assert_eq!(plan.column_names, vec!["id", "full_name", "name"]);
}

#[test]
fn plan_ducklake_schema_ddl_drops_stale_rename_source_when_target_exists() {
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(
            Vec::new(),
            Vec::new(),
            vec![rename_change("ddl_col_4_1", "ddl_col_4_0", 4)],
        ),
        ["id", "ddl_col_4_1"],
        ["id", "ddl_col_4_0"],
    );

    let plan = plan_ducklake_schema_ddl(
        &ducklake_table_name(),
        vec!["id".to_owned(), "ddl_col_4_1".to_owned(), "ddl_col_4_0".to_owned()],
        &shared_plan,
    )
    .unwrap();
    let statement_sql: Vec<_> =
        plan.statements.iter().map(|statement| statement.sql.as_str()).collect();

    assert_eq!(
        statement_sql,
        vec![r#"alter table "lake"."public"."users" drop column "ddl_col_4_1""#]
    );
    assert_eq!(plan.column_names, vec!["id", "ddl_col_4_0"]);
}

#[test]
fn plan_ducklake_schema_ddl_tombstones_dropped_column_when_name_is_reused_by_rename() {
    let dropped_column = ColumnSchema::new("status".to_owned(), PgType::TEXT, -1, 3, true);
    let tombstone_name = dropped_column_tombstone_name_ducklake(&dropped_column);
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(Vec::new(), vec![dropped_column], vec![rename_change("name", "status", 2)]),
        ["id", "name", "status"],
        ["id", "status"],
    );

    let plan = plan_ducklake_schema_ddl(
        &ducklake_table_name(),
        vec!["id".to_owned(), "name".to_owned(), "status".to_owned()],
        &shared_plan,
    )
    .unwrap();
    let statement_sql: Vec<_> =
        plan.statements.iter().map(|statement| statement.sql.clone()).collect();

    assert_eq!(
        statement_sql,
        vec![
            format!(
                r#"alter table "lake"."public"."users" rename column "status" to "{tombstone_name}""#
            ),
            r#"alter table "lake"."public"."users" rename column "name" to "status""#.to_owned(),
        ]
    );
    assert_eq!(plan.column_names, vec!["id", "status", tombstone_name.as_str()]);
}

#[test]
fn plan_ducklake_schema_ddl_tombstones_dropped_column_when_name_is_reused_by_add() {
    let dropped_column = ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true);
    let tombstone_name = dropped_column_tombstone_name_ducklake(&dropped_column);
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(
            vec![ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 3, true)],
            vec![dropped_column],
            Vec::new(),
        ),
        ["id", "name"],
        ["id", "name"],
    );

    let plan = plan_ducklake_schema_ddl(
        &ducklake_table_name(),
        vec!["id".to_owned(), "name".to_owned()],
        &shared_plan,
    )
    .unwrap();
    let statement_sql: Vec<_> =
        plan.statements.iter().map(|statement| statement.sql.as_str()).collect();

    assert_eq!(
        statement_sql,
        vec![
            format!(
                r#"alter table "lake"."public"."users" rename column "name" to "{tombstone_name}""#
            ),
            r#"alter table "lake"."public"."users" add column "name" varchar"#.to_owned(),
        ]
    );
    assert_eq!(plan.column_names, vec!["id", tombstone_name.as_str(), "name"]);
}

#[test]
fn plan_ducklake_schema_ddl_skips_replayed_reused_dropped_column_name() {
    let dropped_column = ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true);
    let tombstone_name = dropped_column_tombstone_name_ducklake(&dropped_column);
    let shared_plan = shared_schema_plan(
        SchemaDiff::new(
            vec![ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 3, true)],
            vec![dropped_column],
            Vec::new(),
        ),
        ["id", "name"],
        ["id", "name"],
    );

    let plan = plan_ducklake_schema_ddl(
        &ducklake_table_name(),
        vec!["id".to_owned(), tombstone_name.clone(), "name".to_owned()],
        &shared_plan,
    )
    .unwrap();

    assert!(plan.statements.is_empty());
    assert_eq!(plan.column_names, vec!["id", tombstone_name.as_str(), "name"]);
}

#[test]
fn tombstone_columns_to_cleanup_keeps_active_prefixed_columns() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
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
    ));
    let replicated_table_schema =
        ReplicatedTableSchema::from_mask(table_schema, ReplicationMask::from_bytes(vec![1, 1]));
    validate_ducklake_tombstone_namespace(&replicated_table_schema).unwrap();
    let column_names = vec![
        "id".to_owned(),
        "supabase_etl_ducklake_dropped_business".to_owned(),
        "supabase_etl_ducklake_dropped_3_0000000000abcdef".to_owned(),
    ];

    let columns_to_cleanup =
        tombstone_columns_to_cleanup_ducklake(&column_names, &replicated_table_schema);

    assert_eq!(columns_to_cleanup, vec!["supabase_etl_ducklake_dropped_3_0000000000abcdef"]);
}

#[test]
fn tombstone_name_recognition_requires_the_canonical_generated_shape() {
    assert!(is_ducklake_tombstone_column_name("supabase_etl_ducklake_dropped_3_0000000000abcdef"));

    for column_name in [
        "supabase_etl_ducklake_dropped_business",
        "supabase_etl_ducklake_dropped_03_0000000000abcdef",
        "supabase_etl_ducklake_dropped_3_0000000000ABCDEF",
        "supabase_etl_ducklake_dropped_3_abcdef",
    ] {
        assert!(!is_ducklake_tombstone_column_name(column_name));
    }
}

#[test]
fn tombstone_namespace_recognition_uses_duckdb_identifier_equivalence() {
    assert!(is_ducklake_tombstone_namespace_name(
        "SUPABASE_ETL_DUCKLAKE_DROPPED_3_0000000000ABCDEF"
    ));
    assert!(!is_ducklake_tombstone_column_name("SUPABASE_ETL_DUCKLAKE_DROPPED_3_0000000000ABCDEF"));

    for column_name in
        ["supabase_etl_ducklake_dropped_business", "SUPABASE_ETL_DUCKLAKE_DROPPED_BUSINESS"]
    {
        assert!(!is_ducklake_tombstone_namespace_name(column_name));
    }
}

#[test]
fn ducklake_rejects_source_column_matching_generated_tombstone_name() {
    for column_name in [
        "supabase_etl_ducklake_dropped_2_0000000000abcdef",
        "SUPABASE_ETL_DUCKLAKE_DROPPED_2_0000000000ABCDEF",
    ] {
        let table_schema = Arc::new(TableSchema::new(
            TableId::new(1),
            TableName::new("public".to_owned(), "users".to_owned()),
            vec![ColumnSchema::new(column_name.to_owned(), PgType::TEXT, -1, 1, true)],
        ));
        let schema = ReplicatedTableSchema::all(table_schema);

        let error = validate_ducklake_tombstone_namespace(&schema).unwrap_err();

        assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
    }
}

#[test]
fn ducklake_rejects_case_colliding_source_columns() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("value".to_owned(), PgType::TEXT, -1, 1, true),
            ColumnSchema::new("VALUE".to_owned(), PgType::TEXT, -1, 2, true),
        ],
    ));
    let schema = ReplicatedTableSchema::all(table_schema);

    let error = validate_ducklake_table_shape(&schema).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
    assert_eq!(error.description(), Some("Source column names collide in the destination"));
    assert!(error.detail().is_some_and(|detail| detail.contains("'value' and 'VALUE'")));
}

#[test]
fn missing_replicated_columns_ducklake_returns_only_active_target_columns() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(4),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true),
            ColumnSchema::new("hidden".to_owned(), PgType::TEXT, -1, 3, true),
            ColumnSchema::new("email".to_owned(), PgType::TEXT, -1, 4, true),
        ],
    ));
    let target_schema = ReplicatedTableSchema::from_mask(
        Arc::clone(&table_schema),
        ReplicationMask::from_bytes(vec![1, 1, 0, 1]),
    );

    let missing_columns =
        missing_replicated_columns_ducklake(&["id".to_owned(), "name".to_owned()], &target_schema);
    let missing_column_names: Vec<_> =
        missing_columns.iter().map(|column| column.name.as_str()).collect();

    assert_eq!(missing_column_names, vec!["email"]);
}

fn path_to_file_url(path: &Path) -> Url {
    Url::from_file_path(path).expect("failed to convert path to file url")
}

fn local_pg_connection_config(database_name: String) -> PgConnectionConfig {
    PgConnectionConfig {
        host: env::var("TESTS_DATABASE_HOST").expect("TESTS_DATABASE_HOST must be set"),
        hostaddr: None,
        port: test_database_port_from_env(),
        name: database_name,
        username: env::var("TESTS_DATABASE_USERNAME").expect("TESTS_DATABASE_USERNAME must be set"),
        password: env::var("TESTS_DATABASE_PASSWORD").ok().map(Into::into),
        tls: local_tls_config_from_env(),
        keepalive: TcpKeepaliveConfig::default(),
    }
}

async fn create_catalog_database() -> (PgDatabase<Client>, Url) {
    let database_name = Uuid::new_v4().to_string();
    let host = env::var("TESTS_DATABASE_HOST").expect("TESTS_DATABASE_HOST must be set");
    let port = test_database_port_from_env();
    let username =
        env::var("TESTS_DATABASE_USERNAME").expect("TESTS_DATABASE_USERNAME must be set");
    let password = env::var("TESTS_DATABASE_PASSWORD").ok();
    let database = PgDatabase::new(local_pg_connection_config(database_name.clone())).await;

    let mut catalog_url = Url::parse("postgres://localhost").expect("failed to parse base url");
    catalog_url.set_host(Some(&host)).expect("failed to set catalog host");
    catalog_url.set_port(Some(port)).expect("failed to set catalog port");
    catalog_url.set_username(&username).expect("failed to set catalog username");
    catalog_url.set_password(password.as_deref()).expect("failed to set catalog password");
    catalog_url.set_path(&database_name);

    (database, catalog_url)
}

fn current_vendored_extension_dir() -> Option<PathBuf> {
    let platform_dir = match (std::env::consts::OS, std::env::consts::ARCH) {
        ("linux", "x86_64" | "amd64") => "linux_amd64",
        ("linux", "aarch64" | "arm64") => "linux_arm64",
        ("macos", "x86_64" | "amd64") => "osx_amd64",
        ("macos", "aarch64" | "arm64") => "osx_arm64",
        _ => return None,
    };
    let env_override = std::env::var_os("ETL_DUCKDB_EXTENSION_ROOT").map(PathBuf::from);
    let candidate_roots = env_override
        .into_iter()
        .chain([
            PathBuf::from("/app/duckdb_extensions"),
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../vendor/duckdb/extensions"),
        ])
        .collect::<Vec<_>>();

    for root in candidate_roots {
        let extension_dir = root.join("2.0.1").join(platform_dir);
        let ducklake_extension = extension_dir.join("ducklake.duckdb_extension");
        let postgres_scanner_extension = extension_dir.join(POSTGRES_SCANNER_EXTENSION_FILE);

        if ducklake_extension.is_file() && postgres_scanner_extension.is_file() {
            return Some(extension_dir);
        }
    }

    None
}

fn open_verification_connection() -> Connection {
    let duckdb_dir = tempfile::Builder::new()
        .prefix("etl_ducklake_verify_")
        .tempdir()
        .expect("failed to create verification duckdb dir")
        .keep();
    let duckdb_path = duckdb_dir.join("verify.duckdb");

    let conn = if current_vendored_extension_dir().is_some() {
        Connection::open_with_flags(
            &duckdb_path,
            Config::default()
                .enable_autoload_extension(false)
                .expect("failed to disable DuckDB extension autoload"),
        )
        .expect("failed to open verification DuckDB")
    } else {
        Connection::open(&duckdb_path).expect("failed to open verification DuckDB")
    };

    conn.execute_batch("SET preserve_insertion_order = false;")
        .expect("failed to configure verification DuckDB session");
    conn
}

fn ducklake_load_sql() -> String {
    if let Some(extension_dir) = current_vendored_extension_dir() {
        let ducklake_extension = extension_dir.join("ducklake.duckdb_extension");
        let postgres_scanner_extension = extension_dir.join(POSTGRES_SCANNER_EXTENSION_FILE);

        return format!(
            "LOAD {}; LOAD {};",
            quote_literal(&ducklake_extension.display().to_string()),
            quote_literal(&postgres_scanner_extension.display().to_string()),
        );
    }

    "INSTALL ducklake; LOAD ducklake; INSTALL postgres_scanner; LOAD postgres_scanner;".to_owned()
}

fn open_lake_conn(catalog: &Url, data: &Url) -> Connection {
    let conn = open_verification_connection();
    let catalog_attach_target = catalog_conninfo_from_url(catalog).expect("invalid catalog url");
    conn.execute_batch(&format!(
        "{} ATTACH {} AS {} (DATA_PATH {}, AUTOMATIC_MIGRATION false, METADATA_CATALOG {});",
        ducklake_load_sql(),
        quote_literal(&format!("ducklake:{catalog_attach_target}")),
        quote_identifier(LAKE_CATALOG),
        quote_literal(data.as_str()),
        quote_literal(&format!("__ducklake_metadata_{LAKE_CATALOG}")),
    ))
    .map_err(RedactedDuckDbError::from)
    .expect("failed to attach DuckLake catalog");
    conn
}

fn lake_table_exists(conn: &Connection, table_name: &DuckLakeTableName) -> bool {
    conn.query_row(
        &format!(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_catalog = {} AND \
             table_schema = {} AND table_name = {}",
            quote_literal(LAKE_CATALOG),
            quote_literal(table_name.schema()),
            quote_literal(table_name.table()),
        ),
        [],
        |row| row.get::<_, i64>(0),
    )
    .is_ok_and(|count| count > 0)
}

async fn open_lake_conn_when_table_visible(
    catalog: &Url,
    data: &Url,
    table_name: &DuckLakeTableName,
) -> Connection {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let conn = open_lake_conn(catalog, data);
        if lake_table_exists(&conn, table_name) {
            return conn;
        }

        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for DuckLake table `{table_name}` to become visible",
        );
        drop(conn);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[test]
fn table_name_to_ducklake_table_name_preserves_schema() {
    assert_eq!(
        table_name_to_ducklake_table_name(&TableName {
            schema: "public".to_owned(),
            name: "orders".to_owned(),
        })
        .unwrap(),
        DuckLakeTableName::new("public", "orders")
    );
    assert_eq!(
        table_name_to_ducklake_table_name(&TableName {
            schema: "my_schema".to_owned(),
            name: "my_table".to_owned(),
        })
        .unwrap(),
        DuckLakeTableName::new("my_schema", "my_table")
    );
}

#[test]
fn is_create_table_conflict_matches_ducklake_commit_conflict() {
    let error = duckdb::Error::DuckDBFailure(
        duckdb::ffi::Error::new(1),
        Some(
            "TransactionContext Error: Failed to commit: Failed to commit DuckLake transaction. \
             Transaction conflict - attempting to create table \"public_users\" in schema \
             \"main\" - but this table has been created by another transaction already"
                .to_owned(),
        ),
    );

    assert!(is_create_table_conflict(&error, "public_users"));
    assert!(!is_create_table_conflict(&error, "public_orders"));
}

mod postgres_backed {
    use etl_maintenance::{
        ExternalMaintenancePausePolicy, ExternalMaintenanceStore, ExternalMaintenanceWatcherConfig,
        PostgresExternalMaintenanceStore,
    };
    use etl_telemetry::metrics::init_metrics_handle;
    use sqlx::error::DatabaseError;
    use tokio::{net::TcpListener, time::timeout};

    use super::*;
    use crate::ducklake::external_maintenance::run_external_maintenance_watcher;

    /// Timed-out metadata queries stop on PostgreSQL, and successful reads
    /// leave the shared foreground session's timeout unchanged.
    #[tokio::test(flavor = "multi_thread")]
    async fn metadata_timeout_stops_server_queries_and_preserves_session_settings() {
        /// Identifies the backend and its statement timeout in
        /// milliseconds.
        const SESSION_SETTINGS_QUERY: &str = "select pg_backend_pid(), setting::bigint
                from pg_settings where name = 'statement_timeout'";
        /// Exported counter contract for shared metadata readers.
        const METADATA_READ_ERRORS: &str = "etl_ducklake_catalog_metadata_read_errors_total";

        let metrics = init_metrics_handle().unwrap();
        let (database, catalog) = create_catalog_database().await;
        let observer = database.client.as_ref().unwrap();
        let direct = build_ducklake_catalog_pg_pool(&catalog).unwrap();
        let reader = DuckLakeMetadataPool::new(direct.clone(), None).unwrap();

        let before: (i32, i64) =
            sqlx::query_as(SESSION_SETTINGS_QUERY).fetch_one(&direct).await.unwrap();

        let during: (i32, i64) = reader
            .read("session_settings", (), |connection, _| {
                Box::pin(
                    sqlx::query_as(SESSION_SETTINGS_QUERY).persistent(false).fetch_one(connection),
                )
            })
            .await
            .unwrap();

        let after: (i32, i64) =
            sqlx::query_as(SESSION_SETTINGS_QUERY).fetch_one(&direct).await.unwrap();

        assert_eq!(during.0, before.0);
        assert!(during.1 > 0);
        assert_eq!(after, before);

        // Follow the configured budget so tuning it does not require
        // duplicating its value in this regression.
        let query_delay = Duration::from_millis(u64::try_from(during.1).unwrap()) * 2;
        let read_limit = DUCKLAKE_CATALOG_ACQUIRE_TIMEOUT + query_delay;

        for canceled_queries in 1..=2 {
            let error = timeout(
                read_limit,
                reader.read("slow_metadata", query_delay, |connection, delay| {
                    Box::pin(
                        sqlx::query("select pg_sleep($1)")
                            .persistent(false)
                            .bind(delay.as_secs_f64())
                            .execute(connection),
                    )
                }),
            )
            .await
            .unwrap()
            .unwrap_err();

            assert_eq!(
                error.as_database_error().and_then(DatabaseError::code).as_deref(),
                Some("57014")
            );
            assert_eq!(direct.size(), 0);

            let rendered = metrics.render();
            let sample = rendered
                .lines()
                .find(|line| {
                    line.starts_with(METADATA_READ_ERRORS)
                        && line.contains("route=\"direct\"")
                        && line.contains("reason=\"query_canceled\"")
                })
                .unwrap();

            assert_eq!(sample.split_whitespace().last().unwrap(), canceled_queries.to_string());

            let active: i64 = observer
                .query_one(
                    "select count(*) from pg_stat_activity
                         where datname = current_database() and pid <> pg_backend_pid()
                           and state = 'active'",
                    &[],
                )
                .await
                .unwrap()
                .get(0);

            assert_eq!(active, 0);
            assert_eq!(
                sqlx::query_scalar::<_, i32>("select 1").fetch_one(&direct).await.unwrap(),
                1
            );
        }

        direct.close().await;
    }

    /// Failed catalog reads still allow the watcher to handle a pause,
    /// resume at the next table, and request independently eligible work.
    #[tokio::test(flavor = "multi_thread")]
    async fn maintenance_progress_survives_failed_catalog_samples() {
        let directory = TempDir::new().unwrap();
        let data = path_to_file_url(directory.path());
        let (mut database, catalog) = create_catalog_database().await;
        let conn = open_lake_conn(&catalog, &data);
        conn.execute_batch(
            "create table lake.main.maintenance_rows (id integer);
                 insert into lake.main.maintenance_rows values (1), (2);",
        )
        .unwrap();
        drop(conn);

        let destination = DuckLakeDestination::builder(
            catalog.clone(),
            data.clone(),
            NonZeroU16::MIN,
            MemoryStore::new(),
        )
        .build()
        .await
        .unwrap();
        let metadata_schema = destination.metadata_schema.to_string();
        let prefix = quote_identifier(&metadata_schema);
        // Exercise the existing UTC epoch comparison even if a shared
        // connection's session timezone changes.
        sqlx::query("set timezone = 'Pacific/Honolulu'")
            .execute(&destination.direct_pg_pool)
            .await
            .unwrap();

        let client = database.client.as_mut().unwrap();
        client
            .batch_execute(&format!(
                "update {prefix}.ducklake_snapshot
                     set snapshot_time = current_timestamp - interval '6 days 23 hours';",
            ))
            .await
            .unwrap();

        assert!(!destination.sample_snapshot_expiration().await.unwrap());

        client
            .batch_execute(&format!(
                "update {prefix}.ducklake_snapshot
                     set snapshot_time = current_timestamp - interval '8 days'
                     where snapshot_id < (select max(snapshot_id) from {prefix}.ducklake_snapshot);",
            ))
            .await
            .unwrap();

        assert!(destination.sample_snapshot_expiration().await.unwrap());

        // Each failed observation suppresses only the triggers that need
        // it. None of these failures invents file-maintenance work.
        for (relation, inline_flush, expire_snapshots) in [
            ("ducklake_snapshot", true, false),
            ("ducklake_inlined_data_tables", false, true),
            ("ducklake_table", false, true),
        ] {
            let lock = client.transaction().await.unwrap();
            lock.batch_execute(&format!(
                "lock table {prefix}.{} in access exclusive mode;",
                quote_identifier(relation),
            ))
            .await
            .unwrap();

            let sample = destination
                .sample_external_maintenance_operations(
                    0,
                    40,
                    ExternalMaintenanceOperationPolicy::default(),
                    &mut None,
                )
                .await
                .unwrap();

            assert_eq!(
                sample.operations,
                ExternalMaintenanceOperations {
                    inline_flush,
                    expire_snapshots,
                    ..Default::default()
                },
                "{relation}"
            );

            lock.rollback().await.unwrap();
        }

        // The empty table sorts before the table with rows to flush.
        let conn = open_lake_conn(&catalog, &data);
        conn.execute_batch("create table lake.main.aaa_empty (id integer)").unwrap();
        drop(conn);

        let coordination_pool = build_ducklake_catalog_pg_pool(&catalog).unwrap();
        let coordination = PostgresExternalMaintenanceStore::new(
            "maintenance-progress",
            coordination_pool.clone(),
        );
        coordination.ensure_schema().await.unwrap();
        coordination
            .ensure_pipeline_state(
                ExternalMaintenancePausePolicy::default(),
                ExternalMaintenanceOperationPolicy::default(),
            )
            .await
            .unwrap();

        // Keep the fault present until the watcher publishes its request.
        // Both the full catalog scan and per-table storage sample need
        // this relation; snapshot and inline-size reads do not.
        let lock = client.transaction().await.unwrap();
        lock.batch_execute(&format!(
            "lock table {prefix}.ducklake_data_file in access exclusive mode;",
        ))
        .await
        .unwrap();
        assert!(
            query_catalog_maintenance_metrics(&destination.metadata_pg_pool, &metadata_schema)
                .await
                .is_err()
        );

        let mut watcher = Box::pin(run_external_maintenance_watcher(
            destination.clone(),
            coordination.clone(),
            ExternalMaintenanceWatcherConfig {
                poll_interval: Duration::from_millis(100),
                inline_flush_min_inlined_bytes: 1,
                ..Default::default()
            },
        ));
        let operations = tokio::select! {
            result = &mut watcher => panic!("Watcher exited: {result:?}"),

            request = timeout(Duration::from_secs(30), async {
                let wait_for_operations = async |want_flush: bool| {
                    loop {
                        let state = coordination.load_state().await.unwrap();
                        if let Some(request) = state.operation_request
                            && (!want_flush || request.operations.inline_flush)
                        {
                            break request.operations;
                        }

                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                };

                let first = wait_for_operations(false).await;

                assert!(first.expire_snapshots);
                assert!(!first.inline_flush);

                sqlx::query(
                    "update etl.external_maintenance_state set
                         active_run = jsonb_build_object('runId', 'test-pause'),
                         pause_request = jsonb_build_object('runId', 'test-pause',
                             'requestedAt', now(), 'expiresAt', now() + interval '5 minutes')
                         where pipeline_id = 'maintenance-progress'",
                )
                .execute(&coordination_pool)
                .await
                .unwrap();

                loop {
                    let state = coordination.load_state().await.unwrap();
                    if state.replicator.is_some_and(|status| {
                        status.state_name() == "Quiesced"
                            && status.observed_run_id.as_deref() == Some("test-pause")
                    }) {
                        break;
                    }

                    tokio::time::sleep(Duration::from_millis(20)).await;
                }

                sqlx::query(
                    "update etl.external_maintenance_state set
                         active_run = null, pause_request = null
                         where pipeline_id = 'maintenance-progress'",
                )
                .execute(&coordination_pool)
                .await
                .unwrap();

                wait_for_operations(true).await
            }) => request.unwrap(),
        };
        drop(watcher);

        assert_eq!(
            operations,
            ExternalMaintenanceOperations {
                inline_flush: true,
                expire_snapshots: true,
                ..Default::default()
            }
        );

        // Native maintenance must write this relation, so release the
        // synthetic read blocker before executing the requested work.
        lock.rollback().await.unwrap();
        destination.shutdown().await.unwrap();
        drop(destination);

        let outcome = run_maintenance_once(DuckLakeMaintenanceConfig {
            catalog_url: catalog.clone(),
            catalog_pooler_url: None,
            data_path: data.clone(),
            s3: None,
            metadata_schema: Some(metadata_schema.clone()),
            table_namespace: None,
            writer_config: DuckLakeWriterConfig::default(),
            inline_flush: InlineFlushMaintenanceConfig {
                enabled: operations.inline_flush,
                min_inlined_bytes: 0,
            },
            merge_adjacent_files: MergeAdjacentFilesMaintenanceConfig {
                enabled: operations.merge_adjacent_files,
                max_compacted_files: 40,
                max_tables_per_run: 8,
                target_file_size: "256MiB".to_owned(),
            },
            rewrite_data_files: RewriteDataFilesMaintenanceConfig {
                enabled: operations.rewrite_data_files,
                min_active_data_files: 40,
                max_tables_per_run: 8,
            },
            expire_snapshots: ExpireSnapshotsMaintenanceConfig {
                enabled: operations.expire_snapshots,
                older_than: "7 days".to_owned(),
            },
            cleanup_old_files: CleanupOldFilesMaintenanceConfig {
                enabled: operations.cleanup_old_files,
            },
        })
        .await
        .unwrap();

        assert_eq!(outcome.inline_flush_rows, 2);
        assert!(outcome.expired_snapshots > 0);
        let retained: i64 = client
            .query_one(&format!("select count(*) from {prefix}.ducklake_snapshot"), &[])
            .await
            .unwrap()
            .get(0);
        assert!(retained >= 1);
        let conn = open_lake_conn(&catalog, &data);
        let rows: i64 = conn
            .query_row("select count(*) from lake.main.maintenance_rows", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 2);

        coordination_pool.close().await;
    }

    /// Both runtime sampling and maintenance survive an unavailable
    /// metadata pooler.
    #[tokio::test(flavor = "multi_thread")]
    async fn metadata_pooler_outage_falls_back_for_sampling_and_maintenance() {
        let metrics = init_metrics_handle().unwrap();
        let directory = TempDir::new().unwrap();
        let data = path_to_file_url(directory.path());
        let (_database, catalog) = create_catalog_database().await;
        // Keep the port reserved without answering startup to exercise the
        // bounded acquire timeout, including on the lazy maintenance pool.
        let unavailable = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut pooler = catalog.clone();
        pooler.set_host(Some("127.0.0.1")).unwrap();
        pooler.set_port(Some(unavailable.local_addr().unwrap().port())).unwrap();
        pooler.set_query(Some("sslmode=disable"));
        let store = MemoryStore::new();
        let schema = make_schema(1, "public", "fallback_rows");
        let replicated = ReplicatedTableSchema::all(Arc::new(schema.clone()));
        let table = table_name_to_ducklake_table_name(&schema.name).unwrap();
        store.store_table_schema(schema).await.unwrap();
        let destination =
            DuckLakeDestination::builder(catalog.clone(), data.clone(), NonZeroU16::MIN, store)
                .catalog_pooler_url(Some(pooler.clone()))
                .copy_buffer(DuckLakeCopyBufferConfig { enabled: false, ..Default::default() })
                .build()
                .await
                .unwrap();
        assert!(
            metrics
                .render()
                .contains(&format!("{ETL_DUCKLAKE_CATALOG_POOLER_FALLBACKS_TOTAL} 0\n"))
        );
        destination
            .write_table_rows(
                &replicated,
                Some(test_table_copy_batch_id()),
                vec![TableRow::new(vec![Cell::I32(1), Cell::String("example".to_owned())])],
            )
            .await
            .unwrap();
        destination.write_table_rows(&replicated, None, Vec::new()).await.unwrap();

        let tables = destination.list_active_ducklake_tables().await.unwrap();
        assert!(tables.contains(&table));
        // All later reads, including the sampler's cloned reader, must
        // avoid another checkout timeout on the unavailable endpoint.
        timeout(Duration::from_secs(2), async {
            destination
                .sample_external_maintenance_operations(
                    0,
                    40,
                    ExternalMaintenanceOperationPolicy::default(),
                    &mut None,
                )
                .await
                .unwrap();
            query_table_storage_metrics(
                &destination.metadata_pg_pool,
                &destination.metadata_schema,
                &table,
            )
            .await
            .unwrap();
        })
        .await
        .unwrap();
        assert!(
            metrics
                .render()
                .contains(&format!("{ETL_DUCKLAKE_CATALOG_POOLER_FALLBACKS_TOTAL} 1\n"))
        );
        let metadata_schema = destination.metadata_schema.to_string();
        destination.shutdown().await.unwrap();
        drop(destination);

        let outcome = run_maintenance_once(DuckLakeMaintenanceConfig {
            catalog_url: catalog.clone(),
            catalog_pooler_url: Some(pooler),
            data_path: data.clone(),
            s3: None,
            metadata_schema: Some(metadata_schema),
            table_namespace: None,
            writer_config: DuckLakeWriterConfig::default(),
            inline_flush: InlineFlushMaintenanceConfig { enabled: true, min_inlined_bytes: 0 },
            merge_adjacent_files: MergeAdjacentFilesMaintenanceConfig {
                enabled: true,
                max_compacted_files: 40,
                max_tables_per_run: 8,
                target_file_size: "256MiB".to_owned(),
            },
            rewrite_data_files: RewriteDataFilesMaintenanceConfig {
                enabled: false,
                min_active_data_files: 40,
                max_tables_per_run: 8,
            },
            expire_snapshots: ExpireSnapshotsMaintenanceConfig {
                enabled: false,
                older_than: "7 days".to_owned(),
            },
            cleanup_old_files: CleanupOldFilesMaintenanceConfig { enabled: false },
        })
        .await
        .unwrap();
        assert!(outcome.applied());
        // External maintenance does not increment the replicator's counter.
        assert!(
            metrics
                .render()
                .contains(&format!("{ETL_DUCKLAKE_CATALOG_POOLER_FALLBACKS_TOTAL} 1\n"))
        );
        let conn = open_lake_conn(&catalog, &data);
        let count: i64 = conn
            .query_row("select count(*) from lake.public.fallback_rows", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, 1);
    }

    /// DuckDB's Postgres extension writes the catalog connection string
    /// into a catalog outage error; the converted error must not expose
    /// the password anywhere in its chain.
    #[tokio::test(flavor = "multi_thread")]
    async fn catalog_outage_errors_redact_catalog_password() {
        let dir = TempDir::new().unwrap();
        let data = path_to_file_url(&dir.path().join("data"));
        let (catalog_database, catalog) = create_catalog_database().await;
        // Without a password the outage error has nothing to redact.
        let password = catalog.password().expect("TESTS_DATABASE_PASSWORD must be set").to_owned();
        let conn = open_lake_conn(&catalog, &data);
        conn.execute_batch("create table lake.main.t (id integer);")
            .map_err(RedactedDuckDbError::from)
            .unwrap();

        // Refuse new catalog connections and drop the open ones.
        let (admin, _) = etl_postgres::tokio::test_utils::connect_to_pg_database(
            &local_pg_connection_config("postgres".to_owned()),
        )
        .await;
        admin
            .batch_execute(&format!(
                "alter database {} with allow_connections false; select pg_terminate_backend(pid) \
                 from pg_stat_activity where datname = {};",
                quote_identifier(&catalog_database.config.name),
                quote_literal(&catalog_database.config.name),
            ))
            .await
            .unwrap();

        let duckdb_error =
            conn.execute_batch("insert into lake.main.t (id) values (1);").unwrap_err();
        let raw_password = format!("password='{password}'");
        // Guards the test itself: the raw error must carry the password.
        assert!(duckdb_error.to_string().contains(&raw_password));
        let error = classified_error(
            ErrorKind::DestinationQueryFailed,
            "DuckLake insert failed",
            RedactedDuckDbError::from(duckdb_error),
        );

        assert_eq!(error.retryability(), Retryability::Retryable);
        let mut texts = vec![format!("{error:?}")];
        let mut source = Some(&error as &dyn std::error::Error);
        while let Some(current) = source {
            texts.push(current.to_string());
            source = current.source();
        }
        assert!(texts[1].contains("password='[redacted]'"));
        for text in &texts {
            // Every password field is redacted, whatever its quoting.
            assert!(
                text.match_indices("password=")
                    .all(|(index, _)| text[index..].starts_with("password='[redacted]'"))
            );
            assert!(!text.contains(&format!(":{password}@")));
        }
    }

    /// A pending replay epoch is stable until its table reset commits.
    #[tokio::test(flavor = "multi_thread")]
    async fn replay_epoch_transition_reuses_pending_epoch_until_reset_completes() {
        let dir = TempDir::new().expect("failed to create temp dir");
        let data = path_to_file_url(&dir.path().join("data"));
        let (_catalog_database, catalog) = create_catalog_database().await;
        let store = MemoryStore::new();
        let schema = make_schema(1, "public", "users");
        let replicated_table_schema = ReplicatedTableSchema::all(Arc::new(schema.clone()));
        let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

        store.store_table_schema(schema).await.expect("failed to seed schema");
        let destination =
            DuckLakeDestination::new(catalog, data, NonZeroU16::MIN, None, None, None, None, store)
                .await
                .expect("failed to create destination");
        destination
            .write_table_rows(
                &replicated_table_schema,
                Some(test_table_copy_batch_id()),
                vec![TableRow::new(vec![Cell::I32(1), Cell::String("alice".to_owned())])],
            )
            .await
            .expect("failed to write row");
        destination
            .write_table_rows(&replicated_table_schema, None, Vec::new())
            .await
            .expect("failed to finish table copy");

        let pending_replay_epoch = destination
            .begin_table_replay_epoch_transition(&table_name)
            .await
            .expect("failed to begin replay epoch transition");
        let resumed_replay_epoch = destination
            .begin_table_replay_epoch_transition(&table_name)
            .await
            .expect("failed to resume replay epoch transition");
        assert_eq!(resumed_replay_epoch, pending_replay_epoch);
        assert_eq!(
            destination
                .read_table_replay_epoch(&table_name)
                .await
                .expect("failed to read committed replay epoch"),
            crate::ducklake::replay_epoch::LEGACY_REPLAY_EPOCH
        );

        // A retry repeats the idempotent table reset with the persisted
        // pending epoch and promotes it only after DuckLake commits.
        destination
            .truncate_table(&replicated_table_schema)
            .await
            .expect("failed to retry table reset");
        assert_eq!(
            destination
                .read_table_replay_epoch(&table_name)
                .await
                .expect("failed to read promoted replay epoch"),
            pending_replay_epoch
        );

        let epochs_table = format!(
            "{}.{}",
            quote_postgres_identifier(destination.metadata_schema.as_ref()),
            quote_postgres_identifier("__etl_replay_epochs")
        );
        let sql = format!("select pending_replay_epoch from {epochs_table} where table_name = $1;");
        let pending_replay_epoch = sqlx::query_scalar::<_, Option<String>>(AssertSqlSafe(sql))
            .bind(table_name.id())
            .fetch_one(&destination.direct_pg_pool)
            .await
            .expect("failed to read pending replay epoch");
        assert_eq!(pending_replay_epoch, None);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn query_table_storage_metrics_reads_ducklake_metadata() {
        let dir = TempDir::new().expect("failed to create temp dir");
        let data = path_to_file_url(&dir.path().join("data"));
        let (_catalog_database, catalog) = create_catalog_database().await;
        let store = MemoryStore::new();
        let schema = make_schema(1, "public", "users");
        let replicated_table_schema = ReplicatedTableSchema::all(Arc::new(schema.clone()));
        let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

        store.store_table_schema(schema.clone()).await.expect("failed to seed schema");

        let destination = DuckLakeDestination::new(
            catalog.clone(),
            data.clone(),
            NonZeroU16::MIN,
            None,
            None,
            None,
            None,
            store,
        )
        .await
        .expect("failed to create destination");

        destination
            .write_table_rows(
                &replicated_table_schema,
                Some(test_table_copy_batch_id()),
                vec![
                    TableRow::new(vec![Cell::I32(1), Cell::String("alice".to_owned())]),
                    TableRow::new(vec![Cell::I32(2), Cell::String("bob".to_owned())]),
                ],
            )
            .await
            .expect("failed to write rows");
        destination
            .write_table_rows(&replicated_table_schema, None, Vec::new())
            .await
            .expect("failed to finish table copy");

        let conn = open_lake_conn_when_table_visible(&catalog, &data, &table_name).await;
        let metadata_schema = resolve_ducklake_metadata_schema_blocking(&conn)
            .expect("failed to resolve metadata schema");
        let metadata_pg_pool = build_ducklake_metadata_pg_pool(
            &build_ducklake_catalog_pg_pool(&catalog).unwrap(),
            None,
        )
        .unwrap();
        let _rows_flushed =
            flush_table_inlined_data(&conn, table_name.schema(), table_name.table())
                .expect("failed to materialize inlined rows for storage metrics test");
        let deadline = Instant::now() + Duration::from_secs(10);
        let metrics = loop {
            let metrics =
                query_table_storage_metrics(&metadata_pg_pool, &metadata_schema, &table_name)
                    .await
                    .expect("failed to query storage metrics");
            if metrics.active_data_files >= 1 {
                break metrics;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for storage metrics after materialization"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };

        assert!(metrics.active_data_files >= 1);
        assert!(metrics.active_data_bytes > 0);
        assert_eq!(metrics.active_delete_files, 0);
        assert_eq!(metrics.deleted_rows, 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn query_catalog_maintenance_metrics_reports_active_data_files_total() {
        let dir = TempDir::new().expect("failed to create temp dir");
        let data = path_to_file_url(&dir.path().join("data"));
        let (_catalog_database, catalog) = create_catalog_database().await;
        let store = MemoryStore::new();
        let schema = make_schema(1, "public", "users");
        let replicated_table_schema = ReplicatedTableSchema::all(Arc::new(schema.clone()));
        let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

        store.store_table_schema(schema.clone()).await.expect("failed to seed schema");

        let destination = DuckLakeDestination::new(
            catalog.clone(),
            data.clone(),
            NonZeroU16::MIN,
            None,
            None,
            None,
            None,
            store,
        )
        .await
        .expect("failed to create destination");

        destination
            .write_table_rows(
                &replicated_table_schema,
                Some(test_table_copy_batch_id()),
                vec![
                    TableRow::new(vec![Cell::I32(1), Cell::String("alice".to_owned())]),
                    TableRow::new(vec![Cell::I32(2), Cell::String("bob".to_owned())]),
                ],
            )
            .await
            .expect("failed to write rows");
        destination
            .write_table_rows(&replicated_table_schema, None, Vec::new())
            .await
            .expect("failed to finish table copy");

        let conn = open_lake_conn_when_table_visible(&catalog, &data, &table_name).await;
        let metadata_schema = resolve_ducklake_metadata_schema_blocking(&conn)
            .expect("failed to resolve metadata schema");
        let metadata_pg_pool = build_ducklake_metadata_pg_pool(
            &build_ducklake_catalog_pg_pool(&catalog).unwrap(),
            None,
        )
        .unwrap();
        let _rows_flushed =
            flush_table_inlined_data(&conn, table_name.schema(), table_name.table())
                .expect("failed to materialize inlined rows for catalog metrics test");
        let deadline = Instant::now() + Duration::from_secs(10);
        let metrics = loop {
            let metrics = query_catalog_maintenance_metrics(&metadata_pg_pool, &metadata_schema)
                .await
                .expect("failed to query catalog maintenance metrics");
            if metrics.active_data_files_total >= 1 {
                break metrics;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for active data files total after materialization"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        };

        assert!(metrics.active_data_files_total >= 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn query_catalog_maintenance_metrics_reads_ducklake_metadata() {
        let dir = TempDir::new().expect("failed to create temp dir");
        let data = path_to_file_url(&dir.path().join("data"));
        let (_catalog_database, catalog) = create_catalog_database().await;
        let store = MemoryStore::new();
        let schema = make_schema(1, "public", "users");
        let replicated_table_schema = ReplicatedTableSchema::all(Arc::new(schema.clone()));
        let table_name = table_name_to_ducklake_table_name(&schema.name).unwrap();

        store.store_table_schema(schema.clone()).await.expect("failed to seed schema");

        let destination = DuckLakeDestination::new(
            catalog.clone(),
            data.clone(),
            NonZeroU16::MIN,
            None,
            None,
            None,
            None,
            store,
        )
        .await
        .expect("failed to create destination");

        destination
            .write_table_rows(
                &replicated_table_schema,
                Some(test_table_copy_batch_id()),
                vec![TableRow::new(vec![Cell::I32(1), Cell::String("alice".to_owned())])],
            )
            .await
            .expect("failed to write rows");
        destination
            .write_table_rows(&replicated_table_schema, None, Vec::new())
            .await
            .expect("failed to finish table copy");
        destination
            .truncate_table(&replicated_table_schema)
            .await
            .expect("failed to truncate table");

        destination.shutdown().await.expect("failed to shutdown destination");
        drop(destination);

        let conn = open_lake_conn_when_table_visible(&catalog, &data, &table_name).await;
        let metadata_schema = resolve_ducklake_metadata_schema_blocking(&conn)
            .expect("failed to resolve metadata schema");
        let metadata_pg_pool = build_ducklake_metadata_pg_pool(
            &build_ducklake_catalog_pg_pool(&catalog).unwrap(),
            None,
        )
        .unwrap();
        let metrics = query_catalog_maintenance_metrics(&metadata_pg_pool, &metadata_schema)
            .await
            .expect("failed to query catalog maintenance metrics");

        assert!(metrics.active_data_files_total >= 0);
        assert!(metrics.snapshots_total >= 1);
        assert!(metrics.oldest_snapshot_age_seconds >= 0);
        assert!(metrics.files_scheduled_for_deletion_total >= 0);
        assert!(metrics.files_scheduled_for_deletion_bytes >= 0);
        assert!(metrics.oldest_scheduled_deletion_age_seconds >= 0);
    }
}
