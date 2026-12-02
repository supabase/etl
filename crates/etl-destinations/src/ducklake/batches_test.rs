use std::{error::Error as _, num::NonZeroU16};

use etl::{
    data::{OldTableRow, PartialTableRow, Timestamp, UpdatedTableRow},
    destination::TableCopyAttemptId,
    schema::{
        ColumnSchema, IdentityMask, ReplicatedTableSchema, ReplicationMask, TableId, TableName,
        TableSchema, Type as PgType,
    },
};

use super::*;

/// In-memory SQL fixture for the real transaction, watchdog, and replay
/// paths.
struct BatchDeadlineFixture {
    pool: Arc<r2d2::Pool<DuckLakeConnectionManager>>,
    slots: Arc<Semaphore>,
    guard: DuckLakeWriteGuard,
    reader: duckdb::Connection,
}

impl BatchDeadlineFixture {
    /// Creates only synthetic, process-local tables; no extensions or
    /// services.
    async fn new() -> Self {
        use crate::ducklake::{
            client::{DuckLakeInterruptRegistry, build_warm_ducklake_pool},
            config::{DuckLakeSetupPlan, DuckLakeSetupStep},
        };
        let setup = DuckLakeSetupPlan::from_steps(vec![DuckLakeSetupStep {
            label: "test_tables",
            sql: "attach ':memory:' as lake;
                    create schema lake.public;
                    create table lake.public.users (id integer, name varchar);
                    create table lake.public.attempts (id integer);
                    create table lake.__etl_streaming_progress (
                        table_name varchar, replay_epoch varchar, last_commit_lsn ubigint,
                        last_tx_ordinal ubigint, updated_at timestamptz
                    );"
            .to_owned(),
        }]);
        let manager = DuckLakeConnectionManager::new(
            Arc::new(setup),
            true,
            Arc::new(DuckLakeInterruptRegistry::default()),
            Arc::new(AtomicBool::new(false)),
        )
        .await
        .unwrap();
        let pool = Arc::new(
            build_warm_ducklake_pool(manager, NonZeroU16::MIN, "batch-test", ()).await.unwrap(),
        );
        let reader = run_duckdb_blocking(Arc::clone(&pool), Arc::new(Semaphore::new(1)), |conn| {
            Ok(conn.try_clone().unwrap())
        })
        .await
        .unwrap();
        let permit = Arc::new(Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap());
        let checkpoint = Arc::new(Arc::new(tokio::sync::RwLock::new(())).read_owned().await);
        Self {
            pool,
            slots: Arc::new(Semaphore::new(1)),
            guard: DuckLakeWriteGuard::new(&permit, &checkpoint),
            reader,
        }
    }

    /// Verifies that data and replay watermarks committed exactly once.
    fn assert_committed(&self, rows: i64, batches: i64) {
        let count: i64 = self
            .reader
            .query_row("select count(*) from lake.public.users", [], |row| row.get(0))
            .unwrap();
        assert_eq!(count, rows);
        let attempts: i64 = self
            .reader
            .query_row("select count(*) from lake.public.attempts", [], |row| row.get(0))
            .unwrap();
        assert_eq!(attempts, batches);
        let progress: i64 = self
            .reader
            .query_row("select count(*) from lake.__etl_streaming_progress", [], |row| row.get(0))
            .unwrap();
        assert_eq!(progress, batches);
    }
}

/// A transaction barrier lets the test advance time without wall-clock
/// sleeps.
struct BatchDeadlineEvent {
    batch_index: usize,
    operation_id: u64,
    remaining_timeout_ms: u64,
    release: std::sync::mpsc::Sender<bool>,
}

/// Builds two real CDC batches and optional barriers inside their
/// transactions.
fn deadline_test_batches(
    events: Option<tokio::sync::mpsc::UnboundedSender<BatchDeadlineEvent>>,
) -> Vec<PreparedDuckLakeTableBatch> {
    let mutations = (0..=CDC_MUTATION_BATCH_SIZE)
        .map(|index| {
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(1), u64::try_from(index).unwrap()),
                TableMutation::Insert(TableRow::new(vec![
                    Cell::I32(i32::try_from(index).unwrap()),
                    Cell::String("synthetic".to_owned()),
                ])),
            )
        })
        .collect();
    let mut batches = prepare_mutation_table_batches(
        &make_replicated_schema(),
        ducklake_table_name(),
        LEGACY_REPLAY_EPOCH.to_owned(),
        mutations,
    )
    .unwrap();
    for (batch_index, batch) in batches.iter_mut().enumerate() {
        if let Some(events) = &events {
            let events = events.clone();
            batch.test_hook = Some(Arc::new(move |conn, context| {
                // A timed-out attempt must roll back this write together
                // with its watermark.
                conn.execute(
                    "insert into lake.public.attempts values (?)",
                    [i64::try_from(batch_index).unwrap()],
                )
                .unwrap();
                let (release, wait) = std::sync::mpsc::channel();
                events
                    .send(BatchDeadlineEvent {
                        batch_index,
                        operation_id: context.operation_id(),
                        remaining_timeout_ms: context.remaining_timeout_ms(),
                        release,
                    })
                    .map_err(|_| etl_error!(ErrorKind::InvalidState, "Test receiver closed"))?;
                let expect_timeout = wait
                    .recv()
                    .map_err(|_| etl_error!(ErrorKind::InvalidState, "Test barrier closed"))?;
                if expect_timeout {
                    while context.interrupt_reason_label() == "none" {
                        std::thread::yield_now();
                    }
                    assert_eq!(context.interrupt_reason_label(), "query_timeout");
                    return Err(etl_error!(
                        ErrorKind::DestinationTimeout,
                        "Test transaction interrupted"
                    ));
                }
                Ok(())
            }));
        }
    }
    batches
}

/// Keeps Tokio from automatically jumping to a watchdog while native SQL
/// runs.
fn hold_test_clock() -> tokio_util::task::AbortOnDropHandle<()> {
    tokio_util::task::AbortOnDropHandle::new(tokio::spawn(async {
        loop {
            tokio::task::yield_now().await;
        }
    }))
}

/// Uses the production timeout but removes retry sleeps from barrier-driven
/// tests.
fn deadline_test_policy(max_retries: u32) -> RetryPolicy {
    RetryPolicy { max_retries, initial_delay: Duration::ZERO, max_delay: Duration::ZERO }
}

/// Each batch fits its budget even though the sequence takes more than 180
/// seconds.
#[tokio::test]
async fn table_sequence_renews_timeout_for_each_atomic_batch() {
    let fixture = BatchDeadlineFixture::new().await;
    let (events, mut observed) = tokio::sync::mpsc::unbounded_channel();
    let batches = deadline_test_batches(Some(events));
    tokio::time::pause();
    let _clock = hold_test_clock();
    let started = Instant::now();
    let task = tokio::spawn(apply_table_batches_with_policy(
        Arc::clone(&fixture.pool),
        Arc::clone(&fixture.slots),
        batches,
        fixture.guard.clone(),
        FOREGROUND_QUERY_TIMEOUT,
        deadline_test_policy(0),
    ));
    let mut operation_ids = Vec::new();
    for batch_index in 0..2 {
        let event = observed.recv().await.unwrap();
        assert_eq!(event.batch_index, batch_index);
        operation_ids.push(event.operation_id);
        tokio::time::advance(Duration::from_secs(100)).await;
        event.release.send(false).unwrap();
    }
    let progress = task.await.unwrap().unwrap();
    assert_eq!(progress.reads.load(Ordering::Relaxed), 1);
    assert_ne!(operation_ids[0], operation_ids[1]);
    assert!(started.elapsed() > FOREGROUND_QUERY_TIMEOUT);
    fixture.assert_committed(17, 2);
    // Replay the complete input through the same async path, without
    // duplicating rows.
    let replay_progress = apply_table_batches_with_policy(
        Arc::clone(&fixture.pool),
        Arc::clone(&fixture.slots),
        deadline_test_batches(None),
        fixture.guard.clone(),
        FOREGROUND_QUERY_TIMEOUT,
        deadline_test_policy(0),
    )
    .await
    .unwrap();
    assert_eq!(replay_progress.reads.load(Ordering::Relaxed), 1);
    fixture.assert_committed(17, 2);
}

/// Earlier commits survive a later timeout, whose partial writes are rolled
/// back.
#[tokio::test]
async fn table_sequence_retries_only_timed_out_batch() {
    let fixture = BatchDeadlineFixture::new().await;
    let (events, mut observed) = tokio::sync::mpsc::unbounded_channel();
    let batches = deadline_test_batches(Some(events));
    tokio::time::pause();
    let _clock = hold_test_clock();
    let task = tokio::spawn(apply_table_batches_with_policy(
        Arc::clone(&fixture.pool),
        Arc::clone(&fixture.slots),
        batches,
        fixture.guard.clone(),
        FOREGROUND_QUERY_TIMEOUT,
        deadline_test_policy(1),
    ));
    let first = observed.recv().await.unwrap();
    assert_eq!(first.batch_index, 0);
    first.release.send(false).unwrap();
    let interrupted = observed.recv().await.unwrap();
    assert_eq!(interrupted.batch_index, 1);
    fixture.assert_committed(16, 1);
    tokio::time::advance(FOREGROUND_QUERY_TIMEOUT + Duration::from_secs(1)).await;
    interrupted.release.send(true).unwrap();
    // Let the ordinary zero-delay retry timer run after the controlled
    // timeout.
    tokio::time::resume();
    let retry = observed.recv().await.unwrap();
    assert_eq!(retry.batch_index, 1);
    assert_ne!(interrupted.operation_id, retry.operation_id);
    assert!(retry.remaining_timeout_ms > 170_000);
    retry.release.send(false).unwrap();
    let progress = task.await.unwrap().unwrap();
    assert_eq!(progress.reads.load(Ordering::Relaxed), 2);
    fixture.assert_committed(17, 2);
}

/// A slow atomic transaction still fails, without acknowledging unfinished
/// data.
#[tokio::test]
async fn table_sequence_enforces_single_batch_timeout() {
    let fixture = BatchDeadlineFixture::new().await;
    let (events, mut observed) = tokio::sync::mpsc::unbounded_channel();
    let mut batches = deadline_test_batches(Some(events));
    batches.truncate(1);
    tokio::time::pause();
    let _clock = hold_test_clock();
    let task = tokio::spawn(apply_table_batches_with_policy(
        Arc::clone(&fixture.pool),
        Arc::clone(&fixture.slots),
        batches,
        fixture.guard.clone(),
        FOREGROUND_QUERY_TIMEOUT,
        deadline_test_policy(0),
    ));
    let event = observed.recv().await.unwrap();
    tokio::time::advance(FOREGROUND_QUERY_TIMEOUT + Duration::from_secs(1)).await;
    event.release.send(true).unwrap();
    let error = task.await.unwrap().unwrap_err();
    assert!(error.to_string().contains("timeout_ms=180000"));
    fixture.assert_committed(0, 0);
}

#[test]
fn event_position_format_preserves_fixed_width_hex_encoding() {
    let event_position = EventPosition::new(PgLsn::from(1), 2);

    assert_eq!(format_event_position(event_position), "0000000000000001/0000000000000002");
}

fn make_schema() -> TableSchema {
    TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true),
        ],
    )
}

fn make_replicated_schema() -> ReplicatedTableSchema {
    ReplicatedTableSchema::all(Arc::new(make_schema()))
}

fn make_replicated_schema_with_columns(columns: Vec<ColumnSchema>) -> ReplicatedTableSchema {
    ReplicatedTableSchema::all(Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        columns,
    )))
}

#[test]
fn replicated_column_names_use_ducklake_mapping() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("ID".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("Ignored".to_owned(), PgType::TEXT, -1, 2, true),
            ColumnSchema::new("Display_État".to_owned(), PgType::TEXT, -1, 3, true),
        ],
    ));
    let schema =
        ReplicatedTableSchema::from_mask(table_schema, ReplicationMask::from_bytes(vec![1, 0, 1]));

    assert_eq!(replicated_column_names(&schema), ["id", "display_État"]);
}

fn ducklake_table_name() -> DuckLakeTableName {
    DuckLakeTableName::new("public", "users")
}

fn attach_lake_catalog(conn: &duckdb::Connection) {
    conn.execute_batch("attach ':memory:' as lake;").unwrap();
}

fn make_prepared_batch(table_name: DuckLakeTableName) -> PreparedDuckLakeTableBatch {
    PreparedDuckLakeTableBatch {
        #[cfg(test)]
        test_hook: None,
        table_name,
        replay_epoch: LEGACY_REPLAY_EPOCH.to_owned(),
        batch_id: "test-batch".to_owned(),
        batch_kind: DuckLakeTableBatchKind::Mutation,
        first_start_lsn: None,
        last_commit_lsn: None,
        first_event_position: None,
        last_event_position: None,
        insert_column_names: vec![],
        action: PreparedDuckLakeTableBatchAction::Mutation(vec![]),
    }
}

/// Asserts that a failed query against a missing catalog keeps its DuckDB
/// type and classification but not the row values in its statement.
fn assert_query_failure_omits_sensitive_value(
    error: &etl::error::EtlError,
    description: &'static str,
    sensitive_value: &str,
) {
    assert_eq!(error.kind(), ErrorKind::DestinationQueryFailed);
    assert_eq!(error.description(), Some(description));
    assert_eq!(error.retryability(), Retryability::Permanent);
    assert!(!error.to_string().contains(sensitive_value));
    assert!(!error.detail().is_some_and(|detail| detail.contains(sensitive_value)));
    let source = error.source().unwrap();
    assert!(!source.to_string().contains(sensitive_value));
    assert_eq!(
        source.to_string(),
        "DuckDB query failed with a Catalog error; error message omitted because it may contain \
         row values"
    );
}

#[test]
fn applied_batch_marker_exists_filters_by_replay_epoch() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    attach_lake_catalog(&conn);
    conn.execute_batch(
        r#"create table lake."__etl_applied_table_batches" (
                 table_name varchar not null,
                 replay_epoch varchar,
                 batch_id varchar not null,
                 batch_kind varchar not null,
                 first_start_lsn ubigint,
                 last_commit_lsn ubigint,
                 applied_at timestamptz not null
               );"#,
    )
    .unwrap();
    let mut batch = make_prepared_batch(ducklake_table_name());
    batch.replay_epoch = "current".to_owned();
    let table_id = batch.table_name.id();

    conn.execute_batch(&format!(
        r#"insert into lake."__etl_applied_table_batches"
               (table_name, replay_epoch, batch_id, batch_kind, applied_at)
               values ({}, 'other', 'test-batch', 'mutation', current_timestamp);"#,
        quote_literal(&table_id)
    ))
    .unwrap();
    assert!(!applied_batch_marker_exists(&conn, &batch).unwrap());

    conn.execute_batch(&format!(
        r#"insert into lake."__etl_applied_table_batches"
               (table_name, replay_epoch, batch_id, batch_kind, applied_at)
               values ({}, 'current', 'test-batch', 'mutation', current_timestamp);"#,
        quote_literal(&table_id)
    ))
    .unwrap();
    assert!(applied_batch_marker_exists(&conn, &batch).unwrap());
}

#[test]
fn applied_batch_marker_exists_treats_null_replay_epoch_as_legacy() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    attach_lake_catalog(&conn);
    conn.execute_batch(
        r#"create table lake."__etl_applied_table_batches" (
                 table_name varchar not null,
                 replay_epoch varchar,
                 batch_id varchar not null,
                 batch_kind varchar not null,
                 first_start_lsn ubigint,
                 last_commit_lsn ubigint,
                 applied_at timestamptz not null
               );"#,
    )
    .unwrap();
    let legacy_batch = make_prepared_batch(ducklake_table_name());
    let mut current_batch = make_prepared_batch(ducklake_table_name());
    current_batch.replay_epoch = "current".to_owned();
    let table_id = legacy_batch.table_name.id();

    conn.execute_batch(&format!(
        r#"insert into lake."__etl_applied_table_batches"
               (table_name, replay_epoch, batch_id, batch_kind, applied_at)
               values ({}, null, 'test-batch', 'mutation', current_timestamp);"#,
        quote_literal(&table_id)
    ))
    .unwrap();

    assert!(applied_batch_marker_exists(&conn, &legacy_batch).unwrap());
    assert!(!applied_batch_marker_exists(&conn, &current_batch).unwrap());
}

#[test]
fn ensure_helper_table_replay_epoch_column_adds_missing_column() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    attach_lake_catalog(&conn);
    conn.execute_batch(
        r#"create table lake."__etl_applied_table_batches" (
                 table_name varchar not null,
                 batch_id varchar not null
               );"#,
    )
    .unwrap();

    assert!(!helper_table_has_column(&conn, APPLIED_BATCHES_TABLE, REPLAY_EPOCH_COLUMN).unwrap());
    ensure_helper_table_replay_epoch_column(&conn, APPLIED_BATCHES_TABLE).unwrap();
    assert!(helper_table_has_column(&conn, APPLIED_BATCHES_TABLE, REPLAY_EPOCH_COLUMN).unwrap());
    ensure_helper_table_replay_epoch_column(&conn, APPLIED_BATCHES_TABLE).unwrap();
}

#[test]
fn read_table_streaming_progress_event_position_filters_by_replay_epoch() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    attach_lake_catalog(&conn);
    conn.execute_batch(
        r#"create table lake."__etl_streaming_progress" (
                 table_name varchar not null,
                 replay_epoch varchar,
                 last_commit_lsn ubigint not null,
                 last_tx_ordinal ubigint not null,
                 updated_at timestamptz not null
               );"#,
    )
    .unwrap();
    let table_name = ducklake_table_name();
    let table_id = table_name.id();

    conn.execute_batch(&format!(
        r#"insert into lake."__etl_streaming_progress"
               (table_name, replay_epoch, last_commit_lsn, last_tx_ordinal, updated_at)
               values
                 ({0}, 'current', 20, 1, current_timestamp),
                 ({0}, 'other', 999, 0, current_timestamp),
                 ({0}, 'current', 20, 2, current_timestamp),
                 ({0}, null, 30, 0, current_timestamp);"#,
        quote_literal(&table_id)
    ))
    .unwrap();

    let current_position =
        read_table_streaming_progress_event_position(&conn, &table_name, "current").unwrap();
    assert_eq!(current_position, Some(EventPosition::new(PgLsn::from(20), 2)));

    let legacy_position =
        read_table_streaming_progress_event_position(&conn, &table_name, LEGACY_REPLAY_EPOCH)
            .unwrap();
    assert_eq!(legacy_position, Some(EventPosition::new(PgLsn::from(30), 0)));
}

#[test]
fn staging_load_rows_appends_arrow_record_batch() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    conn.execute_batch(
        "create table staging_arrow_copy (id integer, name varchar, created_at timestamp);",
    )
    .unwrap();
    let replicated_table_schema = make_replicated_schema_with_columns(vec![
        ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false),
        ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 2, true),
        ColumnSchema::new("created_at".to_owned(), PgType::TIMESTAMP, -1, 3, true),
    ]);
    let prepared_rows = prepare_copy_rows(
        &replicated_table_schema,
        vec![
            TableRow::new(vec![
                Cell::I32(1),
                Cell::String("alice".to_owned()),
                Cell::Timestamp(Timestamp::Value(
                    chrono::NaiveDate::from_ymd_opt(2026, 1, 2)
                        .unwrap()
                        .and_hms_opt(3, 4, 5)
                        .unwrap(),
                )),
            ]),
            TableRow::new(vec![Cell::I32(2), Cell::Null, Cell::Null]),
        ],
    )
    .unwrap();
    assert!(matches!(prepared_rows, PreparedRows::ArrowRecordBatch(_)));

    let staging_table = ReusableStagingTable {
        table_name: ducklake_table_name(),
        staging_name: "staging_arrow_copy".to_owned(),
        created: true,
        insert_column_names: vec!["id".to_owned(), "name".to_owned(), "created_at".to_owned()],
    };

    staging_table.load_rows(&conn, &prepared_rows).unwrap();

    let count: i64 =
        conn.query_row("select count(*) from staging_arrow_copy", [], |row| row.get(0)).unwrap();
    let id_sum: i64 =
        conn.query_row("select sum(id) from staging_arrow_copy", [], |row| row.get(0)).unwrap();
    assert_eq!(count, 2);
    assert_eq!(id_sum, 3);
}

#[test]
fn apply_delete_mutation_failure_omits_row_values_from_detail() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    let batch = make_prepared_batch(ducklake_table_name());
    let operation_context = DuckLakeBlockingOperationContext::for_tests();
    let sensitive_value = "alice@example.com";
    let predicates = vec![format!("\"email\" = '{sensitive_value}'")];

    let error = apply_delete_mutation(
        &conn,
        &batch,
        predicates.as_slice(),
        RowMatch::All,
        "delete",
        &operation_context,
    )
    .unwrap_err();

    assert_query_failure_omits_sensitive_value(&error, "DuckLake DELETE failed", sensitive_value);
}

#[test]
fn apply_update_mutation_failure_omits_row_values_from_detail() {
    let conn = duckdb::Connection::open_in_memory().unwrap();
    let sensitive_value = "secret-token";
    let assignments = vec![format!("\"token\" = '{sensitive_value}'")];
    let predicate = format!("\"token\" = '{sensitive_value}'");

    let error = apply_update_mutation(
        &conn,
        &ducklake_table_name(),
        assignments.as_slice(),
        &predicate,
        RowMatch::All,
    )
    .unwrap_err();

    assert_query_failure_omits_sensitive_value(&error, "DuckLake UPDATE failed", sensitive_value);
}

#[test]
fn delete_predicate_from_row_uses_only_replica_identity_columns() {
    let replicated_table_schema = ReplicatedTableSchema::all(Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("tenant_id".to_owned(), PgType::INT4, -1, 1, false)
                .with_primary_key(1),
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 2, false).with_primary_key(2),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 3, true),
        ],
    )));
    let row = TableRow::new(vec![Cell::I32(7), Cell::I32(42), Cell::String("alice".to_owned())]);

    assert_eq!(
        delete_predicate_from_row(&replicated_table_schema, &row).unwrap(),
        "\"tenant_id\" = 7 AND \"id\" = 42"
    );
}

#[test]
fn delete_predicate_from_row_supports_alternative_identity_without_primary_key() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false),
            ColumnSchema::new("email".to_owned(), PgType::TEXT, -1, 2, false),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 3, true),
        ],
    ));
    let replicated_table_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicationMask::all(&table_schema),
        IdentityMask::from_bytes(vec![0, 1, 0]),
    );
    let row = TableRow::new(vec![
        Cell::I32(7),
        Cell::String("alice@example.com".to_owned()),
        Cell::String("alice".to_owned()),
    ]);

    assert_eq!(
        delete_predicate_from_row(&replicated_table_schema, &row).unwrap(),
        "\"email\" = 'alice@example.com'"
    );
}

#[test]
fn row_match_batches_only_unique_identities() {
    let table_schema = |key: &[i32]| {
        let column = |name: &str, ordinal: i32| {
            let column = ColumnSchema::new(name.to_owned(), PgType::INT4, -1, ordinal, false);
            if key.contains(&ordinal) { column.with_primary_key(ordinal) } else { column }
        };
        Arc::new(TableSchema::new(
            TableId::new(1),
            TableName::new("public".to_owned(), "users".to_owned()),
            vec![column("a", 1), column("b", 2), column("v", 3)],
        ))
    };
    let cases = [
        // `USING INDEX` on a unique index, no primary key.
        ("alternative_key", table_schema(&[]), vec![1, 1, 1], vec![0, 1, 0], RowMatch::All),
        ("primary_key", table_schema(&[1]), vec![1, 1, 1], vec![1, 0, 0], RowMatch::All),
        ("full_with_primary_key", table_schema(&[1]), vec![1, 1, 1], vec![1, 1, 1], RowMatch::All),
        (
            "full_without_primary_key",
            table_schema(&[]),
            vec![1, 1, 1],
            vec![1, 1, 1],
            RowMatch::First,
        ),
        // The replicated rows omit `b`, part of the key, so they can repeat.
        (
            "full_partial_primary_key",
            table_schema(&[1, 2]),
            vec![1, 0, 1],
            vec![1, 0, 1],
            RowMatch::First,
        ),
    ];

    for (case, table_schema, replication, identity, expected) in cases {
        let replicated_table_schema = ReplicatedTableSchema::from_masks(
            table_schema,
            ReplicationMask::from_bytes(replication),
            IdentityMask::from_bytes(identity),
        );

        assert_eq!(RowMatch::for_schema(&replicated_table_schema), expected, "{case}");
    }
}

#[test]
fn delete_predicate_from_row_uses_full_replica_identity_columns() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("email".to_owned(), PgType::TEXT, -1, 2, false),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 3, true),
        ],
    ));
    let replicated_table_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicationMask::all(&table_schema),
        IdentityMask::from_bytes(vec![1, 1, 1]),
    );
    let row = TableRow::new(vec![
        Cell::I32(7),
        Cell::String("alice@example.com".to_owned()),
        Cell::String("alice".to_owned()),
    ]);

    assert_eq!(
        delete_predicate_from_row(&replicated_table_schema, &row).unwrap(),
        "\"id\" = 7 AND \"email\" = 'alice@example.com' AND \"name\" = 'alice'"
    );
}

#[test]
fn delete_predicate_from_row_rejects_missing_replica_identity() {
    let table_schema = Arc::new(make_schema());
    let replicated_table_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicationMask::all(&table_schema),
        IdentityMask::from_bytes(vec![0, 0]),
    );
    let row = TableRow::new(vec![Cell::I32(1), Cell::String("alice".to_owned())]);

    let error = delete_predicate_from_row(&replicated_table_schema, &row).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::SourceReplicaIdentityError);
    assert_eq!(error.description(), Some("DuckLake delete requires a replica identity"));
}

#[test]
fn prepare_table_mutations_replace_emits_delete_then_upsert() {
    let replicated_table_schema = make_replicated_schema();
    let row = TableRow::new(vec![Cell::I32(1), Cell::String("alice".to_owned())]);

    let prepared =
        prepare_table_mutations(&replicated_table_schema, vec![TableMutation::Replace(row)])
            .unwrap();

    assert_eq!(prepared.len(), 2);
    match &prepared[0] {
        PreparedTableMutation::Delete { predicates, origin, .. } => {
            assert_eq!(predicates, &vec!["\"id\" = 1".to_owned()]);
            assert_eq!(origin, &"replace");
        }
        PreparedTableMutation::Upsert(_) | PreparedTableMutation::Update { .. } => {
            panic!("expected delete first")
        }
    }
    match &prepared[1] {
        PreparedTableMutation::Upsert(PreparedRows::Appender(rows)) => {
            assert_eq!(rows.len(), 1);
        }
        PreparedTableMutation::Upsert(PreparedRows::SqlLiterals(_)) => {
            panic!("expected appender payload")
        }
        PreparedTableMutation::Upsert(PreparedRows::ArrowRecordBatch(_)) => {
            panic!("expected appender payload")
        }
        PreparedTableMutation::Delete { .. } | PreparedTableMutation::Update { .. } => {
            panic!("expected upsert second")
        }
    }
}

#[test]
fn prepare_table_mutations_update_emits_update_statement() {
    let replicated_table_schema = make_replicated_schema();
    let prepared = prepare_table_mutations(
        &replicated_table_schema,
        vec![TableMutation::Update {
            delete_row: OldTableRow::Key(TableRow::new(vec![Cell::I32(1)])),
            new_row: UpdatedTableRow::Partial(PartialTableRow::new(
                2,
                TableRow::new(vec![Cell::I32(1), Cell::String("after".to_owned())]),
                vec![],
            )),
        }],
    )
    .unwrap();

    assert_eq!(prepared.len(), 1);
    match &prepared[0] {
        PreparedTableMutation::Update { assignments, predicate, .. } => {
            assert_eq!(
                assignments,
                &vec!["\"id\" = 1".to_owned(), "\"name\" = 'after'".to_owned()]
            );
            assert_eq!(predicate, "\"id\" = 1");
        }
        PreparedTableMutation::Upsert(_) | PreparedTableMutation::Delete { .. } => {
            panic!("expected update")
        }
    }
}

#[test]
fn prepare_table_mutations_update_uses_alternative_identity_key_for_changed_key_update() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("email".to_owned(), PgType::TEXT, -1, 2, false),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 3, true),
            ColumnSchema::new("payload".to_owned(), PgType::TEXT, -1, 4, true),
        ],
    ));
    let replicated_table_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicationMask::all(&table_schema),
        IdentityMask::from_bytes(vec![0, 1, 0, 0]),
    );

    let prepared = prepare_table_mutations(
        &replicated_table_schema,
        vec![TableMutation::Update {
            delete_row: OldTableRow::Key(TableRow::new(vec![Cell::String(
                "alice@example.com".to_owned(),
            )])),
            new_row: UpdatedTableRow::Partial(PartialTableRow::new(
                4,
                TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("alice@new.example.com".to_owned()),
                    Cell::String("ripe".to_owned()),
                ]),
                vec![3],
            )),
        }],
    )
    .unwrap();

    assert_eq!(prepared.len(), 1);
    match &prepared[0] {
        PreparedTableMutation::Update { assignments, predicate, .. } => {
            assert_eq!(
                assignments,
                &vec![
                    "\"id\" = 1".to_owned(),
                    "\"email\" = 'alice@new.example.com'".to_owned(),
                    "\"name\" = 'ripe'".to_owned(),
                ]
            );
            assert_eq!(predicate, "\"email\" = 'alice@example.com'");
        }
        PreparedTableMutation::Upsert(_) | PreparedTableMutation::Delete { .. } => {
            panic!("expected update")
        }
    }
}

#[test]
fn prepare_table_mutations_update_uses_full_replica_identity_predicate() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("email".to_owned(), PgType::TEXT, -1, 2, false),
            ColumnSchema::new("name".to_owned(), PgType::TEXT, -1, 3, true),
            ColumnSchema::new("payload".to_owned(), PgType::TEXT, -1, 4, true),
        ],
    ));
    let replicated_table_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicationMask::all(&table_schema),
        IdentityMask::from_bytes(vec![1, 1, 1, 1]),
    );

    let prepared = prepare_table_mutations(
        &replicated_table_schema,
        vec![TableMutation::Update {
            delete_row: OldTableRow::Full(TableRow::new(vec![
                Cell::I32(1),
                Cell::String("alice@example.com".to_owned()),
                Cell::String("seed".to_owned()),
                Cell::String("toast".to_owned()),
            ])),
            new_row: UpdatedTableRow::Partial(PartialTableRow::new(
                4,
                TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("alice@example.com".to_owned()),
                    Cell::String("grown".to_owned()),
                ]),
                vec![3],
            )),
        }],
    )
    .unwrap();

    assert_eq!(prepared.len(), 1);
    match &prepared[0] {
        PreparedTableMutation::Update { assignments, predicate, .. } => {
            assert_eq!(
                assignments,
                &vec![
                    "\"id\" = 1".to_owned(),
                    "\"email\" = 'alice@example.com'".to_owned(),
                    "\"name\" = 'grown'".to_owned(),
                ]
            );
            assert_eq!(
                predicate,
                "\"id\" = 1 AND \"email\" = 'alice@example.com' AND \"name\" = 'seed' AND \
                 \"payload\" = 'toast'"
            );
        }
        PreparedTableMutation::Upsert(_) | PreparedTableMutation::Delete { .. } => {
            panic!("expected update")
        }
    }
}

#[test]
fn prepare_mutation_table_batches_insert_only_uses_single_upsert_operation() {
    let replicated_table_schema = make_replicated_schema();
    let batches = prepare_mutation_table_batches(
        &replicated_table_schema,
        ducklake_table_name(),
        LEGACY_REPLAY_EPOCH.to_owned(),
        vec![
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(20), 0),
                TableMutation::Insert(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("alice".to_owned()),
                ])),
            ),
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(20), 1),
                TableMutation::Insert(TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("bob".to_owned()),
                ])),
            ),
        ],
    )
    .unwrap();

    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].batch_kind, DuckLakeTableBatchKind::Mutation);
    match &batches[0].action {
        PreparedDuckLakeTableBatchAction::Mutation(prepared) => {
            assert_eq!(prepared.len(), 1);
            match &prepared[0] {
                PreparedTableMutation::Upsert(PreparedRows::Appender(rows)) => {
                    assert_eq!(rows.len(), 2);
                }
                PreparedTableMutation::Upsert(PreparedRows::SqlLiterals(_)) => {
                    panic!("expected appender payload")
                }
                PreparedTableMutation::Upsert(PreparedRows::ArrowRecordBatch(_)) => {
                    panic!("expected appender payload")
                }
                PreparedTableMutation::Delete { .. } | PreparedTableMutation::Update { .. } => {
                    panic!("expected upsert")
                }
            }
        }
        PreparedDuckLakeTableBatchAction::Truncate => panic!("expected mutation batch"),
    }
}

#[test]
fn prepare_mutation_table_batches_split_mixed_cdc_at_delete_boundaries() {
    let replicated_table_schema = make_replicated_schema();
    let batches = prepare_mutation_table_batches(
        &replicated_table_schema,
        ducklake_table_name(),
        LEGACY_REPLAY_EPOCH.to_owned(),
        vec![
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(110), 0),
                TableMutation::Insert(TableRow::new(vec![
                    Cell::I32(0),
                    Cell::String("seed".to_owned()),
                ])),
            ),
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(110), 1),
                TableMutation::Delete(OldTableRow::Full(TableRow::new(vec![
                    Cell::I32(0),
                    Cell::String("seed".to_owned()),
                ]))),
            ),
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(110), 2),
                TableMutation::Insert(TableRow::new(vec![
                    Cell::I32(999),
                    Cell::String("tail".to_owned()),
                ])),
            ),
        ],
    )
    .unwrap();

    assert_eq!(batches.len(), 1);

    match &batches[0].action {
        PreparedDuckLakeTableBatchAction::Mutation(prepared) => {
            assert_eq!(prepared.len(), 3);
            assert!(matches!(
                prepared[0],
                PreparedTableMutation::Upsert(PreparedRows::Appender(_))
            ));
            assert!(matches!(prepared[1], PreparedTableMutation::Delete { .. }));
            assert!(matches!(
                prepared[2],
                PreparedTableMutation::Upsert(PreparedRows::Appender(_))
            ));
        }
        PreparedDuckLakeTableBatchAction::Truncate => panic!("expected mutation batch"),
    }
}

#[test]
fn prepare_mutation_table_batches_group_contiguous_deletes() {
    let replicated_table_schema = make_replicated_schema();
    let batches = prepare_mutation_table_batches(
        &replicated_table_schema,
        ducklake_table_name(),
        LEGACY_REPLAY_EPOCH.to_owned(),
        vec![
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(110), 0),
                TableMutation::Delete(OldTableRow::Full(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("alice".to_owned()),
                ]))),
            ),
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(120), 0),
                TableMutation::Delete(OldTableRow::Full(TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("bob".to_owned()),
                ]))),
            ),
        ],
    )
    .unwrap();

    assert_eq!(batches.len(), 1);
    match &batches[0].action {
        PreparedDuckLakeTableBatchAction::Mutation(prepared) => {
            assert_eq!(prepared.len(), 1);
            match &prepared[0] {
                PreparedTableMutation::Delete { predicates, origin, .. } => {
                    assert_eq!(origin, &"delete");
                    assert_eq!(predicates, &vec!["\"id\" = 1".to_owned(), "\"id\" = 2".to_owned()]);
                }
                PreparedTableMutation::Upsert(_) | PreparedTableMutation::Update { .. } => {
                    panic!("expected delete batch")
                }
            }
        }
        PreparedDuckLakeTableBatchAction::Truncate => panic!("expected mutation batch"),
    }
}

#[test]
fn prepare_mutation_table_batches_group_contiguous_updates() {
    let replicated_table_schema = make_replicated_schema();
    let batches = prepare_mutation_table_batches(
        &replicated_table_schema,
        ducklake_table_name(),
        LEGACY_REPLAY_EPOCH.to_owned(),
        vec![
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(110), 0),
                TableMutation::Update {
                    delete_row: OldTableRow::Full(TableRow::new(vec![
                        Cell::I32(1),
                        Cell::String("before-a".to_owned()),
                    ])),
                    new_row: UpdatedTableRow::Full(TableRow::new(vec![
                        Cell::I32(1),
                        Cell::String("after-a".to_owned()),
                    ])),
                },
            ),
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(120), 0),
                TableMutation::Update {
                    delete_row: OldTableRow::Full(TableRow::new(vec![
                        Cell::I32(2),
                        Cell::String("before-b".to_owned()),
                    ])),
                    new_row: UpdatedTableRow::Full(TableRow::new(vec![
                        Cell::I32(2),
                        Cell::String("after-b".to_owned()),
                    ])),
                },
            ),
        ],
    )
    .unwrap();

    assert_eq!(batches.len(), 1);
    match &batches[0].action {
        PreparedDuckLakeTableBatchAction::Mutation(prepared) => {
            assert_eq!(prepared.len(), 4);
            assert!(matches!(prepared[0], PreparedTableMutation::Delete { .. }));
            assert!(matches!(
                prepared[1],
                PreparedTableMutation::Upsert(PreparedRows::Appender(_))
            ));
            assert!(matches!(prepared[2], PreparedTableMutation::Delete { .. }));
            assert!(matches!(
                prepared[3],
                PreparedTableMutation::Upsert(PreparedRows::Appender(_))
            ));
        }
        PreparedDuckLakeTableBatchAction::Truncate => panic!("expected mutation batch"),
    }
}

#[test]
fn prepare_mutation_table_batches_split_non_inserts_at_cap() {
    let replicated_table_schema = make_replicated_schema();
    let tracked = (0..=CDC_MUTATION_BATCH_SIZE)
        .map(|idx| {
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(200 + idx as u64), 0),
                TableMutation::Delete(OldTableRow::Full(TableRow::new(vec![
                    Cell::I32(idx as i32),
                    Cell::String(format!("name-{idx}")),
                ]))),
            )
        })
        .collect();
    let batches = prepare_mutation_table_batches(
        &replicated_table_schema,
        ducklake_table_name(),
        LEGACY_REPLAY_EPOCH.to_owned(),
        tracked,
    )
    .unwrap();

    assert_eq!(batches.len(), 2);

    match &batches[0].action {
        PreparedDuckLakeTableBatchAction::Mutation(prepared) => match &prepared[0] {
            PreparedTableMutation::Delete { predicates, .. } => {
                assert_eq!(predicates.len(), CDC_MUTATION_BATCH_SIZE);
            }
            PreparedTableMutation::Upsert(_) | PreparedTableMutation::Update { .. } => {
                panic!("expected delete batch")
            }
        },
        PreparedDuckLakeTableBatchAction::Truncate => panic!("expected mutation batch"),
    }

    match &batches[1].action {
        PreparedDuckLakeTableBatchAction::Mutation(prepared) => match &prepared[0] {
            PreparedTableMutation::Delete { predicates, .. } => {
                assert_eq!(predicates.len(), 1);
            }
            PreparedTableMutation::Upsert(_) | PreparedTableMutation::Update { .. } => {
                panic!("expected delete batch")
            }
        },
        PreparedDuckLakeTableBatchAction::Truncate => panic!("expected mutation batch"),
    }
}

#[test]
fn prepare_mutation_table_batches_isolate_update_in_its_own_atomic_batch() {
    let replicated_table_schema = make_replicated_schema();
    let batches = prepare_mutation_table_batches(
        &replicated_table_schema,
        ducklake_table_name(),
        LEGACY_REPLAY_EPOCH.to_owned(),
        vec![
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(110), 0),
                TableMutation::Insert(TableRow::new(vec![
                    Cell::I32(0),
                    Cell::String("seed".to_owned()),
                ])),
            ),
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(120), 1),
                TableMutation::Update {
                    delete_row: OldTableRow::Full(TableRow::new(vec![
                        Cell::I32(0),
                        Cell::String("seed".to_owned()),
                    ])),
                    new_row: UpdatedTableRow::Full(TableRow::new(vec![
                        Cell::I32(0),
                        Cell::String("grown".to_owned()),
                    ])),
                },
            ),
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(130), 2),
                TableMutation::Insert(TableRow::new(vec![
                    Cell::I32(999),
                    Cell::String("tail".to_owned()),
                ])),
            ),
        ],
    )
    .unwrap();

    assert_eq!(batches.len(), 1);

    match &batches[0].action {
        PreparedDuckLakeTableBatchAction::Mutation(prepared) => {
            assert_eq!(prepared.len(), 4);
            assert!(matches!(
                prepared[0],
                PreparedTableMutation::Upsert(PreparedRows::Appender(_))
            ));
            assert!(matches!(prepared[1], PreparedTableMutation::Delete { .. }));
            assert!(matches!(
                prepared[2],
                PreparedTableMutation::Upsert(PreparedRows::Appender(_))
            ));
            assert!(matches!(
                prepared[3],
                PreparedTableMutation::Upsert(PreparedRows::Appender(_))
            ));
        }
        PreparedDuckLakeTableBatchAction::Truncate => panic!("expected mutation batch"),
    }
}

/// Replay drops older and equal positions across commits and ordinals.
#[test]
fn retain_mutations_after_event_position_drops_applied_prefix() {
    let positions = [(99, 2), (100, 0), (100, 1), (100, 2), (101, 0)]
        .map(|(lsn, ordinal)| EventPosition::new(PgLsn::from(lsn), ordinal));
    let mutations = positions
        .map(|position| {
            TrackedTableMutation::new(
                position,
                TableMutation::Insert(TableRow::new(vec![Cell::I32(1)])),
            )
        })
        .into();

    let retained = retain_mutations_after_event_position(mutations, Some(positions[2]));

    assert_eq!(retained.len(), 2);
    assert_eq!(retained[0].event_position(), positions[3]);
    assert_eq!(retained[1].event_position(), positions[4]);
}

/// Truncate replay retains only events strictly after the durable
/// watermark.
#[test]
fn retain_truncates_after_event_position_drops_applied_prefix() {
    let positions = [(199, 2), (200, 0), (200, 1), (200, 2), (201, 0)]
        .map(|(lsn, ordinal)| EventPosition::new(PgLsn::from(lsn), ordinal));
    let truncates = positions.map(|position| TrackedTruncateEvent::new(position, 0)).into();

    let retained = retain_truncates_after_event_position(truncates, Some(positions[2]));

    assert_eq!(retained.len(), 2);
    assert_eq!(retained[0].event_position(), positions[3]);
    assert_eq!(retained[1].event_position(), positions[4]);
}

/// A watermark inside an atomic batch is invalid; its final event makes it
/// durable.
#[test]
fn streaming_replay_decision_preserves_atomic_boundaries() {
    for (ordinals, watermark_ordinal, expected_skip) in [
        (&[1, 3][..], 0, Ok(false)),
        (&[1, 3][..], 1, Err(ErrorKind::InvalidState)),
        (&[1, 3][..], 2, Err(ErrorKind::InvalidState)),
        (&[1, 3][..], 3, Ok(true)),
        (&[1, 3][..], 4, Ok(true)),
        (&[1][..], 1, Ok(true)),
    ] {
        let truncates = ordinals
            .iter()
            .map(|&ordinal| {
                TrackedTruncateEvent::new(EventPosition::new(PgLsn::from(100), ordinal), 0)
            })
            .collect();
        let batch = prepare_truncate_table_batch(
            ducklake_table_name(),
            LEGACY_REPLAY_EPOCH.to_owned(),
            truncates,
        );
        let progress = TableStreamingProgress {
            last_event_position: EventPosition::new(PgLsn::from(100), watermark_ordinal),
        };

        let skipped = streaming_replay_decision(progress, &batch)
            .map(|decision| matches!(decision, StreamingReplayDecision::Skip))
            .map_err(|error| error.kind());

        assert_eq!(
            skipped, expected_skip,
            "ordinals={ordinals:?}, watermark_ordinal={watermark_ordinal}"
        );
    }
}

#[test]
fn prepare_copy_table_batch_uses_propagated_id() {
    let replicated_table_schema = make_replicated_schema();
    let batch_id = TableCopyBatchId::new(TableCopyAttemptId::from_u128(1), 2);
    let expected_batch_id = batch_id.to_string();
    let prepared = prepare_copy_table_batch(
        &replicated_table_schema,
        ducklake_table_name(),
        LEGACY_REPLAY_EPOCH.to_owned(),
        batch_id,
        vec![TableRow::new(vec![Cell::I32(1), Cell::String("identical".to_owned())])],
    )
    .unwrap();

    assert_eq!(prepared.batch.batch_id, expected_batch_id);
}

#[test]
fn build_mutation_batch_identity_is_deterministic() {
    let replicated_table_schema = make_replicated_schema();
    let tracked = vec![
        TrackedTableMutation::new(
            EventPosition::new(PgLsn::from(200), 0),
            TableMutation::Insert(TableRow::new(vec![
                Cell::I32(1),
                Cell::String("alice".to_owned()),
            ])),
        ),
        TrackedTableMutation::new(
            EventPosition::new(PgLsn::from(200), 1),
            TableMutation::Delete(OldTableRow::Full(TableRow::new(vec![
                Cell::I32(1),
                Cell::String("alice".to_owned()),
            ]))),
        ),
    ];

    let table_name = ducklake_table_name();
    let first =
        build_mutation_batch_identity(&table_name, &replicated_table_schema, &tracked).unwrap();
    let second =
        build_mutation_batch_identity(&table_name, &replicated_table_schema, &tracked).unwrap();

    assert_eq!(first.batch_id, second.batch_id);
    assert_eq!(first.first_start_lsn, None);
    assert_eq!(first.last_commit_lsn, Some(PgLsn::from(200)));
}

#[test]
fn build_mutation_batch_identity_changes_with_order_and_event_position() {
    let replicated_table_schema = make_replicated_schema();
    let table_name = ducklake_table_name();
    let original = build_mutation_batch_identity(
        &table_name,
        &replicated_table_schema,
        &[
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(200), 0),
                TableMutation::Insert(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("alice".to_owned()),
                ])),
            ),
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(200), 1),
                TableMutation::Insert(TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("bob".to_owned()),
                ])),
            ),
        ],
    )
    .unwrap();
    let reordered = build_mutation_batch_identity(
        &table_name,
        &replicated_table_schema,
        &[
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(200), 0),
                TableMutation::Insert(TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("bob".to_owned()),
                ])),
            ),
            TrackedTableMutation::new(
                EventPosition::new(PgLsn::from(200), 1),
                TableMutation::Insert(TableRow::new(vec![
                    Cell::I32(1),
                    Cell::String("alice".to_owned()),
                ])),
            ),
        ],
    )
    .unwrap();
    let changed_lsn = build_mutation_batch_identity(
        &table_name,
        &replicated_table_schema,
        &[TrackedTableMutation::new(
            EventPosition::new(PgLsn::from(201), 0),
            TableMutation::Insert(TableRow::new(vec![
                Cell::I32(1),
                Cell::String("alice".to_owned()),
            ])),
        )],
    )
    .unwrap();

    assert_ne!(original.batch_id, reordered.batch_id);
    assert_ne!(original.batch_id, changed_lsn.batch_id);
}

#[test]
fn build_truncate_batch_identity_changes_with_event_position() {
    let table_name = ducklake_table_name();
    let first = build_truncate_batch_identity(
        &table_name,
        &[TrackedTruncateEvent::new(EventPosition::new(PgLsn::from(400), 0), 0)],
    );
    let second = build_truncate_batch_identity(
        &table_name,
        &[TrackedTruncateEvent::new(EventPosition::new(PgLsn::from(401), 0), 0)],
    );

    assert_ne!(first.batch_id, second.batch_id);
}

/// Replica-identity predicate and single-row mutation properties.
///
/// One source DELETE or UPDATE changes exactly one Postgres tuple, so the
/// destination predicate built from its old row must select exactly the
/// rows whose identity equals it, and applying the mutation must change
/// exactly one destination row.
mod identity_properties {
    use std::str::FromStr;

    use duckdb::types::Value;
    use etl::{
        data::{ArrayCell, PgNumeric},
        test_utils::property::{any_f32, any_f64, run_property},
    };
    use proptest::{
        collection::vec,
        option,
        prelude::*,
        sample::{Index, subsequence},
    };

    use super::*;
    use crate::ducklake::{
        encoding::tests::encoder_properties::{
            expected_value, json_value, readback_expression, sql_text, values_match,
        },
        schema::build_create_table_sql_ducklake,
    };

    /// How the generated table identifies rows in DELETE and UPDATE
    /// events.
    #[derive(Clone, Copy, Debug)]
    enum IdentityKind {
        /// `replica identity default` with an `id` primary key.
        PrimaryKey,
        /// `replica identity full` on a table without a primary key.
        Full,
    }

    /// Payload column type in the generated table.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum PayloadKind {
        Float8,
        Float4,
        Json,
        Decimal,
        VarcharNumeric,
        Int4Array,
        Text,
        Bool,
    }

    /// Every payload kind.
    const ALL_PAYLOAD_KINDS: [PayloadKind; 8] = [
        PayloadKind::Float8,
        PayloadKind::Float4,
        PayloadKind::Json,
        PayloadKind::Decimal,
        PayloadKind::VarcharNumeric,
        PayloadKind::Int4Array,
        PayloadKind::Text,
        PayloadKind::Bool,
    ];

    impl PayloadKind {
        /// Returns the Postgres type and modifier of this column.
        fn pg_type(self) -> (PgType, i32) {
            match self {
                Self::Float8 => (PgType::FLOAT8, -1),
                Self::Float4 => (PgType::FLOAT4, -1),
                Self::Json => (PgType::JSONB, -1),
                // `numeric(10, 2)` maps to DuckDB `decimal(10, 2)`.
                Self::Decimal => (PgType::NUMERIC, ((10 << 16) | 2) + 4),
                Self::VarcharNumeric => (PgType::NUMERIC, -1),
                Self::Int4Array => (PgType::INT4_ARRAY, -1),
                Self::Text => (PgType::TEXT, -1),
                Self::Bool => (PgType::BOOL, -1),
            }
        }

        /// Returns codec-shaped cells for this column, including NULLs.
        fn cell(self) -> BoxedStrategy<Cell> {
            let value = match self {
                Self::Float8 => any_f64().prop_map(Cell::F64).boxed(),
                Self::Float4 => any_f32().prop_map(Cell::F32).boxed(),
                Self::Json => json_value().prop_map(Cell::Json).boxed(),
                Self::Decimal => (any::<bool>(), 0i64..100_000_000, 0u8..100)
                    .prop_map(|(negative, integer, fraction)| {
                        let sign =
                            if negative && (integer, fraction) != (0, 0) { "-" } else { "" };
                        let text = format!("{sign}{integer}.{fraction:02}");
                        Cell::Numeric(PgNumeric::from_str(&text).unwrap())
                    })
                    .boxed(),
                Self::VarcharNumeric => prop_oneof![
                    Just("NaN".to_owned()),
                    Just("-Infinity".to_owned()),
                    "-?[0-9]{1,30}(\\.[0-9]{1,10})?",
                ]
                .prop_map(|text| Cell::Numeric(PgNumeric::from_str(&text).unwrap()))
                .boxed(),
                Self::Int4Array => vec(option::weighted(0.8, -3i32..3), 0..4)
                    .prop_map(|values| Cell::Array(ArrayCell::I32(values)))
                    .boxed(),
                Self::Text => sql_text().prop_map(Cell::String).boxed(),
                Self::Bool => any::<bool>().prop_map(Cell::Bool).boxed(),
            };
            prop_oneof![1 => Just(Cell::Null), 5 => value].boxed()
        }
    }

    /// Generated table rows plus one DELETE or full UPDATE of a target row.
    #[derive(Clone, Debug)]
    struct IdentityCase {
        identity: IdentityKind,
        payload: Vec<PayloadKind>,
        rows: Vec<TableRow>,
        target: usize,
        /// Replacement row for an UPDATE, or `None` for a DELETE.
        update: Option<TableRow>,
    }

    impl IdentityCase {
        /// Returns the replicated schema with the case's identity.
        fn schema(&self) -> ReplicatedTableSchema {
            let mut id = ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false);
            if matches!(self.identity, IdentityKind::PrimaryKey) {
                id = id.with_primary_key(1);
            }
            let mut columns = vec![id];
            for (index, kind) in self.payload.iter().enumerate() {
                let (typ, modifier) = kind.pg_type();
                columns.push(ColumnSchema::new(
                    format!("c{index}"),
                    typ,
                    modifier,
                    index as i32 + 2,
                    true,
                ));
            }
            let identity_mask = columns
                .iter()
                .enumerate()
                .map(|(index, _)| {
                    u8::from(index == 0 || matches!(self.identity, IdentityKind::Full))
                })
                .collect();
            let table_schema = Arc::new(TableSchema::new(
                TableId::new(1),
                TableName::new("public".to_owned(), "users".to_owned()),
                columns,
            ));
            ReplicatedTableSchema::from_masks(
                Arc::clone(&table_schema),
                ReplicationMask::all(&table_schema),
                IdentityMask::from_bytes(identity_mask),
            )
        }

        /// Returns the old-row image Postgres sends for `row`.
        fn old_row(&self, row: &TableRow) -> OldTableRow {
            match self.identity {
                IdentityKind::PrimaryKey => {
                    OldTableRow::Key(TableRow::new(vec![row.values()[0].clone()]))
                }
                IdentityKind::Full => OldTableRow::Full(row.clone()),
            }
        }

        /// Returns whether two rows have equal replica-identity values
        /// under Postgres equality.
        fn identity_equal(&self, left: &TableRow, right: &TableRow) -> bool {
            match self.identity {
                IdentityKind::PrimaryKey => left.values()[0] == right.values()[0],
                IdentityKind::Full => left
                    .values()
                    .iter()
                    .zip(right.values())
                    .all(|(left, right)| postgres_cells_equal(left, right)),
            }
        }
    }

    /// Compares cells like Postgres does: `-0 = 0` and `NaN = NaN` for
    /// floats, structural equality otherwise.
    fn postgres_cells_equal(left: &Cell, right: &Cell) -> bool {
        match (left, right) {
            (Cell::F64(left), Cell::F64(right)) => {
                left == right || (left.is_nan() && right.is_nan())
            }
            (Cell::F32(left), Cell::F32(right)) => {
                left == right || (left.is_nan() && right.is_nan())
            }
            _ => left == right,
        }
    }

    /// Generates tables whose rows are drawn from a small pool, so equal
    /// identities and (for FULL identity) duplicate tuples are common.
    fn identity_case(
        identities: Vec<IdentityKind>,
        kinds: &'static [PayloadKind],
    ) -> impl Strategy<Value = IdentityCase> {
        (proptest::sample::select(identities), subsequence(kinds, 1..=4))
            .prop_flat_map(|(identity, payload)| {
                let row = (0i32..3, payload.iter().map(|kind| kind.cell()).collect::<Vec<_>>());
                (
                    Just(identity),
                    Just(payload),
                    vec(row.clone(), 1..4),
                    vec(any::<Index>(), 1..7),
                    any::<Index>(),
                    option::of(row),
                )
            })
            .prop_map(|(identity, payload, pool, picks, target, update)| {
                let make_row = |id: i32, values: &[Cell]| {
                    TableRow::new(
                        std::iter::once(Cell::I32(id)).chain(values.iter().cloned()).collect(),
                    )
                };
                let rows = picks
                    .iter()
                    .enumerate()
                    .map(|(index, pick)| {
                        let (id, values) = pick.get(&pool);
                        // Primary keys are unique in Postgres;
                        // FULL-identity
                        // tables keep the pooled id so whole tuples repeat.
                        let id = match identity {
                            IdentityKind::PrimaryKey => index as i32,
                            IdentityKind::Full => *id,
                        };
                        make_row(id, values)
                    })
                    .collect::<Vec<_>>();
                let target = target.index(rows.len());
                let update = update.map(|(id, values)| {
                    let id = match identity {
                        IdentityKind::PrimaryKey => target as i32,
                        IdentityKind::Full => id,
                    };
                    make_row(id, &values)
                });
                IdentityCase { identity, payload, rows, target, update }
            })
    }

    /// Opens an in-memory lake with the streaming progress helper table
    /// and the case's destination table.
    pub(super) fn lake_connection(schema: &ReplicatedTableSchema) -> duckdb::Connection {
        let conn = duckdb::Connection::open_in_memory().unwrap();
        attach_lake_catalog(&conn);
        conn.execute_batch(
            r#"create table lake."__etl_streaming_progress" (
                     table_name varchar not null,
                     replay_epoch varchar,
                     last_commit_lsn ubigint not null,
                     last_tx_ordinal ubigint not null,
                     updated_at timestamptz not null
                   );"#,
        )
        .unwrap();
        let columns =
            schema.destination_column_schemas(DUCKLAKE_COLUMN_NAME_MAPPING).collect::<Vec<_>>();
        conn.execute_batch(&build_create_table_sql_ducklake(&ducklake_table_name(), &columns))
            .unwrap();
        conn
    }

    /// Applies mutations at consecutive LSNs starting at `first_lsn`
    /// through the production batch preparation and apply path.
    fn apply_mutations(
        conn: &duckdb::Connection,
        schema: &ReplicatedTableSchema,
        first_lsn: u64,
        mutations: Vec<TableMutation>,
    ) -> EtlResult<()> {
        let tracked = mutations
            .into_iter()
            .enumerate()
            .map(|(offset, mutation)| {
                TrackedTableMutation::new(
                    EventPosition::new(PgLsn::from(first_lsn + offset as u64), 0),
                    mutation,
                )
            })
            .collect();
        let batches = prepare_mutation_table_batches(
            schema,
            ducklake_table_name(),
            LEGACY_REPLAY_EPOCH.to_owned(),
            tracked,
        )?;
        apply_table_batches(
            conn,
            &batches,
            &DuckLakeBlockingOperationContext::for_tests(),
            &mut TableStreamingProgressCache::default(),
        )
    }

    /// Reads the destination table as rows of comparable values.
    fn read_rows(conn: &duckdb::Connection, schema: &ReplicatedTableSchema) -> Vec<Vec<Value>> {
        let columns = schema
            .column_schemas()
            .map(|column| readback_expression(&column.typ, &column.name))
            .collect::<Vec<_>>();
        let mut statement = conn
            .prepare(&format!(
                "select {} from {}",
                columns.join(", "),
                qualified_lake_table_name(&ducklake_table_name())
            ))
            .unwrap();
        statement
            .query_map([], |row| {
                (0..columns.len()).map(|index| row.get::<_, Value>(index)).collect()
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    }

    /// Returns whether the stored rows equal the model rows as multisets.
    fn rows_match_model(
        schema: &ReplicatedTableSchema,
        stored: &[Vec<Value>],
        model: &[TableRow],
    ) -> bool {
        let json_columns = schema
            .column_schemas()
            .map(|column| matches!(column.typ, PgType::JSON | PgType::JSONB))
            .collect::<Vec<_>>();
        let mut unmatched = stored.iter().collect::<Vec<_>>();
        stored.len() == model.len()
            && model.iter().all(|row| {
                let expected = row.values().iter().map(expected_value).collect::<Vec<_>>();
                let position = unmatched.iter().position(|stored| {
                    expected.iter().zip(stored.iter()).zip(&json_columns).all(
                        |((expected, stored), is_json)| values_match(expected, stored, *is_json),
                    )
                });
                position.map(|position| unmatched.swap_remove(position)).is_some()
            })
    }

    /// Checks the predicate count law and the single-row mutation law.
    ///
    /// With `allow_duplicates` false, the mutation law is skipped when
    /// several rows share the target identity; that case is pinned by
    /// `full_identity_changes_exactly_one_row_with_duplicates`.
    fn check_identity_case(
        case: &IdentityCase,
        allow_duplicates: bool,
    ) -> Result<(), TestCaseError> {
        let schema = case.schema();
        let conn = lake_connection(&schema);
        apply_mutations(
            &conn,
            &schema,
            1,
            case.rows.iter().cloned().map(TableMutation::Insert).collect(),
        )
        .unwrap();
        prop_assert!(
            rows_match_model(&schema, &read_rows(&conn, &schema), &case.rows),
            "inserted rows differ from the model"
        );

        let target_row = &case.rows[case.target];
        let old_row = case.old_row(target_row);
        let matching = case.rows.iter().filter(|row| case.identity_equal(row, target_row)).count();
        let predicate = delete_predicate_from_row(&schema, &old_row).unwrap();
        let count: i64 = conn
            .query_row(
                &format!(
                    "select count(*) from {} where {predicate}",
                    qualified_lake_table_name(&ducklake_table_name())
                ),
                [],
                |row| row.get(0),
            )
            .unwrap();
        prop_assert_eq!(
            count as usize,
            matching,
            "predicate {} matched a different number of rows",
            predicate
        );
        if matching > 1 && !allow_duplicates {
            return Ok(());
        }

        let mut model = case.rows.clone();
        model.remove(case.target);
        let mutation = match &case.update {
            Some(new_row) => {
                model.push(new_row.clone());
                TableMutation::Update {
                    delete_row: old_row,
                    new_row: UpdatedTableRow::Full(new_row.clone()),
                }
            }
            None => TableMutation::Delete(old_row),
        };
        apply_mutations(&conn, &schema, case.rows.len() as u64 + 1, vec![mutation]).unwrap();
        let stored = read_rows(&conn, &schema);
        prop_assert!(
            rows_match_model(&schema, &stored, &model),
            "after one mutation the table holds {} rows {:?}, expected {} rows",
            stored.len(),
            stored,
            model.len()
        );
        Ok(())
    }

    #[test]
    fn identity_predicates_match_and_mutations_change_exactly_one_row() {
        run_property(
            "ducklake_identity_predicates_change_one_row",
            &identity_case(vec![IdentityKind::PrimaryKey, IdentityKind::Full], &ALL_PAYLOAD_KINDS),
            |case| check_identity_case(case, false),
        );
    }

    #[test]
    fn full_identity_changes_exactly_one_row_with_duplicates() {
        run_property(
            "ducklake_full_identity_duplicates_change_one_row",
            &identity_case(vec![IdentityKind::Full], &ALL_PAYLOAD_KINDS),
            |case| check_identity_case(case, true),
        );
    }

    /// Returns a FULL-identity case over `id int4` plus one text column.
    fn duplicate_text_case(update: Option<TableRow>) -> IdentityCase {
        let row = TableRow::new(vec![Cell::I32(1), Cell::String("a".to_owned())]);
        IdentityCase {
            identity: IdentityKind::Full,
            payload: vec![PayloadKind::Text],
            rows: vec![row.clone(), row],
            target: 0,
            update,
        }
    }

    #[test]
    fn full_identity_delete_removes_only_one_of_duplicate_rows() {
        check_identity_case(&duplicate_text_case(None), true).unwrap();
    }

    #[test]
    fn full_identity_update_changes_only_one_of_duplicate_rows() {
        let new_row = TableRow::new(vec![Cell::I32(1), Cell::String("b".to_owned())]);
        check_identity_case(&duplicate_text_case(Some(new_row)), true).unwrap();
    }

    #[test]
    fn full_identity_deletes_in_one_batch_each_remove_one_duplicate() {
        let row = TableRow::new(vec![Cell::I32(1), Cell::String("a".to_owned())]);
        let case = IdentityCase {
            identity: IdentityKind::Full,
            payload: vec![PayloadKind::Text],
            rows: vec![row.clone(), row.clone(), row.clone()],
            target: 0,
            update: None,
        };
        let schema = case.schema();
        let conn = lake_connection(&schema);
        apply_mutations(
            &conn,
            &schema,
            1,
            case.rows.iter().cloned().map(TableMutation::Insert).collect(),
        )
        .unwrap();

        apply_mutations(
            &conn,
            &schema,
            4,
            vec![
                TableMutation::Delete(case.old_row(&row)),
                TableMutation::Delete(case.old_row(&row)),
            ],
        )
        .unwrap();

        assert!(rows_match_model(&schema, &read_rows(&conn, &schema), &[row]));
    }

    #[test]
    fn full_identity_partial_update_changes_only_one_of_duplicate_rows() {
        let row = TableRow::new(vec![
            Cell::I32(1),
            Cell::String("a".to_owned()),
            Cell::String("unchanged".to_owned()),
        ]);
        let case = IdentityCase {
            identity: IdentityKind::Full,
            payload: vec![PayloadKind::Text, PayloadKind::Text],
            rows: vec![row.clone(), row.clone()],
            target: 0,
            update: None,
        };
        let schema = case.schema();
        let conn = lake_connection(&schema);
        apply_mutations(
            &conn,
            &schema,
            1,
            case.rows.iter().cloned().map(TableMutation::Insert).collect(),
        )
        .unwrap();

        // The last column is an unchanged TOAST value, so the new tuple
        // omits it.
        apply_mutations(
            &conn,
            &schema,
            3,
            vec![TableMutation::Update {
                delete_row: case.old_row(&row),
                new_row: UpdatedTableRow::Partial(PartialTableRow::new(
                    3,
                    TableRow::new(vec![Cell::I32(2), Cell::String("a".to_owned())]),
                    vec![2],
                )),
            }],
        )
        .unwrap();

        let updated = TableRow::new(vec![
            Cell::I32(2),
            Cell::String("a".to_owned()),
            Cell::String("unchanged".to_owned()),
        ]);
        assert!(rows_match_model(&schema, &read_rows(&conn, &schema), &[row, updated]));
    }

    #[test]
    fn full_identity_delete_on_table_with_rowid_column_removes_only_matching_rows() {
        // A user column named `rowid` shadows DuckDB's row id.
        let table_schema = Arc::new(TableSchema::new(
            TableId::new(1),
            TableName::new("public".to_owned(), "users".to_owned()),
            vec![
                ColumnSchema::new("RowId".to_owned(), PgType::INT4, -1, 1, false),
                ColumnSchema::new("v".to_owned(), PgType::TEXT, -1, 2, true),
            ],
        ));
        let schema = ReplicatedTableSchema::from_masks(
            Arc::clone(&table_schema),
            ReplicationMask::all(&table_schema),
            IdentityMask::from_bytes(vec![1, 1]),
        );
        let conn = lake_connection(&schema);
        let deleted = TableRow::new(vec![Cell::I32(7), Cell::String("a".to_owned())]);
        let kept = TableRow::new(vec![Cell::I32(7), Cell::String("b".to_owned())]);
        apply_mutations(
            &conn,
            &schema,
            1,
            vec![TableMutation::Insert(deleted.clone()), TableMutation::Insert(kept.clone())],
        )
        .unwrap();

        apply_mutations(&conn, &schema, 3, vec![TableMutation::Delete(OldTableRow::Full(deleted))])
            .unwrap();

        assert!(rows_match_model(&schema, &read_rows(&conn, &schema), &[kept]));
    }

    #[test]
    fn deferrable_primary_key_renumbering_keeps_every_row() {
        // `update t set id = id + 1` on a deferrable key moves (1, 0) onto
        // key 2 before (2, 0) moves to 3. Postgres cannot use a deferrable
        // key as the replica identity, so old rows are FULL.
        let deferrable_table = |key_columns: &[i32]| {
            let column = |name: &str, ordinal: i32| {
                let column = ColumnSchema::new(name.to_owned(), PgType::INT4, -1, ordinal, false);
                if key_columns.contains(&ordinal) {
                    column.with_primary_key(ordinal)
                } else {
                    column
                }
            };
            let table_schema = Arc::new(
                TableSchema::new(
                    TableId::new(1),
                    TableName::new("public".to_owned(), "users".to_owned()),
                    vec![column("id", 1), column("v", 2)],
                )
                .with_primary_key_deferrable(true),
            );
            ReplicatedTableSchema::from_masks(
                Arc::clone(&table_schema),
                ReplicationMask::all(&table_schema),
                IdentityMask::from_bytes(vec![1, 1]),
            )
        };
        let row = |id: i32| TableRow::new(vec![Cell::I32(id), Cell::I32(0)]);
        let renumber = |from: i32| TableMutation::Update {
            delete_row: OldTableRow::Full(row(from)),
            new_row: UpdatedTableRow::Full(row(from + 1)),
        };

        // A key on `id` alone, and a key covering every column, which
        // infers as a primary-key identity.
        for schema in [deferrable_table(&[1]), deferrable_table(&[1, 2])] {
            let conn = lake_connection(&schema);
            apply_mutations(
                &conn,
                &schema,
                1,
                vec![TableMutation::Insert(row(1)), TableMutation::Insert(row(2))],
            )
            .unwrap();

            apply_mutations(&conn, &schema, 3, vec![renumber(1), renumber(2)]).unwrap();

            assert!(rows_match_model(&schema, &read_rows(&conn, &schema), &[row(2), row(3)]));
        }
    }

    #[test]
    fn full_identity_delete_matches_appended_float8_value() {
        let case = IdentityCase {
            identity: IdentityKind::Full,
            payload: vec![PayloadKind::Float8],
            rows: vec![TableRow::new(vec![Cell::I32(1), Cell::F64(1e-30)])],
            target: 0,
            update: None,
        };
        check_identity_case(&case, false).unwrap();
    }
}

/// Batching, crash, and redelivery properties for streaming mutations.
///
/// Postgres redelivers from the confirmed flush position after a crash,
/// and each attempt may split the stream at different `write_events`
/// boundaries. The streaming progress watermark must make the final table
/// equal to applying every source event exactly once, in order.
mod replay_properties {
    use std::{collections::BTreeMap, ops::Range};

    use etl::test_utils::property::run_property;
    use proptest::{collection::vec, prelude::*, sample::Index};

    use super::{identity_properties::lake_connection, *};

    /// Number of events per generated source transaction.
    const EVENTS_PER_TRANSACTION: usize = 3;

    /// One source event on the `(id primary key, v text)` table.
    #[derive(Clone, Debug)]
    enum ModelOp {
        Insert(i32, String),
        Delete(i32),
        Update(i32, String),
        Replace(i32, String),
    }

    impl ModelOp {
        /// Returns the CDC mutation the destination receives for this
        /// event.
        fn mutation(&self) -> TableMutation {
            let row = |id: i32, value: &str| {
                TableRow::new(vec![Cell::I32(id), Cell::String(value.to_owned())])
            };
            let key = |id: i32| OldTableRow::Key(TableRow::new(vec![Cell::I32(id)]));
            match self {
                Self::Insert(id, value) => TableMutation::Insert(row(*id, value)),
                Self::Delete(id) => TableMutation::Delete(key(*id)),
                Self::Update(id, value) => TableMutation::Update {
                    delete_row: key(*id),
                    new_row: UpdatedTableRow::Full(row(*id, value)),
                },
                Self::Replace(id, value) => TableMutation::Replace(row(*id, value)),
            }
        }

        /// Applies this event to the exactly-once model.
        fn apply(&self, model: &mut BTreeMap<i32, String>) {
            match self {
                Self::Insert(id, value) | Self::Update(id, value) | Self::Replace(id, value) => {
                    model.insert(*id, value.clone());
                }
                Self::Delete(id) => {
                    model.remove(id);
                }
            }
        }
    }

    /// A source event stream with two delivery attempts.
    #[derive(Clone, Debug)]
    struct ReplayCase {
        ops: Vec<ModelOp>,
        /// `write_events` boundaries for the first attempt.
        first_cuts: Vec<Index>,
        /// First-attempt call that crashes.
        crash_call: Index,
        /// Batches of the crashing call that commit before the crash.
        committed_batches: Index,
        /// Whether the crashing call is retried before the redelivery.
        retry_crashed_call: bool,
        /// Redelivery start, at or before the crashed call.
        redelivery_start: Index,
        /// `write_events` boundaries for the redelivery.
        second_cuts: Vec<Index>,
    }

    /// Turns raw choices into events that are valid for a primary-key
    /// table: inserts only for absent keys, other events only for present
    /// keys.
    fn valid_ops(raw: Vec<(u8, i32, String)>) -> Vec<ModelOp> {
        let mut present = BTreeMap::new();
        raw.into_iter()
            .map(|(choice, id, value)| {
                if present.insert(id, ()).is_none() {
                    return ModelOp::Insert(id, value);
                }
                match choice % 3 {
                    0 => {
                        present.remove(&id);
                        ModelOp::Delete(id)
                    }
                    1 => ModelOp::Update(id, value),
                    _ => ModelOp::Replace(id, value),
                }
            })
            .collect()
    }

    /// Generates long event streams over a few colliding keys, so atomic
    /// batches (capped at `CDC_MUTATION_BATCH_SIZE`) mix every event kind.
    fn replay_case() -> impl Strategy<Value = ReplayCase> {
        (
            vec((any::<u8>(), 0i32..4, "[a-c]{0,2}"), 1..40).prop_map(valid_ops),
            vec(any::<Index>(), 0..5),
            any::<Index>(),
            any::<Index>(),
            any::<bool>(),
            any::<Index>(),
            vec(any::<Index>(), 0..5),
        )
            .prop_map(
                |(
                    ops,
                    first_cuts,
                    crash_call,
                    committed_batches,
                    retry_crashed_call,
                    redelivery_start,
                    second_cuts,
                )| ReplayCase {
                    ops,
                    first_cuts,
                    crash_call,
                    committed_batches,
                    retry_crashed_call,
                    redelivery_start,
                    second_cuts,
                },
            )
    }

    /// Returns the strictly increasing source position of event `index`.
    fn event_position(index: usize) -> EventPosition {
        let transaction = (index / EVENTS_PER_TRANSACTION) as u64;
        EventPosition::new(
            PgLsn::from(100 + transaction * 10),
            (index % EVENTS_PER_TRANSACTION) as u64,
        )
    }

    /// Splits `range` into consecutive `write_events` calls at `cuts`.
    fn split(range: Range<usize>, cuts: &[Index]) -> Vec<Range<usize>> {
        let mut bounds = cuts
            .iter()
            .map(|cut| range.start + cut.index(range.len() + 1))
            .chain([range.start, range.end])
            .collect::<Vec<_>>();
        bounds.sort_unstable();
        bounds.dedup();
        bounds.windows(2).map(|pair| pair[0]..pair[1]).collect()
    }

    /// Delivers one `write_events` call like the destination does: read
    /// the watermark, drop applied events, prepare, and apply.
    ///
    /// With `crash_after`, only that many prepared batches commit before
    /// the simulated crash; `retry` then reapplies the whole call like
    /// `apply_table_batches_with_retry` does.
    fn deliver(
        conn: &duckdb::Connection,
        schema: &ReplicatedTableSchema,
        ops: &[ModelOp],
        range: Range<usize>,
        crash_after: Option<Index>,
        retry: bool,
    ) -> EtlResult<()> {
        let last_event_position = read_table_streaming_progress_event_position(
            conn,
            &ducklake_table_name(),
            LEGACY_REPLAY_EPOCH,
        )?;
        let tracked = range
            .map(|index| TrackedTableMutation::new(event_position(index), ops[index].mutation()))
            .collect();
        let pending = retain_mutations_after_event_position(tracked, last_event_position);
        let batches = prepare_mutation_table_batches(
            schema,
            ducklake_table_name(),
            LEGACY_REPLAY_EPOCH.to_owned(),
            pending,
        )?;
        let context = DuckLakeBlockingOperationContext::for_tests();
        match crash_after {
            Some(committed) => {
                let committed = committed.index(batches.len() + 1);
                apply_table_batches(
                    conn,
                    &batches[..committed],
                    &context,
                    &mut TableStreamingProgressCache::default(),
                )?;
                if retry {
                    apply_table_batches(
                        conn,
                        &batches,
                        &context,
                        &mut TableStreamingProgressCache::default(),
                    )?;
                }
                Ok(())
            }
            None => apply_table_batches(
                conn,
                &batches,
                &context,
                &mut TableStreamingProgressCache::default(),
            ),
        }
    }

    /// Checks that a crash plus redelivery leaves the exactly-once state.
    fn check_replay(case: &ReplayCase) -> Result<(), TestCaseError> {
        let table_schema = Arc::new(TableSchema::new(
            TableId::new(1),
            TableName::new("public".to_owned(), "users".to_owned()),
            vec![
                ColumnSchema::new("id".to_owned(), PgType::INT4, -1, 1, false).with_primary_key(1),
                ColumnSchema::new("v".to_owned(), PgType::TEXT, -1, 2, true),
            ],
        ));
        let schema = ReplicatedTableSchema::from_masks(
            Arc::clone(&table_schema),
            ReplicationMask::all(&table_schema),
            IdentityMask::from_bytes(vec![1, 0]),
        );
        let conn = lake_connection(&schema);
        let ops = &case.ops;

        let first_calls = split(0..ops.len(), &case.first_cuts);
        let crash_call = case.crash_call.index(first_calls.len());
        for (call, range) in first_calls.iter().enumerate().take(crash_call + 1) {
            let crash = (call == crash_call).then_some(case.committed_batches);
            let result =
                deliver(&conn, &schema, ops, range.clone(), crash, case.retry_crashed_call);
            prop_assert!(result.is_ok(), "first attempt call {call} failed: {result:?}");
        }

        // Calls before the crash returned, so the slot may confirm up to
        // the crashed call's start; Postgres resumes at a
        // transaction start.
        let confirmed = first_calls[crash_call].start;
        let start = case.redelivery_start.index(confirmed + 1);
        let start = start - start % EVENTS_PER_TRANSACTION;
        for range in split(start..ops.len(), &case.second_cuts) {
            let result = deliver(&conn, &schema, ops, range.clone(), None, false);
            prop_assert!(result.is_ok(), "redelivery of {range:?} failed: {result:?}");
        }

        let mut model = BTreeMap::new();
        for op in ops {
            op.apply(&mut model);
        }
        let mut statement = conn
            .prepare(&format!(
                "select id, v from {} order by id",
                qualified_lake_table_name(&ducklake_table_name())
            ))
            .unwrap();
        let stored = statement
            .query_map([], |row| Ok((row.get::<_, i32>(0)?, row.get::<_, String>(1)?)))
            .unwrap()
            .collect::<Result<BTreeMap<_, _>, _>>()
            .unwrap();
        let row_count: i64 = conn
            .query_row(
                &format!(
                    "select count(*) from {}",
                    qualified_lake_table_name(&ducklake_table_name())
                ),
                [],
                |row| row.get(0),
            )
            .unwrap();
        prop_assert_eq!(row_count as usize, stored.len(), "duplicate primary keys stored");
        prop_assert_eq!(stored, model);
        Ok(())
    }

    #[test]
    fn crash_and_redelivery_at_any_boundary_apply_each_event_once() {
        run_property("ducklake_crash_redelivery_exactly_once", &replay_case(), check_replay);
    }
}
