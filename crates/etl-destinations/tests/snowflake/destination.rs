use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use etl::{
    data::{ArrayCell, Cell, OldTableRow, TableRow, UpdatedTableRow},
    destination::{
        Destination as _, DestinationTableMetadata, DestinationWriteStatus, WriteEventsDurability,
    },
    error::ErrorKind,
    event::{DeleteEvent, Event, InsertEvent, RelationEvent, TruncateEvent, UpdateEvent},
    pipeline::PipelineId,
    schema::{
        ColumnSchema, PgLsn, ReplicatedTableSchema, ReplicationMask, SnapshotId, TableId,
        TableName, TableSchema, Type,
    },
    store::{SchemaStore, StateStore, TableStateLifecycleStore},
    test_utils::{
        destination::{
            drop_table_for_copy, write_events as invoke_write_events,
            write_table_rows as invoke_write_table_rows,
        },
        notifying_store::NotifyingStore,
    },
};
use etl_destinations::snowflake::{
    AuthManager, ChannelStatusResponse, Client, Config, Destination, Error, HttpExchanger,
    InsertRowsResponse, OffsetToken, OpenChannelResponse, RestStreamClient, Result, RowBatch,
    SqlClient, StreamClient,
    test_utils::{load_test_config, query_rows},
};
use futures::FutureExt;
use serde_json::{Value, json};

use crate::{
    snowflake::common::{build_auth, poll_destination_offset, with_table_cleanup},
    support::table_name::table_name_schemas,
};

const DESTINATION_OFFSET_POLL_INTERVAL: Duration = Duration::from_secs(1);
const DESTINATION_OFFSET_MAX_ATTEMPTS: usize = 90;

/// Creates a synthetic composite snapshot ID for tests.
fn test_snapshot_id(commit_lsn: u64, message_lsn: u64) -> SnapshotId {
    SnapshotId::new(PgLsn::from(commit_lsn), PgLsn::from(message_lsn))
}

type SnowflakeTestDestination = Destination<
    NotifyingStore,
    AuthManager<HttpExchanger>,
    RestStreamClient<AuthManager<HttpExchanger>>,
>;

/// Real Snowflake transport that loses one successful append response.
struct LostAppendResponse {
    /// Credentialed production HTTP client.
    inner: RestStreamClient<AuthManager<HttpExchanger>>,
    /// Injects an exhausted transport error after the next successful append.
    lose_next_response: AtomicBool,
    /// Injects exhausted status retry bursts during replay recovery.
    status_failures_remaining: AtomicUsize,
    /// Injects exhausted Open retry bursts during replay recovery.
    open_failures_remaining: AtomicUsize,
}

impl LostAppendResponse {
    /// Returns an exhausted transient failure without changing remote state.
    fn fail_request(failures: &AtomicUsize) -> Result<()> {
        if failures
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
            .is_ok()
        {
            Err(Error::HttpStatus {
                status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                body: String::new(),
            })
        } else {
            Ok(())
        }
    }
}

impl StreamClient for LostAppendResponse {
    async fn discover_ingest_host(&self) -> Result<String> {
        self.inner.discover_ingest_host().await
    }

    async fn open_channel(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        channel: &str,
        offset: Option<&OffsetToken>,
    ) -> Result<OpenChannelResponse> {
        Self::fail_request(&self.open_failures_remaining)?;
        self.inner.open_channel(database, schema, table, channel, offset).await
    }

    async fn drop_channel(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        channel: &str,
    ) -> Result<()> {
        self.inner.drop_channel(database, schema, table, channel).await
    }

    async fn insert_rows(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        channel: &str,
        batch: &RowBatch,
        continuation: &str,
    ) -> Result<InsertRowsResponse> {
        let response =
            self.inner.insert_rows(database, schema, table, channel, batch, continuation).await?;
        if self.lose_next_response.swap(false, Ordering::SeqCst) {
            return Err(Error::HttpStatus {
                status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                body: String::new(),
            });
        }
        Ok(response)
    }

    async fn channel_status(
        &self,
        database: &str,
        schema: &str,
        table: &str,
        channel: &str,
    ) -> Result<ChannelStatusResponse> {
        Self::fail_request(&self.status_failures_remaining)?;
        self.inner.channel_status(database, schema, table, channel).await
    }
}

struct TestHarness {
    destination: SnowflakeTestDestination,
    sql: SqlClient<AuthManager<HttpExchanger>>,
    config: Config,
    store: NotifyingStore,
}

impl TestHarness {
    fn new() -> Self {
        Self::with_pipeline_id("1".into())
    }

    fn with_pipeline_id(pipeline_id: PipelineId) -> Self {
        let config = load_test_config().clone_without_credentials();
        let auth = build_auth();
        let sql = SqlClient::new(
            config.clone_without_credentials(),
            Arc::clone(&auth),
            reqwest::Client::new(),
        );
        let store = NotifyingStore::new();

        let client = Client::new(Arc::clone(&auth), pipeline_id);
        let destination = Destination::new(client, store.clone());

        Self { destination, sql, config, store }
    }
}

fn snowflake_table_name(src_schema: &str, src_table: &str) -> String {
    let escaped_schema = src_schema.replace('_', "__");
    let escaped_table = src_table.replace('_', "__");
    format!("{escaped_schema}_{escaped_table}").to_uppercase()
}

fn first_copy_request_offset() -> OffsetToken {
    OffsetToken::new(PgLsn::from(0_u64), 1)
}

/// Writes one nonempty copy batch and completes its terminal durability
/// barrier.
async fn write_table_copy_and_wait(
    destination: &SnowflakeTestDestination,
    schema: &ReplicatedTableSchema,
    rows: Vec<TableRow>,
) {
    assert!(!rows.is_empty(), "table-copy test batch should not be empty");

    let status = invoke_write_table_rows(destination, schema, rows).await.unwrap();
    assert_eq!(status, DestinationWriteStatus::Accepted);

    let barrier = invoke_write_table_rows(destination, schema, vec![]).await.unwrap();
    assert_eq!(barrier, DestinationWriteStatus::Durable);
}

/// Initializes an empty table through the initial-copy path.
async fn initialize_empty_table(
    destination: &SnowflakeTestDestination,
    schema: &ReplicatedTableSchema,
) {
    let status = invoke_write_table_rows(destination, schema, vec![])
        .await
        .expect("empty table-copy initialization failed");
    assert_eq!(status, DestinationWriteStatus::Durable);
}

async fn poll_and_query_rows(
    destination: &SnowflakeTestDestination,
    harness: &TestHarness,
    table_id: TableId,
    sf_table: &str,
    expected_offset: &OffsetToken,
) -> Vec<Vec<serde_json::Value>> {
    let committed = poll_destination_offset(
        destination,
        table_id,
        expected_offset,
        DESTINATION_OFFSET_POLL_INTERVAL,
        DESTINATION_OFFSET_MAX_ATTEMPTS,
    )
    .await;
    assert_eq!(
        committed,
        Some(expected_offset.clone()),
        "expected offset {expected_offset:?} not committed within 90s for table {sf_table}"
    );

    let fqn =
        format!("\"{}\".\"{}\".\"{sf_table}\"", harness.config.database(), harness.config.schema());
    query_rows(&harness.sql, &format!("SELECT * FROM {fqn} ORDER BY \"_cdc_sequence_number\""))
        .await
        .unwrap()
}

fn make_table_schema(table_id: u32, schema: &str, table: &str) -> TableSchema {
    TableSchema::new(
        TableId::new(table_id),
        TableName::new(schema.to_owned(), table.to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ],
    )
}

/// Builds one transaction that surrounds a truncate with data events.
fn truncate_replay_events(schema: &ReplicatedTableSchema) -> Vec<Event> {
    // BEGIN consumes ordinal zero, so replicated events start at one.
    let commit_lsn = PgLsn::from(20_u64);

    vec![
        Event::Insert(InsertEvent {
            commit_lsn,
            tx_ordinal: 1,
            replicated_table_schema: schema.clone(),
            table_row: TableRow::new(vec![Cell::I32(1), Cell::String("before".into())]),
        }),
        Event::Truncate(TruncateEvent {
            commit_lsn,
            tx_ordinal: 2,
            options: 0,
            truncated_tables: vec![schema.clone()],
        }),
        Event::Insert(InsertEvent {
            commit_lsn,
            tx_ordinal: 3,
            replicated_table_schema: schema.clone(),
            table_row: TableRow::new(vec![Cell::I32(2), Cell::String("after".into())]),
        }),
    ]
}

/// Builds the schema used by existing-column default change tests.
fn status_default_schema(
    table_id: TableId,
    table: &str,
    snapshot_id: Option<SnapshotId>,
    default_expression: Option<&str>,
) -> TableSchema {
    let mut status_column = ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 2, true);
    if let Some(default_expression) = default_expression {
        status_column = status_column.with_default_expression(default_expression.to_owned());
    }

    let columns = vec![
        ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        status_column,
    ];
    let table_name = TableName::new("public".to_owned(), table.to_owned());

    match snapshot_id {
        Some(snapshot_id) => {
            TableSchema::with_snapshot_id(table_id, table_name, columns, snapshot_id)
        }
        None => TableSchema::new(table_id, table_name, columns),
    }
}

/// Applies a single Snowflake relation event for schema evolution tests.
async fn apply_relation_event(
    destination: &SnowflakeTestDestination,
    replicated_table_schema: ReplicatedTableSchema,
    context: &str,
) {
    invoke_write_events(
        destination,
        WriteEventsDurability::MayDefer,
        vec![Event::Relation(RelationEvent { replicated_table_schema })],
    )
    .await
    .unwrap_or_else(|error| panic!("write_events ({context}) failed: {error}"));
}

/// Returns column names from warehouse-free Snowflake metadata.
async fn column_names(sql: &SqlClient<AuthManager<HttpExchanger>>, fqn: &str) -> Vec<String> {
    query_rows(sql, &format!("show columns in table {fqn}"))
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.get(2).and_then(serde_json::Value::as_str).unwrap().to_owned())
        .collect()
}

/// Asserts that `status` has no default without resuming the warehouse.
async fn assert_status_default_absent(
    sql: &SqlClient<AuthManager<HttpExchanger>>,
    fqn: &str,
    context: &str,
) {
    let rows = query_rows(sql, &format!("show columns like 'status' in table {fqn}"))
        .await
        .unwrap_or_else(|error| panic!("show columns ({context}) failed: {error}"));
    assert_eq!(rows.len(), 1, "{context}: expected exactly one status column");

    let default = rows[0].get(5).unwrap();
    assert!(
        default.is_null() || default.as_str() == Some(""),
        "{context}: status should not have a default"
    );
}

/// Checks name isolation, metadata reuse, and generated pipe/channel lengths
/// through copy, CDC, restart, truncate, and reset.
#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn boundary_underscore_names_survive_destination_lifecycle() {
    let harness = TestHarness::with_pipeline_id(u64::MAX.to_string().into());
    let cases = table_name_schemas();
    let names: Vec<_> = cases.iter().map(|(_, name)| name.to_uppercase()).collect();
    let cleanup_names: Vec<_> = names.iter().map(String::as_str).collect();

    with_table_cleanup(&harness.sql, &cleanup_names, || async {
        let mut original_metadata = Vec::new();
        // Independent tables can commit while the remaining copies are
        // submitted.
        for ((schema, _), name) in cases.iter().zip(&names) {
            harness.store.store_table_schema(schema.inner().clone()).await.unwrap();
            let status = invoke_write_table_rows(
                &harness.destination,
                schema,
                vec![TableRow::new(vec![Cell::I32(1), Cell::String("copied".to_owned())])],
            )
            .await
            .unwrap();
            assert_eq!(status, DestinationWriteStatus::Accepted);
            let metadata =
                harness.store.get_destination_table_metadata(schema.id()).await.unwrap().unwrap();
            assert_eq!(metadata.table_id(), name);
            original_metadata.push(metadata);
        }

        for (schema, _) in &cases {
            let status =
                invoke_write_table_rows(&harness.destination, schema, vec![]).await.unwrap();
            assert_eq!(status, DestinationWriteStatus::Durable);
        }

        // Case-only collisions with an already-created table use the existing
        // ownership rejection in both naming formats.
        for index in [0, 3] {
            let source_name = cases[index].0.name();
            let schema = ReplicatedTableSchema::all(Arc::new(make_table_schema(
                u32::try_from(100 + index).unwrap(),
                &source_name.schema,
                &source_name.name.to_ascii_uppercase(),
            )));
            harness.store.store_table_schema(schema.inner().clone()).await.unwrap();
            let error = invoke_write_table_rows(
                &harness.destination,
                &schema,
                vec![TableRow::new(vec![Cell::I32(99), Cell::String("collision".to_owned())])],
            )
            .await
            .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::DestinationTableAlreadyExists);
            assert!(
                harness.store.get_destination_table_metadata(schema.id()).await.unwrap().is_none()
            );
        }
        harness.destination.shutdown().await.unwrap();

        let restarted = Destination::new(
            Client::new(build_auth(), u64::MAX.to_string().into()),
            harness.store.clone(),
        );
        // One batch submits every table before waiting for CDC durability.
        let events = cases
            .iter()
            .enumerate()
            .map(|(index, (schema, _))| {
                Event::Insert(InsertEvent {
                    commit_lsn: PgLsn::from(10_u64),
                    tx_ordinal: u64::try_from(index).unwrap() + 1,
                    replicated_table_schema: schema.clone(),
                    table_row: TableRow::new(vec![
                        Cell::I32(2),
                        Cell::String("streamed".to_owned()),
                    ]),
                })
            })
            .collect();
        let status = invoke_write_events(&restarted, WriteEventsDurability::RequireDurable, events)
            .await
            .unwrap();
        assert_eq!(status, DestinationWriteStatus::Durable);
        for ((schema, _), metadata) in cases.iter().zip(&original_metadata) {
            assert_eq!(
                harness.store.get_destination_table_metadata(schema.id()).await.unwrap().as_ref(),
                Some(metadata)
            );
        }
        for name in &names {
            let rows = query_rows(
                &harness.sql,
                &format!("select \"id\", \"name\" from \"{name}\" order by \"id\""),
            )
            .await
            .unwrap();
            assert_eq!(
                rows,
                vec![
                    vec![serde_json::json!("1"), serde_json::json!("copied")],
                    vec![serde_json::json!("2"), serde_json::json!("streamed")]
                ]
            );
        }

        let schema = &cases[0].0;
        invoke_write_events(
            &restarted,
            WriteEventsDurability::RequireDurable,
            truncate_replay_events(schema),
        )
        .await
        .unwrap();
        let rows = query_rows(&harness.sql, &format!("select \"name\" from \"{}\"", names[0]))
            .await
            .unwrap();
        assert_eq!(rows, vec![vec![serde_json::json!("after")]]);

        drop_table_for_copy(&restarted, schema).await.unwrap();
        assert!(!harness.sql.table_exists(&names[0]).await.unwrap());
        harness.store.prepare_table_state_for_copy(schema.id()).await.unwrap();
        harness.store.store_table_schema(schema.inner().clone()).await.unwrap();
        write_table_copy_and_wait(
            &restarted,
            schema,
            vec![TableRow::new(vec![Cell::I32(3), Cell::String("recopied".to_owned())])],
        )
        .await;
        restarted.shutdown().await.unwrap();
        let rows = query_rows(&harness.sql, &format!("select \"name\" from \"{}\"", names[0]))
            .await
            .unwrap();
        assert_eq!(rows, vec![vec![serde_json::json!("recopied")]]);
        for name in names.iter().skip(1) {
            let rows = query_rows(
                &harness.sql,
                &format!("select \"name\" from \"{name}\" order by \"id\""),
            )
            .await
            .unwrap();
            assert_eq!(
                rows,
                vec![vec![serde_json::json!("copied")], vec![serde_json::json!("streamed")]]
            );
        }
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn create_table_with_default_expressions() {
    fn make_default_expressions_table_schema(
        table_id: u32,
        schema: &str,
        table: &str,
    ) -> TableSchema {
        TableSchema::new(
            TableId::new(table_id),
            TableName::new(schema.to_owned(), table.to_owned()),
            vec![
                ColumnSchema::new("text_col".to_owned(), Type::TEXT, -1, 1, true)
                    .with_default_expression("'base_text_literal'::text".to_owned()),
                ColumnSchema::new("varchar_col".to_owned(), Type::VARCHAR, 255, 2, true)
                    .with_default_expression(
                        "'base_varchar_literal'::character varying".to_owned(),
                    ),
                ColumnSchema::new("smallint_col".to_owned(), Type::INT2, -1, 3, true)
                    .with_default_expression("7".to_owned()),
                ColumnSchema::new("integer_col".to_owned(), Type::INT4, -1, 4, true)
                    .with_default_expression("42".to_owned()),
                ColumnSchema::new("numeric_col".to_owned(), Type::NUMERIC, -1, 5, true)
                    .with_default_expression("(10 + 5)".to_owned()),
                ColumnSchema::new("boolean_col".to_owned(), Type::BOOL, -1, 6, true)
                    .with_default_expression("false".to_owned()),
                ColumnSchema::new("date_col".to_owned(), Type::DATE, -1, 7, true)
                    .with_default_expression("'2026-01-01'::date".to_owned()),
                ColumnSchema::new("timestamp_col".to_owned(), Type::TIMESTAMP, -1, 8, true)
                    .with_default_expression("'2026-01-01 12:30:00'::timestamp".to_owned()),
                ColumnSchema::new("timestamptz_col".to_owned(), Type::TIMESTAMPTZ, -1, 9, true)
                    .with_default_expression("now()".to_owned()),
                ColumnSchema::new("time_col".to_owned(), Type::TIME, -1, 10, true)
                    .with_default_expression("'12:30:00'::time".to_owned()),
                ColumnSchema::new("jsonb_col".to_owned(), Type::JSONB, -1, 11, true)
                    .with_default_expression(r#"'{"source": "base"}'::jsonb"#.to_owned()),
                ColumnSchema::new("json_col".to_owned(), Type::JSON, -1, 12, true)
                    .with_default_expression(r#"'{"source": "base"}'::json"#.to_owned()),
            ],
        )
    }
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_schema = make_default_expressions_table_schema(1012, "public", &src_table);
    let schema = ReplicatedTableSchema::all(Arc::new(table_schema.clone()));

    harness.store.store_table_schema(table_schema).await.unwrap();

    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        let status = invoke_write_table_rows(&harness.destination, &schema, vec![]).await.unwrap();
        assert_eq!(status, DestinationWriteStatus::Durable);

        let exists = harness.sql.table_exists(&sf_table).await.unwrap();
        assert!(exists);
    })
    .await;
}

/// Accepted CDC rows must be reconciled before replay changes batch boundaries.
/// This uses real Snowflake Open, append, commit proof, and raw-table contents.
#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn replay_of_accepted_rows_uses_remote_committed_offset() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);
    let table_schema = make_table_schema(1020, "public", &src_table);
    let schema = ReplicatedTableSchema::all(Arc::new(table_schema.clone()));
    harness.store.store_table_schema(table_schema).await.unwrap();

    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        initialize_empty_table(&harness.destination, &schema).await;
        let events: Vec<_> = (1..=3_i32)
            .map(|id| {
                Event::Insert(InsertEvent {
                    commit_lsn: 10.into(),
                    tx_ordinal: u64::try_from(id).unwrap(),
                    replicated_table_schema: schema.clone(),
                    table_row: TableRow::new(vec![
                        Cell::I32(id),
                        Cell::String("replay".to_owned()),
                    ]),
                })
            })
            .collect();
        for event in &events[..2] {
            assert_eq!(
                invoke_write_events(
                    &harness.destination,
                    WriteEventsDurability::MayDefer,
                    vec![event.clone()]
                )
                .await
                .unwrap(),
                DestinationWriteStatus::Accepted
            );
        }

        // Preserve the live destination's cached progress exactly as an apply
        // retry does. A status refresh here would conceal the original defect.
        assert_eq!(
            invoke_write_events(
                &harness.destination,
                WriteEventsDurability::RequireDurable,
                events
            )
            .await
            .unwrap(),
            DestinationWriteStatus::Durable
        );
        harness.destination.shutdown().await.unwrap();

        let rows = poll_and_query_rows(
            &harness.destination,
            &harness,
            schema.id(),
            &sf_table,
            &OffsetToken::new(10.into(), 3),
        )
        .await;
        assert_eq!(rows.len(), 3);
        for (index, row) in rows.iter().enumerate() {
            let ordinal = u64::try_from(index + 1).unwrap();
            assert_eq!(row[0], json!(ordinal.to_string()));
            assert_eq!(row[3], json!(OffsetToken::new(10.into(), ordinal).to_string()));
        }
    })
    .await;
    assert!(!harness.sql.table_exists(&sf_table).await.unwrap());
}

/// An unknown append outcome must recover with and without earlier known
/// accepted work, using real Snowflake channel state and raw row counts.
#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn replay_after_lost_append_response_preserves_rows() {
    assert_lost_append_response_recovery(false).await;
}

/// Transient status and Open outages must recover without duplicating real
/// Snowflake rows, both with and without a known accepted prefix.
#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn replay_recovers_transient_status_and_open_outages() {
    assert_lost_append_response_recovery(true).await;
}

/// Exercises lost responses against real channel state, with optional faults
/// around the recovery endpoints and the same raw-row assertions.
async fn assert_lost_append_response_recovery(recovery_outage: bool) {
    for accepted_prefix in [false, true] {
        let config = load_test_config().clone_without_credentials();
        let auth = build_auth();
        let http = reqwest::Client::new();
        let sql =
            SqlClient::new(config.clone_without_credentials(), Arc::clone(&auth), http.clone());
        let stream = Arc::new(LostAppendResponse {
            inner: RestStreamClient::new(
                config.account_url().to_owned(),
                Arc::clone(&auth),
                http.clone(),
            ),
            lose_next_response: AtomicBool::new(false),
            status_failures_remaining: AtomicUsize::new(0),
            open_failures_remaining: AtomicUsize::new(0),
        });
        let client = Client::with_clients(
            SqlClient::new(config.clone_without_credentials(), auth, http),
            Arc::clone(&stream),
            config.database().to_owned(),
            config.schema().to_owned(),
            "1".into(),
        );
        let store = NotifyingStore::new();
        let destination = Destination::new(client, store.clone());
        let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
        let sf_table = snowflake_table_name("public", &src_table);
        let table_schema = make_table_schema(1021, "public", &src_table);
        let schema = ReplicatedTableSchema::all(Arc::new(table_schema.clone()));
        store.store_table_schema(table_schema).await.unwrap();

        with_table_cleanup(&sql, &[&sf_table], || async {
            assert_eq!(
                invoke_write_table_rows(&destination, &schema, vec![]).await.unwrap(),
                DestinationWriteStatus::Durable
            );
            let count = if accepted_prefix { 3 } else { 2 };
            let events: Vec<_> = (1..=count)
                .map(|id| {
                    Event::Insert(InsertEvent {
                        commit_lsn: 10.into(),
                        tx_ordinal: u64::try_from(id).unwrap(),
                        replicated_table_schema: schema.clone(),
                        table_row: TableRow::new(vec![
                            Cell::I32(id),
                            Cell::String("replay".to_owned()),
                        ]),
                    })
                })
                .collect();
            if accepted_prefix {
                assert_eq!(
                    invoke_write_events(
                        &destination,
                        WriteEventsDurability::MayDefer,
                        vec![events[0].clone()]
                    )
                    .await
                    .unwrap(),
                    DestinationWriteStatus::Accepted
                );
            }
            stream.lose_next_response.store(true, Ordering::SeqCst);
            invoke_write_events(
                &destination,
                WriteEventsDurability::MayDefer,
                vec![events[usize::from(accepted_prefix)].clone()],
            )
            .await
            .unwrap_err();

            if recovery_outage {
                stream
                    .status_failures_remaining
                    .store(if accepted_prefix { 2 } else { 0 }, Ordering::SeqCst);
                stream.open_failures_remaining.store(2, Ordering::SeqCst);
            }
            assert_eq!(
                invoke_write_events(&destination, WriteEventsDurability::RequireDurable, events)
                    .await
                    .unwrap(),
                DestinationWriteStatus::Durable
            );
            assert_eq!(stream.status_failures_remaining.load(Ordering::SeqCst), 0);
            assert_eq!(stream.open_failures_remaining.load(Ordering::SeqCst), 0);
            destination.shutdown().await.unwrap();

            let fqn = format!("\"{}\".\"{}\".\"{sf_table}\"", config.database(), config.schema());
            let rows = query_rows(
                &sql,
                &format!(
                    "select \"id\"::varchar, \"_cdc_sequence_number\" from {fqn} order by \
                     \"id\"::integer"
                ),
            )
            .await
            .unwrap();
            let expected: Vec<_> = (1..=count)
                .map(|id| {
                    vec![
                        json!(id.to_string()),
                        json!(OffsetToken::new(10.into(), u64::try_from(id).unwrap()).to_string()),
                    ]
                })
                .collect();
            assert_eq!(rows, expected);
        })
        .await;
        assert!(!sql.table_exists(&sf_table).await.unwrap());
    }
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn write_table_rows_basic() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_id = TableId::new(1001);
    let table_schema = make_table_schema(1001, "public", &src_table);
    let schema = ReplicatedTableSchema::all(Arc::new(table_schema.clone()));

    harness.store.store_table_schema(table_schema).await.unwrap();

    // The nonempty copy write transfers ownership before Snowflake commits it.
    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        let status = invoke_write_table_rows(
            &harness.destination,
            &schema,
            vec![
                TableRow::new(vec![Cell::I32(1), Cell::String("Alice".into())]),
                TableRow::new(vec![Cell::I32(2), Cell::String("Bob".into())]),
            ],
        )
        .await
        .unwrap();
        assert_eq!(status, DestinationWriteStatus::Accepted);

        let metadata =
            harness.store.get_destination_table_metadata(table_id).await.unwrap().unwrap();
        assert!(metadata.is_applied());
        assert_eq!(metadata.snapshot_id(), schema.inner().snapshot_id);
        assert_eq!(metadata.replication_mask(), schema.replication_mask());

        // The empty write is the table-wide durability barrier.
        let status = invoke_write_table_rows(&harness.destination, &schema, vec![]).await.unwrap();
        assert_eq!(status, DestinationWriteStatus::Durable);

        let copy_offset = first_copy_request_offset();
        let rows =
            poll_and_query_rows(&harness.destination, &harness, table_id, &sf_table, &copy_offset)
                .await;
        assert_eq!(rows.len(), 2, "expected 2 rows");

        let zero_sequence = OffsetToken::zero().to_string();
        // Column order: id, name, _cdc_operation, _cdc_sequence_number
        assert_eq!(rows[0][0], serde_json::json!("1"));
        assert_eq!(rows[0][1], serde_json::json!("Alice"));
        assert_eq!(rows[0][2], serde_json::json!("insert"));
        assert_eq!(rows[0][3], serde_json::json!(zero_sequence));

        assert_eq!(rows[1][0], serde_json::json!("2"));
        assert_eq!(rows[1][1], serde_json::json!("Bob"));
        assert_eq!(rows[1][2], serde_json::json!("insert"));
        assert_eq!(rows[1][3], serde_json::json!(zero_sequence));
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn write_table_rows_empty() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_schema = make_table_schema(1002, "public", &src_table);
    let schema = ReplicatedTableSchema::all(Arc::new(table_schema.clone()));

    harness.store.store_table_schema(table_schema).await.unwrap();

    // An empty copy initializes the table and is immediately durable.
    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        let status = invoke_write_table_rows(&harness.destination, &schema, vec![]).await.unwrap();
        assert_eq!(status, DestinationWriteStatus::Durable);

        let exists = harness.sql.table_exists(&sf_table).await.unwrap();
        assert!(exists, "table should have been created even with empty row set");
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn fresh_generation_rejects_existing_table_without_destination_metadata() {
    let first = TestHarness::with_pipeline_id("1".into());
    let second = TestHarness::with_pipeline_id("2".into());
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);
    let table_id = TableId::new(1013);

    let retained_table_schema = TableSchema::new(
        table_id,
        TableName::new("public".to_owned(), src_table.clone()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("ddl_col_2_1".to_owned(), Type::TEXT, -1, 2, true),
        ],
    );
    let retained_schema = ReplicatedTableSchema::all(Arc::new(retained_table_schema.clone()));
    first.store.store_table_schema(retained_table_schema).await.unwrap();

    let fresh_table_schema = TableSchema::new(
        table_id,
        TableName::new("public".to_owned(), src_table),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("ddl_col_2_1".to_owned(), Type::TEXT, -1, 2, true),
        ],
    );
    let fresh_schema = ReplicatedTableSchema::all(Arc::new(fresh_table_schema.clone()));
    second.store.store_table_schema(fresh_table_schema).await.unwrap();

    with_table_cleanup(&first.sql, &[&sf_table], || async {
        write_table_copy_and_wait(
            &first.destination,
            &retained_schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("retained".to_owned())])],
        )
        .await;

        let fqn =
            format!("\"{}\".\"{}\".\"{sf_table}\"", first.config.database(), first.config.schema());

        let error = invoke_write_table_rows(
            &second.destination,
            &fresh_schema,
            vec![TableRow::new(vec![Cell::I32(2), Cell::String("fresh".to_owned())])],
        )
        .await
        .expect_err("fresh pipeline should reject a retained Snowflake table");

        assert_eq!(error.kind(), ErrorKind::DestinationTableAlreadyExists);
        assert_eq!(error.description(), Some("Snowflake destination table already exists"));
        let detail = error.detail().expect("ownership rejection should explain the conflict");
        assert!(detail.contains(&sf_table));
        assert!(detail.contains("is not registered to this source table"));
        assert!(detail.contains("If you previously deleted a pipeline"));
        assert!(detail.contains("Choose an unused destination schema"));
        assert!(detail.contains("another pipeline is not using it"));
        assert!(detail.contains("resynchronize that table first"));
        assert!(detail.contains("deletes previous destination data and history"));
        assert!(second.store.get_destination_table_metadata(table_id).await.unwrap().is_none());

        let rows = query_rows(
            &first.sql,
            &format!("select \"id\", \"ddl_col_2_1\" from {fqn} order by \"id\""),
        )
        .await
        .expect("query after rejected setup failed");
        assert_eq!(rows, vec![vec![serde_json::json!("1"), serde_json::json!("retained")]]);
    })
    .await;
}

/// Exercises rename-swap reset, collision rejection, and ordered recovery with
/// either cached channels or a fresh client sharing the persisted metadata.
async fn resync_after_source_name_swap(cold_client: bool) {
    let harness = TestHarness::new();
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let original_name = format!("orders{suffix}");
    let replacement_name = format!("ordersnew{suffix}");
    let archived_name = format!("ordersold{suffix}");
    let original_destination = snowflake_table_name("public", &original_name);
    let replacement_destination = snowflake_table_name("public", &replacement_name);
    let archived_destination = snowflake_table_name("public", &archived_name);
    let original = make_table_schema(2201, "public", &original_name);
    let replacement = make_table_schema(2202, "public", &replacement_name);
    let original_id = original.id;
    let replacement_id = replacement.id;
    harness.store.store_table_schema(original.clone()).await.unwrap();
    harness.store.store_table_schema(replacement.clone()).await.unwrap();

    with_table_cleanup(
        &harness.sql,
        &[&original_destination, &replacement_destination, &archived_destination],
        || async {
            let original_row = TableRow::new(vec![Cell::I32(1), Cell::String("kept".to_owned())]);
            let replacement_row =
                TableRow::new(vec![Cell::I32(2), Cell::String("replacement".to_owned())]);
            write_table_copy_and_wait(
                &harness.destination,
                &ReplicatedTableSchema::all(Arc::new(original.clone())),
                vec![original_row.clone()],
            )
            .await;
            initialize_empty_table(
                &harness.destination,
                &ReplicatedTableSchema::all(Arc::new(replacement.clone())),
            )
            .await;

            let mut archived = original;
            archived.name = TableName::new("public".to_owned(), archived_name);
            archived.snapshot_id = test_snapshot_id(100, 101);
            let mut replacement_renamed = replacement;
            replacement_renamed.name = TableName::new("public".to_owned(), original_name);
            replacement_renamed.snapshot_id = test_snapshot_id(100, 102);
            harness.store.store_table_schema(archived.clone()).await.unwrap();
            harness.store.store_table_schema(replacement_renamed.clone()).await.unwrap();
            let archived = ReplicatedTableSchema::all(Arc::new(archived));
            let replacement_renamed = ReplicatedTableSchema::all(Arc::new(replacement_renamed));
            invoke_write_events(
                &harness.destination,
                WriteEventsDurability::RequireDurable,
                vec![
                    Event::Relation(RelationEvent { replicated_table_schema: archived.clone() }),
                    Event::Relation(RelationEvent {
                        replicated_table_schema: replacement_renamed.clone(),
                    }),
                ],
            )
            .await
            .unwrap();

            let restarted = if cold_client {
                etl::destination::Destination::shutdown(&harness.destination).await.unwrap();
                Some(Destination::new(Client::new(build_auth(), "1".into()), harness.store.clone()))
            } else {
                None
            };
            let destination = restarted.as_ref().unwrap_or(&harness.destination);

            let metadata = harness
                .store
                .get_destination_table_metadata(replacement_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(metadata.table_id(), replacement_destination);
            assert_eq!(metadata.snapshot_id(), replacement_renamed.inner().snapshot_id);

            drop_table_for_copy(destination, &replacement_renamed).await.unwrap();
            assert!(harness.sql.table_exists(&original_destination).await.unwrap());
            assert!(!harness.sql.table_exists(&replacement_destination).await.unwrap());

            // Match table sync: discard copy state and fetch the current source
            // schema before trying to copy under the new destination name.
            harness.store.prepare_table_state_for_copy(replacement_id).await.unwrap();
            let mut replacement_copy = replacement_renamed.inner().clone();
            replacement_copy.snapshot_id = SnapshotId::initial();
            harness.store.store_table_schema(replacement_copy.clone()).await.unwrap();
            let replacement_copy = ReplicatedTableSchema::all(Arc::new(replacement_copy));
            let error = invoke_write_table_rows(
                destination,
                &replacement_copy,
                vec![replacement_row.clone()],
            )
            .await
            .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::DestinationTableAlreadyExists);
            assert!(
                harness
                    .store
                    .get_destination_table_metadata(replacement_id)
                    .await
                    .unwrap()
                    .is_none()
            );
            let original_fqn = format!(
                "\"{}\".\"{}\".\"{original_destination}\"",
                harness.config.database(),
                harness.config.schema(),
            );
            assert_eq!(
                query_rows(&harness.sql, &format!("select \"id\", \"name\" from {original_fqn}"))
                    .await
                    .unwrap(),
                vec![vec![serde_json::json!("1"), serde_json::json!("kept")]],
            );

            // Follow the recovery guidance: resync the current owner first,
            // then retry the replacement once the desired name is available.
            drop_table_for_copy(destination, &archived).await.unwrap();
            harness.store.prepare_table_state_for_copy(original_id).await.unwrap();
            let mut archived_copy = archived.inner().clone();
            archived_copy.snapshot_id = SnapshotId::initial();
            harness.store.store_table_schema(archived_copy.clone()).await.unwrap();
            let archived_copy = ReplicatedTableSchema::all(Arc::new(archived_copy));
            write_table_copy_and_wait(destination, &archived_copy, vec![original_row]).await;
            assert!(!harness.sql.table_exists(&original_destination).await.unwrap());
            assert!(harness.sql.table_exists(&archived_destination).await.unwrap());

            write_table_copy_and_wait(destination, &replacement_copy, vec![replacement_row]).await;
            etl::destination::Destination::shutdown(destination).await.unwrap();
            for (table_id, table_name, expected_id, expected_name) in [
                (original_id, archived_destination.as_str(), "1", "kept"),
                (replacement_id, original_destination.as_str(), "2", "replacement"),
            ] {
                let fqn = format!(
                    "\"{}\".\"{}\".\"{table_name}\"",
                    harness.config.database(),
                    harness.config.schema(),
                );
                assert_eq!(
                    query_rows(&harness.sql, &format!("select \"id\", \"name\" from {fqn}"))
                        .await
                        .unwrap(),
                    vec![vec![serde_json::json!(expected_id), serde_json::json!(expected_name)]],
                );
                let metadata =
                    harness.store.get_destination_table_metadata(table_id).await.unwrap().unwrap();
                assert_eq!(metadata.table_id(), table_name);
            }
        },
    )
    .await;
}

/// Cached channels must not cause reset to delete another source's table.
#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn resync_after_source_name_swap_with_cached_channels() {
    resync_after_source_name_swap(false).await;
}

/// A restarted client must resolve both deletion targets from stored metadata.
#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn resync_after_source_name_swap_with_cold_client() {
    resync_after_source_name_swap(true).await;
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn write_events_insert_update_delete() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_id = TableId::new(1003);
    let table_schema = make_table_schema(1003, "public", &src_table);
    let schema = ReplicatedTableSchema::all(Arc::new(table_schema.clone()));

    harness.store.store_table_schema(table_schema).await.unwrap();

    // Send Insert, Update (Full), Delete (Full) events. Poll and verify 3 rows
    // with operations "insert", "update", "delete".
    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        initialize_empty_table(&harness.destination, &schema).await;

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![
                Event::Insert(InsertEvent {
                    commit_lsn: PgLsn::from(1u64),
                    tx_ordinal: 0,
                    replicated_table_schema: schema.clone(),
                    table_row: TableRow::new(vec![Cell::I32(1), Cell::String("Alice".into())]),
                }),
                Event::Update(UpdateEvent {
                    commit_lsn: PgLsn::from(2u64),
                    tx_ordinal: 0,
                    replicated_table_schema: schema.clone(),
                    updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                        Cell::I32(1),
                        Cell::String("Alice Updated".into()),
                    ])),
                    old_table_row: Some(OldTableRow::Full(TableRow::new(vec![
                        Cell::I32(1),
                        Cell::String("Alice".into()),
                    ]))),
                }),
                Event::Delete(DeleteEvent {
                    commit_lsn: PgLsn::from(3u64),
                    tx_ordinal: 0,
                    replicated_table_schema: schema.clone(),
                    old_table_row: Some(OldTableRow::Full(TableRow::new(vec![
                        Cell::I32(2),
                        Cell::String("Bob".into()),
                    ]))),
                }),
            ],
        )
        .await
        .unwrap();

        let expected_offset = OffsetToken::new(PgLsn::from(3u64), 0);
        let rows = poll_and_query_rows(
            &harness.destination,
            &harness,
            table_id,
            &sf_table,
            &expected_offset,
        )
        .await;
        assert_eq!(rows.len(), 3, "expected 3 rows (insert + update + delete)");

        // Column order: id, name, _cdc_operation, _cdc_sequence_number Rows
        // ordered by _cdc_sequence_number.
        assert_eq!(rows[0][0], serde_json::json!("1"));
        assert_eq!(rows[0][1], serde_json::json!("Alice"));
        assert_eq!(rows[0][2], serde_json::json!("insert"));

        assert_eq!(rows[1][0], serde_json::json!("1"));
        assert_eq!(rows[1][1], serde_json::json!("Alice Updated"));
        assert_eq!(rows[1][2], serde_json::json!("update"));

        assert_eq!(rows[2][0], serde_json::json!("2"));
        assert_eq!(rows[2][1], serde_json::json!("Bob"));
        assert_eq!(rows[2][2], serde_json::json!("delete"));
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn whole_transaction_replay_restores_post_truncate_rows() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_id = TableId::new(1013);
    let table_schema = make_table_schema(1013, "public", &src_table);
    let schema = ReplicatedTableSchema::all(Arc::new(table_schema.clone()));
    harness.store.store_table_schema(table_schema).await.unwrap();

    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        initialize_empty_table(&harness.destination, &schema).await;

        let first_status = invoke_write_events(
            &harness.destination,
            WriteEventsDurability::RequireDurable,
            truncate_replay_events(&schema),
        )
        .await
        .expect("initial truncate sequence failed");
        assert_eq!(first_status, DestinationWriteStatus::Durable);

        // Simulate a crash after Snowflake durably applied the transaction but
        // before its source checkpoint advanced. The fresh destination must
        // therefore replay the whole transaction, including the first insert.
        let pipeline_id: PipelineId = "1".into();
        let first_restarted_destination =
            Destination::new(Client::new(build_auth(), pipeline_id.clone()), harness.store.clone());
        let replay_status = invoke_write_events(
            &first_restarted_destination,
            WriteEventsDurability::RequireDurable,
            truncate_replay_events(&schema),
        )
        .await
        .expect("replayed truncate sequence failed");
        assert_eq!(replay_status, DestinationWriteStatus::Durable);

        let post_truncate_offset = OffsetToken::new(PgLsn::from(20_u64), 3);
        let rows = poll_and_query_rows(
            &first_restarted_destination,
            &harness,
            table_id,
            &sf_table,
            &post_truncate_offset,
        )
        .await;
        // The first replay must restore the later row exactly once before the
        // next replay has a chance to repair it.
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0][0], serde_json::json!("2"));
        assert_eq!(rows[0][1], serde_json::json!("after"));
        assert_eq!(rows[0][3], serde_json::json!(post_truncate_offset.to_string()));

        // Replay the same source range through another fresh process. The
        // channel has advanced since the previous physical truncate, so this
        // cycle must derive a new request ID and clear the previously restored
        // row before inserting it again.
        let second_restarted_destination =
            Destination::new(Client::new(build_auth(), pipeline_id.clone()), harness.store.clone());
        let second_replay_status = invoke_write_events(
            &second_restarted_destination,
            WriteEventsDurability::RequireDurable,
            truncate_replay_events(&schema).into_iter().skip(1).collect(),
        )
        .await
        .expect("second replayed truncate sequence failed");
        assert_eq!(second_replay_status, DestinationWriteStatus::Durable);

        let rows = poll_and_query_rows(
            &second_restarted_destination,
            &harness,
            table_id,
            &sf_table,
            &post_truncate_offset,
        )
        .await;
        assert_eq!(
            rows,
            vec![vec![
                serde_json::json!("2"),
                serde_json::json!("after"),
                serde_json::json!("insert"),
                serde_json::json!(post_truncate_offset.to_string()),
                serde_json::json!("[]"),
            ]]
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn write_events_delete_key_only() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_id = TableId::new(1004);
    let table_schema = make_table_schema(1004, "public", &src_table);
    let schema = ReplicatedTableSchema::all(Arc::new(table_schema.clone()));

    harness.store.store_table_schema(table_schema).await.unwrap();

    // Delete event with `OldTableRow::Key`. Verify the delete row has PK value
    // present but non-PK columns are NULL.
    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        initialize_empty_table(&harness.destination, &schema).await;

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Delete(DeleteEvent {
                commit_lsn: PgLsn::from(1u64),
                tx_ordinal: 0,
                replicated_table_schema: schema.clone(),
                old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(42)]))),
            })],
        )
        .await
        .unwrap();

        let expected_offset = OffsetToken::new(PgLsn::from(1u64), 0);
        let rows = poll_and_query_rows(
            &harness.destination,
            &harness,
            table_id,
            &sf_table,
            &expected_offset,
        )
        .await;
        assert_eq!(rows.len(), 1, "expected 1 delete row");

        // Source columns precede the operation, sequence, and missing-column
        // list.
        assert_eq!(&rows[0][0], &serde_json::Value::String("42".into()),);
        assert_eq!(&rows[0][1], &serde_json::Value::Null);
        assert_eq!(&rows[0][2], &serde_json::Value::String("delete".into()),);
        assert_eq!(rows[0][3].as_str().unwrap(), expected_offset.as_ref());
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(rows[0][4].as_str().unwrap()).unwrap(),
            serde_json::json!([2])
        );
    })
    .await;
}

/// A fresh process must validate the physical table before accepting DML.
#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn cold_open_rejects_unexpected_column() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_id = TableId::new(1016);
    let table_schema = make_table_schema(1016, "public", &src_table);
    let schema = ReplicatedTableSchema::all(Arc::new(table_schema.clone()));
    harness.store.store_table_schema(table_schema).await.unwrap();

    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        write_table_copy_and_wait(
            &harness.destination,
            &schema,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".into())])],
        )
        .await;

        let fqn = format!(
            "\"{}\".\"{}\".\"{sf_table}\"",
            harness.config.database(),
            harness.config.schema()
        );
        harness
            .sql
            .execute_ddl(&format!("alter table {fqn} add column \"unexpected\" varchar"))
            .await
            .expect("out-of-band alter table failed");

        let restarted_destination = Destination::new(
            Client::new(build_auth(), 1_u64.to_string().into()),
            harness.store.clone(),
        );
        let error = invoke_write_events(
            &restarted_destination,
            WriteEventsDurability::RequireDurable,
            vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(10_u64),
                tx_ordinal: 0,
                replicated_table_schema: schema,
                table_row: TableRow::new(vec![Cell::I32(2), Cell::String("Rejected".into())]),
            })],
        )
        .await
        .expect_err("a cold open must reject an unexpected physical column before append");
        assert_eq!(error.kind(), ErrorKind::CorruptedTableSchema);

        let rows = query_rows(
            &harness.sql,
            &format!("select \"id\", \"name\" from {fqn} order by \"id\""),
        )
        .await
        .expect("query after physical drift rejection failed");
        assert_eq!(rows, vec![vec![serde_json::json!("1"), serde_json::json!("Alice")]]);

        let columns = column_names(&harness.sql, &fqn).await;
        assert!(columns.iter().any(|column| column == "unexpected"));

        let metadata = harness
            .store
            .get_destination_table_metadata(table_id)
            .await
            .unwrap()
            .expect("destination metadata should remain applied");
        assert!(metadata.is_applied());
        assert_eq!(metadata.snapshot_id(), SnapshotId::initial());
    })
    .await;
}

/// A restart replay must reject an older relation snapshot before reverse DDL
/// or replayed rows can be applied.
#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn schema_evolution_add_column_rejects_stale_replay() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_id = TableId::new(1006);
    let copy_offset = first_copy_request_offset();

    let initial_schema = TableSchema::new(
        table_id,
        TableName::new("public".to_owned(), src_table.clone()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ],
    );
    let initial_replicated = ReplicatedTableSchema::all(Arc::new(initial_schema.clone()));

    let new_snapshot_id = test_snapshot_id(100u64, 100u64);
    let evolved_schema = TableSchema::with_snapshot_id(
        table_id,
        TableName::new("public".to_owned(), src_table.clone()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
            ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 3, true),
        ],
        new_snapshot_id,
    );
    let evolved_replicated = ReplicatedTableSchema::all(Arc::new(evolved_schema.clone()));

    harness.store.store_table_schema(initial_schema.clone()).await.unwrap();
    harness.store.store_table_schema(evolved_schema.clone()).await.unwrap();

    // Create table (write initial rows). Then add a column, then send a
    // RelationEvent with the new schema. Finally, insert a row with the new
    // column. Verify the new column exists in Snowflake.
    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        write_table_copy_and_wait(
            &harness.destination,
            &initial_replicated,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".into())])],
        )
        .await;

        // Wait for initial data to commit before DDL, channel refresh loses
        // uncommitted rows.
        let committed = poll_destination_offset(
            &harness.destination,
            table_id,
            &copy_offset,
            DESTINATION_OFFSET_POLL_INTERVAL,
            DESTINATION_OFFSET_MAX_ATTEMPTS,
        )
        .await;
        assert!(committed.is_some());

        let initial_metadata = DestinationTableMetadata::new_applied(
            sf_table.clone(),
            SnapshotId::initial(),
            initial_replicated.replication_mask().clone(),
        );
        harness.store.store_destination_table_metadata(table_id, initial_metadata).await.unwrap();

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Relation(RelationEvent {
                replicated_table_schema: evolved_replicated.clone(),
            })],
        )
        .await
        .unwrap();

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(101u64),
                tx_ordinal: 0,
                replicated_table_schema: evolved_replicated.clone(),
                table_row: TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("Bob".into()),
                    Cell::String("bob@example.com".into()),
                ]),
            })],
        )
        .await
        .unwrap();

        let expected_offset = OffsetToken::new(PgLsn::from(101u64), 0);
        let committed = poll_destination_offset(
            &harness.destination,
            table_id,
            &expected_offset,
            DESTINATION_OFFSET_POLL_INTERVAL,
            DESTINATION_OFFSET_MAX_ATTEMPTS,
        )
        .await;
        assert_eq!(committed, Some(expected_offset));

        // Recreate the destination to restore the channel's durable offset,
        // then replay the stream from before the schema change. The relation
        // has no offset of its own, so the destination must reject it before
        // considering whether the following rows were already committed.
        let restarted_destination = Destination::new(
            Client::new(build_auth(), 1_u64.to_string().into()),
            harness.store.clone(),
        );
        let replay_error = invoke_write_events(
            &restarted_destination,
            WriteEventsDurability::MayDefer,
            vec![
                Event::Relation(RelationEvent {
                    replicated_table_schema: initial_replicated.clone(),
                }),
                Event::Insert(InsertEvent {
                    commit_lsn: PgLsn::from(1_u64),
                    tx_ordinal: 0,
                    replicated_table_schema: initial_replicated.clone(),
                    table_row: TableRow::new(vec![Cell::I32(1), Cell::String("Alice".into())]),
                }),
                Event::Relation(RelationEvent {
                    replicated_table_schema: evolved_replicated.clone(),
                }),
                Event::Insert(InsertEvent {
                    commit_lsn: PgLsn::from(101_u64),
                    tx_ordinal: 0,
                    replicated_table_schema: evolved_replicated.clone(),
                    table_row: TableRow::new(vec![
                        Cell::I32(2),
                        Cell::String("Bob".into()),
                        Cell::String("bob@example.com".into()),
                    ]),
                }),
            ],
        )
        .await
        .unwrap_err();
        assert_eq!(replay_error.kind(), ErrorKind::DestinationSchemaRewind);

        let fqn = format!(
            "\"{}\".\"{}\".\"{sf_table}\"",
            harness.config.database(),
            harness.config.schema()
        );
        let rows = query_rows(
            &harness.sql,
            &format!("SELECT \"id\", \"email\" FROM {fqn} ORDER BY \"id\""),
        )
        .await
        .unwrap();

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], serde_json::Value::String("1".into()));
        assert_eq!(rows[0][1], serde_json::Value::Null);
        assert_eq!(rows[1][0], serde_json::Value::String("2".into()));
        assert_eq!(rows[1][1], serde_json::Value::String("bob@example.com".into()));

        let final_metadata =
            harness.store.get_destination_table_metadata(table_id).await.unwrap().unwrap();
        assert!(final_metadata.is_applied());
        assert_eq!(final_metadata.snapshot_id(), new_snapshot_id);
        assert_eq!(final_metadata.replication_mask(), evolved_replicated.replication_mask());
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn schema_evolution_add_column_defaults() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_id = TableId::new(1011);
    let copy_offset = first_copy_request_offset();

    let initial_schema = TableSchema::new(
        table_id,
        TableName::new("public".to_owned(), src_table.clone()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ],
    );
    let initial_replicated = ReplicatedTableSchema::all(Arc::new(initial_schema.clone()));

    let new_snapshot_id = test_snapshot_id(100u64, 100u64);
    let evolved_schema = TableSchema::with_snapshot_id(
        table_id,
        TableName::new("public".to_owned(), src_table.clone()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
            ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 3, true)
                .with_default_expression("'new'::text".to_owned()),
            ColumnSchema::new("score".to_owned(), Type::INT4, -1, 4, true)
                .with_default_expression("15".to_owned()),
            ColumnSchema::new("active".to_owned(), Type::BOOL, -1, 5, true)
                .with_default_expression("true".to_owned()),
        ],
        new_snapshot_id,
    );
    let evolved_replicated = ReplicatedTableSchema::all(Arc::new(evolved_schema.clone()));

    harness.store.store_table_schema(initial_schema).await.unwrap();
    harness.store.store_table_schema(evolved_schema).await.unwrap();

    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        write_table_copy_and_wait(
            &harness.destination,
            &initial_replicated,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".into())])],
        )
        .await;

        let committed = poll_destination_offset(
            &harness.destination,
            table_id,
            &copy_offset,
            DESTINATION_OFFSET_POLL_INTERVAL,
            DESTINATION_OFFSET_MAX_ATTEMPTS,
        )
        .await;
        // The initial row must be durable before the schema transition begins.
        assert!(committed.is_some());

        let initial_metadata = DestinationTableMetadata::new_applied(
            sf_table.clone(),
            SnapshotId::initial(),
            initial_replicated.replication_mask().clone(),
        );
        harness.store.store_destination_table_metadata(table_id, initial_metadata).await.unwrap();

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Relation(RelationEvent {
                replicated_table_schema: evolved_replicated.clone(),
            })],
        )
        .await
        .unwrap();

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(101u64),
                tx_ordinal: 0,
                replicated_table_schema: evolved_replicated.clone(),
                table_row: TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("Bob".into()),
                    Cell::String("new".into()),
                    Cell::I32(15),
                    Cell::Bool(true),
                ]),
            })],
        )
        .await
        .unwrap();

        let expected_offset = OffsetToken::new(PgLsn::from(101u64), 0);
        let committed = poll_destination_offset(
            &harness.destination,
            table_id,
            &expected_offset,
            DESTINATION_OFFSET_POLL_INTERVAL,
            DESTINATION_OFFSET_MAX_ATTEMPTS,
        )
        .await;
        assert_eq!(committed, Some(expected_offset), "data should commit within 90s");

        let fqn = format!(
            "\"{}\".\"{}\".\"{sf_table}\"",
            harness.config.database(),
            harness.config.schema()
        );
        let rows = query_rows(
            &harness.sql,
            &format!(
                "SELECT \"id\"::VARCHAR, \"status\", \"score\"::VARCHAR, \"active\"::VARCHAR FROM \
                 {fqn} ORDER BY \"id\""
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![
                    serde_json::json!("1"),
                    serde_json::json!("new"),
                    serde_json::json!("15"),
                    serde_json::json!("true"),
                ],
                vec![
                    serde_json::json!("2"),
                    serde_json::json!("new"),
                    serde_json::json!("15"),
                    serde_json::json!("true"),
                ],
            ]
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn publication_added_column_omits_default_and_remains_nullable() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);
    let table_id = TableId::new(1013);

    let initial_table_schema = Arc::new(TableSchema::new(
        table_id,
        TableName::new("public".to_owned(), src_table.clone()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 2, false)
                .with_default_expression("'pending'::text".to_owned()),
        ],
    ));
    let initial_replicated = ReplicatedTableSchema::from_mask(
        Arc::clone(&initial_table_schema),
        ReplicationMask::from_bytes(vec![1, 0]),
    );

    let evolved_table_schema = Arc::new(TableSchema::with_snapshot_id(
        table_id,
        TableName::new("public".to_owned(), src_table.clone()),
        initial_table_schema.column_schemas.clone(),
        test_snapshot_id(100, 100),
    ));
    let evolved_replicated = ReplicatedTableSchema::from_mask(
        Arc::clone(&evolved_table_schema),
        ReplicationMask::all(&evolved_table_schema),
    );

    harness.store.store_table_schema(Arc::unwrap_or_clone(initial_table_schema)).await.unwrap();
    harness.store.store_table_schema(Arc::unwrap_or_clone(evolved_table_schema)).await.unwrap();

    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        write_table_copy_and_wait(
            &harness.destination,
            &initial_replicated,
            vec![TableRow::new(vec![Cell::I32(1)])],
        )
        .await;

        apply_relation_event(
            &harness.destination,
            evolved_replicated.clone(),
            "publication expansion",
        )
        .await;

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::RequireDurable,
            vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(101_u64),
                tx_ordinal: 0,
                replicated_table_schema: evolved_replicated,
                table_row: TableRow::new(vec![Cell::I32(2), Cell::String("pending".to_owned())]),
            })],
        )
        .await
        .unwrap();

        let fqn = format!(
            "\"{}\".\"{}\".\"{sf_table}\"",
            harness.config.database(),
            harness.config.schema()
        );
        let rows = query_rows(
            &harness.sql,
            &format!("select \"id\", \"status\" from {fqn} order by \"id\""),
        )
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![serde_json::json!("1"), serde_json::Value::Null],
                vec![serde_json::json!("2"), serde_json::json!("pending")],
            ]
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn schema_evolution_existing_column_default_changes() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_id = TableId::new(1012);

    let initial_schema = status_default_schema(table_id, &src_table, None, None);
    let initial_replicated = ReplicatedTableSchema::all(Arc::new(initial_schema.clone()));

    let set_default_schema = status_default_schema(
        table_id,
        &src_table,
        Some(SnapshotId::new(PgLsn::from(100), PgLsn::from(10))),
        Some("'pending'::text"),
    );
    let set_default_replicated = ReplicatedTableSchema::all(Arc::new(set_default_schema.clone()));

    let unsupported_default_schema = status_default_schema(
        table_id,
        &src_table,
        Some(SnapshotId::new(PgLsn::from(200), PgLsn::from(20))),
        Some("array['unsupported']::text[]"),
    );
    let unsupported_default_replicated =
        ReplicatedTableSchema::all(Arc::new(unsupported_default_schema.clone()));

    let reset_default_schema = status_default_schema(
        table_id,
        &src_table,
        Some(SnapshotId::new(PgLsn::from(300), PgLsn::from(30))),
        Some("'queued'::text"),
    );
    let reset_default_replicated =
        ReplicatedTableSchema::all(Arc::new(reset_default_schema.clone()));

    let drop_default_schema = status_default_schema(
        table_id,
        &src_table,
        Some(SnapshotId::new(PgLsn::from(400), PgLsn::from(40))),
        None,
    );
    let drop_default_replicated = ReplicatedTableSchema::all(Arc::new(drop_default_schema.clone()));

    harness.store.store_table_schema(initial_schema).await.unwrap();
    harness.store.store_table_schema(set_default_schema).await.unwrap();
    harness.store.store_table_schema(unsupported_default_schema).await.unwrap();
    harness.store.store_table_schema(reset_default_schema).await.unwrap();
    harness.store.store_table_schema(drop_default_schema).await.unwrap();

    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        let status = invoke_write_table_rows(&harness.destination, &initial_replicated, vec![])
            .await
            .unwrap();
        assert_eq!(status, DestinationWriteStatus::Durable);

        let fqn = format!(
            "\"{}\".\"{}\".\"{sf_table}\"",
            harness.config.database(),
            harness.config.schema()
        );

        apply_relation_event(&harness.destination, set_default_replicated, "set default").await;
        assert_status_default_absent(&harness.sql, &fqn, "after skipped set default").await;

        apply_relation_event(
            &harness.destination,
            unsupported_default_replicated,
            "unsupported default",
        )
        .await;
        assert_status_default_absent(&harness.sql, &fqn, "after unsupported default is skipped")
            .await;

        apply_relation_event(&harness.destination, reset_default_replicated, "reset default").await;
        assert_status_default_absent(&harness.sql, &fqn, "after skipped reset default").await;

        apply_relation_event(&harness.destination, drop_default_replicated, "drop default").await;
        assert_status_default_absent(&harness.sql, &fqn, "after skipped drop default").await;
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn schema_evolution_applies_ordered_name_reuse_plan() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_id = TableId::new(1007);
    let copy_offset = first_copy_request_offset();

    let initial_schema = TableSchema::new(
        table_id,
        TableName::new("public".to_owned(), src_table.clone()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("first".to_owned(), Type::TEXT, -1, 2, true),
            ColumnSchema::new("second".to_owned(), Type::TEXT, -1, 3, true),
            ColumnSchema::new("replaced".to_owned(), Type::TEXT, -1, 4, true),
        ],
    );
    let initial_replicated = ReplicatedTableSchema::all(Arc::new(initial_schema.clone()));

    let new_snapshot_id = test_snapshot_id(100u64, 100u64);
    let evolved_schema = TableSchema::with_snapshot_id(
        table_id,
        TableName::new("public".to_owned(), src_table.clone()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("second".to_owned(), Type::TEXT, -1, 2, true),
            ColumnSchema::new("first".to_owned(), Type::TEXT, -1, 3, true),
            ColumnSchema::new("replaced".to_owned(), Type::TEXT, -1, 5, true),
        ],
        new_snapshot_id,
    );
    let evolved_replicated = ReplicatedTableSchema::all(Arc::new(evolved_schema.clone()));

    harness.store.store_table_schema(initial_schema).await.unwrap();
    harness.store.store_table_schema(evolved_schema).await.unwrap();

    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        write_table_copy_and_wait(
            &harness.destination,
            &initial_replicated,
            vec![TableRow::new(vec![
                Cell::I32(1),
                Cell::String("first-1".into()),
                Cell::String("second-1".into()),
                Cell::String("old-replaced".into()),
            ])],
        )
        .await;

        // Wait for initial data to commit before DDL because channel refresh
        // loses uncommitted rows.
        let committed = poll_destination_offset(
            &harness.destination,
            table_id,
            &copy_offset,
            DESTINATION_OFFSET_POLL_INTERVAL,
            DESTINATION_OFFSET_MAX_ATTEMPTS,
        )
        .await;
        assert!(committed.is_some());

        let initial_metadata = DestinationTableMetadata::new_applied(
            sf_table.clone(),
            SnapshotId::initial(),
            initial_replicated.replication_mask().clone(),
        );
        harness.store.store_destination_table_metadata(table_id, initial_metadata).await.unwrap();

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Relation(RelationEvent {
                replicated_table_schema: evolved_replicated.clone(),
            })],
        )
        .await
        .unwrap();

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(101u64),
                tx_ordinal: 0,
                replicated_table_schema: evolved_replicated.clone(),
                table_row: TableRow::new(vec![
                    Cell::I32(2),
                    Cell::String("second-2".into()),
                    Cell::String("first-2".into()),
                    Cell::String("new-replaced".into()),
                ]),
            })],
        )
        .await
        .unwrap();

        let expected_offset = OffsetToken::new(PgLsn::from(101u64), 0);
        let committed = poll_destination_offset(
            &harness.destination,
            table_id,
            &expected_offset,
            DESTINATION_OFFSET_POLL_INTERVAL,
            DESTINATION_OFFSET_MAX_ATTEMPTS,
        )
        .await;
        // The post-DDL row must reach the expected durable offset.
        assert_eq!(committed, Some(expected_offset));

        let fqn = format!(
            "\"{}\".\"{}\".\"{sf_table}\"",
            harness.config.database(),
            harness.config.schema()
        );

        let rows = query_rows(
            &harness.sql,
            &format!(
                "select \"id\", \"second\", \"first\", \"replaced\" from {fqn} order by \"id\""
            ),
        )
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![
                    serde_json::json!("1"),
                    serde_json::json!("first-1"),
                    serde_json::json!("second-1"),
                    serde_json::Value::Null,
                ],
                vec![
                    serde_json::json!("2"),
                    serde_json::json!("second-2"),
                    serde_json::json!("first-2"),
                    serde_json::json!("new-replaced"),
                ],
            ]
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn schema_evolution_drop_column() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_id = TableId::new(1008);
    let copy_offset = first_copy_request_offset();

    let initial_schema = TableSchema::new(
        table_id,
        TableName::new("public".to_owned(), src_table.clone()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
            ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 3, true),
        ],
    );
    let initial_replicated = ReplicatedTableSchema::all(Arc::new(initial_schema.clone()));

    let new_snapshot_id = test_snapshot_id(100u64, 100u64);
    let evolved_schema = TableSchema::with_snapshot_id(
        table_id,
        TableName::new("public".to_owned(), src_table.clone()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ],
        new_snapshot_id,
    );
    let evolved_replicated = ReplicatedTableSchema::all(Arc::new(evolved_schema.clone()));

    harness.store.store_table_schema(initial_schema).await.unwrap();
    harness.store.store_table_schema(evolved_schema).await.unwrap();

    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        write_table_copy_and_wait(
            &harness.destination,
            &initial_replicated,
            vec![TableRow::new(vec![
                Cell::I32(1),
                Cell::String("Alice".into()),
                Cell::String("alice@test.com".into()),
            ])],
        )
        .await;

        // Wait for initial data to commit before DDL -- channel refresh loses
        // uncommitted rows.
        let committed = poll_destination_offset(
            &harness.destination,
            table_id,
            &copy_offset,
            DESTINATION_OFFSET_POLL_INTERVAL,
            DESTINATION_OFFSET_MAX_ATTEMPTS,
        )
        .await;
        assert!(committed.is_some(), "initial data should commit before DDL");

        let initial_metadata = DestinationTableMetadata::new_applied(
            sf_table.clone(),
            SnapshotId::initial(),
            initial_replicated.replication_mask().clone(),
        );
        harness.store.store_destination_table_metadata(table_id, initial_metadata).await.unwrap();

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Relation(RelationEvent {
                replicated_table_schema: evolved_replicated.clone(),
            })],
        )
        .await
        .unwrap();

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(101u64),
                tx_ordinal: 0,
                replicated_table_schema: evolved_replicated.clone(),
                table_row: TableRow::new(vec![Cell::I32(2), Cell::String("Bob".into())]),
            })],
        )
        .await
        .unwrap();

        let expected_offset = OffsetToken::new(PgLsn::from(101u64), 0);
        let committed = poll_destination_offset(
            &harness.destination,
            table_id,
            &expected_offset,
            DESTINATION_OFFSET_POLL_INTERVAL,
            DESTINATION_OFFSET_MAX_ATTEMPTS,
        )
        .await;
        assert_eq!(committed, Some(expected_offset), "data should commit within 90s");

        let fqn = format!(
            "\"{}\".\"{}\".\"{sf_table}\"",
            harness.config.database(),
            harness.config.schema()
        );

        let rows = query_rows(
            &harness.sql,
            &format!("select \"id\", \"name\" from {fqn} order by \"id\""),
        )
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![
                vec![serde_json::json!("1"), serde_json::json!("Alice")],
                vec![serde_json::json!("2"), serde_json::json!("Bob")],
            ],
            "the drop should preserve initial data and accept new rows"
        );

        let columns = column_names(&harness.sql, &fqn).await;
        assert!(!columns.iter().any(|column| column == "email"), "email column should be dropped");
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Snowflake credentials"]
async fn schema_evolution_interleaved_ddl_dml() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_TEST_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);

    let table_id = TableId::new(1009);
    let table_name = TableName::new("public".to_owned(), src_table.clone());

    // v1: (id, name)
    let schema_v1 = TableSchema::new(
        table_id,
        table_name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ],
    );
    let replicated_v1 = ReplicatedTableSchema::all(Arc::new(schema_v1.clone()));

    // v2: ADD COLUMN email (ordinal 3)
    let schema_v2 = TableSchema::with_snapshot_id(
        table_id,
        table_name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
            ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 3, true),
        ],
        test_snapshot_id(100u64, 100u64),
    );
    let replicated_v2 = ReplicatedTableSchema::all(Arc::new(schema_v2.clone()));

    // v3: RENAME name -> full_name (ordinal 2 unchanged)
    let schema_v3 = TableSchema::with_snapshot_id(
        table_id,
        table_name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("full_name".to_owned(), Type::TEXT, -1, 2, true),
            ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 3, true),
        ],
        test_snapshot_id(200u64, 200u64),
    );
    let replicated_v3 = ReplicatedTableSchema::all(Arc::new(schema_v3.clone()));

    // v4: DROP COLUMN email (ordinal 3 removed)
    let schema_v4 = TableSchema::with_snapshot_id(
        table_id,
        table_name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("full_name".to_owned(), Type::TEXT, -1, 2, true),
        ],
        test_snapshot_id(300u64, 300u64),
    );
    let replicated_v4 = ReplicatedTableSchema::all(Arc::new(schema_v4.clone()));

    harness.store.store_table_schema(schema_v1).await.unwrap();
    harness.store.store_table_schema(schema_v2).await.unwrap();
    harness.store.store_table_schema(schema_v3).await.unwrap();
    harness.store.store_table_schema(schema_v4).await.unwrap();

    let poll = |offset_lsn: u64, ord: u64| {
        let expected = OffsetToken::new(PgLsn::from(offset_lsn), ord);
        async {
            let committed = poll_destination_offset(
                &harness.destination,
                table_id,
                &expected,
                DESTINATION_OFFSET_POLL_INTERVAL,
                DESTINATION_OFFSET_MAX_ATTEMPTS,
            )
            .await;
            assert_eq!(committed, Some(expected), "data should commit before next DDL");
        }
    };

    with_table_cleanup(&harness.sql, &[&sf_table], || async {
        // Initial table copy with v1 schema.
        write_table_copy_and_wait(
            &harness.destination,
            &replicated_v1,
            vec![TableRow::new(vec![Cell::I32(1), Cell::String("Alice".into())])],
        )
        .await;

        // Wait for initial data to commit before DDL.
        let copy_offset = first_copy_request_offset();
        let committed = poll_destination_offset(
            &harness.destination,
            table_id,
            &copy_offset,
            DESTINATION_OFFSET_POLL_INTERVAL,
            DESTINATION_OFFSET_MAX_ATTEMPTS,
        )
        .await;
        assert!(committed.is_some(), "initial data should commit before DDL");

        let initial_metadata = DestinationTableMetadata::new_applied(
            sf_table.clone(),
            SnapshotId::initial(),
            replicated_v1.replication_mask().clone(),
        );
        harness.store.store_destination_table_metadata(table_id, initial_metadata).await.unwrap();

        // Phase 1: Insert(v1) + ADD COLUMN
        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(1u64),
                tx_ordinal: 0,
                replicated_table_schema: replicated_v1.clone(),
                table_row: TableRow::new(vec![Cell::I32(2), Cell::String("Bob".into())]),
            })],
        )
        .await
        .unwrap();
        poll(1, 0).await;

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Relation(RelationEvent { replicated_table_schema: replicated_v2.clone() })],
        )
        .await
        .unwrap();

        // Phase 2: Insert(v2) + RENAME
        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(101u64),
                tx_ordinal: 0,
                replicated_table_schema: replicated_v2.clone(),
                table_row: TableRow::new(vec![
                    Cell::I32(3),
                    Cell::String("Charlie".into()),
                    Cell::String("charlie@test.com".into()),
                ]),
            })],
        )
        .await
        .unwrap();
        poll(101, 0).await;

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Relation(RelationEvent { replicated_table_schema: replicated_v3.clone() })],
        )
        .await
        .unwrap();

        // Phase 3: Insert(v3) + DROP COLUMN
        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(201u64),
                tx_ordinal: 0,
                replicated_table_schema: replicated_v3.clone(),
                table_row: TableRow::new(vec![
                    Cell::I32(4),
                    Cell::String("Diana".into()),
                    Cell::String("diana@test.com".into()),
                ]),
            })],
        )
        .await
        .unwrap();
        poll(201, 0).await;

        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Relation(RelationEvent { replicated_table_schema: replicated_v4.clone() })],
        )
        .await
        .unwrap();

        // Phase 4: Final insert after all DDL.
        invoke_write_events(
            &harness.destination,
            WriteEventsDurability::MayDefer,
            vec![Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(301u64),
                tx_ordinal: 0,
                replicated_table_schema: replicated_v4.clone(),
                table_row: TableRow::new(vec![Cell::I32(5), Cell::String("Eve".into())]),
            })],
        )
        .await
        .unwrap();
        poll(301, 0).await;

        let fqn = format!(
            "\"{}\".\"{}\".\"{sf_table}\"",
            harness.config.database(),
            harness.config.schema()
        );

        // Final schema should be (id, full_name) -- email was dropped, name was
        // renamed.
        let rows = query_rows(
            &harness.sql,
            &format!("select \"id\", \"full_name\" from {fqn} order by \"id\""),
        )
        .await
        .unwrap();

        // 5 rows: 1 from initial copy + 4 from CDC inserts.
        assert_eq!(rows.len(), 5, "expected 5 rows, got {}", rows.len());
        assert_eq!(rows[0][0], serde_json::json!("1"));
        assert_eq!(rows[0][1], serde_json::json!("Alice"));
        assert_eq!(rows[1][0], serde_json::json!("2"));
        assert_eq!(rows[1][1], serde_json::json!("Bob"));
        assert_eq!(rows[2][0], serde_json::json!("3"));
        assert_eq!(rows[2][1], serde_json::json!("Charlie"));
        assert_eq!(rows[3][0], serde_json::json!("4"));
        assert_eq!(rows[3][1], serde_json::json!("Diana"));
        assert_eq!(rows[4][0], serde_json::json!("5"));
        assert_eq!(rows[4][1], serde_json::json!("Eve"));

        let columns = column_names(&harness.sql, &fqn).await;
        assert!(columns.iter().any(|column| column == "id"), "id column should remain");
        assert!(
            columns.iter().any(|column| column == "full_name"),
            "renamed full_name column should remain"
        );
        assert!(!columns.iter().any(|column| column == "email"), "email column should be dropped");
        assert!(!columns.iter().any(|column| column == "name"), "name column should be renamed");
    })
    .await;
}

/// Builds a synthetic row with the same scalar in each JSON column.
fn json_null_row(id: i32, scalar: Cell, array: Cell) -> TableRow {
    TableRow::new(vec![Cell::I32(id), scalar.clone(), scalar.clone(), scalar, array])
}

/// Compares provider predicates and JSON values with the source null kinds.
fn assert_json_null_observation(row: &Value, scalar: &Cell, array: &Cell) {
    for label in ["json", "jsonb", "defaulted"] {
        let observed = &row[label];
        match scalar {
            Cell::Null => {
                assert_eq!(observed["sql_null"], true);
                assert!(observed["json_null"].is_null());
                assert!(observed["json"].is_null());
            }
            Cell::Json(value) => {
                assert_eq!(observed["sql_null"], false);
                assert_eq!(observed["json_null"], value.is_null());
                assert_eq!(
                    serde_json::from_str::<Value>(observed["json"].as_str().unwrap()).unwrap(),
                    *value
                );
            }
            _ => unreachable!("test scalar fixtures contain only SQL NULL or JSON"),
        }
    }
    match array {
        Cell::Null => assert_eq!(row["array"]["sql_null"], true),
        Cell::Array(ArrayCell::Json(elements)) => {
            assert_eq!(row["array"]["sql_null"], false);
            assert_eq!(row["array"]["length"], elements.len());
            assert_eq!(
                serde_json::from_str::<Value>(row["array"]["json"].as_str().unwrap()).unwrap(),
                json!(elements)
            );
            for (index, element) in elements.iter().enumerate() {
                assert_eq!(row["array"]["elements"][index]["sql_null"], false);
                assert_eq!(
                    row["array"]["elements"][index]["json_null"],
                    element.as_ref().unwrap().is_null()
                );
            }
        }
        _ => unreachable!("test array fixtures contain only SQL NULL or JSON arrays"),
    }
}

/// Preserves scalar null kinds after migrating legacy defaults, across copy
/// and restart, and rejects SQL-null JSON-array elements before ingestion.
///
/// Uses one synthetic table, two small writes and one classification readback.
#[tokio::test]
#[ignore = "requires Snowflake credentials; bounded JSON-null regression"]
async fn json_null_preservation_and_legacy_defaults() {
    let harness = TestHarness::new();
    let src_table = format!("ETL_JSON_NULL_{}", uuid::Uuid::new_v4().simple()).to_uppercase();
    let sf_table = snowflake_table_name("public", &src_table);
    let table_schema = TableSchema::new(
        TableId::new(19001),
        TableName::new("public".to_owned(), src_table),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("j".to_owned(), Type::JSON, -1, 2, true),
            ColumnSchema::new("jb".to_owned(), Type::JSONB, -1, 3, true),
            ColumnSchema::new("jd".to_owned(), Type::JSONB, -1, 4, true)
                .with_default_expression(r#"'{"default":true}'::jsonb"#.to_owned()),
            ColumnSchema::new("a".to_owned(), Type::JSONB_ARRAY, -1, 5, true),
        ],
    );
    let schema = ReplicatedTableSchema::all(Arc::new(table_schema.clone()));
    harness.store.store_table_schema(table_schema).await.unwrap();
    let restarted = Destination::new(Client::new(build_auth(), "1".into()), harness.store.clone());
    let fqn = format!(
        "\"{}\".\"{}\".\"{sf_table}\"",
        harness.config.database().replace('"', "\"\""),
        harness.config.schema().replace('"', "\"\"")
    );

    let test = async {
        // A legacy VARIANT default on a table with the current CDC columns
        // must be removed so an omitted field remains SQL NULL.
        harness
            .sql
            .execute_ddl(&format!(
                r#"create table {fqn} (
                "id" integer, "j" variant, "jb" variant,
                "jd" variant default parse_json('{{"default":true}}'), "a" array,
                "_cdc_operation" varchar not null, "_cdc_sequence_number" varchar not null,
                "_cdc_missing_columns" array
            )"#
            ))
            .await
            .unwrap();
        harness
            .store
            .store_destination_table_metadata(
                schema.id(),
                DestinationTableMetadata::new_applied(
                    sf_table.clone(),
                    SnapshotId::initial(),
                    schema.replication_mask().clone(),
                ),
            )
            .await
            .unwrap();
        let cases = [
            (None, None),
            (Some(json!(null)), Some(vec![json!(null)])),
            (Some(json!("null")), Some(vec![json!("null")])),
            (
                Some(json!({"nested": null})),
                Some(vec![json!(null), json!({"nested": null}), json!("null")]),
            ),
            (Some(json!([null])), Some(vec![])),
            (Some(json!({"ordinary": 1})), Some(vec![json!({"ordinary": 1})])),
            (Some(json!(42)), Some(vec![json!(42)])),
            (Some(json!(true)), Some(vec![json!(true)])),
            (Some(json!("ordinary")), Some(vec![json!("ordinary")])),
        ]
        .map(|(scalar, array)| {
            (
                scalar.map_or(Cell::Null, Cell::Json),
                array.map_or(Cell::Null, |elements| {
                    Cell::Array(ArrayCell::Json(elements.into_iter().map(Some).collect()))
                }),
            )
        });
        let rows = cases
            .clone()
            .into_iter()
            .enumerate()
            .map(|(index, (scalar, array))| {
                json_null_row(i32::try_from(index).unwrap() + 1, scalar, array)
            })
            .collect();
        write_table_copy_and_wait(&harness.destination, &schema, rows).await;
        let invalid_row = json_null_row(
            11,
            Cell::Null,
            Cell::Array(ArrayCell::Json(vec![Some(Value::Null), None])),
        );
        let error =
            invoke_write_table_rows(&harness.destination, &schema, vec![invalid_row.clone()])
                .await
                .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NullValuesNotSupportedInArrayInDestination);
        etl::destination::Destination::shutdown(&harness.destination).await.unwrap();

        // A fresh client must validate the already migrated schema again.
        // Neither failed inserts nor updates may advance the durable offset.
        for event in [
            Event::Insert(InsertEvent {
                commit_lsn: PgLsn::from(9_u64),
                tx_ordinal: 1,
                replicated_table_schema: schema.clone(),
                table_row: invalid_row.clone(),
            }),
            Event::Update(UpdateEvent {
                commit_lsn: PgLsn::from(9_u64),
                tx_ordinal: 2,
                replicated_table_schema: schema.clone(),
                updated_table_row: UpdatedTableRow::Full(invalid_row),
                old_table_row: None,
            }),
        ] {
            let error =
                invoke_write_events(&restarted, WriteEventsDurability::RequireDurable, vec![event])
                    .await
                    .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::NullValuesNotSupportedInArrayInDestination);
        }
        assert_eq!(
            restarted.fetch_committed_offset(schema.id()).await.unwrap(),
            Some(first_copy_request_offset())
        );
        let commit_lsn = PgLsn::from(10_u64);
        let cdc_cases = [
            ("insert", Cell::Null, Cell::Null),
            ("update", cases[1].0.clone(), cases[1].1.clone()),
            ("update", Cell::Json(json!({"updated": true})), Cell::Array(ArrayCell::Json(vec![]))),
            ("update", Cell::Null, Cell::Null),
            ("delete", Cell::Null, Cell::Null),
        ];
        let events = cdc_cases
            .iter()
            .enumerate()
            .map(|(index, (operation, scalar, array))| {
                let tx_ordinal = u64::try_from(index).unwrap() + 1;
                let row = json_null_row(10, scalar.clone(), array.clone());
                match *operation {
                    "insert" => Event::Insert(InsertEvent {
                        commit_lsn,
                        tx_ordinal,
                        replicated_table_schema: schema.clone(),
                        table_row: row,
                    }),
                    "update" => Event::Update(UpdateEvent {
                        commit_lsn,
                        tx_ordinal,
                        replicated_table_schema: schema.clone(),
                        updated_table_row: UpdatedTableRow::Full(row),
                        old_table_row: None,
                    }),
                    "delete" => Event::Delete(DeleteEvent {
                        commit_lsn,
                        tx_ordinal,
                        replicated_table_schema: schema.clone(),
                        old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(10)]))),
                    }),
                    _ => unreachable!("CDC fixtures contain only insert, update and delete"),
                }
            })
            .collect();
        let status = invoke_write_events(&restarted, WriteEventsDurability::RequireDurable, events)
            .await
            .unwrap();
        assert_eq!(status, DestinationWriteStatus::Durable);
        etl::destination::Destination::shutdown(&restarted).await.unwrap();
        let scalar_fields = [("json", "j"), ("jsonb", "jb"), ("defaulted", "jd")]
            .into_iter()
            .map(|(label, column)| {
                format!(
                    "'{label}', object_construct_keep_null('sql_null', \"{column}\" is null, \
                     'json_null', is_null_value(\"{column}\"), 'type', typeof(\"{column}\"), \
                     'json', to_json(\"{column}\"))"
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let elements = (0..3)
            .map(|index| {
                format!(
                    "object_construct_keep_null('sql_null', \"a\"[{index}] is null, 'json_null', \
                     is_null_value(\"a\"[{index}]))"
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        let query = format!(
            r#"
                with samples as (
                    select 'stream' as origin, "id", "_cdc_operation", "_cdc_sequence_number", "j", "jb", "jd", "a" from {fqn}
                    union all
                    select 'sql_control', 0, 'control', '0', null::variant, parse_json('null'), parse_json('"null"'), array_construct(null, parse_json('null'), 'null')
                )
                select object_construct_keep_null(
                    'origin', origin, 'id', "id", 'operation', "_cdc_operation", 'sequence', "_cdc_sequence_number",
                    {scalar_fields},
                    'array', object_construct_keep_null('sql_null', "a" is null, 'length', array_size("a"), 'json', to_json("a"), 'elements', array_construct({elements}))
                ) from samples order by origin, "id", "_cdc_sequence_number"
            "#
        );
        let rows = query_rows(&harness.sql, &query).await.unwrap();
        let observations: Vec<Value> = rows
            .into_iter()
            .map(|row| {
                let value = row.into_iter().next().unwrap();
                match value {
                    Value::String(text) => serde_json::from_str(&text).unwrap(),
                    value => value,
                }
            })
            .collect();
        assert_eq!(observations.len(), cases.len() + cdc_cases.len() + 1);
        let control = observations.iter().find(|row| row["origin"] == "sql_control").unwrap();
        assert_eq!(control["json"]["sql_null"], true);
        assert_eq!(control["jsonb"]["json_null"], true);
        assert_eq!(control["defaulted"]["type"], "VARCHAR");
        assert_eq!(control["array"]["elements"][0]["sql_null"], true);
        assert_eq!(control["array"]["elements"][1]["json_null"], true);
        let streamed: Vec<_> =
            observations.iter().filter(|row| row["origin"] == "stream").collect();
        assert_eq!(streamed.len(), cases.len() + cdc_cases.len());
        for (index, (scalar, array)) in cases.iter().enumerate() {
            let row = streamed[index];
            assert_eq!(row["id"], i32::try_from(index).unwrap() + 1);
            assert_eq!(row["operation"], "insert");
            assert_eq!(row["sequence"], OffsetToken::zero().as_ref());
            assert_json_null_observation(row, scalar, array);
        }
        for (index, (row, (operation, scalar, array))) in
            streamed[cases.len()..].iter().zip(&cdc_cases).enumerate()
        {
            assert_eq!(row["id"], 10);
            assert_eq!(row["operation"], *operation);
            assert_eq!(
                row["sequence"],
                OffsetToken::new(commit_lsn, u64::try_from(index).unwrap() + 1).as_ref()
            );
            assert_json_null_observation(row, scalar, array);
        }
    };
    let outcome = std::panic::AssertUnwindSafe(async {
        tokio::time::timeout(Duration::from_secs(120), test).await.unwrap();
    })
    .catch_unwind()
    .await;

    // Cleanup is attempted after success, panic, or the bounded probe timeout.
    let mut shutdown_ok = true;
    for destination in [&harness.destination, &restarted] {
        shutdown_ok &= tokio::time::timeout(
            Duration::from_secs(15),
            etl::destination::Destination::shutdown(destination),
        )
        .await
        .is_ok_and(|result| result.is_ok());
    }
    for suffix in ["_CURRENT", "_CURRENT_PENDING"] {
        let view = format!("{sf_table}{suffix}");
        let quote = crate::snowflake::common::quote;
        harness
            .sql
            .execute_ddl(&format!(
                "drop view if exists {}.{}.{}",
                quote(harness.config.database()),
                quote(harness.config.schema()),
                quote(&view)
            ))
            .await
            .unwrap();
    }
    let dropped = harness.sql.drop_table(&sf_table).await;
    let absent = harness.sql.table_exists(&sf_table).await.map(|exists| !exists);
    assert!(shutdown_ok);
    assert!(dropped.is_ok());
    assert!(absent.unwrap());
    if let Err(panic) = outcome {
        std::panic::resume_unwind(panic);
    }
}
