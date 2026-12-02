use std::{
    sync::Arc,
    task::{Context, Poll, Waker},
};

use etl::{
    destination::Destination as _,
    event::{RelationEvent, TruncateEvent},
    schema::{IdentityMask, PgLsn, ReplicationMask, SnapshotId, TableName, TableSchema, Type},
    store::{SchemaStore, StateStore, TableRetryPolicy, TableState},
    test_utils::notifying_store::NotifyingStore,
};

use super::*;
use crate::snowflake::{
    Config, Error, SqlClient,
    test_server::{CountingTokenProvider, serve_sql_responses},
};

/// Creates a synthetic composite snapshot ID for tests.
fn test_snapshot_id(commit_lsn: u64, message_lsn: u64) -> SnapshotId {
    SnapshotId::new(PgLsn::from(commit_lsn), PgLsn::from(message_lsn))
}

/// Token provider that fails if a no-network unit test reaches HTTP setup.
struct UnusedTokenProvider;

impl TokenProvider for UnusedTokenProvider {
    async fn get_token(&self) -> crate::snowflake::Result<String> {
        Err(Error::Auth("Unused test token provider.".to_owned()))
    }

    async fn invalidate_token(&self) {}
}

/// Builds a destination whose HTTP clients must remain unused.
fn test_destination() -> (
    Destination<NotifyingStore, UnusedTokenProvider, RestStreamClient<UnusedTokenProvider>>,
    NotifyingStore,
) {
    let config = Config::new("example-account", "test-user", "test-db", "test-schema").unwrap();
    let auth = Arc::new(UnusedTokenProvider);
    let http = reqwest::Client::new();
    let sql_client =
        SqlClient::new(config.clone_without_credentials(), Arc::clone(&auth), http.clone());
    let stream_client =
        Arc::new(RestStreamClient::new(config.account_url().to_owned(), auth, http));
    let client = Client::with_clients(
        sql_client,
        stream_client,
        config.database().to_owned(),
        config.schema().to_owned(),
        "1".into(),
    );
    let store = NotifyingStore::new();
    let destination = Destination::new(client, store.clone());

    (destination, store)
}

/// Creates a real destination client whose HTTP requests stay on localhost.
fn local_destination(
    url: &str,
    store: NotifyingStore,
) -> Destination<NotifyingStore, CountingTokenProvider, RestStreamClient<CountingTokenProvider>> {
    let config = Config::new("example-account", "test-user", "test-db", "test-schema")
        .unwrap()
        .with_test_account_url(url.to_owned());
    let auth = Arc::new(CountingTokenProvider::default());
    let http = reqwest::Client::builder().no_proxy().build().unwrap();
    let sql = SqlClient::new(config.clone_without_credentials(), Arc::clone(&auth), http.clone());
    let streaming = Arc::new(RestStreamClient::new(url.to_owned(), auth, http));
    let client = Client::with_clients(
        sql,
        streaming,
        config.database().to_owned(),
        config.schema().to_owned(),
        "1".into(),
    );
    Destination::new(client, store)
}

/// Builds a type change together with a drop, an addition, and optional
/// rename.
fn json_transition_schemas(
    before_type: Type,
    after_type: Type,
    rename: bool,
) -> (ReplicatedTableSchema, ReplicatedTableSchema) {
    let before = TableSchema::with_snapshot_id(
        TableId::new(1),
        TableName::new("public".into(), "events".into()),
        vec![
            ColumnSchema::new("id".into(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("payload".into(), before_type, -1, 2, true),
            ColumnSchema::new("removed".into(), Type::TEXT, -1, 3, true),
        ],
        test_snapshot_id(10, 10),
    );
    let mut after = before.clone();
    after.snapshot_id = test_snapshot_id(20, 20);
    after.column_schemas[1].typ = after_type;
    if rename {
        after.column_schemas[1].name = "renamed_payload".into();
    }
    // A new ordinal makes this a drop and addition rather than a rename.
    after.column_schemas[2] = ColumnSchema::new("added".into(), Type::JSONB, -1, 4, true);
    (ReplicatedTableSchema::all(Arc::new(before)), ReplicatedTableSchema::all(Arc::new(after)))
}

/// Returns the old raw-table metadata, including a default that must not
/// change.
fn json_transition_columns(physical_type: &str) -> String {
    let columns = [
        ("id", "FIXED", serde_json::Value::Null),
        ("payload", physical_type, serde_json::json!("'{}'")),
        ("removed", "TEXT", serde_json::Value::Null),
        (schema::CDC_OPERATION_COLUMN, "TEXT", serde_json::Value::Null),
        (schema::CDC_SEQUENCE_COLUMN, "TEXT", serde_json::Value::Null),
        (schema::CDC_MISSING_COLUMNS_COLUMN, "ARRAY", serde_json::Value::Null),
    ];
    serde_json::json!({
        "statementHandle": "test-statement",
        "resultSetMetaData": {
            "numRows": columns.len(),
            "rowType": [
                {"name": "column_name"}, {"name": "data_type"}, {"name": "default"}
            ]
        },
        "data": columns.into_iter().map(|(name, typ, default)| {
            let nullable = !matches!(
                name,
                "id" | schema::CDC_OPERATION_COLUMN | schema::CDC_SEQUENCE_COLUMN
            );
            serde_json::json!([
                name,
                serde_json::json!({"type": typ, "nullable": nullable}).to_string(),
                default
            ])
        }).collect::<Vec<_>>()
    })
    .to_string()
}

fn replicated_schema() -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ],
    ));
    let replication_mask = ReplicationMask::all(&table_schema);
    let identity_mask = IdentityMask::from_bytes(vec![1, 0]);

    ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask)
}

#[test]
fn truncate_operations_preserve_distinct_source_boundaries() {
    let schema = replicated_schema();
    let first_offset = OffsetToken::new(PgLsn::from(10_u64), 1);
    let second_offset = OffsetToken::new(PgLsn::from(20_u64), 2);
    let mut iter = vec![
        Event::Truncate(TruncateEvent {
            commit_lsn: PgLsn::from(10_u64),
            tx_ordinal: 1,
            options: 0,
            truncated_tables: vec![schema.clone(), schema.clone()],
        }),
        Event::Truncate(TruncateEvent {
            commit_lsn: PgLsn::from(20_u64),
            tx_ordinal: 2,
            options: 0,
            truncated_tables: vec![schema.clone()],
        }),
        Event::Relation(RelationEvent { replicated_table_schema: schema.clone() }),
    ]
    .into_iter()
    .peekable();

    let operations = take_truncate_operations(&mut iter);

    assert_eq!(operations.len(), 2);
    assert_eq!(operations[0].0.id(), schema.id());
    assert_eq!(operations[0].1, first_offset);
    assert_eq!(operations[1].0.id(), schema.id());
    assert_eq!(operations[1].1, second_offset);
    assert!(matches!(iter.next(), Some(Event::Relation(_))));
}

/// Rejection and restart leave metadata applied and send no DDL or channel
/// requests.
#[tokio::test]
async fn json_type_change_rejects_before_schema_effects_and_on_restart() {
    for after_type in [Type::JSON, Type::JSONB] {
        for rename in [false, true] {
            let (before, after) = json_transition_schemas(Type::TEXT, after_type.clone(), rename);
            let response = json_transition_columns("TEXT");
            let (url, server) = serve_sql_responses(vec![response.clone(), response]).await;
            let store = NotifyingStore::new();
            store.store_table_schema(before.inner().clone()).await.unwrap();
            store.store_table_schema(after.inner().clone()).await.unwrap();
            let metadata = DestinationTableMetadata::new_applied(
                "PUBLIC_EVENTS".into(),
                before.inner().snapshot_id,
                before.replication_mask().clone(),
            );
            store.store_destination_table_metadata(before.id(), metadata.clone()).await.unwrap();

            // Rebuild process-local state to exercise restart against the
            // same durable endpoint.
            for _ in 0..2 {
                let destination = local_destination(&url, store.clone());
                let error = destination.writer.handle_relation_event(&after).await.unwrap_err();
                assert_eq!(error.kind(), ErrorKind::ConfigError);
                assert!(error.to_string().contains("must have physical type VARIANT"));
                assert!(error.to_string().contains("Resynchronize"));
                assert_eq!(
                    store.get_destination_table_metadata(before.id()).await.unwrap(),
                    Some(metadata.clone())
                );
                assert!(!destination.writer.client.has_channel(before.id()).await);
            }

            let requests = timeout(Duration::from_secs(5), server).await.unwrap().unwrap();
            assert_eq!(
                requests,
                vec!["show columns in table \"test-db\".\"test-schema\".\"PUBLIC_EVENTS\""; 2]
            );
        }
    }
}

/// Physical VARIANT is accepted even after legacy drift or a simultaneous
/// rename.
#[tokio::test]
async fn json_type_preflight_accepts_variant_without_changing_defaults() {
    for (before_type, after_type) in
        [(Type::TEXT, Type::JSONB), (Type::JSON, Type::JSONB), (Type::JSONB, Type::JSON)]
    {
        let (before, after) = json_transition_schemas(before_type, after_type, true);
        let (url, server) = serve_sql_responses(vec![json_transition_columns("VARIANT")]).await;
        let destination = local_destination(&url, NotifyingStore::new());
        let plan = before.plan_schema_change(&after, SNOWFLAKE_COLUMN_NAME_MAPPING).unwrap();

        destination.writer.client.validate_json_type_changes("PUBLIC_EVENTS", &plan).await.unwrap();

        let requests = timeout(Duration::from_secs(5), server).await.unwrap().unwrap();
        assert_eq!(
            requests,
            vec!["show columns in table \"test-db\".\"test-schema\".\"PUBLIC_EVENTS\""]
        );
    }
}

/// New JSON columns and unrelated type changes do not trigger a metadata
/// read.
#[tokio::test]
async fn json_type_preflight_ignores_additions_and_non_json_changes() {
    let (before, after) = json_transition_schemas(Type::TEXT, Type::INT8, true);
    let plan = before.plan_schema_change(&after, SNOWFLAKE_COLUMN_NAME_MAPPING).unwrap();
    let (destination, _) = test_destination();

    destination.writer.client.validate_json_type_changes("PUBLIC_EVENTS", &plan).await.unwrap();
}

/// Startup only prepares destinations whose initial synchronization
/// completed.
#[tokio::test]
async fn startup_skips_incomplete_and_errored_tables() {
    let (destination, store) = test_destination();
    let schema = replicated_schema();
    store.store_table_schema(schema.inner().clone()).await.unwrap();
    store
        .store_destination_table_metadata(
            schema.id(),
            DestinationTableMetadata::new_applied(
                "PUBLIC_USERS".into(),
                schema.inner().snapshot_id,
                schema.replication_mask().clone(),
            ),
        )
        .await
        .unwrap();

    for state in [
        TableState::Init,
        TableState::DataSync,
        TableState::FinishedCopy,
        TableState::Errored {
            reason: "Test failure".into(),
            solution: None,
            retry_policy: TableRetryPolicy::ManualRetry,
            source_err: etl_error!(ErrorKind::Unknown, "Test failure"),
        },
    ] {
        store.update_table_state(schema.id(), state).await.unwrap();
        destination.startup().await.unwrap();
    }

    // Completed tables must still reach remote preparation. The test token
    // provider deliberately rejects that request before any network call.
    for state in
        [TableState::SyncDone { lsn: 0_u64.into(), table_decoding_state: None }, TableState::Ready]
    {
        store.update_table_state(schema.id(), state).await.unwrap();
        let error = destination.startup().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DestinationAuthenticationError);
    }
}

/// An owned table can reopen even when its renamed source cannot map to a
/// new target.
#[tokio::test]
async fn applied_table_reopens_without_remapping_source_name() {
    let (destination, store) = test_destination();
    let mut renamed = (*replicated_schema().inner()).clone();
    renamed.name = TableName::new("public".into(), "renamed\"source".into());
    let schema = ReplicatedTableSchema::all(Arc::new(renamed));

    let error = destination.writer.initialize_table(&schema).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::ValidationError);
    assert!(store.get_destination_table_metadata(schema.id()).await.unwrap().is_none());

    store
        .store_destination_table_metadata(
            schema.id(),
            DestinationTableMetadata::new_applied(
                "PUBLIC_USERS".into(),
                schema.inner().snapshot_id,
                schema.replication_mask().clone(),
            ),
        )
        .await
        .unwrap();
    let error = destination.writer.initialize_table(&schema).await.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::DestinationAuthenticationError);
}

#[tokio::test]
async fn initial_setup_failure_leaves_metadata_creating() {
    let (destination, store) = test_destination();
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(2),
        TableName::new("public".to_owned(), "reserved_column".to_owned()),
        vec![ColumnSchema::new("_cdc_operation".to_owned(), Type::TEXT, -1, 1, true)],
    ));
    let schema = ReplicatedTableSchema::all(table_schema);
    let metadata = DestinationTableMetadata::new_creating(
        try_stringify_table_name(schema.name()).unwrap().to_uppercase(),
        schema.inner().snapshot_id,
        schema.replication_mask().clone(),
    );
    store.store_destination_table_metadata(schema.id(), metadata).await.unwrap();

    let error = destination.writer.initialize_table(&schema).await.unwrap_err();

    assert_eq!(error.kind(), ErrorKind::ConfigError);
    let metadata = store
        .get_destination_table_metadata(schema.id())
        .await
        .unwrap()
        .expect("initial setup metadata should remain available for recovery");
    assert!(metadata.is_creating());
    assert_eq!(metadata.snapshot_id(), schema.inner().snapshot_id);
    assert_eq!(metadata.replication_mask(), schema.replication_mask());
    assert_eq!(
        metadata.table_id(),
        try_stringify_table_name(schema.name()).unwrap().to_uppercase()
    );
}

#[test]
fn snowflake_streaming_requires_applied_metadata() {
    let table_id = TableId::new(2);
    let creating_metadata = DestinationTableMetadata::new_creating(
        "PUBLIC.USERS".to_owned(),
        SnapshotId::initial(),
        ReplicationMask::from_bytes(vec![1]),
    );

    let error = ensure_snowflake_metadata_applied(table_id, &creating_metadata).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidState);

    let applied_metadata = creating_metadata.to_applied();
    ensure_snowflake_metadata_applied(table_id, &applied_metadata).unwrap();
}

#[tokio::test]
async fn waiting_initialization_rechecks_metadata_without_relocking() {
    let (destination, store) = test_destination();
    let schema = replicated_schema();
    let table = destination.writer.client.lock_table(schema.id()).await;
    let mut initialization = Box::pin(destination.writer.initialize_table(&schema));
    assert!(initialization.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());

    // Another copy partition completes while this caller waits for the
    // gate.
    let metadata = DestinationTableMetadata::new_applied(
        try_stringify_table_name(schema.name()).unwrap().to_uppercase(),
        schema.inner().snapshot_id,
        schema.replication_mask().clone(),
    );
    store.store_destination_table_metadata(schema.id(), metadata).await.unwrap();
    drop(table);

    // Reopening reaches the deliberately failing token provider without
    // recursively acquiring the lifecycle gate or changing Applied
    // metadata.
    let Poll::Ready(result) = initialization.as_mut().poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("initialization should not reacquire its table gate");
    };
    assert_eq!(result.unwrap_err().kind(), ErrorKind::DestinationAuthenticationError);
    assert!(store.get_destination_table_metadata(schema.id()).await.unwrap().unwrap().is_applied());
}

#[tokio::test]
async fn applied_initialization_rejects_a_different_schema_endpoint_before_remote_work() {
    let (destination, store) = test_destination();
    let schema = replicated_schema();
    let metadata = DestinationTableMetadata::new_applied(
        "PUBLIC_USERS".to_owned(),
        test_snapshot_id(100_u64, 100_u64),
        schema.replication_mask().clone(),
    );
    store.store_destination_table_metadata(schema.id(), metadata).await.unwrap();

    let error = destination.writer.initialize_table(&schema).await.unwrap_err();

    assert_eq!(error.kind(), ErrorKind::DestinationSchemaRewind);
}

#[tokio::test]
async fn fresh_invalid_schema_is_rejected_before_remote_probe() {
    let (destination, store) = test_destination();
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(4),
        TableName::new("public".to_owned(), "reserved_column".to_owned()),
        vec![ColumnSchema::new("_cdc_operation".to_owned(), Type::TEXT, -1, 1, true)],
    ));
    let schema = ReplicatedTableSchema::all(table_schema);

    let error = destination.writer.initialize_table(&schema).await.unwrap_err();

    assert_eq!(error.kind(), ErrorKind::ConfigError);
    assert!(store.get_destination_table_metadata(schema.id()).await.unwrap().is_none());
}

/// A stale relation event must fail before driving reverse Snowflake DDL.
#[tokio::test]
async fn stale_relation_event_is_rejected() {
    let (destination, store) = test_destination();
    let table_id = TableId::new(3);
    let table_name = TableName::new("public".to_owned(), "users".to_owned());
    let stale_table_schema = Arc::new(TableSchema::with_snapshot_id(
        table_id,
        table_name.clone(),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ],
        test_snapshot_id(100_u64, 100_u64),
    ));
    let stale_schema = ReplicatedTableSchema::all(stale_table_schema);
    let applied_table_schema = Arc::new(TableSchema::with_snapshot_id(
        table_id,
        table_name,
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
            ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 3, true),
        ],
        test_snapshot_id(200_u64, 200_u64),
    ));
    let applied_schema = ReplicatedTableSchema::all(applied_table_schema);
    let metadata = DestinationTableMetadata::new_applied(
        "PUBLIC_USERS".to_owned(),
        applied_schema.inner().snapshot_id,
        applied_schema.replication_mask().clone(),
    );
    store.store_destination_table_metadata(table_id, metadata.clone()).await.unwrap();

    let error = destination
        .writer
        .process_admitted_events(vec![Event::Relation(RelationEvent {
            replicated_table_schema: stale_schema,
        })])
        .await
        .unwrap_err();

    assert_eq!(error.kind(), ErrorKind::DestinationSchemaRewind);
    assert_eq!(store.get_destination_table_metadata(table_id).await.unwrap(), Some(metadata));
}

/// Cache reuse requires the same source schema and the same set of
/// replicated columns.
#[tokio::test]
async fn column_cache_rejects_changed_snapshot_or_projection() {
    let (destination, _) = test_destination();
    let schema = replicated_schema();
    let mut cache = Some(CachedColumns {
        schema: schema.clone(),
        columns: schema.column_schemas().cloned().collect(),
        key_only_missing: None,
    });
    destination.writer.prepare_columns(&mut cache, &schema).await.unwrap();
    let mut changed = schema.inner().clone();
    changed.snapshot_id = test_snapshot_id(10, 1);
    for changed in [
        ReplicatedTableSchema::all(Arc::new(changed)),
        ReplicatedTableSchema::from_mask(
            Arc::new(schema.inner().clone()),
            ReplicationMask::from_bytes(vec![1, 0]),
        ),
    ] {
        let error =
            destination.writer.prepare_columns(&mut cache, &changed).await.map(drop).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DestinationLayoutUnsupported);
    }
}
