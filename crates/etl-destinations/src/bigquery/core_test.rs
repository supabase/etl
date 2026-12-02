use std::{future::pending, sync::Arc};

use etl::{
    data::Cell,
    schema::{ColumnSchema, IdentityMask, PgLsn, SnapshotId, TableId, TableSchema, Type},
    store::{MemoryStore, StateStore},
    test_utils::destination::write_table_rows,
};
use futures::FutureExt;
use gcp_bigquery_client::{
    auth::Authenticator,
    client_builder::ClientBuilder,
    error::BQError,
    storage::{ColumnMode, StorageApiConfig},
};
use prost::Message;
use tokio::{
    sync::{Semaphore, mpsc},
    time::{Duration, timeout},
};

use super::*;

/// Bounds lifecycle failures without using time to order cleanup.
const CLEANUP_TEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Stops requests at authentication so lifecycle tests never contact
/// BigQuery.
#[derive(Clone)]
struct UnavailableAuthenticator {
    /// Leaves authentication pending when testing cancellation.
    pending: bool,
}

#[async_trait::async_trait]
impl Authenticator for UnavailableAuthenticator {
    async fn access_token(&self) -> Result<String, BQError> {
        if self.pending { pending().await } else { Err(BQError::NoToken) }
    }
}

/// Pauses real SDK requests before authentication can reach the network.
#[derive(Clone)]
struct PausedAuthenticator {
    /// Reports when a request enters and leaves the authentication gate.
    progress: mpsc::UnboundedSender<()>,
    /// Closing this gate releases all requests with an authentication
    /// error.
    release: Arc<Semaphore>,
}

#[async_trait::async_trait]
impl Authenticator for PausedAuthenticator {
    async fn access_token(&self) -> Result<String, BQError> {
        let _ = self.progress.send(());
        let _ = self.release.acquire().await;
        let _ = self.progress.send(());
        Err(BQError::NoToken)
    }
}

/// Builds a destination with controlled authentication and two SDK workers.
async fn destination_with_authenticator(
    authenticator: Arc<dyn Authenticator>,
) -> BigQueryDestination<MemoryStore> {
    let client = ClientBuilder::new()
        .with_v2_base_url("http://127.0.0.1:1".to_owned())
        .with_storage_config(StorageApiConfig::default().with_connection_pool_size(2))
        .build_from_authenticator(authenticator)
        .await
        .unwrap();
    BigQueryDestination::new(
        BigQueryClient::from_test_client(client),
        "test_dataset".to_owned(),
        None,
        "1".into(),
        MemoryStore::new(),
    )
}

/// Builds a destination whose remote operations fail or remain pending.
async fn unavailable_destination(pending: bool) -> BigQueryDestination<MemoryStore> {
    destination_with_authenticator(Arc::new(UnavailableAuthenticator { pending })).await
}

/// Builds a cached physical target matching the test schema's logical name.
fn table_target(schema: &ReplicatedTableSchema) -> Arc<TableTarget> {
    Arc::new(TableTarget::new(
        VersionedBigQueryTableId::new(table_name_to_bigquery_table_id(schema.name()).unwrap()),
        schema.name().clone(),
    ))
}

fn replicated_schema(identity_type: IdentityType) -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ],
    ));
    let replication_mask = ReplicationMask::all(&table_schema);
    let identity_mask = match identity_type {
        IdentityType::Full => IdentityMask::from_bytes(vec![1, 1]),
        IdentityType::PrimaryKey => IdentityMask::from_bytes(vec![1, 0]),
        IdentityType::AlternativeKey => IdentityMask::from_bytes(vec![0, 1]),
        IdentityType::Missing => IdentityMask::from_bytes(vec![0, 0]),
    };

    ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask)
}

/// Builds distinct keyed tables for concurrency tests.
fn schema_for_table(id: u32) -> ReplicatedTableSchema {
    let mut schema = replicated_schema(IdentityType::PrimaryKey).inner().clone();
    schema.id = TableId::new(id);
    schema.name = TableName::new("public".to_owned(), format!("table_{id}"));
    ReplicatedTableSchema::all(Arc::new(schema))
}

/// Seeds metadata and the view cache so requests reach append without DDL.
async fn seed_table(
    destination: &BigQueryDestination<MemoryStore>,
    schema: &ReplicatedTableSchema,
) {
    let target = table_target(schema);
    let metadata = DestinationTableMetadata::new_applied(
        target.physical_id.clone(),
        schema.inner().snapshot_id,
        schema.replication_mask().clone(),
    );
    destination.state_store.store_destination_table_metadata(schema.id(), metadata).await.unwrap();
    destination.lock_table(schema.id()).await.view_target = Some(target);
}

/// Builds a keyed schema with one caller-named non-key column.
fn replicated_schema_with_column_name(column_name: &str) -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new(column_name.to_owned(), Type::TEXT, -1, 2, true),
        ],
    ));

    ReplicatedTableSchema::all(table_schema)
}

/// Encodes tagged cells the same way [`BigQueryTableRow`] does, for
/// comparison against a row produced by the code under test.
fn expected_row_bytes(tagged_cells: Vec<(usize, Cell)>) -> Vec<u8> {
    BigQueryTableRow::try_from_tagged_cells(tagged_cells).unwrap().encode_to_vec()
}

fn replicated_schema_with_partial_primary_key() -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("tenant_id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 2, false).with_primary_key(2),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 3, true),
        ],
    ));
    let replication_mask = etl::schema::ReplicationMask::from_bytes(vec![0, 1, 1]);
    let identity_mask = IdentityMask::from_bytes(vec![0, 1, 0]);

    ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask)
}

/// Builds a two-column schema with caller-selected primary-key membership
/// and order.
fn replicated_schema_with_primary_key_positions(
    first_position: Option<i32>,
    second_position: Option<i32>,
) -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("tenant_id".to_owned(), Type::INT4, -1, 1, false)
                .with_primary_key_ordinal_position(first_position),
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 2, false)
                .with_primary_key_ordinal_position(second_position),
        ],
    ));
    let replication_mask = etl::schema::ReplicationMask::all(&table_schema);
    let identity_mask = IdentityMask::from_bytes(vec![
        u8::from(first_position.is_some()),
        u8::from(second_position.is_some()),
    ]);

    ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask)
}

/// Shutdown cancels and reaps cleanup even while its request is blocked.
#[tokio::test]
async fn shutdown_cancels_obsolete_table_cleanup() {
    timeout(CLEANUP_TEST_TIMEOUT, async {
        let (progress, mut requests) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let destination = destination_with_authenticator(Arc::new(PausedAuthenticator {
            progress,
            release: Arc::clone(&release),
        }))
        .await;
        let table_id = VersionedBigQueryTableId::new("obsolete_table".to_owned());

        destination.schedule_table_cleanup(HashSet::from([table_id])).await;

        requests.recv().await.unwrap();

        // Leave authentication blocked so only cancellation can finish
        // cleanup.
        destination.shutdown().await.unwrap();
        destination.wait_for_background_tasks_for_tests().await.unwrap();
        assert!(requests.try_recv().is_err());
    })
    .await
    .unwrap();
}

/// The barrier awaits cleanup through its best-effort error without
/// cancelling it.
#[tokio::test]
async fn background_task_barrier_waits_for_cleanup_error() {
    timeout(CLEANUP_TEST_TIMEOUT, async {
        let (progress, mut requests) = mpsc::unbounded_channel();
        let release = Arc::new(Semaphore::new(0));
        let destination = destination_with_authenticator(Arc::new(PausedAuthenticator {
            progress,
            release: Arc::clone(&release),
        }))
        .await;
        let table_id = VersionedBigQueryTableId::new("obsolete_table".to_owned());

        destination.schedule_table_cleanup(HashSet::from([table_id])).await;

        requests.recv().await.unwrap();
        let wait = destination.wait_for_background_tasks_for_tests();
        tokio::pin!(wait);
        assert!(futures::poll!(&mut wait).is_pending());

        release.close();
        wait.await.unwrap();

        // The request must finish with an authentication error, not be
        // cancelled.
        requests.try_recv().unwrap();
        destination.shutdown().await.unwrap();
    })
    .await
    .unwrap();
}

/// Disjoint copy partitions must both reach append while the first is
/// pending; whole streaming-batch ordering is unnecessary for snapshot
/// rows.
#[tokio::test]
async fn copy_partitions_append_concurrently() {
    let (progress, mut requests) = mpsc::unbounded_channel();
    let release = Arc::new(Semaphore::new(0));
    let destination = destination_with_authenticator(Arc::new(PausedAuthenticator {
        progress,
        release: Arc::clone(&release),
    }))
    .await;
    let schema = schema_for_table(1);
    seed_table(&destination, &schema).await;

    let first = write_table_rows(
        &destination,
        &schema,
        vec![TableRow::new(vec![Cell::I32(1), Cell::Null])],
    );
    tokio::pin!(first);
    assert!(futures::poll!(&mut first).is_pending());

    requests.recv().await.unwrap();

    let second = write_table_rows(
        &destination,
        &schema,
        vec![TableRow::new(vec![Cell::I32(2), Cell::Null])],
    );
    tokio::pin!(second);
    assert!(futures::poll!(&mut second).is_pending());

    requests.recv().await.unwrap();

    release.close();

    assert!(first.await.is_err());
    assert!(second.await.is_err());

    destination.shutdown().await.unwrap();
}

/// Pending DDL for one table must not block or invalidate another table's
/// cached write preparation.
#[tokio::test]
async fn pending_table_ddl_does_not_block_other_tables() {
    let destination = unavailable_destination(true).await;
    let cold_schema = schema_for_table(1);
    let warm_schema = schema_for_table(2);
    seed_table(&destination, &warm_schema).await;
    let (target, descriptor) =
        destination.prepare_table_for_writes(&warm_schema, false).await.unwrap();

    let pending = destination.prepare_table_for_writes(&cold_schema, false);
    tokio::pin!(pending);
    assert!(pending.as_mut().now_or_never().is_none());

    let (reused_target, reused_descriptor) =
        destination.prepare_table_for_writes(&warm_schema, false).now_or_never().unwrap().unwrap();

    assert!(Arc::ptr_eq(&target, &reused_target));
    assert!(Arc::ptr_eq(&descriptor, &reused_descriptor));
}

/// Warm descriptors are reused, but each schema endpoint and write mode
/// must produce the corresponding wire fields.
#[test]
fn descriptor_cache_tracks_snapshot_mask_and_write_mode() {
    let schema = replicated_schema(IdentityType::PrimaryKey);
    let mut table = TableState::default();
    let copy = table.prepare_descriptor(&schema, false);
    assert!(Arc::ptr_eq(&copy, &table.prepare_descriptor(&schema, false)));
    assert_eq!(copy.field_descriptors.len(), 4);
    assert!(matches!(copy.field_descriptors[0].mode, ColumnMode::Required));

    let cdc = table.prepare_descriptor(&schema, true);
    assert!(!Arc::ptr_eq(&copy, &cdc));
    assert_eq!(cdc.field_descriptors.len(), 4);
    assert!(matches!(cdc.field_descriptors[0].mode, ColumnMode::Nullable));
    assert_eq!(cdc.field_descriptors[3].name, "_CHANGE_SEQUENCE_NUMBER");

    let projected = ReplicatedTableSchema::from_mask(
        Arc::new(schema.inner().clone()),
        ReplicationMask::from_bytes(vec![1, 0]),
    );
    let projected_descriptor = table.prepare_descriptor(&projected, true);
    assert!(!Arc::ptr_eq(&cdc, &projected_descriptor));
    assert_eq!(projected_descriptor.field_descriptors.len(), 3);
    assert_eq!(projected_descriptor.field_descriptors[1].name, "_CHANGE_TYPE");

    let mut next_schema = schema.inner().clone();
    next_schema.snapshot_id = SnapshotId::new(PgLsn::from(1), PgLsn::from(1));
    next_schema.column_schemas[0].name = "renamed_id".to_owned();
    let next_schema = ReplicatedTableSchema::from_mask(
        Arc::new(next_schema),
        projected.replication_mask().clone(),
    );
    let next = table.prepare_descriptor(&next_schema, true);
    assert!(!Arc::ptr_eq(&projected_descriptor, &next));
    assert_eq!(next.field_descriptors[0].name, "renamed_id");
    assert!(Arc::ptr_eq(&next, &table.prepare_descriptor(&next_schema, true)));
}

/// A warm view cache cannot bypass authoritative schema state or identity.
#[tokio::test]
async fn warm_cache_revalidates_destination_metadata() {
    let destination = unavailable_destination(false).await;
    let schema = replicated_schema(IdentityType::PrimaryKey);
    let target = table_target(&schema);
    let metadata = DestinationTableMetadata::new_applied(
        target.physical_id.clone(),
        schema.inner().snapshot_id,
        schema.replication_mask().clone(),
    );
    destination
        .state_store
        .store_destination_table_metadata(schema.id(), metadata.clone())
        .await
        .unwrap();
    destination.lock_table(schema.id()).await.view_target = Some(Arc::clone(&target));

    let (resolved, descriptor) =
        destination.prepare_table_for_writes(&schema, false).await.unwrap();
    assert!(Arc::ptr_eq(&target, &resolved));
    let (_, reused) = destination.prepare_table_for_writes(&schema, false).await.unwrap();
    assert!(Arc::ptr_eq(&descriptor, &reused));

    // The cached target and descriptor do not authorize a different
    // endpoint, even when its physical table is unchanged.
    for (snapshot_id, mask) in [
        (SnapshotId::new(PgLsn::from(1), PgLsn::from(1)), schema.replication_mask().clone()),
        (schema.inner().snapshot_id, ReplicationMask::from_bytes(vec![1, 0])),
    ] {
        destination
            .state_store
            .store_destination_table_metadata(
                schema.id(),
                DestinationTableMetadata::new_applied(
                    target.physical_id.clone(),
                    snapshot_id,
                    mask,
                ),
            )
            .await
            .unwrap();
        assert_eq!(
            destination.prepare_table_for_writes(&schema, false).await.unwrap_err().kind(),
            ErrorKind::DestinationSchemaRewind
        );
    }

    let applying = metadata
        .with_schema_change(
            SnapshotId::new(PgLsn::from(1), PgLsn::from(1)),
            schema.replication_mask().clone(),
        )
        .unwrap();
    destination.state_store.store_destination_table_metadata(schema.id(), applying).await.unwrap();
    assert_eq!(
        destination.prepare_table_for_writes(&schema, false).await.unwrap_err().kind(),
        ErrorKind::InvalidState
    );

    let replacement = table_target(&schema);
    let metadata = DestinationTableMetadata::new_applied(
        replacement.physical_id.clone(),
        schema.inner().snapshot_id,
        schema.replication_mask().clone(),
    );
    destination.state_store.store_destination_table_metadata(schema.id(), metadata).await.unwrap();
    // A different durable target requires view DDL, which this fixture
    // rejects.
    assert_eq!(
        destination.prepare_table_for_writes(&schema, false).await.unwrap_err().kind(),
        ErrorKind::DestinationAuthenticationError
    );
    let table = destination.lock_table(schema.id()).await;
    assert!(table.view_target.is_none());
    assert!(table.prepared_schema.is_none());
}

/// Even a same-target schema refresh must discard cached state on failure.
#[tokio::test]
async fn failed_view_refresh_invalidates_cache() {
    let destination = unavailable_destination(false).await;
    let schema = replicated_schema(IdentityType::PrimaryKey);
    let target = table_target(&schema);
    let mut table = destination.lock_table(schema.id()).await;
    table.view_target = Some(Arc::clone(&target));
    table.prepare_descriptor(&schema, false);

    destination.ensure_view_points_to_table(&mut table, &target).await.unwrap();
    assert_eq!(
        destination.recreate_view_for_table(&mut table, &target).await.unwrap_err().kind(),
        ErrorKind::DestinationAuthenticationError
    );
    assert!(table.view_target.is_none());
    assert!(table.prepared_schema.is_none());
}

/// Cancelling in-flight view DDL must not leave the old target certified.
#[tokio::test]
async fn cancelled_view_refresh_invalidates_cache() {
    let destination = unavailable_destination(true).await;
    let schema = replicated_schema(IdentityType::PrimaryKey);
    let target = table_target(&schema);
    let mut table = destination.lock_table(schema.id()).await;
    table.view_target = Some(Arc::clone(&target));
    table.prepare_descriptor(&schema, false);

    {
        let refresh = destination.recreate_view_for_table(&mut table, &target);
        tokio::pin!(refresh);
        assert!(futures::poll!(refresh).is_pending());
    }

    assert!(table.view_target.is_none());
    assert!(table.prepared_schema.is_none());
}

/// Reset invalidates before attempting the drop, including failed drops.
#[tokio::test]
async fn failed_view_drop_invalidates_cache() {
    let destination = unavailable_destination(false).await;
    let schema = replicated_schema(IdentityType::PrimaryKey);
    {
        let mut table = destination.lock_table(schema.id()).await;
        table.view_target = Some(table_target(&schema));
        table.prepare_descriptor(&schema, false);
    }

    assert_eq!(
        destination.drop_table_for_copy_inner(&schema).await.unwrap_err().kind(),
        ErrorKind::DestinationAuthenticationError
    );
    let table = destination.lock_table(schema.id()).await;
    assert!(table.view_target.is_none());
    assert!(table.prepared_schema.is_none());
}

#[test]
fn table_name_to_bigquery_table_id_uses_escaped_components() {
    for (schema, table, expected) in [
        ("schema", "table", "schema_table"),
        ("a_b", "c_d", "a__b_c__d"),
        ("a__b", "c__d", "a____b_c____d"),
    ] {
        let table_name = TableName::new(schema.to_owned(), table.to_owned());
        assert_eq!(table_name_to_bigquery_table_id(&table_name).unwrap(), expected);
    }
}

#[test]
fn table_name_to_bigquery_table_id_collision_prevention() {
    // These two cases previously collided to "a_b_c"
    let table_name1 = TableName::new("a_b".to_owned(), "c".to_owned());
    let table_name2 = TableName::new("a".to_owned(), "b_c".to_owned());

    let id1 = table_name_to_bigquery_table_id(&table_name1).unwrap();
    let id2 = table_name_to_bigquery_table_id(&table_name2).unwrap();

    assert_eq!(id1, "a__b_c");
    assert_eq!(id2, "a_b__c");
    assert_ne!(id1, id2, "Table IDs should not collide");
}

#[test]
fn versioned_bigquery_table_id_parses_and_roundtrips_valid_ids() {
    for (input, base, version) in [
        ("users_table_123", "users_table", 123),
        ("simple_table_0", "simple_table", 0),
        ("test_table_18446744073709551615", "test_table", u64::MAX),
        ("a__b_c__d_42", "a__b_c__d", 42),
        ("_0102_a__b_0", "_0102_a__b", 0),
        ("_0102_a__b_18446744073709551615", "_0102_a__b", u64::MAX),
        ("_0201_a__b_0", "_0201_a__b", 0),
        ("_0101_____42", "_0101____", 42),
        ("_0104_a__b_0_7", "_0104_a__b_0", 7),
        ("_0102_a_b__7", "_0102_a_b_", 7),
        ("_0607_Public__Orders_42", "_0607_Public__Orders", 42),
    ] {
        let parsed = input.parse::<VersionedBigQueryTableId>().unwrap();
        assert_eq!(parsed.base_table_id(), base);
        assert_eq!(parsed.1, TableVersionId::Legacy(version));
        assert_eq!(parsed.to_string(), input);
    }
}

/// Covers every UUID bit and the fixed-width distinction from legacy IDs.
#[test]
fn version_encoding_is_compact_and_lossless() {
    for value in [0, 1, u128::from(u64::MAX), u128::MAX] {
        let id = VersionedBigQueryTableId(
            "users".to_owned(),
            TableVersionId::Random(Uuid::from_u128(value)),
        );
        let encoded = id.to_string();
        assert_eq!(encoded.len(), "users_".len() + 25);
        assert!(
            encoded
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
        );
        assert_eq!(encoded.parse::<VersionedBigQueryTableId>().unwrap(), id);
    }
}

#[test]
fn versioned_bigquery_table_id_belongs_to_base() {
    let base_table_id = "users_table".to_owned();
    let users_table_id = VersionedBigQueryTableId(base_table_id.clone(), TableVersionId::Legacy(2));
    let orders_table_id =
        VersionedBigQueryTableId("orders_table".to_owned(), TableVersionId::Legacy(2));

    assert!(users_table_id.belongs_to_base(&base_table_id));
    assert!(!orders_table_id.belongs_to_base(&base_table_id));
}

#[test]
fn versioned_bigquery_table_id_parse_for_base_ignores_unrelated_tables() {
    let base_table_id = "users_table".to_owned();

    assert_eq!(
        VersionedBigQueryTableId::parse_for_base("users_table_2", &base_table_id),
        Some(VersionedBigQueryTableId("users_table".to_owned(), TableVersionId::Legacy(2)))
    );
    assert_eq!(
        VersionedBigQueryTableId::parse_for_base("users_table_backup", &base_table_id),
        None
    );
    assert_eq!(VersionedBigQueryTableId::parse_for_base("orders_table_2", &base_table_id), None);
    assert_eq!(VersionedBigQueryTableId::parse_for_base("users_table", &base_table_id), None);

    let current = VersionedBigQueryTableId::new(base_table_id.clone());
    let neighboring = VersionedBigQueryTableId::new(format!("{base_table_id}_archive"));
    assert_eq!(
        VersionedBigQueryTableId::parse_for_base(&current.to_string(), &base_table_id),
        Some(current)
    );
    assert_eq!(
        VersionedBigQueryTableId::parse_for_base(&neighboring.to_string(), &base_table_id),
        None
    );
}

#[test]
fn metadata_versioned_table_id_for_base_uses_metadata_target() {
    let replicated_table_schema = replicated_schema(IdentityType::PrimaryKey);
    let metadata = DestinationTableMetadata::new_applied(
        "users_table_3".to_owned(),
        replicated_table_schema.inner().snapshot_id,
        replicated_table_schema.replication_mask().clone(),
    );

    let versioned_table_id =
        metadata_versioned_table_id_for_base(&metadata, &"users_table".to_owned()).unwrap();

    assert_eq!(
        versioned_table_id,
        VersionedBigQueryTableId("users_table".to_owned(), TableVersionId::Legacy(3))
    );
}

#[test]
fn bigquery_streaming_requires_applied_metadata() {
    let schema = replicated_schema(IdentityType::PrimaryKey);
    let creating_metadata = DestinationTableMetadata::new_creating(
        "users_table_0".to_owned(),
        schema.inner().snapshot_id,
        schema.replication_mask().clone(),
    );

    let error = ensure_bigquery_metadata_applied(&creating_metadata).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidState);

    let applied_metadata = creating_metadata.to_applied();
    ensure_bigquery_metadata_applied(&applied_metadata).unwrap();

    let applying_metadata = applied_metadata
        .with_schema_change(
            SnapshotId::new(PgLsn::from(1), PgLsn::from(1)),
            schema.replication_mask().clone(),
        )
        .unwrap();
    let error = ensure_bigquery_metadata_applied(&applying_metadata).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidState);
}

#[test]
fn metadata_versioned_table_id_for_base_rejects_unrelated_metadata_target() {
    let replicated_table_schema = replicated_schema(IdentityType::PrimaryKey);
    let metadata = DestinationTableMetadata::new_applied(
        "orders_table_0".to_owned(),
        replicated_table_schema.inner().snapshot_id,
        replicated_table_schema.replication_mask().clone(),
    );

    let err =
        metadata_versioned_table_id_for_base(&metadata, &"users_table".to_owned()).unwrap_err();

    assert_eq!(err.kind(), ErrorKind::InvalidState);
}

#[test]
fn validate_bigquery_table_shape_accepts_alternative_identity() {
    let replicated_table_schema = replicated_schema(IdentityType::AlternativeKey);

    validate_bigquery_table_shape(&replicated_table_schema).unwrap();
}

#[test]
fn validate_bigquery_table_shape_rejects_case_colliding_columns() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
            ColumnSchema::new("Name".to_owned(), Type::TEXT, -1, 3, true),
        ],
    ));
    let replicated_table_schema = ReplicatedTableSchema::all(table_schema);

    let error = validate_bigquery_table_shape(&replicated_table_schema).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
    assert_eq!(error.description(), Some("Source column names collide in the destination"));
    assert!(error.detail().is_some_and(|detail| detail.contains("'name' and 'Name'")));
}

#[test]
fn validate_bigquery_table_shape_rejects_reserved_column_prefixes() {
    for column_name in [
        "_TABLE_source",
        "_file_source",
        "_PARTITION_source",
        "_row_timestamp_source",
        "__ROOT__source",
        "_colidentifier_source",
        "_CHANGE_SEQUENCE_NUMBER_source",
        "_change_type_source",
        "_CHANGE_TIMESTAMP_source",
    ] {
        let replicated_table_schema = replicated_schema_with_column_name(column_name);

        let error = validate_bigquery_table_shape(&replicated_table_schema).unwrap_err();

        assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
        assert_eq!(error.description(), Some("BigQuery source column name uses a reserved prefix"));
    }
}

#[test]
fn validate_bigquery_table_shape_accepts_flexible_column_names() {
    for column_name in ["2fa", "user-name", "naïve"] {
        let replicated_table_schema = replicated_schema_with_column_name(column_name);

        validate_bigquery_table_shape(&replicated_table_schema).unwrap();
    }
}

#[test]
fn bigquery_update_new_row_rejects_partial_rows() {
    let replicated_table_schema = replicated_schema(IdentityType::PrimaryKey);
    let partial_row =
        etl::data::PartialTableRow::new(2, TableRow::new(vec![Cell::I32(1)]), vec![1]);

    let error =
        bigquery_update_new_row(&replicated_table_schema, UpdatedTableRow::Partial(partial_row))
            .unwrap_err();

    assert_eq!(error.kind(), ErrorKind::SourceReplicaIdentityError);
    assert!(error.to_string().contains("emitted a partial update row"));
    assert!(error.to_string().contains("`alter table public.users replica identity full;`"));
}

#[test]
fn bigquery_delete_old_row_rejects_missing_old_rows() {
    let replicated_table_schema = replicated_schema(IdentityType::PrimaryKey);

    let error = bigquery_delete_old_row(&replicated_table_schema, None).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::SourceReplicaIdentityError);
}

#[test]
fn ensure_bigquery_key_image_matches_primary_key_rejects_alternative_key() {
    let replicated_table_schema = replicated_schema(IdentityType::AlternativeKey);

    let error =
        ensure_bigquery_key_image_matches_primary_key(&replicated_table_schema).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::SourceReplicaIdentityError);
}

#[test]
fn ensure_bigquery_update_without_old_row_rejects_alternative_key() {
    let replicated_table_schema = replicated_schema(IdentityType::AlternativeKey);

    let error = ensure_bigquery_update_without_old_row_can_skip_delete(&replicated_table_schema)
        .unwrap_err();

    assert_eq!(error.kind(), ErrorKind::SourceReplicaIdentityError);
}

#[test]
fn validate_bigquery_table_shape_rejects_partial_primary_key() {
    let replicated_table_schema = replicated_schema_with_partial_primary_key();

    let error = validate_bigquery_table_shape(&replicated_table_schema).unwrap_err();
    assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
    assert!(error.to_string().contains("tenant_id"));
}

#[test]
fn validate_bigquery_table_shape_rejects_deferrable_primary_key() {
    // GIVEN: a table whose primary key is DEFERRABLE.
    let table_schema = Arc::new(
        TableSchema::new(
            TableId::new(1),
            TableName::new("public".to_owned(), "positions".to_owned()),
            vec![
                ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
                ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
            ],
        )
        .with_primary_key_deferrable(true),
    );
    let replicated_table_schema = ReplicatedTableSchema::all(table_schema);

    // WHEN: BigQuery validates the table.
    let error = validate_bigquery_table_shape(&replicated_table_schema).unwrap_err();

    // THEN: it rejects the deferrable key.
    assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
    assert_eq!(error.description(), Some("BigQuery requires a non-deferrable primary key"));
}

#[test]
fn validate_bigquery_table_shape_accepts_nullable_arrays() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("tags".to_owned(), Type::TEXT_ARRAY, -1, 2, true),
        ],
    ));
    let replicated_table_schema = ReplicatedTableSchema::all(table_schema);

    validate_bigquery_table_shape(&replicated_table_schema).unwrap();
}

#[test]
fn validate_bigquery_schema_plan_rejects_publication_added_arrays() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("tags".to_owned(), Type::TEXT_ARRAY, -1, 2, false),
        ],
    ));
    let current_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        etl::schema::ReplicationMask::from_bytes(vec![1, 0]),
        IdentityMask::from_bytes(vec![1, 0]),
    );
    let new_schema = ReplicatedTableSchema::from_masks(
        table_schema,
        etl::schema::ReplicationMask::from_bytes(vec![1, 1]),
        IdentityMask::from_bytes(vec![1, 0]),
    );
    let plan =
        current_schema.plan_schema_change(&new_schema, BIGQUERY_COLUMN_NAME_MAPPING).unwrap();

    let error = validate_bigquery_schema_plan(&new_schema, &plan).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
    assert_eq!(
        error.description(),
        Some("BigQuery cannot add a source array through publication filtering")
    );
    assert!(error.to_string().contains("unknown historical values"));
}

#[test]
fn validate_bigquery_schema_plan_accepts_publication_added_scalars() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("status".to_owned(), Type::TEXT, -1, 2, false),
        ],
    ));
    let current_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        etl::schema::ReplicationMask::from_bytes(vec![1, 0]),
        IdentityMask::from_bytes(vec![1, 0]),
    );
    let new_schema = ReplicatedTableSchema::from_masks(
        table_schema,
        etl::schema::ReplicationMask::from_bytes(vec![1, 1]),
        IdentityMask::from_bytes(vec![1, 0]),
    );
    let plan =
        current_schema.plan_schema_change(&new_schema, BIGQUERY_COLUMN_NAME_MAPPING).unwrap();

    validate_bigquery_schema_plan(&new_schema, &plan).unwrap();
}

#[test]
fn ensure_bigquery_primary_key_unchanged_accepts_non_key_rename() {
    let current_schema = replicated_schema(IdentityType::PrimaryKey);
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("display_name".to_owned(), Type::TEXT, -1, 2, true),
        ],
    ));
    let new_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        etl::schema::ReplicationMask::all(&table_schema),
        IdentityMask::from_bytes(vec![1, 0]),
    );

    ensure_bigquery_primary_key_unchanged(&current_schema, &new_schema).unwrap();
}

#[test]
fn ensure_bigquery_primary_key_unchanged_accepts_equivalent_key_rename() {
    let current_schema = replicated_schema(IdentityType::PrimaryKey);
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("ID".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ],
    ));
    let new_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        etl::schema::ReplicationMask::all(&table_schema),
        IdentityMask::from_bytes(vec![1, 0]),
    );

    ensure_bigquery_primary_key_unchanged(&current_schema, &new_schema).unwrap();
}

#[test]
fn ensure_bigquery_primary_key_unchanged_rejects_key_rename() {
    let current_schema = replicated_schema(IdentityType::PrimaryKey);
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("user_id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
        ],
    ));
    let new_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        etl::schema::ReplicationMask::all(&table_schema),
        IdentityMask::from_bytes(vec![1, 0]),
    );

    let error = ensure_bigquery_primary_key_unchanged(&current_schema, &new_schema).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
    assert!(error.to_string().contains("primary-key columns, destination identifiers, or order"));
}

#[test]
fn ensure_bigquery_primary_key_unchanged_rejects_membership_and_order_changes() {
    for (current_schema, target_schema) in [
        (
            replicated_schema_with_primary_key_positions(Some(1), None),
            replicated_schema_with_primary_key_positions(None, None),
        ),
        (
            replicated_schema_with_primary_key_positions(Some(1), None),
            replicated_schema_with_primary_key_positions(Some(1), Some(2)),
        ),
        (
            replicated_schema_with_primary_key_positions(Some(1), Some(2)),
            replicated_schema_with_primary_key_positions(Some(2), Some(1)),
        ),
    ] {
        let error =
            ensure_bigquery_primary_key_unchanged(&current_schema, &target_schema).unwrap_err();

        assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
    }
}

/// Malformed suffixes fail without slicing Unicode or accepting overflow.
#[test]
fn versioned_bigquery_table_id_rejects_invalid_ids() {
    for input in [
        "",
        "tablewithoutversion",
        "users_table_00",
        "users_table_01",
        "users_table_not_a_number",
        "table_word",
        "users_table_-123",
        "users_table_18446744073709551616",
        "users_table_",
        "_123",
        "users_é",
        "users_１２３",
        "users_+1",
        "users_ 1",
        "users_1\n",
        "users_000000000000000000000",
        "users_000000000000000000000000",
        "users_000000000000000000000000 ",
        "_0000000000000000000000000",
        "users_zzzzzzzzzzzzzzzzzzzzzzzzz",
        "users_000000000000000000000000Z",
        "users_00000000000000000000000é",
        "users_00000000000000000000000000",
    ] {
        let error = input.parse::<VersionedBigQueryTableId>().unwrap_err();
        assert_eq!(error.kind(), ErrorKind::DestinationTableNameInvalid);
    }
}

#[test]
fn split_table_rows_distributes_rows_across_target_batches() {
    for (row_count, target_batches, expected_batch_sizes) in [
        (0, 4, vec![]),
        (1, 0, vec![1]),
        (2, 1, vec![2]),
        (2, 5, vec![2]),
        (4, 2, vec![2, 2]),
        (5, 3, vec![2, 2, 1]),
        (10, 4, vec![3, 3, 2, 2]),
    ] {
        let rows = (0..row_count)
            .map(|i| BigQueryTableRow::try_from(TableRow::new(vec![Cell::I32(i)])).unwrap())
            .collect::<Vec<_>>();
        let encoded_rows: Vec<_> = rows.iter().map(Message::encode_to_vec).collect();
        let batches = split_table_rows(rows, target_batches);
        assert_eq!(
            batches.iter().flatten().map(Message::encode_to_vec).collect::<Vec<_>>(),
            encoded_rows
        );
        let batch_sizes: Vec<_> = batches.iter().map(Vec::len).collect();

        assert_eq!(batch_sizes, expected_batch_sizes);
    }
}

#[test]
fn calculate_target_batches_handles_empty_small_and_oversized_rows() {
    assert_eq!(calculate_target_batches_for_table_copy(&[]), 0);

    let small_row =
        BigQueryTableRow::try_from(TableRow::new(vec![Cell::String("test".to_owned())])).unwrap();
    assert_eq!(calculate_target_batches_for_table_copy(&[small_row]), 1);

    let oversized_row = BigQueryTableRow::try_from(TableRow::new(vec![Cell::String(
        "x".repeat(MAX_BATCH_SIZE_BYTES + 1),
    )]))
    .unwrap();
    assert_eq!(calculate_target_batches_for_table_copy(&[oversized_row]), 1);
}

#[test]
fn calculate_target_batches_estimates_multiple_batches_from_the_first_row() {
    let estimated_large_row = BigQueryTableRow::try_from(TableRow::new(vec![Cell::String(
        "x".repeat(MAX_BATCH_SIZE_BYTES / 2 + 1),
    )]))
    .unwrap();
    let rows = [
        estimated_large_row,
        BigQueryTableRow::try_from(TableRow::new(vec![])).unwrap(),
        BigQueryTableRow::try_from(TableRow::new(vec![])).unwrap(),
    ];

    assert_eq!(calculate_target_batches_for_table_copy(&rows), 3);
}

/// A projected table with a composite key at replicated tags 1 and 3.
fn replicated_schema_with_nonadjacent_primary_key() -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("tenant_id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("hidden".to_owned(), Type::TEXT, -1, 2, true),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 3, false),
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 4, false).with_primary_key(2),
            ColumnSchema::new("age".to_owned(), Type::INT4, -1, 5, true),
        ],
    ));

    ReplicatedTableSchema::from_mask(table_schema, ReplicationMask::from_bytes(vec![1, 0, 1, 1, 1]))
}

#[test]
fn bigquery_delete_key_row_encodes_identity_and_cdc_tags_against_descriptor_numbers() {
    let replicated_table_schema = replicated_schema_with_nonadjacent_primary_key();

    let row = bigquery_delete_row(
        &replicated_table_schema,
        OldTableRow::Key(TableRow::new(vec![Cell::I32(42), Cell::I32(7)])),
        "lsn:1".to_owned(),
    )
    .unwrap();

    assert_eq!(
        row.encode_to_vec(),
        expected_row_bytes(vec![
            (1, Cell::I32(42)),
            (3, Cell::I32(7)),
            (5, Cell::String("DELETE".to_owned())),
            (6, Cell::String("lsn:1".to_owned())),
        ])
    );
}

#[test]
fn bigquery_delete_full_row_omits_non_primary_key_source_columns() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, false),
            ColumnSchema::new("age".to_owned(), Type::INT4, -1, 3, false),
        ],
    ));
    let replicated_table_schema = ReplicatedTableSchema::from_masks(
        table_schema,
        etl::schema::ReplicationMask::from_bytes(vec![1, 1, 1]),
        IdentityMask::from_bytes(vec![1, 1, 1]),
    );

    let row = bigquery_delete_row(
        &replicated_table_schema,
        OldTableRow::Full(TableRow::new(vec![
            Cell::I32(42),
            Cell::String("alice".to_owned()),
            Cell::I32(7),
        ])),
        "lsn:1".to_owned(),
    )
    .unwrap();

    assert_eq!(
        row.encode_to_vec(),
        expected_row_bytes(vec![
            (1, Cell::I32(42)),
            (4, Cell::String("DELETE".to_owned())),
            (5, Cell::String("lsn:1".to_owned())),
        ])
    );
}

#[test]
fn bigquery_sequence_number_uses_three_64_bit_hex_sections() {
    let event_position = EventPosition::new(PgLsn::from(u64::MAX), u64::MAX);

    assert_eq!(
        bigquery_sequence_number(event_position, u64::MAX),
        "ffffffffffffffff/ffffffffffffffff/ffffffffffffffff"
    );
}

#[test]
fn bigquery_update_rows_emits_delete_before_upsert_when_primary_key_changes() {
    let replicated_table_schema = replicated_schema_with_nonadjacent_primary_key();
    let event_position = EventPosition::new(PgLsn::from(1), 0);

    let rows = bigquery_update_rows(
        &replicated_table_schema,
        TableRow::new(vec![
            Cell::I32(42),
            Cell::String("updated".to_owned()),
            Cell::I32(2),
            Cell::Null,
        ]),
        Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(42), Cell::I32(1)]))),
        event_position,
    )
    .unwrap();

    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0].encode_to_vec(),
        expected_row_bytes(vec![
            (1, Cell::I32(42)),
            (3, Cell::I32(1)),
            (5, Cell::String("DELETE".to_owned())),
            (6, Cell::String("0000000000000001/0000000000000000/0000000000000000".to_owned(),),),
        ])
    );
    assert_eq!(
        rows[1].encode_to_vec(),
        expected_row_bytes(vec![
            (1, Cell::I32(42)),
            (2, Cell::String("updated".to_owned())),
            (3, Cell::I32(2)),
            (5, Cell::String("UPSERT".to_owned())),
            (6, Cell::String("0000000000000001/0000000000000000/0000000000000001".to_owned(),),),
        ])
    );
}

#[test]
fn bigquery_update_rows_skips_delete_when_primary_key_is_unchanged() {
    let replicated_table_schema = replicated_schema(IdentityType::PrimaryKey);
    let event_position = EventPosition::new(PgLsn::from(1), 0);

    let rows = bigquery_update_rows(
        &replicated_table_schema,
        TableRow::new(vec![Cell::I32(1), Cell::String("updated".to_owned())]),
        Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(1)]))),
        event_position,
    )
    .unwrap();

    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].encode_to_vec(),
        expected_row_bytes(vec![
            (1, Cell::I32(1)),
            (2, Cell::String("updated".to_owned())),
            (3, Cell::String("UPSERT".to_owned())),
            (4, Cell::String("0000000000000001/0000000000000000/0000000000000000".to_owned(),),),
        ])
    );
}

#[test]
fn bigquery_update_rows_emits_delete_before_upsert_for_full_identity_primary_key_change() {
    let replicated_table_schema = replicated_schema(IdentityType::Full);
    let event_position = EventPosition::new(PgLsn::from(1), 0);

    let rows = bigquery_update_rows(
        &replicated_table_schema,
        TableRow::new(vec![Cell::I32(2), Cell::String("updated".to_owned())]),
        Some(OldTableRow::Full(TableRow::new(vec![
            Cell::I32(1),
            Cell::String("before".to_owned()),
        ]))),
        event_position,
    )
    .unwrap();

    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0].encode_to_vec(),
        expected_row_bytes(vec![
            (1, Cell::I32(1)),
            (3, Cell::String("DELETE".to_owned())),
            (4, Cell::String("0000000000000001/0000000000000000/0000000000000000".to_owned(),),),
        ])
    );
    assert_eq!(
        rows[1].encode_to_vec(),
        expected_row_bytes(vec![
            (1, Cell::I32(2)),
            (2, Cell::String("updated".to_owned())),
            (3, Cell::String("UPSERT".to_owned())),
            (4, Cell::String("0000000000000001/0000000000000000/0000000000000001".to_owned(),),),
        ])
    );
}

#[test]
fn bigquery_update_rows_accepts_alternative_identity_when_full_old_row_is_available() {
    let replicated_table_schema = replicated_schema(IdentityType::AlternativeKey);
    let event_position = EventPosition::new(PgLsn::from(1), 0);

    let rows = bigquery_update_rows(
        &replicated_table_schema,
        TableRow::new(vec![Cell::I32(2), Cell::String("updated".to_owned())]),
        Some(OldTableRow::Full(TableRow::new(vec![
            Cell::I32(1),
            Cell::String("before".to_owned()),
        ]))),
        event_position,
    )
    .unwrap();

    assert_eq!(rows.len(), 2);
}

#[test]
fn bigquery_update_rows_rejects_alternative_identity_without_old_row() {
    let replicated_table_schema = replicated_schema(IdentityType::AlternativeKey);
    let event_position = EventPosition::new(PgLsn::from(1), 0);

    let error = bigquery_update_rows(
        &replicated_table_schema,
        TableRow::new(vec![Cell::I32(2), Cell::String("updated".to_owned())]),
        None,
        event_position,
    )
    .unwrap_err();

    assert_eq!(error.kind(), ErrorKind::SourceReplicaIdentityError);
}

/// Complete rows whose width differs from the schema must fail
/// before any request reaches BigQuery.
///
/// A short row would move `_CHANGE_TYPE` and `_CHANGE_SEQUENCE_NUMBER`
/// onto user columns instead of the CDC fields.
#[tokio::test]
async fn rows_with_wrong_width_fail_before_append() {
    let (progress, mut requests) = mpsc::unbounded_channel();
    let release = Arc::new(Semaphore::new(0));
    // A closed gate fails authentication immediately, so every append ends
    // after reporting that it reached BigQuery.
    release.close();
    let destination =
        destination_with_authenticator(Arc::new(PausedAuthenticator { progress, release })).await;
    let schema = schema_for_table(1);
    seed_table(&destination, &schema).await;
    let insert = |table_row| {
        Event::Insert(etl::event::InsertEvent {
            commit_lsn: PgLsn::from(1),
            tx_ordinal: 0,
            replicated_table_schema: schema.clone(),
            table_row,
        })
    };

    // A well-formed row reaches authentication, proving the probe works.
    let full_row = TableRow::new(vec![Cell::I32(1), Cell::Null]);
    assert!(destination.write_events(vec![insert(full_row)]).await.is_err());
    requests.recv().await.unwrap();
    while requests.try_recv().is_ok() {}

    for row in [
        TableRow::new(vec![]),
        TableRow::new(vec![Cell::I32(1)]),
        TableRow::new(vec![Cell::I32(1), Cell::Null, Cell::Null]),
    ] {
        let error = destination.write_events(vec![insert(row.clone())]).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidState);
        assert!(requests.try_recv().is_err());

        let error = destination.write_table_rows(&schema, vec![row.clone()]).await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidState);
        assert!(requests.try_recv().is_err());

        let error = destination
            .write_events(vec![Event::Update(etl::event::UpdateEvent {
                commit_lsn: PgLsn::from(1),
                tx_ordinal: 0,
                replicated_table_schema: schema.clone(),
                updated_table_row: UpdatedTableRow::Full(row),
                old_table_row: None,
            })])
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidState);
        assert!(requests.try_recv().is_err());
    }

    destination.shutdown().await.unwrap();
}

/// CDC rows merged the way BigQuery merges them reproduce the source table.
///
/// BigQuery applies CDC rows per primary key by keeping the row with the
/// greatest `_CHANGE_SEQUENCE_NUMBER`, in any arrival order. If two rows
/// for one key tie, or an older event sorts after a newer one, a deleted
/// row comes back or an update is lost without any error.
mod cdc_merge_properties {
    use std::{cmp::Ordering, collections::BTreeMap};

    use etl::test_utils::property::run_property;
    use proptest::{collection::vec, option, prelude::*};
    use prost::{
        bytes::Buf,
        encoding::{DecodeContext, decode_key, int32, string},
    };

    use super::*;

    /// Number of distinct primary-key values the operations draw from.
    const KEY_DOMAIN: i32 = 4;

    /// One source operation, resolved against the model table when applied
    /// so every generated sequence is valid for Postgres.
    #[derive(Debug, Clone)]
    enum Operation {
        /// Inserts a row at the `key`-th absent key.
        Insert { key: usize, value: Option<String> },
        /// Updates the `key`-th present row, moving it to the `new_key`-th
        /// absent key when given and one exists.
        Update { key: usize, new_key: Option<usize>, value: Option<String>, key_image: bool },
        /// Deletes the `key`-th present row.
        Delete { key: usize },
    }

    /// One generated scenario.
    #[derive(Debug, Clone)]
    struct Scenario {
        /// Whether the table uses `REPLICA IDENTITY FULL` old rows instead
        /// of key-only old rows.
        full_identity: bool,
        /// Rows present in the initial copy snapshot.
        snapshot: BTreeMap<i32, Option<String>>,
        /// First transaction's commit LSN.
        first_commit_lsn: u64,
        /// Gap between consecutive transactions' commit LSNs.
        commit_lsn_step: u64,
        /// Transactions as a first `tx_ordinal` and their operations.
        transactions: Vec<(u64, Vec<Operation>)>,
        /// Seed for the arrival-order shuffle.
        shuffle_seed: u64,
    }

    /// One CDC row decoded from its protobuf encoding.
    #[derive(Debug)]
    struct DecodedRow {
        /// Primary-key value.
        id: i32,
        /// Non-key value, absent for NULL and on delete rows.
        value: Option<String>,
        /// `_CHANGE_TYPE`.
        change_type: String,
        /// `_CHANGE_SEQUENCE_NUMBER`.
        sequence_number: String,
    }

    /// Small non-key values, including NULL and the empty string.
    fn value() -> impl Strategy<Value = Option<String>> {
        option::of("[ab]{0,2}")
    }

    /// Operations biased toward primary-key changes and key reuse.
    fn operation() -> impl Strategy<Value = Operation> {
        let insert =
            (any::<usize>(), value()).prop_map(|(key, value)| Operation::Insert { key, value });
        let update = (any::<usize>(), option::of(any::<usize>()), value(), any::<bool>()).prop_map(
            |(key, new_key, value, key_image)| Operation::Update { key, new_key, value, key_image },
        );
        let delete = any::<usize>().prop_map(|key| Operation::Delete { key });

        prop_oneof![2 => insert, 3 => update, 2 => delete]
    }

    /// Scenarios with commit LSNs and transaction ordinals near zero, near
    /// `2^32`, and near `u64::MAX`.
    fn scenario() -> impl Strategy<Value = Scenario> {
        let tx_ordinal = prop_oneof![
            0u64..4,
            (1u64 << 32) - 3..(1u64 << 32) + 3,
            u64::MAX - 20..=u64::MAX - 10,
        ];
        // Twelve transactions of at most 100 LSNs each stay below u64::MAX.
        let first_commit_lsn = prop_oneof![1u64..1_000, u64::MAX - 1_300..=u64::MAX - 1_200];

        (
            any::<bool>(),
            proptest::collection::btree_map(0..KEY_DOMAIN, value(), 0..=KEY_DOMAIN as usize),
            first_commit_lsn,
            1u64..=100,
            vec((tx_ordinal, vec(operation(), 1..=5)), 1..=12),
            any::<u64>(),
        )
            .prop_map(
                |(
                    full_identity,
                    snapshot,
                    first_commit_lsn,
                    commit_lsn_step,
                    transactions,
                    shuffle_seed,
                )| Scenario {
                    full_identity,
                    snapshot,
                    first_commit_lsn,
                    commit_lsn_step,
                    transactions,
                    shuffle_seed,
                },
            )
    }

    /// Builds the source row for a key and value.
    fn row(id: i32, value: &Option<String>) -> TableRow {
        TableRow::new(vec![Cell::I32(id), value.clone().map_or(Cell::Null, Cell::String)])
    }

    /// Picks the `index`-th key matching `present` in the model, if any.
    fn pick_key(model: &BTreeMap<i32, Option<String>>, index: usize, present: bool) -> Option<i32> {
        let keys =
            (0..KEY_DOMAIN).filter(|key| model.contains_key(key) == present).collect::<Vec<_>>();

        (!keys.is_empty()).then(|| keys[index % keys.len()])
    }

    /// Applies the scenario to the model table and builds the CDC rows
    /// exactly as the copy and streaming paths do.
    fn apply(scenario: &Scenario) -> (BTreeMap<i32, Option<String>>, Vec<BigQueryTableRow>) {
        let schema = replicated_schema(if scenario.full_identity {
            IdentityType::Full
        } else {
            IdentityType::PrimaryKey
        });
        let mut model = scenario.snapshot.clone();
        let mut rows = model
            .iter()
            .map(|(id, value)| {
                bigquery_upsert_row(
                    &schema,
                    row(*id, value),
                    BIGQUERY_COPY_SEQUENCE_NUMBER.to_owned(),
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let old_image = |id: i32, value: &Option<String>| {
            if scenario.full_identity {
                OldTableRow::Full(row(id, value))
            } else {
                OldTableRow::Key(TableRow::new(vec![Cell::I32(id)]))
            }
        };

        for (index, (first_tx_ordinal, operations)) in scenario.transactions.iter().enumerate() {
            let commit_lsn = scenario.first_commit_lsn + index as u64 * scenario.commit_lsn_step;
            for (ordinal, operation) in operations.iter().enumerate() {
                let position =
                    EventPosition::new(PgLsn::from(commit_lsn), first_tx_ordinal + ordinal as u64);
                let sequence_number =
                    bigquery_sequence_number(position, BIGQUERY_SEQUENCE_ORDINAL_FIRST);
                match operation {
                    Operation::Insert { key, value } => {
                        let Some(id) = pick_key(&model, *key, false) else { continue };
                        model.insert(id, value.clone());
                        rows.push(
                            bigquery_upsert_row(&schema, row(id, value), sequence_number).unwrap(),
                        );
                    }
                    Operation::Update { key, new_key, value, key_image } => {
                        let Some(id) = pick_key(&model, *key, true) else { continue };
                        let new_id = new_key
                            .and_then(|new_key| pick_key(&model, new_key, false))
                            .unwrap_or(id);
                        let old_value = model.remove(&id).unwrap();
                        model.insert(new_id, value.clone());
                        // pgoutput omits the key image when a primary-key
                        // identity is unchanged, but FULL always sends it.
                        let old_row = (scenario.full_identity || new_id != id || *key_image)
                            .then(|| old_image(id, &old_value));
                        rows.extend(
                            bigquery_update_rows(&schema, row(new_id, value), old_row, position)
                                .unwrap(),
                        );
                    }
                    Operation::Delete { key } => {
                        let Some(id) = pick_key(&model, *key, true) else { continue };
                        let old_value = model.remove(&id).unwrap();
                        rows.push(
                            bigquery_delete_row(
                                &schema,
                                old_image(id, &old_value),
                                sequence_number,
                            )
                            .unwrap(),
                        );
                    }
                }
            }
        }

        (model, rows)
    }

    /// Decodes a CDC row with prost's low-level field decoders.
    fn decode_row(row: &BigQueryTableRow) -> DecodedRow {
        let bytes = row.encode_to_vec();
        let mut buf = bytes.as_slice();
        let mut decoded = DecodedRow {
            id: 0,
            value: None,
            change_type: String::new(),
            sequence_number: String::new(),
        };
        let mut id = None;
        while buf.has_remaining() {
            let (tag, wire_type) = decode_key(&mut buf).unwrap();
            let context = DecodeContext::default();
            match tag {
                1 => {
                    let mut value = 0;
                    int32::merge(wire_type, &mut value, &mut buf, context).unwrap();
                    id = Some(value);
                }
                2 => {
                    let mut value = String::new();
                    string::merge(wire_type, &mut value, &mut buf, context).unwrap();
                    decoded.value = Some(value);
                }
                3 => string::merge(wire_type, &mut decoded.change_type, &mut buf, context).unwrap(),
                4 => string::merge(wire_type, &mut decoded.sequence_number, &mut buf, context)
                    .unwrap(),
                _ => panic!("unexpected field {tag}"),
            }
        }
        decoded.id = id.expect("every CDC row carries its primary key");

        decoded
    }

    /// Parses `_CHANGE_SEQUENCE_NUMBER` the way BigQuery documents it: up
    /// to four `/`-separated sections of at most 16 hexadecimal
    /// digits, each an unsigned 64-bit integer.
    fn sequence_sections(sequence_number: &str) -> Result<Vec<u64>, TestCaseError> {
        let sections = sequence_number
            .split('/')
            .map(|section| {
                prop_assert!(
                    (1..=16).contains(&section.len()),
                    "section {section:?} of {sequence_number:?} has an invalid length"
                );
                u64::from_str_radix(section, 16).map_err(|err| {
                    TestCaseError::fail(format!("{sequence_number:?} is not hexadecimal: {err}"))
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        prop_assert!(sections.len() <= 4, "{sequence_number:?} has too many sections");

        Ok(sections)
    }

    /// Shuffles rows with a seeded xorshift generator, modeling BigQuery's
    /// freedom to apply appended rows in any order.
    fn shuffle<T>(items: &mut [T], mut seed: u64) {
        seed |= 1;
        for index in (1..items.len()).rev() {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            items.swap(index, (seed % (index as u64 + 1)) as usize);
        }
    }

    /// Merges CDC rows per primary key as BigQuery does, rejecting ties.
    fn bigquery_merge(
        rows: Vec<DecodedRow>,
    ) -> Result<BTreeMap<i32, Option<String>>, TestCaseError> {
        let mut latest: BTreeMap<i32, (Vec<u64>, DecodedRow)> = BTreeMap::new();
        for row in rows {
            prop_assert!(
                matches!(row.change_type.as_str(), "UPSERT" | "DELETE"),
                "unknown change type {:?}",
                row.change_type
            );
            let sections = sequence_sections(&row.sequence_number)?;
            match latest.get(&row.id) {
                Some((current, current_row)) => match sections.cmp(current) {
                    Ordering::Greater => {
                        latest.insert(row.id, (sections, row));
                    }
                    Ordering::Equal => {
                        return Err(TestCaseError::fail(format!(
                            "key {} has two rows with sequence number {}: {current_row:?} and \
                             {row:?}",
                            row.id, row.sequence_number
                        )));
                    }
                    Ordering::Less => {}
                },
                None => {
                    latest.insert(row.id, (sections, row));
                }
            }
        }

        Ok(latest
            .into_values()
            .filter(|(_, row)| row.change_type == "UPSERT")
            .map(|(_, row)| (row.id, row.value))
            .collect())
    }

    /// The table BigQuery materializes from shuffled CDC rows equals the
    /// Postgres table after the same snapshot and events, and no two rows
    /// for one key share a sequence number.
    #[test]
    fn merged_cdc_rows_match_source_table() {
        run_property("bigquery_merged_cdc_rows_match_source_table", &scenario(), |scenario| {
            let (model, rows) = apply(scenario);
            let mut decoded = rows.iter().map(decode_row).collect::<Vec<_>>();
            shuffle(&mut decoded, scenario.shuffle_seed);

            prop_assert_eq!(bigquery_merge(decoded)?, model);
            Ok(())
        });
    }

    /// Swapping two keys inside one transaction near the top of the LSN and
    /// ordinal ranges leaves both rows with their swapped values.
    #[test]
    fn key_swap_in_one_transaction_merges_to_swapped_rows() {
        let schema = replicated_schema(IdentityType::PrimaryKey);
        let a = Some("a".to_owned());
        let b = Some("b".to_owned());
        let mut rows = vec![
            bigquery_upsert_row(&schema, row(1, &a), BIGQUERY_COPY_SEQUENCE_NUMBER.to_owned())
                .unwrap(),
            bigquery_upsert_row(&schema, row(2, &b), BIGQUERY_COPY_SEQUENCE_NUMBER.to_owned())
                .unwrap(),
        ];
        let key = |id| Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(id)])));
        let position = |ordinal| EventPosition::new(PgLsn::from(u64::MAX), ordinal);
        for (ordinal, old_id, new_id, value) in
            [(u64::MAX - 2, 1, 3, &a), (u64::MAX - 1, 2, 1, &b), (u64::MAX, 3, 2, &a)]
        {
            rows.extend(
                bigquery_update_rows(&schema, row(new_id, value), key(old_id), position(ordinal))
                    .unwrap(),
            );
        }
        let mut decoded = rows.iter().map(decode_row).collect::<Vec<_>>();
        decoded.reverse();

        assert_eq!(bigquery_merge(decoded).unwrap(), BTreeMap::from([(1, b), (2, a)]));
    }
}

/// Type changes that BigQuery keeps must not change what new values mean.
///
/// ETL does not alter BigQuery column types. An accepted type change keeps
/// the column created for the old source type while later rows are written
/// with the new type's writer descriptor. The compatibility oracle follows
/// the BigQuery Storage Write API protobuf conversion table
/// (<https://cloud.google.com/bigquery/docs/supported-data-types>).
mod type_change_tables {
    use gcp_bigquery_client::storage::{ColumnMode, ColumnType};

    use super::*;
    use crate::bigquery::schema::postgres_to_bigquery_type;

    /// Source types with a dedicated BigQuery mapping, plus representative
    /// string-fallback types.
    const SUPPORTED_TYPES: &[Type] = &[
        Type::BOOL,
        Type::INT2,
        Type::INT4,
        Type::INT8,
        Type::FLOAT4,
        Type::FLOAT8,
        Type::NUMERIC,
        Type::BYTEA,
        Type::DATE,
        Type::TIME,
        Type::TIMETZ,
        Type::TIMESTAMP,
        Type::TIMESTAMPTZ,
        Type::UUID,
        Type::JSON,
        Type::JSONB,
        Type::OID,
        Type::TEXT,
        Type::VARCHAR,
        Type::BOOL_ARRAY,
        Type::INT2_ARRAY,
        Type::INT4_ARRAY,
        Type::INT8_ARRAY,
        Type::FLOAT4_ARRAY,
        Type::FLOAT8_ARRAY,
        Type::NUMERIC_ARRAY,
        Type::BYTEA_ARRAY,
        Type::DATE_ARRAY,
        Type::TIME_ARRAY,
        Type::TIMETZ_ARRAY,
        Type::TIMESTAMP_ARRAY,
        Type::TIMESTAMPTZ_ARRAY,
        Type::UUID_ARRAY,
        Type::JSON_ARRAY,
        Type::JSONB_ARRAY,
        Type::OID_ARRAY,
        Type::TEXT_ARRAY,
        Type::VARCHAR_ARRAY,
    ];

    /// How BigQuery reads a writer field into an existing column.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Reading {
        /// The stored value means what the source value means.
        Same,
        /// BigQuery accepts the field but stores a different value.
        Reinterpreted,
        /// BigQuery rejects the field or every value it can carry, failing
        /// the append.
        Rejected,
    }

    /// What a writer field's value means for the source type behind it.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Meaning {
        /// A protobuf `bool`.
        Boolean,
        /// An integer value.
        Integer,
        /// Microseconds since the Unix epoch.
        EpochMicros,
        /// A floating-point value.
        Float,
        /// Raw bytes.
        Bytes,
        /// A decimal literal.
        DecimalText,
        /// A `YYYY-MM-DD` date literal.
        DateText,
        /// A time-of-day literal.
        TimeText,
        /// A civil date-and-time literal.
        DateTimeText,
        /// A JSON document.
        JsonText,
        /// Any other text.
        OtherText,
    }

    /// Returns the element type of an array type, or the type itself.
    fn element_type(typ: &Type) -> Type {
        match *typ {
            Type::BOOL_ARRAY => Type::BOOL,
            Type::INT2_ARRAY => Type::INT2,
            Type::INT4_ARRAY => Type::INT4,
            Type::INT8_ARRAY => Type::INT8,
            Type::FLOAT4_ARRAY => Type::FLOAT4,
            Type::FLOAT8_ARRAY => Type::FLOAT8,
            Type::NUMERIC_ARRAY => Type::NUMERIC,
            Type::BYTEA_ARRAY => Type::BYTEA,
            Type::DATE_ARRAY => Type::DATE,
            Type::TIME_ARRAY => Type::TIME,
            Type::TIMETZ_ARRAY => Type::TIMETZ,
            Type::TIMESTAMP_ARRAY => Type::TIMESTAMP,
            Type::TIMESTAMPTZ_ARRAY => Type::TIMESTAMPTZ,
            Type::UUID_ARRAY => Type::UUID,
            Type::JSON_ARRAY => Type::JSON,
            Type::JSONB_ARRAY => Type::JSONB,
            Type::OID_ARRAY => Type::OID,
            Type::TEXT_ARRAY => Type::TEXT,
            Type::VARCHAR_ARRAY => Type::VARCHAR,
            _ => typ.clone(),
        }
    }

    /// Returns what a writer field of `column_type` means for `typ`.
    fn meaning(column_type: ColumnType, typ: &Type) -> Meaning {
        let element = element_type(typ);
        match column_type {
            ColumnType::Bool => Meaning::Boolean,
            ColumnType::Int32 | ColumnType::Int64 if element == Type::TIMESTAMPTZ => {
                Meaning::EpochMicros
            }
            ColumnType::Int32 | ColumnType::Int64 => Meaning::Integer,
            ColumnType::Float | ColumnType::Double => Meaning::Float,
            ColumnType::Bytes => Meaning::Bytes,
            ColumnType::String => match element {
                Type::NUMERIC => Meaning::DecimalText,
                Type::DATE => Meaning::DateText,
                Type::TIME => Meaning::TimeText,
                Type::TIMESTAMP => Meaning::DateTimeText,
                Type::JSON | Type::JSONB => Meaning::JsonText,
                _ => Meaning::OtherText,
            },
            other => panic!("the descriptor never uses {other:?}"),
        }
    }

    /// Reads one writer element into one BigQuery column element type,
    /// following the documented protobuf conversion table.
    ///
    /// Text that is not a literal of the column type is `Rejected`, because
    /// the new source type allows values BigQuery cannot parse.
    fn bigquery_reading(column: &str, column_type: ColumnType, meaning: Meaning) -> Reading {
        use ColumnType::{Bool, Bytes, Double, Float, Int32, Int64, String};
        use Meaning::*;

        match (column, column_type, meaning) {
            ("bool", Bool, _) => Reading::Same,
            // BOOL accepts integers and stores whether they are nonzero.
            ("bool", Int32 | Int64, _) => Reading::Reinterpreted,
            ("int64", Int32 | Int64, Integer) => Reading::Same,
            ("int64", Int32 | Int64, EpochMicros) => Reading::Reinterpreted,
            ("float64", Float | Double, _) => Reading::Same,
            ("bignumeric", Int32 | Int64, Integer) => Reading::Same,
            ("bignumeric", Int32 | Int64, EpochMicros) => Reading::Reinterpreted,
            ("bignumeric", Float | Double, _) => Reading::Same,
            ("bignumeric", String, DecimalText) => Reading::Same,
            // Bytes are read as a `BigDecimalByteStringEncoder` value.
            ("bignumeric", Bytes, _) => Reading::Reinterpreted,
            // Integers are read as days since the Unix epoch.
            ("date", Int32 | Int64, _) => Reading::Reinterpreted,
            ("date", String, DateText) => Reading::Same,
            // `int64` is read as a `CivilTimeEncoder` packed value.
            ("datetime" | "time", Int64, _) => Reading::Reinterpreted,
            // A DATETIME literal may omit the time, meaning midnight.
            ("datetime", String, DateTimeText | DateText) => Reading::Same,
            ("time", String, TimeText) => Reading::Same,
            ("timestamp", Int32 | Int64, EpochMicros) => Reading::Same,
            // Integers are read as microseconds since the Unix epoch.
            ("timestamp", Int32 | Int64, Integer) => Reading::Reinterpreted,
            ("json", String, JsonText) => Reading::Same,
            ("bytes", Bytes, _) => Reading::Same,
            // Strings are stored as their UTF-8 bytes, not decoded.
            ("bytes", String, _) => Reading::Reinterpreted,
            ("string", String, _) => Reading::Same,
            _ => Reading::Rejected,
        }
    }

    /// Builds a keyed two-column schema whose second column has `typ`.
    fn schema_with(typ: &Type) -> ReplicatedTableSchema {
        ReplicatedTableSchema::all(Arc::new(TableSchema::new(
            TableId::new(1),
            TableName::new("public".to_owned(), "events".to_owned()),
            vec![
                ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
                ColumnSchema::new("value".to_owned(), typ.clone(), -1, 2, true),
            ],
        )))
    }

    /// Returns how BigQuery reads rows written for `after` into the column
    /// created for `before`.
    fn reading_after_change(before: &Type, after: &Type) -> Reading {
        let column = postgres_to_bigquery_type(before);
        let field =
            &column_schemas_to_table_descriptor(&schema_with(after), true).field_descriptors[1];
        let repeated = matches!(field.mode, ColumnMode::Repeated);
        let column_element = match column.strip_prefix("array<") {
            Some(element) if repeated => element.trim_end_matches('>'),
            None if !repeated => column.as_str(),
            // A scalar column cannot take a repeated field, and the reverse.
            _ => return Reading::Rejected,
        };

        bigquery_reading(column_element, field.typ, meaning(field.typ, after))
    }

    /// Returns whether the streaming schema-change path accepts the change
    /// without rejecting it before DDL.
    fn change_is_accepted(before: &Type, after: &Type) -> bool {
        let current = schema_with(before);
        let new = schema_with(after);
        validate_bigquery_table_capabilities(&new).is_ok()
            && ensure_bigquery_primary_key_unchanged(&current, &new).is_ok()
            && current
                .plan_schema_change(&new, BIGQUERY_COLUMN_NAME_MAPPING)
                .is_ok_and(|plan| validate_bigquery_schema_plan(&new, &plan).is_ok())
    }

    /// Returns every accepted type change BigQuery reads as `reading`.
    fn accepted_changes_read_as(reading: Reading) -> Vec<String> {
        SUPPORTED_TYPES
            .iter()
            .flat_map(|before| SUPPORTED_TYPES.iter().map(move |after| (before, after)))
            .filter(|(before, after)| before != after)
            .filter(|(before, after)| {
                change_is_accepted(before, after) && reading_after_change(before, after) == reading
            })
            .map(|(before, after)| {
                format!("{before} -> {after} ({})", postgres_to_bigquery_type(before))
            })
            .collect()
    }

    /// Every supported type is written with a protobuf type its own
    /// BigQuery column reads without changing the value, so the descriptor
    /// and DDL mappings cannot drift apart.
    #[test]
    fn every_type_is_written_with_a_wire_type_its_column_reads_unchanged() {
        for typ in SUPPORTED_TYPES {
            assert_eq!(reading_after_change(typ, typ), Reading::Same, "{typ}");
        }
    }

    /// Common widening migrations stay accepted and keep their meaning.
    #[test]
    fn widening_type_changes_keep_wire_meaning() {
        for (before, after) in [
            (Type::INT2, Type::INT4),
            (Type::INT2, Type::INT8),
            (Type::INT4, Type::INT8),
            (Type::FLOAT4, Type::FLOAT8),
            (Type::VARCHAR, Type::TEXT),
            (Type::UUID, Type::TEXT),
            (Type::TIMETZ, Type::TEXT),
            (Type::JSON, Type::JSONB),
            (Type::INT4_ARRAY, Type::INT8_ARRAY),
            (Type::VARCHAR_ARRAY, Type::TEXT_ARRAY),
        ] {
            assert!(change_is_accepted(&before, &after), "{before} -> {after}");
            assert_eq!(reading_after_change(&before, &after), Reading::Same, "{before} -> {after}");
        }
    }

    /// Keeping the BigQuery DATETIME column after `timestamp ->
    /// timestamptz` would send epoch microseconds as `int64`, which
    /// BigQuery decodes as a packed civil time instead of an
    /// instant.
    #[test]
    fn timestamp_to_timestamptz_change_is_rejected_before_ddl() {
        assert_eq!(
            reading_after_change(&Type::TIMESTAMP, &Type::TIMESTAMPTZ),
            Reading::Reinterpreted
        );
        assert!(!change_is_accepted(&Type::TIMESTAMP, &Type::TIMESTAMPTZ));
    }

    /// No accepted type change may make BigQuery store a different value
    /// without an error.
    #[test]
    fn type_changes_bigquery_would_reinterpret_are_rejected_before_ddl() {
        let changes = accepted_changes_read_as(Reading::Reinterpreted);
        assert!(changes.is_empty(), "accepted reinterpreting changes:\n{}", changes.join("\n"));
    }

    /// No accepted type change may make every later append fail.
    #[test]
    fn type_changes_bigquery_cannot_read_are_rejected_before_ddl() {
        let changes = accepted_changes_read_as(Reading::Rejected);
        assert!(changes.is_empty(), "accepted unreadable changes:\n{}", changes.join("\n"));
    }
}
