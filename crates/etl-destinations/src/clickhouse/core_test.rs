use etl::{
    data::{ArrayCell, PartialTableRow},
    event::{
        BeginEvent, CommitEvent, DeleteEvent, InsertEvent, RelationEvent, TruncateEvent,
        UpdateEvent,
    },
    schema::{
        ColumnSchema, IdentityMask, PgLsn, ReplicationMask, SnapshotId, TableName, TableSchema,
    },
};

use super::*;
use crate::clickhouse::{
    encoding::{ColumnEncoding, encode_cell, encode_row},
    schema::{
        CDC_LSN_COLUMN_NAME, CDC_OPERATION_COLUMN_NAME, CDC_TX_ORDINAL_COLUMN_NAME,
        ETL_DELETED_COLUMN_NAME, ETL_VERSION_COLUMN_NAME, clickhouse_column_type,
    },
};

/// Creates a synthetic composite snapshot ID for tests.
fn test_snapshot_id(commit_lsn: u64, message_lsn: u64) -> SnapshotId {
    SnapshotId::new(PgLsn::from(commit_lsn), PgLsn::from(message_lsn))
}

fn clickhouse_column(name: &str, type_name: &str) -> ClickHouseTableColumn {
    ClickHouseTableColumn { name: name.to_owned(), type_name: type_name.to_owned() }
}

/// Builds a minimal replicated schema for `table_id`; only the id matters.
fn schema_for_table(table_id: u32) -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(table_id),
        TableName::new("public".to_owned(), format!("table_{table_id}")),
        vec![ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1)],
    ));
    ReplicatedTableSchema::all(table_schema)
}

/// Every event kind that writes a table contributes that table to the
/// fence set, including each table of a multi-table truncate, while
/// transaction markers contribute nothing. The events name tables out of
/// order; the result is ascending regardless.
#[test]
fn batch_table_ids_cover_every_written_table() {
    let lsn = PgLsn::from(100);
    let events = vec![
        Event::Begin(BeginEvent { commit_lsn: lsn, tx_ordinal: 0, timestamp: 0, xid: 1 }),
        Event::Insert(InsertEvent {
            commit_lsn: lsn,
            tx_ordinal: 1,
            replicated_table_schema: schema_for_table(4),
            table_row: TableRow::new(vec![Cell::I32(1)]),
        }),
        Event::Update(UpdateEvent {
            commit_lsn: lsn,
            tx_ordinal: 2,
            replicated_table_schema: schema_for_table(2),
            updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![Cell::I32(1)])),
            old_table_row: None,
        }),
        Event::Delete(DeleteEvent {
            commit_lsn: lsn,
            tx_ordinal: 3,
            replicated_table_schema: schema_for_table(6),
            old_table_row: None,
        }),
        Event::Relation(RelationEvent { replicated_table_schema: schema_for_table(1) }),
        Event::Truncate(TruncateEvent {
            commit_lsn: lsn,
            tx_ordinal: 4,
            options: 0,
            truncated_tables: vec![schema_for_table(5), schema_for_table(3), schema_for_table(4)],
        }),
        Event::Commit(CommitEvent {
            commit_lsn: lsn,
            tx_ordinal: 5,
            flags: 0,
            end_lsn: lsn,
            timestamp: 0,
        }),
    ];

    let table_ids: Vec<TableId> = batch_table_ids(&events).into_iter().collect();

    assert_eq!(table_ids, (1..=6).map(TableId::new).collect::<Vec<_>>());
}

/// Batches with no table writes hold no fences.
#[test]
fn batch_table_ids_of_marker_only_batch_are_empty() {
    let lsn = PgLsn::from(100);
    let events = vec![
        Event::Begin(BeginEvent { commit_lsn: lsn, tx_ordinal: 0, timestamp: 0, xid: 1 }),
        Event::Commit(CommitEvent {
            commit_lsn: lsn,
            tx_ordinal: 1,
            flags: 0,
            end_lsn: lsn,
            timestamp: 0,
        }),
    ];

    assert!(batch_table_ids(&events).is_empty());
    assert!(batch_table_ids(&[]).is_empty());
}

/// Builds one insert event for `schema`; only the table matters.
fn insert_for(schema: &ReplicatedTableSchema) -> Event {
    Event::Insert(InsertEvent {
        commit_lsn: PgLsn::from(100),
        tx_ordinal: 0,
        replicated_table_schema: schema.clone(),
        table_row: TableRow::new(vec![Cell::I32(1)]),
    })
}

/// Two dispatches that share tables acquire their fences in the same
/// order, so neither can hold one fence while waiting for the other's.
///
/// This test is here to catch future deadlocks. The fences stay
/// deadlock-free only because every batch locks them in the same order.
/// The only thing enforcing that order is the `BTreeSet` in
/// [`batch_table_ids`]. Swapping it for an unsorted collection would
/// compile without complaint.
///
/// The scenario is the classic two-lock deadlock. One batch names the
/// tables left then right, the other right then left. Each takes its
/// first fence and then waits for its second, which the other holds. With
/// acquisition in event order the two would wait on each other forever.
///
/// The paused clock makes that deadlock observable at once. When every
/// task is blocked on a fence, the runtime has nothing to run and jumps
/// straight to the timeout. On the success path the timeout never fires.
///
/// We checked that this test can catch such a deadlock by introducing
/// one on purpose (locking fences in event order instead of sorted
/// order) and observing the test fail within a fraction of a second.
/// Reversing the sorted order still passes, because that is still one
/// shared order. The test cares that the order is shared, not which
/// direction it runs.
#[tokio::test(start_paused = true)]
async fn fences_of_overlapping_batches_do_not_deadlock() {
    let fences = Arc::new(EventBatchFences::new());
    let left = schema_for_table(1);
    let right = schema_for_table(2);

    // Two earlier batches hold one fence each, so both dispatches below
    // have to wait. The release order below controls how they wake.
    let left_held = fences.acquire(&[insert_for(&left)]).await;
    let right_held = fences.acquire(&[insert_for(&right)]).await;

    let forward = tokio::spawn({
        let fences = Arc::clone(&fences);
        let events = vec![insert_for(&left), insert_for(&right)];
        async move { fences.acquire(&events).await }
    });
    let backward = tokio::spawn({
        let fences = Arc::clone(&fences);
        let events = vec![insert_for(&right), insert_for(&left)];
        async move { fences.acquire(&events).await }
    });
    // Let both dispatches reach their first wait before anything is
    // released.
    tokio::task::yield_now().await;

    // Release right first. With event-ordered acquisition, the backward
    // dispatch would take right and then wait for left. Releasing left
    // would then hand it to the forward dispatch, which would wait for
    // right. Neither could finish.
    drop(right_held);
    tokio::task::yield_now().await;
    drop(left_held);

    let both = async {
        forward.await.unwrap();
        backward.await.unwrap();
    };
    // The timeout only bounds the failure path; see the test doc.
    tokio::time::timeout(Duration::from_secs(1), both).await.expect("fence acquisition deadlocked");
}

/// Only a physical addition with a supported historical value can retain
/// source NOT NULL; publication reveals do not populate existing rows.
#[test]
fn column_additions_preserve_missing_value_and_nullability() {
    for (reason, missing, expected_default, expected_type) in [
        (ColumnPresenceChangeReason::TableSchema, Some("1"), Some("1"), "Int32"),
        (ColumnPresenceChangeReason::TableSchema, None, Some("2"), "Int32"),
        (ColumnPresenceChangeReason::ReplicationMask, Some("1"), None, "Nullable(Int32)"),
    ] {
        // GIVEN: a NOT NULL source column with a future default and
        // optional add-time value.
        let source = ColumnSchema::new("score".to_owned(), Type::INT4, -1, 1, false)
            .with_default_expression("2".to_owned())
            .with_missing_value_expression(missing.map(ToOwned::to_owned));

        // WHEN: ClickHouse plans the column addition for the given change
        // reason.
        let (column, force_nullable) = clickhouse_add_column_definition(&source, reason);

        // THEN: only physical additions keep the initial default and NOT
        // NULL type.
        assert_eq!(column.default_expression.as_deref(), expected_default);
        assert_eq!(clickhouse_column_type(&column, force_nullable), expected_type);
    }
}

/// Historical defaults must pass the source modifier guard before an
/// added column can retain NOT NULL, independently of its future default.
#[test]
fn column_addition_checks_historical_default_with_type_modifier() {
    for (missing, force_nullable) in [("'abc'::text", false), ("'abcd'::text", true)] {
        // GIVEN: a NOT NULL varchar(3) column with an in-bounds or
        // overflowing add-time value.
        let source = ColumnSchema::new("code".to_owned(), Type::VARCHAR, 7, 1, false)
            .with_default_expression("'future'::text".to_owned())
            .with_missing_value_expression(Some(missing.to_owned()));

        // WHEN: ClickHouse plans the physical column addition.
        let (column, actual_force_nullable) =
            clickhouse_add_column_definition(&source, ColumnPresenceChangeReason::TableSchema);

        // THEN: the column stays NOT NULL only when the add-time value fits
        // varchar(3).
        assert_eq!(column.default_expression.as_deref(), Some(missing));
        assert_eq!(actual_force_nullable, force_nullable);
    }
}

/// A publication-added array has no historical values, so it is added
/// without the source default and old rows read as empty arrays.
#[test]
fn replication_mask_array_addition_is_a_non_nullable_array_without_default() {
    let source_column = ColumnSchema::new("scores".to_owned(), Type::INT4_ARRAY, -1, 1, false)
        .with_default_expression("'{1}'::integer[]".to_owned());

    let (destination_column, force_nullable) = clickhouse_add_column_definition(
        &source_column,
        ColumnPresenceChangeReason::ReplicationMask,
    );

    assert_eq!(destination_column.default_expression, None);
    assert_eq!(
        clickhouse_column_type(&destination_column, force_nullable),
        "Array(Nullable(Int32))"
    );
}

#[test]
fn rename_guard_rejects_moving_nested_subcolumns_between_parents() {
    let before = ColumnSchema::new("old.value".to_owned(), Type::TEXT, -1, 1, true);
    let after = ColumnSchema::new("new.value".to_owned(), Type::TEXT, -1, 1, true);
    let change = ColumnMetadataChange::between(&before, &after).unwrap();
    let plan = SchemaDiff::new(Vec::new(), Vec::new(), vec![change])
        .plan_for_column_names(
            vec!["old.value".to_owned()],
            vec!["new.value".to_owned()],
            CLICKHOUSE_COLUMN_NAME_MAPPING,
        )
        .unwrap();

    let error = ensure_clickhouse_renames_are_supported("events", &plan).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
}

#[test]
fn rename_guard_accepts_nested_subcolumns_under_the_same_parent() {
    let before = ColumnSchema::new("payload.old".to_owned(), Type::TEXT, -1, 1, true);
    let after = ColumnSchema::new("payload.new".to_owned(), Type::TEXT, -1, 1, true);
    let change = ColumnMetadataChange::between(&before, &after).unwrap();
    let plan = SchemaDiff::new(Vec::new(), Vec::new(), vec![change])
        .plan_for_column_names(
            vec!["payload.old".to_owned()],
            vec!["payload.new".to_owned()],
            CLICKHOUSE_COLUMN_NAME_MAPPING,
        )
        .unwrap();

    ensure_clickhouse_renames_are_supported("events", &plan).unwrap();
}

#[test]
fn clickhouse_engine_matches_accepts_cloud_shared_variants() {
    // Cloud `Shared` variants are equivalent to their plain configured
    // forms.
    assert!(clickhouse_engine_matches("SharedReplacingMergeTree", "ReplacingMergeTree"));
    assert!(clickhouse_engine_matches("SharedMergeTree", "MergeTree"));
    assert!(clickhouse_engine_matches("ReplacingMergeTree", "ReplacingMergeTree"));

    // Genuine engine mismatches still fail.
    assert!(!clickhouse_engine_matches("SharedReplacingMergeTree", "MergeTree"));
    assert!(!clickhouse_engine_matches("MergeTree", "ReplacingMergeTree"));
}

#[test]
fn initial_creation_recovery_rejects_a_different_schema_target() {
    let arriving_schema = replicated_schema(IdentityType::PrimaryKey);
    let metadata = DestinationTableMetadata::new_creating(
        "public_users".to_owned(),
        test_snapshot_id(1_u64, 1_u64),
        arriving_schema.replication_mask().clone(),
    );

    let error = ensure_destination_schema_matches_metadata(
        "ClickHouse",
        arriving_schema.id(),
        &metadata,
        &arriving_schema,
    )
    .unwrap_err();

    assert_eq!(error.kind(), ErrorKind::DestinationSchemaRewind);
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

/// Builds a schema with the requested primary-key type and identity.
fn replicated_schema_with_primary_key_type(
    primary_key_type: Type,
    identity_type: IdentityType,
) -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), primary_key_type, -1, 1, false).with_primary_key(1),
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

/// Builds a primary-key identity schema with two key columns whose physical
/// order differs from primary-key ordinal order.
fn replicated_composite_primary_key_schema() -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(2),
            ColumnSchema::new("tenant_id".to_owned(), Type::INT4, -1, 2, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 3, true),
        ],
    ));
    let replication_mask = ReplicationMask::all(&table_schema);
    let identity_mask = IdentityMask::from_bytes(vec![1, 1, 0]);

    ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask)
}

/// Builds a schema with one PK column and a two-column alternative
/// identity.
fn replicated_schema_with_composite_alternative_identity() -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("tenant_id".to_owned(), Type::INT4, -1, 2, false),
            ColumnSchema::new("external_id".to_owned(), Type::TEXT, -1, 3, false),
        ],
    ));
    let replication_mask = ReplicationMask::all(&table_schema);
    let identity_mask = IdentityMask::from_bytes(vec![0, 1, 1]);

    ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask)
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
    let replication_mask = ReplicationMask::from_bytes(vec![0, 1, 1]);
    let identity_mask = IdentityMask::from_bytes(vec![0, 1, 0]);

    ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask)
}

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

#[test]
fn clickhouse_rows_for_update_emits_old_key_tombstone_when_primary_key_changes() {
    // GIVEN: An update changes the primary key from one to two.
    let update_row = TableRow::new(vec![Cell::I32(2), Cell::String("updated".to_owned())]);

    // WHEN: Destination rows are prepared from the old key image.
    let rows = clickhouse_rows_for_update(
        &replicated_schema(IdentityType::PrimaryKey),
        UpdatedTableRow::Full(update_row.clone()),
        Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(1)]))),
    )
    .unwrap();

    // THEN: The old key is tombstoned and the new row is preserved.
    assert_eq!(
        rows.destination_old_key_tombstone,
        Some(TableRow::new(vec![Cell::I32(1), Cell::Null]))
    );
    assert_eq!(rows.destination_updated_row, update_row);
}

#[test]
fn clickhouse_rows_for_update_projects_composite_old_key_in_schema_order() {
    // GIVEN: Composite key ordinals differ from schema column order.
    let update_row =
        TableRow::new(vec![Cell::I32(2), Cell::I32(10), Cell::String("updated".to_owned())]);

    // WHEN: An update changes one column of the composite key.
    let rows = clickhouse_rows_for_update(
        &replicated_composite_primary_key_schema(),
        UpdatedTableRow::Full(update_row.clone()),
        Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(1), Cell::I32(10)]))),
    )
    .unwrap();

    // THEN: The tombstone uses schema order and the new row is intact.
    assert_eq!(
        rows.destination_old_key_tombstone,
        Some(TableRow::new(vec![Cell::I32(1), Cell::I32(10), Cell::Null]))
    );
    assert_eq!(rows.destination_updated_row, update_row);
}

#[test]
fn clickhouse_rows_for_update_skips_tombstone_when_primary_key_is_unchanged() {
    // GIVEN: A full-identity update changes only a non-key column.
    let update_row = TableRow::new(vec![Cell::I32(1), Cell::String("updated".to_owned())]);

    // WHEN: Destination rows are prepared from the full old row.
    let rows = clickhouse_rows_for_update(
        &replicated_schema(IdentityType::Full),
        UpdatedTableRow::Full(update_row.clone()),
        Some(OldTableRow::Full(TableRow::new(vec![
            Cell::I32(1),
            Cell::String("before".to_owned()),
        ]))),
    )
    .unwrap();

    // THEN: No tombstone is emitted and the updated row is preserved.
    assert_eq!(rows.destination_old_key_tombstone, None);
    assert_eq!(rows.destination_updated_row, update_row);
}

#[test]
fn clickhouse_rows_for_update_accepts_primary_key_identity_without_old_row() {
    // GIVEN: A primary-key identity update supplies a complete new row.
    let update_row = TableRow::new(vec![Cell::I32(1), Cell::String("updated".to_owned())]);

    // WHEN: Destination rows are prepared without an old row image.
    let rows = clickhouse_rows_for_update(
        &replicated_schema(IdentityType::PrimaryKey),
        UpdatedTableRow::Full(update_row.clone()),
        None,
    )
    .unwrap();

    // THEN: The update is accepted without a tombstone.
    assert_eq!(rows.destination_old_key_tombstone, None);
    assert_eq!(rows.destination_updated_row, update_row);
}

#[test]
fn clickhouse_rows_for_update_uses_postgres_nan_equality_for_primary_keys() {
    // GIVEN: Scalar and array primary keys contain NaN values.
    let cases = [
        (Type::FLOAT4, Cell::F32(f32::NAN)),
        (Type::FLOAT8, Cell::F64(f64::NAN)),
        (Type::FLOAT4_ARRAY, Cell::Array(ArrayCell::F32(vec![Some(f32::NAN), None]))),
        (Type::FLOAT8_ARRAY, Cell::Array(ArrayCell::F64(vec![Some(f64::NAN), None]))),
    ];

    // WHEN: A non-key column changes but the NaN key is unchanged.
    for (primary_key_type, primary_key_value) in cases {
        let rows = clickhouse_rows_for_update(
            &replicated_schema_with_primary_key_type(primary_key_type, IdentityType::Full),
            UpdatedTableRow::Full(TableRow::new(vec![
                primary_key_value.clone(),
                Cell::String("updated".to_owned()),
            ])),
            Some(OldTableRow::Full(TableRow::new(vec![
                primary_key_value,
                Cell::String("before".to_owned()),
            ]))),
        )
        .unwrap();

        // THEN: PostgreSQL NaN equality prevents a spurious tombstone.
        assert!(rows.destination_old_key_tombstone.is_none());
    }

    // WHEN: A non-NaN element changes in an array primary key.
    let rows = clickhouse_rows_for_update(
        &replicated_schema_with_primary_key_type(Type::FLOAT8_ARRAY, IdentityType::Full),
        UpdatedTableRow::Full(TableRow::new(vec![
            Cell::Array(ArrayCell::F64(vec![Some(f64::NAN), Some(2.0)])),
            Cell::String("updated".to_owned()),
        ])),
        Some(OldTableRow::Full(TableRow::new(vec![
            Cell::Array(ArrayCell::F64(vec![Some(f64::NAN), Some(1.0)])),
            Cell::String("before".to_owned()),
        ]))),
    )
    .unwrap();

    // THEN: The actual key change still produces a tombstone.
    assert!(rows.destination_old_key_tombstone.is_some());
}

#[test]
fn clickhouse_rows_for_update_uses_postgres_nan_equality_for_key_image() {
    // GIVEN: The old key image and new row both have a NaN primary key.

    // WHEN: Rows are prepared using primary-key replica identity.
    let rows = clickhouse_rows_for_update(
        &replicated_schema_with_primary_key_type(Type::FLOAT8, IdentityType::PrimaryKey),
        UpdatedTableRow::Full(TableRow::new(vec![
            Cell::F64(f64::NAN),
            Cell::String("updated".to_owned()),
        ])),
        Some(OldTableRow::Key(TableRow::new(vec![Cell::F64(f64::NAN)]))),
    )
    .unwrap();

    // THEN: PostgreSQL NaN equality prevents a spurious tombstone.
    assert!(rows.destination_old_key_tombstone.is_none());
}

#[test]
fn clickhouse_rows_for_update_accepts_alternative_identity_with_full_old_row() {
    // GIVEN: An alternative-identity update changes the primary key.
    let old_row = TableRow::new(vec![Cell::I32(1), Cell::String("before".to_owned())]);
    let update_row = TableRow::new(vec![Cell::I32(2), Cell::String("updated".to_owned())]);

    // WHEN: Destination rows are prepared from the full old row.
    let rows = clickhouse_rows_for_update(
        &replicated_schema(IdentityType::AlternativeKey),
        UpdatedTableRow::Full(update_row.clone()),
        Some(OldTableRow::Full(old_row.clone())),
    )
    .unwrap();

    // THEN: The old row is tombstoned and the new row is preserved.
    assert_eq!(rows.destination_old_key_tombstone, Some(old_row));
    assert_eq!(rows.destination_updated_row, update_row);
}

#[test]
fn clickhouse_rows_for_update_rejects_alternative_identity_key_image() {
    // GIVEN: An update supplies only an alternative-identity key image.

    // WHEN: Destination rows are prepared from that key image.
    let error = clickhouse_rows_for_update(
        &replicated_schema(IdentityType::AlternativeKey),
        UpdatedTableRow::Full(TableRow::new(vec![
            Cell::I32(2),
            Cell::String("updated".to_owned()),
        ])),
        Some(OldTableRow::Key(TableRow::new(vec![Cell::String("before".to_owned())]))),
    )
    .unwrap_err();

    // THEN: The unsafe replica identity is rejected.
    assert_eq!(error.kind(), ErrorKind::SourceReplicaIdentityError);
}

#[test]
fn clickhouse_rows_for_update_rejects_composite_alternative_identity_key_image() {
    // GIVEN: A composite alternative identity omits the primary key.

    // WHEN: Rows are prepared from the two-column key image.
    let error = clickhouse_rows_for_update(
        &replicated_schema_with_composite_alternative_identity(),
        UpdatedTableRow::Full(TableRow::new(vec![
            Cell::I32(2),
            Cell::I32(10),
            Cell::String("after".to_owned()),
        ])),
        Some(OldTableRow::Key(TableRow::new(vec![
            Cell::I32(10),
            Cell::String("before".to_owned()),
        ]))),
    )
    .unwrap_err();

    // THEN: The unsafe replica identity is rejected.
    assert_eq!(error.kind(), ErrorKind::SourceReplicaIdentityError);
}

#[test]
fn clickhouse_rows_for_update_rejects_alternative_identity_without_old_row() {
    // GIVEN: An alternative-identity update has no old row image.

    // WHEN: Destination rows are prepared from the new row alone.
    let error = clickhouse_rows_for_update(
        &replicated_schema(IdentityType::AlternativeKey),
        UpdatedTableRow::Full(TableRow::new(vec![
            Cell::I32(2),
            Cell::String("updated".to_owned()),
        ])),
        None,
    )
    .unwrap_err();

    // THEN: The unsafe replica identity is rejected.
    assert_eq!(error.kind(), ErrorKind::SourceReplicaIdentityError);
}

#[test]
fn clickhouse_rows_for_update_rejects_malformed_new_row_width_without_old_row() {
    // GIVEN: A primary-key update has an undersized complete new row.

    // WHEN: Destination rows are prepared without an old row image.
    let error = clickhouse_rows_for_update(
        &replicated_schema(IdentityType::PrimaryKey),
        UpdatedTableRow::Full(TableRow::new(vec![Cell::I32(1)])),
        None,
    )
    .unwrap_err();

    // THEN: The malformed row width is rejected as invalid state.
    assert_eq!(error.kind(), ErrorKind::InvalidState);
}

#[test]
fn clickhouse_rows_for_update_rejects_malformed_full_old_row_width() {
    // GIVEN: A full-identity update has an undersized old row.

    // WHEN: Rows are prepared with a correctly sized new row.
    let error = clickhouse_rows_for_update(
        &replicated_schema(IdentityType::Full),
        UpdatedTableRow::Full(TableRow::new(vec![
            Cell::I32(1),
            Cell::String("updated".to_owned()),
        ])),
        Some(OldTableRow::Full(TableRow::new(vec![Cell::I32(1)]))),
    )
    .unwrap_err();

    // THEN: The malformed old row width is rejected as invalid state.
    assert_eq!(error.kind(), ErrorKind::InvalidState);
}

#[test]
fn clickhouse_rows_for_update_rejects_partial_rows_before_identity_checks() {
    // GIVEN: An alternative-identity update contains a partial new row.
    let partial_row = PartialTableRow::new(2, TableRow::new(vec![Cell::I32(1)]), vec![1]);

    // WHEN: Destination rows are prepared without an old row image.
    let error = clickhouse_rows_for_update(
        &replicated_schema(IdentityType::AlternativeKey),
        UpdatedTableRow::Partial(partial_row),
        None,
    )
    .unwrap_err();

    // THEN: The partial-row error precedes replica identity validation.
    assert_eq!(error.kind(), ErrorKind::SourceReplicaIdentityError);
    assert!(error.to_string().contains("partial update row"));
    // AND: It tells the user the statement that fixes the source table.
    assert!(error.to_string().contains("`alter table public.users replica identity full;`"));
}

/// A full update row carrying a NULL array encodes as an empty array.
#[test]
fn clickhouse_full_update_row_encodes_null_array_as_empty_array() {
    // GIVEN: The replicated schema contains a nullable array column.
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![ColumnSchema::new("tags".to_owned(), Type::TEXT_ARRAY, -1, 1, true)],
    ));
    let schema = ReplicatedTableSchema::all(table_schema);

    // WHEN: A complete update row containing a null array is encoded.
    let row =
        clickhouse_full_update_row(&schema, UpdatedTableRow::Full(TableRow::new(vec![Cell::Null])))
            .unwrap();
    let mut buf = Vec::new();
    encode_cell(&row.values()[0], ColumnEncoding::Array, &mut String::new(), &mut buf).unwrap();

    // THEN: RowBinary carries a zero-length array.
    assert_eq!(buf, [0x00]);
}

#[test]
fn clickhouse_delete_old_row_rejects_missing_old_rows() {
    let err =
        clickhouse_delete_old_row(&replicated_schema(IdentityType::PrimaryKey), None).unwrap_err();

    assert_eq!(err.kind(), ErrorKind::SourceReplicaIdentityError);
}

#[test]
fn expand_key_row_rejects_short_primary_key_payload() {
    // GIVEN: An empty key payload must identify a single-column key.

    // WHEN: The key image is expanded to a complete row.
    let err = expand_key_row(TableRow::new(vec![]), &replicated_schema(IdentityType::PrimaryKey))
        .unwrap_err();

    // THEN: The missing key value is rejected as invalid state.
    assert_eq!(err.kind(), ErrorKind::InvalidState);
    assert!(err.to_string().contains("Expected 1 key values"));
}

#[test]
fn expand_key_row_rejects_composite_alternative_identity() {
    // GIVEN: The key image contains a composite alternative identity.

    // WHEN: The key image is expanded to a complete row.
    let err = expand_key_row(
        TableRow::new(vec![Cell::I32(10), Cell::String("before".to_owned())]),
        &replicated_schema_with_composite_alternative_identity(),
    )
    .unwrap_err();

    // THEN: The unsafe replica identity is rejected.
    assert_eq!(err.kind(), ErrorKind::SourceReplicaIdentityError);
}

#[test]
fn validate_clickhouse_table_shape_allows_other_engine_metadata_columns() {
    // GIVEN: Source columns use MergeTree metadata names.

    // WHEN: The schema is validated for ReplacingMergeTree.

    // THEN: The other engine's metadata names are accepted.
    for column_name in [CDC_OPERATION_COLUMN_NAME, CDC_LSN_COLUMN_NAME, CDC_TX_ORDINAL_COLUMN_NAME]
    {
        validate_clickhouse_table_shape(
            &replicated_schema_with_column_name(column_name),
            ClickHouseEngine::ReplacingMergeTree,
        )
        .unwrap();
    }

    // GIVEN: Source columns use ReplacingMergeTree metadata names.

    // WHEN: The schema is validated for MergeTree.

    // THEN: The other engine's metadata names are accepted.
    for column_name in [ETL_VERSION_COLUMN_NAME, ETL_DELETED_COLUMN_NAME] {
        validate_clickhouse_table_shape(
            &replicated_schema_with_column_name(column_name),
            ClickHouseEngine::MergeTree,
        )
        .unwrap();
    }
}

#[test]
fn validate_clickhouse_table_shape_accepts_alternative_identity() {
    validate_clickhouse_table_shape(
        &replicated_schema(IdentityType::AlternativeKey),
        ClickHouseEngine::MergeTree,
    )
    .unwrap();
}

#[test]
fn validate_clickhouse_table_shape_rejects_partial_primary_key() {
    let err = validate_clickhouse_table_shape(
        &replicated_schema_with_partial_primary_key(),
        ClickHouseEngine::MergeTree,
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::SourceSchemaError);
    assert!(err.to_string().contains("tenant_id"));
}

#[test]
fn validate_clickhouse_table_shape_accepts_nullable_arrays() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![ColumnSchema::new("tags".to_owned(), Type::TEXT_ARRAY, -1, 1, true)],
    ));
    let replicated_table_schema = ReplicatedTableSchema::all(table_schema);

    validate_clickhouse_table_shape(&replicated_table_schema, ClickHouseEngine::MergeTree).unwrap();
}

#[test]
fn validate_clickhouse_table_shape_rejects_pkless_schema_under_replacing_merge_tree() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(2),
        TableName::new("public".to_owned(), "events".to_owned()),
        vec![ColumnSchema::new("value".to_owned(), Type::TEXT, -1, 1, true)],
    ));
    let replication_mask = ReplicationMask::all(&table_schema);
    let identity_mask = IdentityMask::from_bytes(vec![1]);
    let schema = ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask);

    let err =
        validate_clickhouse_table_shape(&schema, ClickHouseEngine::ReplacingMergeTree).unwrap_err();

    assert_eq!(err.kind(), ErrorKind::SourceSchemaError);
}

#[test]
fn validate_clickhouse_table_shape_rejects_deferrable_primary_key() {
    // GIVEN: A keyed table whose primary key is DEFERRABLE. PostgreSQL
    // cannot use a deferrable key as the replica identity, so the table
    // publishes updates and deletes with FULL identity.
    let table_schema = Arc::new(
        TableSchema::new(
            TableId::new(3),
            TableName::new("public".to_owned(), "positions".to_owned()),
            vec![
                ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
                ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
            ],
        )
        .with_primary_key_deferrable(true),
    );
    let replication_mask = ReplicationMask::all(&table_schema);
    let identity_mask = IdentityMask::from_bytes(vec![1, 1]);
    let schema = ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask);

    for engine in [ClickHouseEngine::MergeTree, ClickHouseEngine::ReplacingMergeTree] {
        // WHEN: Either engine validates the table.
        let err = validate_clickhouse_table_shape(&schema, engine).unwrap_err();

        // THEN: The deferrable-key check rejects it.
        assert_eq!(err.kind(), ErrorKind::SourceSchemaError);
        assert_eq!(err.description(), Some("ClickHouse requires a non-deferrable primary key"));
    }
}

#[test]
fn validate_clickhouse_table_name_rejects_current_view_suffix_under_replacing_merge_tree() {
    // GIVEN: an encoded name that equals another table's current view.
    let source_name = TableName::new("public".to_owned(), "foo_current".to_owned());
    let clickhouse_table_name = "public_foo__current";

    // WHEN: validated for both engines.
    let error = validate_clickhouse_table_name(
        clickhouse_table_name,
        &source_name,
        ClickHouseEngine::ReplacingMergeTree,
    )
    .unwrap_err();
    let merge_tree = validate_clickhouse_table_name(
        clickhouse_table_name,
        &source_name,
        ClickHouseEngine::MergeTree,
    );

    // THEN: only the engine with current views rejects it.
    assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
    merge_tree.unwrap();
}

#[test]
fn validate_clickhouse_table_shape_rejects_engine_owned_column_names() {
    let cases = [
        (ClickHouseEngine::MergeTree, CDC_OPERATION_COLUMN_NAME),
        (ClickHouseEngine::MergeTree, CDC_LSN_COLUMN_NAME),
        (ClickHouseEngine::MergeTree, CDC_TX_ORDINAL_COLUMN_NAME),
        (ClickHouseEngine::ReplacingMergeTree, ETL_VERSION_COLUMN_NAME),
        (ClickHouseEngine::ReplacingMergeTree, ETL_DELETED_COLUMN_NAME),
    ];

    for (engine, column_name) in cases {
        let error = validate_clickhouse_table_shape(
            &replicated_schema_with_column_name(column_name),
            engine,
        )
        .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
        assert_eq!(
            error.description(),
            Some("ClickHouse source column collides with an ETL column")
        );
    }

    validate_clickhouse_table_shape(
        &replicated_schema_with_column_name("CDC_OPERATION"),
        ClickHouseEngine::MergeTree,
    )
    .unwrap();
}

#[test]
fn ensure_engine_supported_rejects_replacing_merge_tree_on_old_server() {
    let err = ensure_engine_supported(ClickHouseEngine::ReplacingMergeTree, (23, 4)).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ConfigError);
}

#[test]
fn ensure_engine_supported_accepts_merge_tree_on_any_server() {
    ensure_engine_supported(ClickHouseEngine::MergeTree, (20, 0)).unwrap();
}

#[test]
fn ensure_engine_supported_accepts_replacing_merge_tree_on_supported_server() {
    ensure_engine_supported(ClickHouseEngine::ReplacingMergeTree, (23, 5)).unwrap();
    ensure_engine_supported(ClickHouseEngine::ReplacingMergeTree, (24, 1)).unwrap();
}

/// Schema with composite PK `(tenant_id, id)` plus a non-PK `value` column.
/// Used by the PK-ALTER-guard tests.
fn replicated_schema_for_pk_alters() -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(7),
        TableName::new("public".to_owned(), "replacing_merge_tree_alter".to_owned()),
        vec![
            ColumnSchema::new("tenant_id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 2, false).with_primary_key(2),
            ColumnSchema::new("value".to_owned(), Type::TEXT, -1, 3, true),
        ],
    ));
    let replication_mask = ReplicationMask::all(&table_schema);
    let identity_mask = IdentityMask::from_bytes(vec![1, 1, 0]);
    ReplicatedTableSchema::from_masks(table_schema, replication_mask, identity_mask)
}

fn rename_change(
    old_name: &str,
    new_name: &str,
    ordinal_position: i32,
) -> etl::schema::ColumnMetadataChange {
    let before_column_schema =
        ColumnSchema::new(old_name.to_owned(), Type::TEXT, -1, ordinal_position, true);
    let after_column_schema =
        ColumnSchema::new(new_name.to_owned(), Type::TEXT, -1, ordinal_position, true);

    etl::schema::ColumnMetadataChange::between(&before_column_schema, &after_column_schema).unwrap()
}

#[test]
fn reject_pk_alters_under_replacing_merge_tree_allows_non_pk_drop() {
    let schema = replicated_schema_for_pk_alters();
    let diff = SchemaDiff::new(
        Vec::new(),
        vec![ColumnSchema::new("value".to_owned(), Type::TEXT, -1, 3, true)],
        Vec::new(),
    );
    reject_pk_alters_under_replacing_merge_tree(
        "public_replacing_merge_tree__alter",
        &diff,
        &schema,
        &schema,
    )
    .unwrap();
}

#[test]
fn reject_pk_alters_under_replacing_merge_tree_rejects_pk_drop() {
    let schema = replicated_schema_for_pk_alters();
    let diff = SchemaDiff::new(
        Vec::new(),
        vec![
            ColumnSchema::new("tenant_id".to_owned(), Type::INT4, -1, 1, false).with_primary_key(1),
        ],
        Vec::new(),
    );
    let err = reject_pk_alters_under_replacing_merge_tree(
        "public_replacing_merge_tree__alter",
        &diff,
        &schema,
        &schema,
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::SourceSchemaError);
    // The error should identify the primary-key column that blocks the
    // operation.
    assert!(err.to_string().contains("tenant_id"));
}

#[test]
fn reject_pk_alters_under_replacing_merge_tree_allows_non_pk_rename() {
    let schema = replicated_schema_for_pk_alters();
    let diff = SchemaDiff::new(Vec::new(), Vec::new(), vec![rename_change("value", "payload", 3)]);
    reject_pk_alters_under_replacing_merge_tree(
        "public_replacing_merge_tree__alter",
        &diff,
        &schema,
        &schema,
    )
    .unwrap();
}

#[test]
fn reject_pk_alters_under_replacing_merge_tree_rejects_pk_rename() {
    let schema = replicated_schema_for_pk_alters();
    let diff = SchemaDiff::new(Vec::new(), Vec::new(), vec![rename_change("id", "row_id", 2)]);
    let err = reject_pk_alters_under_replacing_merge_tree(
        "public_replacing_merge_tree__alter",
        &diff,
        &schema,
        &schema,
    )
    .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::SourceSchemaError);
    // The error should identify both endpoints of the blocked rename.
    assert!(err.to_string().contains("'id'") && err.to_string().contains("'row_id'"));
}

#[test]
fn reject_pk_alters_under_replacing_merge_tree_rejects_pk_membership_and_order_changes() {
    let current_schema = replicated_schema_for_pk_alters();
    for (tenant_key_position, id_key_position, value_key_position) in
        [(Some(2), Some(1), None), (Some(1), Some(2), Some(3)), (Some(1), None, None)]
    {
        let new_table_schema = Arc::new(TableSchema::new(
            TableId::new(7),
            TableName::new("public".to_owned(), "replacing_merge_tree_alter".to_owned()),
            vec![
                ColumnSchema::new("tenant_id".to_owned(), Type::INT4, -1, 1, false)
                    .with_primary_key_ordinal_position(tenant_key_position),
                ColumnSchema::new("id".to_owned(), Type::INT4, -1, 2, false)
                    .with_primary_key_ordinal_position(id_key_position),
                ColumnSchema::new("value".to_owned(), Type::TEXT, -1, 3, true)
                    .with_primary_key_ordinal_position(value_key_position),
            ],
        ));
        let identity_mask = IdentityMask::from_bytes(vec![
            u8::from(tenant_key_position.is_some()),
            u8::from(id_key_position.is_some()),
            u8::from(value_key_position.is_some()),
        ]);
        let new_schema = ReplicatedTableSchema::from_masks(
            Arc::clone(&new_table_schema),
            ReplicationMask::all(&new_table_schema),
            identity_mask,
        );
        let diff = current_schema.diff(&new_schema);

        let error = reject_pk_alters_under_replacing_merge_tree(
            "public_replacing_merge_tree__alter",
            &diff,
            &current_schema,
            &new_schema,
        )
        .unwrap_err();

        assert_eq!(error.kind(), ErrorKind::SourceSchemaError);
    }
}

#[test]
fn clickhouse_schema_recovery_accepts_only_unambiguous_endpoints() {
    let table_id = TableId::new(7);
    let previous = vec!["a".to_owned(), "b".to_owned()];
    let target = vec!["b".to_owned(), "c".to_owned()];

    assert_eq!(
        classify_clickhouse_schema_recovery_endpoint(
            table_id, &previous, &previous, &target, false,
        )
        .unwrap(),
        ClickHouseSchemaRecoveryEndpoint::Previous
    );
    assert_eq!(
        classify_clickhouse_schema_recovery_endpoint(table_id, &target, &previous, &target, false,)
            .unwrap(),
        ClickHouseSchemaRecoveryEndpoint::Target
    );

    for partial in [
        vec!["a".to_owned(), "c".to_owned()],
        vec!["supabase_etl_ddl_tmp_column_1_0".to_owned(), "b".to_owned()],
    ] {
        let error = classify_clickhouse_schema_recovery_endpoint(
            table_id, &partial, &previous, &target, false,
        )
        .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidState);
    }

    let error =
        classify_clickhouse_schema_recovery_endpoint(table_id, &target, &target, &target, true)
            .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidState);
}

#[test]
fn clickhouse_add_column_uses_final_replicated_position() {
    let current = vec!["a".to_owned(), "c".to_owned()];
    let final_column_index_by_name = HashMap::from([
        ("a".to_owned(), 0_usize),
        ("b".to_owned(), 1_usize),
        ("c".to_owned(), 2_usize),
    ]);

    let insertion_index =
        clickhouse_add_column_insertion_index(&current, &final_column_index_by_name, "b").unwrap();

    assert_eq!(insertion_index, 1);
}

/// A MergeTree delete at the largest LSN carries the full `u64` on the
/// wire, after the operation name and before the transaction ordinal.
#[test]
fn merge_tree_trailer_carries_full_lsn_range() {
    let row = clickhouse_row(
        Vec::new(),
        CdcOperation::Delete,
        EventPosition::new(PgLsn::from(u64::MAX), 7),
        ClickHouseEngine::MergeTree,
    )
    .unwrap();
    let mut buf = Vec::new();

    encode_row(&row, &[ColumnEncoding::Required; 3], &mut String::new(), &mut buf).unwrap();

    let mut expected = vec![6];
    expected.extend_from_slice(b"DELETE");
    expected.extend_from_slice(&[0xff; 8]);
    expected.extend_from_slice(&7u64.to_le_bytes());
    assert_eq!(buf, expected);
}

#[test]
fn default_cell_string_mapped_values_are_strings() {
    assert_eq!(default_cell(&Type::MONEY), Cell::String(String::new()));
    assert_eq!(default_cell(&Type::TIMETZ), Cell::String(String::new()));
    assert_eq!(default_cell(&Type::INTERVAL), Cell::String(String::new()));
    assert_eq!(default_cell(&Type::MONEY_ARRAY), Cell::Array(ArrayCell::String(Vec::new())));
    assert_eq!(default_cell(&Type::TIMETZ_ARRAY), Cell::Array(ArrayCell::String(Vec::new())));
    assert_eq!(default_cell(&Type::INTERVAL_ARRAY), Cell::Array(ArrayCell::String(Vec::new())));
}

#[test]
fn row_binary_layout_accepts_destination_nullability() {
    // GIVEN: The source columns are NOT NULL, but ClickHouse made `score`
    // nullable when the column was added.
    let expected_columns = vec![
        clickhouse_column("id", "Int64"),
        clickhouse_column("score", "Int32"),
        clickhouse_column("tags", "Array(Nullable(String))"),
        clickhouse_column(CDC_OPERATION_COLUMN_NAME, "String"),
    ];
    let actual_columns = vec![
        clickhouse_column("id", "Int64"),
        clickhouse_column("score", "Nullable(Int32)"),
        clickhouse_column("tags", "Array(Nullable(String))"),
        clickhouse_column(CDC_OPERATION_COLUMN_NAME, "String"),
    ];

    // WHEN: The layout is built from the actual table.
    let layout =
        row_binary_layout_from_clickhouse_columns("test_table", &expected_columns, &actual_columns)
            .unwrap();

    // THEN: Only the Nullable wrapper adds a null marker.
    assert_eq!(
        layout.column_encodings(),
        [
            ColumnEncoding::Required,
            ColumnEncoding::Nullable,
            ColumnEncoding::Array,
            ColumnEncoding::Required,
        ]
    );
}

/// Any column drift other than an outer `Nullable(...)` rejects the table.
#[test]
fn row_binary_layout_rejects_clickhouse_schema_drift() {
    // GIVEN: an expected layout and physical tables that differ from it.
    let expected_columns =
        vec![clickhouse_column("id", "Int64"), clickhouse_column("name", "String")];
    let cases = [
        // Missing column.
        vec![clickhouse_column("id", "Int64")],
        // Reordered columns.
        vec![clickhouse_column("name", "String"), clickhouse_column("id", "Int64")],
        // Source type change that ClickHouse never applied.
        vec![clickhouse_column("id", "Int32"), clickhouse_column("name", "String")],
        // A wrapper other than Nullable, which is a different type.
        vec![clickhouse_column("id", "Int64"), clickhouse_column("name", "LowCardinality(String)")],
    ];

    for actual_columns in cases {
        // WHEN: the layout is built from the drifted table.
        let error = row_binary_layout_from_clickhouse_columns(
            "test_table",
            &expected_columns,
            &actual_columns,
        )
        .unwrap_err();

        // THEN: the table is reported as corrupted.
        assert_eq!(error.kind(), ErrorKind::CorruptedTableSchema, "{actual_columns:?}");
    }
}
