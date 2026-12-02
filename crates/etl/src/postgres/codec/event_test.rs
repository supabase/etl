use std::sync::Arc;

use bytes::Bytes;
use postgres_replication::protocol::{LogicalReplicationMessage, ReplicationMessage, TupleData};
#[cfg(feature = "test-utils")]
use proptest::{arbitrary::any, collection, prop_assert_eq, strategy::Strategy};
use tokio_postgres::types::{PgLsn, Type};

#[cfg(feature = "test-utils")]
use crate::test_utils::property::{pg_text, run_property};
use crate::{
    data::{Cell, OldTableRow, PartialTableRow, TableRow, UpdatedTableRow},
    error::ErrorKind,
    event::{DeleteEvent, UpdateEvent},
    postgres::codec::event::{
        ColumnSchemaMessage, DDL_MESSAGE_PREFIX, IdentityMessage, SchemaChangeMessage,
        build_column_schemas, calculate_tuple_bytes, convert_tuple_to_row,
        convert_update_tuple_to_updated_table_row, delete_message_payload_bytes,
        insert_message_payload_bytes, normalize_key_tuple_to_row, parse_event_from_delete_message,
        parse_event_from_update_message, schema_snapshot_id_from_message,
        update_message_payload_bytes,
    },
    schema::{
        ColumnSchema, IdentityType, ReplicatedTableSchema, ReplicationMask, SnapshotId, TableId,
        TableName, TableSchema,
    },
};

#[derive(Clone, Copy)]
enum TestTupleData<'a> {
    Null,
    UnchangedToast,
    Text(&'a str),
}

#[test]
fn schema_snapshot_uses_logical_message_lsn_not_xlogdata_wal_start() {
    let wal_start = 100_u64;
    let message_lsn = 140_u64;

    let mut logical_message = vec![b'M', 1];
    logical_message.extend_from_slice(&message_lsn.to_be_bytes());
    logical_message.extend_from_slice(DDL_MESSAGE_PREFIX.as_bytes());
    logical_message.push(0);
    logical_message.extend_from_slice(&2_i32.to_be_bytes());
    logical_message.extend_from_slice(b"{}");

    let mut xlog_data = vec![b'w'];
    xlog_data.extend_from_slice(&wal_start.to_be_bytes());
    xlog_data.extend_from_slice(&200_u64.to_be_bytes());
    xlog_data.extend_from_slice(&0_i64.to_be_bytes());
    xlog_data.extend_from_slice(&logical_message);

    let replication_message = ReplicationMessage::parse(&Bytes::from(xlog_data)).unwrap();
    let ReplicationMessage::XLogData(xlog_data) = replication_message else {
        panic!("encoded replication message should be XLogData");
    };
    assert_eq!(xlog_data.wal_start(), wal_start);

    let logical_message = LogicalReplicationMessage::parse(xlog_data.data()).unwrap();
    let LogicalReplicationMessage::Message(message) = logical_message else {
        panic!("encoded logical message should be Message");
    };
    let commit_lsn = PgLsn::from(180);

    assert_eq!(
        schema_snapshot_id_from_message(commit_lsn, &message),
        SnapshotId::new(commit_lsn, PgLsn::from(message_lsn))
    );
    assert!(
        schema_snapshot_id_from_message(commit_lsn, &message)
            > SnapshotId::new(commit_lsn, PgLsn::from(wal_start))
    );
}

#[test]
fn schema_change_message_validates_oid_and_publication_scope() {
    let table_ddl = r#"{
            "command_tag": "ALTER TABLE",
            "nspname": "public",
            "relname": "items",
            "oid": 42,
            "identity": {
                "primary_key_attnums": [],
                "relreplident": "d",
                "replica_identity_index_attnums": []
            },
            "columns": []
        }"#;
    let unscoped = table_ddl.parse::<SchemaChangeMessage>().unwrap();
    assert!(unscoped.applies_to_publication("pipeline_publication"));

    for invalid_oid in ["-1", "4294967296"] {
        let invalid_payload = table_ddl.replace("\"oid\": 42", &format!("\"oid\": {invalid_oid}"));
        assert!(invalid_payload.parse::<SchemaChangeMessage>().is_err());
    }

    let mut scoped_ddl: serde_json::Value = serde_json::from_str(table_ddl).unwrap();
    scoped_ddl["publication_name"] = serde_json::Value::Null;
    let null_scoped_table = scoped_ddl.to_string().parse::<SchemaChangeMessage>().unwrap();
    assert!(null_scoped_table.applies_to_publication("pipeline_publication"));

    scoped_ddl["command_tag"] = serde_json::json!("ALTER PUBLICATION");
    scoped_ddl.as_object_mut().unwrap().remove("publication_name");
    let unscoped_publication = scoped_ddl.to_string().parse::<SchemaChangeMessage>().unwrap();
    assert!(!unscoped_publication.applies_to_publication("pipeline_publication"));

    scoped_ddl["publication_name"] = serde_json::json!("pipeline_publication");
    let scoped = scoped_ddl.to_string().parse::<SchemaChangeMessage>().unwrap();
    assert!(scoped.applies_to_publication("pipeline_publication"));
    assert!(!scoped.applies_to_publication("other_publication"));

    scoped_ddl["publication_name"] = serde_json::json!(42);
    assert!(scoped_ddl.to_string().parse::<SchemaChangeMessage>().is_err());
}

/// Malformed DDL payloads fail without panicking and retain their cause.
#[test]
fn schema_change_message_rejects_malformed_json_with_source() {
    // GIVEN: truncated, non-object, and non-ASCII malformed JSON payloads.
    for payload in ["", "{", "[]", "null", "{\"columns\": [", "{\"relname\": \"旧"] {
        // WHEN: the payload is parsed as a schema change message.
        let error = payload.parse::<SchemaChangeMessage>().unwrap_err();

        // THEN: parsing returns a ConversionError with the underlying serde
        // cause.
        assert_eq!(error.kind(), ErrorKind::ConversionError);
        assert!(std::error::Error::source(&error).is_some());
    }
}

/// Optional missing-value literals preserve decoding of older column
/// payloads.
#[test]
fn column_schema_message_preserves_legacy_and_captured_missing_values() {
    // GIVEN: a legacy column payload without missing_value_expression.
    let legacy = serde_json::json!({
        "attname": "score", "attnum": 2, "atttypid": Type::INT4.oid(),
        "atttypmod": -1, "formatted_type": "integer", "attnotnull": false,
        "default_expression": "2"
    });

    // WHEN: the legacy payload is deserialized.
    let parsed: ColumnSchemaMessage = serde_json::from_value(legacy.clone()).unwrap();

    // THEN: missing_value_expression defaults to None.
    assert!(parsed.missing_value_expression.is_none());

    for expression in ["1", "null"] {
        // GIVEN: a current payload carrying a string
        // missing_value_expression.
        let mut current = legacy.clone();
        current["missing_value_expression"] = serde_json::json!(expression);

        // WHEN: the payload is deserialized and converted into a
        // ColumnSchema.
        let parsed: ColumnSchemaMessage = serde_json::from_value(current).unwrap();
        let columns = build_column_schemas(vec![parsed], vec![]);

        // THEN: both default_expression and missing_value_expression are
        // preserved.
        assert_eq!(columns[0].default_expression.as_deref(), Some("2"));
        assert_eq!(columns[0].missing_value_expression.as_deref(), Some(expression));
    }

    // GIVEN: non-string missing_value_expression values.
    for invalid in [serde_json::json!(1), serde_json::json!([]), serde_json::json!({})] {
        let mut current = legacy.clone();
        current["missing_value_expression"] = invalid;

        // WHEN / THEN: deserialization rejects the invalid field type.
        assert!(serde_json::from_value::<ColumnSchemaMessage>(current).is_err());
    }
}

#[test]
fn schema_change_message_without_deferrability_reads_as_not_deferrable() {
    // Messages emitted before the source helper reported deferrability
    // omit the field.
    let schema = r#"{
            "command_tag": "ALTER TABLE",
            "nspname": "public",
            "relname": "items",
            "oid": 42,
            "identity": {
                "primary_key_attnums": [1],
                "relreplident": "f",
                "replica_identity_index_attnums": []
            },
            "columns": []
        }"#
    .parse::<SchemaChangeMessage>()
    .unwrap()
    .into_table_schema(SnapshotId::initial());

    assert!(!schema.primary_key_deferrable);
}

#[test]
fn schema_change_message_carries_primary_key_deferrability() {
    let schema = r#"{
            "command_tag": "ALTER TABLE",
            "nspname": "public",
            "relname": "items",
            "oid": 42,
            "identity": {
                "primary_key_attnums": [1],
                "primary_key_condeferrable": true,
                "relreplident": "f",
                "replica_identity_index_attnums": []
            },
            "columns": []
        }"#
    .parse::<SchemaChangeMessage>()
    .unwrap()
    .into_table_schema(SnapshotId::initial());

    assert!(schema.primary_key_deferrable);
}

fn event_schema(columns: Vec<ColumnSchema>) -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(42),
        TableName::new("public".to_owned(), "test".to_owned()),
        columns,
    ));

    ReplicatedTableSchema::all(Arc::clone(&table_schema))
}

fn composite_primary_key_schema() -> ReplicatedTableSchema {
    event_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(2),
        ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, false),
        ColumnSchema::new("surname".to_owned(), Type::TEXT, -1, 3, false).with_primary_key(1),
        ColumnSchema::new("city".to_owned(), Type::TEXT, -1, 4, false),
        ColumnSchema::new("large_text".to_owned(), Type::TEXT, -1, 5, false),
    ])
}

fn alternative_identity_schema() -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(43),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(2),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, false),
            ColumnSchema::new("surname".to_owned(), Type::TEXT, -1, 3, false).with_primary_key(1),
            ColumnSchema::new("city".to_owned(), Type::TEXT, -1, 4, false),
        ],
    ));

    ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicationMask::all(&table_schema),
        crate::schema::IdentityMask::from_bytes(vec![0, 1, 1, 0]),
    )
}

fn full_identity_schema() -> ReplicatedTableSchema {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(44),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(2),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, false),
            ColumnSchema::new("surname".to_owned(), Type::TEXT, -1, 3, false).with_primary_key(1),
            ColumnSchema::new("city".to_owned(), Type::TEXT, -1, 4, false),
        ],
    ));

    ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicationMask::all(&table_schema),
        crate::schema::IdentityMask::from_bytes(vec![1, 1, 1, 1]),
    )
}

fn encode_tuple(buf: &mut Vec<u8>, tuple_data: &[TestTupleData<'_>]) {
    buf.extend_from_slice(&(i16::try_from(tuple_data.len()).unwrap()).to_be_bytes());

    for cell in tuple_data {
        match cell {
            TestTupleData::Null => buf.push(b'n'),
            TestTupleData::UnchangedToast => buf.push(b'u'),
            TestTupleData::Text(value) => {
                buf.push(b't');
                buf.extend_from_slice(&(i32::try_from(value.len()).unwrap()).to_be_bytes());
                buf.extend_from_slice(value.as_bytes());
            }
        }
    }
}

fn parse_insert_body_from_parts(
    rel_id: u32,
    tuple_data: &[TestTupleData<'_>],
) -> postgres_replication::protocol::InsertBody {
    let mut bytes = Vec::new();
    bytes.push(b'I');
    bytes.extend_from_slice(&rel_id.to_be_bytes());
    bytes.push(b'N');
    encode_tuple(&mut bytes, tuple_data);

    let message = LogicalReplicationMessage::parse(&Bytes::from(bytes)).unwrap();
    let LogicalReplicationMessage::Insert(body) = message else {
        panic!("expected insert body");
    };

    body
}

fn parse_update_body_from_parts(
    rel_id: u32,
    old_tuple: Option<&[TestTupleData<'_>]>,
    key_tuple: Option<&[TestTupleData<'_>]>,
    new_tuple: &[TestTupleData<'_>],
) -> postgres_replication::protocol::UpdateBody {
    let mut bytes = Vec::new();
    bytes.push(b'U');
    bytes.extend_from_slice(&rel_id.to_be_bytes());

    match (old_tuple, key_tuple) {
        (Some(old_tuple), None) => {
            bytes.push(b'O');
            encode_tuple(&mut bytes, old_tuple);
        }
        (None, Some(key_tuple)) => {
            bytes.push(b'K');
            encode_tuple(&mut bytes, key_tuple);
        }
        (None, None) => {}
        (Some(_), Some(_)) => panic!("update body cannot contain both old and key tuples"),
    }

    bytes.push(b'N');
    encode_tuple(&mut bytes, new_tuple);

    let message = LogicalReplicationMessage::parse(&Bytes::from(bytes)).unwrap();
    let LogicalReplicationMessage::Update(body) = message else {
        panic!("expected update body");
    };

    body
}

fn parse_delete_body_from_parts(
    rel_id: u32,
    old_tuple: Option<&[TestTupleData<'_>]>,
    key_tuple: Option<&[TestTupleData<'_>]>,
) -> postgres_replication::protocol::DeleteBody {
    let mut bytes = Vec::new();
    bytes.push(b'D');
    bytes.extend_from_slice(&rel_id.to_be_bytes());

    match (old_tuple, key_tuple) {
        (Some(old_tuple), None) => {
            bytes.push(b'O');
            encode_tuple(&mut bytes, old_tuple);
        }
        (None, Some(key_tuple)) => {
            bytes.push(b'K');
            encode_tuple(&mut bytes, key_tuple);
        }
        (None, None) => panic!("delete body requires either old or key tuple"),
        (Some(_), Some(_)) => panic!("delete body cannot contain both old and key tuples"),
    }

    let message = LogicalReplicationMessage::parse(&Bytes::from(bytes)).unwrap();
    let LogicalReplicationMessage::Delete(body) = message else {
        panic!("expected delete body");
    };

    body
}

fn parse_update_event(
    replicated_table_schema: ReplicatedTableSchema,
    update_body: &postgres_replication::protocol::UpdateBody,
) -> UpdateEvent {
    parse_event_from_update_message(replicated_table_schema, PgLsn::from(20), 0, update_body)
        .unwrap()
}

fn parse_delete_event(
    replicated_table_schema: ReplicatedTableSchema,
    delete_body: &postgres_replication::protocol::DeleteBody,
) -> DeleteEvent {
    parse_event_from_delete_message(replicated_table_schema, PgLsn::from(20), 0, delete_body)
        .unwrap()
}

#[test]
fn pgoutput_payload_sizes_count_values_without_protocol_framing() {
    let tuple_data = [
        TupleData::Null,
        TupleData::UnchangedToast,
        TupleData::Text(Bytes::from_static("é".as_bytes())),
        TupleData::Binary(Bytes::from_static(b"\x01\x02\x03")),
    ];
    assert_eq!(calculate_tuple_bytes(&tuple_data), 5);

    let insert = parse_insert_body_from_parts(42, &[TestTupleData::Text("é"), TestTupleData::Null]);
    assert_eq!(insert_message_payload_bytes(&insert), 2);

    let update = parse_update_body_from_parts(
        42,
        None,
        Some(&[TestTupleData::Text("old"), TestTupleData::Null]),
        &[TestTupleData::Text("é"), TestTupleData::UnchangedToast],
    );
    assert_eq!(update_message_payload_bytes(&update), 5);

    let delete = parse_delete_body_from_parts(
        42,
        Some(&[TestTupleData::Text("gone"), TestTupleData::Null]),
        None,
    );
    assert_eq!(delete_message_payload_bytes(&delete), 4);
}

/// Legacy WAL is normalized without letting fallback metadata replace
/// explicit keys.
#[test]
fn identity_payload_normalizes_legacy_and_resolved_keys() {
    for (mode, resolved, expected) in [
        ("d", None, vec![1]),
        ("i", None, vec![2]),
        ("f", None, vec![]),
        ("n", None, vec![]),
        ("d", Some(vec![]), vec![]),
        ("i", Some(vec![]), vec![]),
        ("d", Some(vec![3]), vec![3]),
        ("i", Some(vec![3]), vec![3]),
    ] {
        // GIVEN: a legacy or resolved identity payload for each
        // replica-identity mode.
        let mut payload = serde_json::json!({
            "primary_key_attnums": [1],
            "relreplident": mode,
            "replica_identity_index_attnums": [2],
        });
        if let Some(resolved) = resolved {
            payload["replica_identity_attnums"] = serde_json::json!(resolved);
        }

        // WHEN: the payload is deserialized into IdentityMessage.
        let identity: IdentityMessage = serde_json::from_value(payload).unwrap();

        // THEN: explicit resolved keys win and legacy payloads normalize to
        // protocol keys.
        assert_eq!(identity.replica_identity_attnums, expected);
        assert!(!identity.primary_key_condeferrable);
    }

    // GIVEN: a deferrable primary key with default replica identity in
    // either payload shape.
    for keys in ["replica_identity_attnums", "replica_identity_index_attnums"] {
        // WHEN: the payload is deserialized.
        let identity: IdentityMessage = serde_json::from_value(serde_json::json!({
            "primary_key_attnums": [1],
            "primary_key_condeferrable": true,
            "relreplident": "d",
            keys: [],
        }))
        .unwrap();

        // THEN: deferrability is kept and protocol identity keys remain
        // empty.
        assert!(identity.primary_key_condeferrable);
        assert!(identity.replica_identity_attnums.is_empty());
    }
}

/// Missing explicit-index metadata must not silently become an empty key.
#[test]
fn identity_payload_rejects_missing_or_malformed_keys() {
    // GIVEN: an explicit-index identity payload missing both key arrays.
    for keys in [None, Some(serde_json::Value::Null)] {
        let mut payload = serde_json::json!({
            "primary_key_attnums": [1],
            "relreplident": "i",
        });
        if let Some(keys) = keys {
            payload["replica_identity_attnums"] = keys;
        }

        // WHEN / THEN: deserialization fails instead of defaulting to an
        // empty key.
        assert!(serde_json::from_value::<IdentityMessage>(payload).is_err());
    }

    // GIVEN: out-of-range or non-integer replica identity attnums.
    for keys in [
        serde_json::json!(["bad"]),
        serde_json::json!([0]),
        serde_json::json!([-1]),
        serde_json::json!([32768]),
        serde_json::json!([2147483648_i64]),
    ] {
        let payload = serde_json::json!({
            "primary_key_attnums": [1],
            "relreplident": "i",
            "replica_identity_attnums": keys,
        });

        // WHEN / THEN: deserialization rejects the invalid column number.
        assert!(serde_json::from_value::<IdentityMessage>(payload).is_err());
    }
}

#[test]
fn build_identity_classifies_using_index_with_primary_key_columns_as_primary_key() {
    let table_schema = TableSchema::new(
        TableId::new(42),
        TableName::new("public".to_owned(), "test".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 2, false),
        ],
    );
    let replication_mask = ReplicationMask::all(&table_schema);
    let identity = IdentityMessage {
        primary_key_attnums: vec![1],
        primary_key_condeferrable: false,
        relreplident: "i".to_owned(),
        replica_identity_attnums: vec![1],
    };

    let identity_mask = identity.build_identity_mask(&table_schema, &replication_mask).unwrap();
    let identity_type =
        ReplicatedTableSchema::from_masks(Arc::new(table_schema), replication_mask, identity_mask)
            .identity_type();

    assert_eq!(identity_type, IdentityType::PrimaryKey);
}

#[test]
fn build_identity_classifies_using_index_with_distinct_columns_as_alternative_key() {
    let table_schema = TableSchema::new(
        TableId::new(42),
        TableName::new("public".to_owned(), "test".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 2, false),
        ],
    );
    let replication_mask = ReplicationMask::all(&table_schema);
    let identity = IdentityMessage {
        primary_key_attnums: vec![1],
        primary_key_condeferrable: false,
        relreplident: "i".to_owned(),
        replica_identity_attnums: vec![2],
    };

    let identity_mask = identity.build_identity_mask(&table_schema, &replication_mask).unwrap();
    let identity_type =
        ReplicatedTableSchema::from_masks(Arc::new(table_schema), replication_mask, identity_mask)
            .identity_type();

    assert_eq!(identity_type, IdentityType::AlternativeKey);
}

#[test]
fn build_identity_for_default_filters_to_replicated_columns() {
    let table_schema = TableSchema::new(
        TableId::new(42),
        TableName::new("public".to_owned(), "test".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, false).with_primary_key(2),
            ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 3, false),
        ],
    );
    let replication_mask = ReplicationMask::from_bytes(vec![1, 0, 1]);
    let identity = IdentityMessage {
        primary_key_attnums: vec![1, 2],
        primary_key_condeferrable: false,
        relreplident: "d".to_owned(),
        replica_identity_attnums: vec![1, 2],
    };

    let identity_mask = identity.build_identity_mask(&table_schema, &replication_mask).unwrap();

    assert_eq!(identity_mask.as_slice(), &[1, 0, 0]);
}

#[test]
fn build_identity_for_using_index_filters_to_replicated_columns() {
    let table_schema = TableSchema::new(
        TableId::new(42),
        TableName::new("public".to_owned(), "test".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, false),
            ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 3, false),
        ],
    );
    let replication_mask = ReplicationMask::from_bytes(vec![0, 1, 0]);
    let identity = IdentityMessage {
        primary_key_attnums: vec![1],
        primary_key_condeferrable: false,
        relreplident: "i".to_owned(),
        replica_identity_attnums: vec![2, 3],
    };

    let identity_mask = identity.build_identity_mask(&table_schema, &replication_mask).unwrap();

    assert_eq!(identity_mask.as_slice(), &[0, 1, 0]);
}

#[test]
fn build_identity_for_full_uses_all_replicated_columns() {
    let table_schema = TableSchema::new(
        TableId::new(42),
        TableName::new("public".to_owned(), "test".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
            ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 2, false),
        ],
    );
    let replication_mask = ReplicationMask::from_bytes(vec![1, 0]);
    let identity = IdentityMessage {
        primary_key_attnums: vec![1],
        primary_key_condeferrable: false,
        relreplident: "f".to_owned(),
        replica_identity_attnums: Vec::new(),
    };

    let identity_mask = identity.build_identity_mask(&table_schema, &replication_mask).unwrap();

    assert_eq!(identity_mask.as_slice(), &[1, 0]);
}

#[test]
fn build_identity_for_default_without_primary_key_is_empty() {
    let table_schema = TableSchema::new(
        TableId::new(42),
        TableName::new("public".to_owned(), "test".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false),
            ColumnSchema::new("email".to_owned(), Type::TEXT, -1, 2, false),
        ],
    );
    let replication_mask = ReplicationMask::from_bytes(vec![1, 1]);
    let identity = IdentityMessage {
        primary_key_attnums: Vec::new(),
        primary_key_condeferrable: false,
        relreplident: "d".to_owned(),
        replica_identity_attnums: Vec::new(),
    };

    let identity_mask = identity.build_identity_mask(&table_schema, &replication_mask).unwrap();

    assert_eq!(identity_mask.as_slice(), &[0, 0]);
}

#[test]
fn convert_tuple_to_row_rejects_missing_non_nullable_columns_for_full_rows() {
    let column_schemas = [
        ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("d".to_owned(), Type::DATE, -1, 2, false),
    ];
    let tuple_data = [TupleData::Text(b"1".to_vec().into()), TupleData::Null];

    let err = convert_tuple_to_row(column_schemas.iter(), &tuple_data).unwrap_err();

    assert_eq!(err.kind(), ErrorKind::InvalidData);
    assert_eq!(err.description(), Some("Required column missing from tuple"));
}

#[test]
fn convert_update_tuple_to_new_table_row_returns_partial_when_toast_cannot_be_recovered() {
    let replicated_table_schema = event_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("payload".to_owned(), Type::TEXT, -1, 2, false),
    ]);
    let tuple_data = [TupleData::Text(b"1".to_vec().into()), TupleData::UnchangedToast];

    let row =
        convert_update_tuple_to_updated_table_row(&replicated_table_schema, &tuple_data, None)
            .unwrap();

    assert_eq!(
        row,
        UpdatedTableRow::Partial(PartialTableRow::new(
            2,
            TableRow::new(vec![Cell::I64(1)]),
            vec![1],
        ))
    );
}

#[test]
fn convert_update_tuple_to_new_table_row_reuses_old_value_when_available() {
    let replicated_table_schema = event_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("payload".to_owned(), Type::TEXT, -1, 2, false),
    ]);
    let tuple_data = [TupleData::Text(b"1".to_vec().into()), TupleData::UnchangedToast];
    let original_old_row = TableRow::new(vec![Cell::I64(1), Cell::String("toast".to_owned())]);
    let old_table_row = OldTableRow::Full(original_old_row.clone());

    let row = convert_update_tuple_to_updated_table_row(
        &replicated_table_schema,
        &tuple_data,
        Some(&old_table_row),
    )
    .unwrap();

    assert_eq!(
        row,
        UpdatedTableRow::Full(TableRow::new(vec![Cell::I64(1), Cell::String("toast".to_owned())]))
    );
    assert_eq!(old_table_row, OldTableRow::Full(original_old_row));
}

#[test]
fn convert_update_tuple_to_new_table_row_reuses_key_value_when_column_is_in_key() {
    let replicated_table_schema = event_schema(vec![
        ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(1),
        ColumnSchema::new("payload".to_owned(), Type::TEXT, -1, 2, false).with_primary_key(2),
    ]);
    let tuple_data = [TupleData::Text(b"2".to_vec().into()), TupleData::UnchangedToast];
    let old_table_row =
        OldTableRow::Key(TableRow::new(vec![Cell::I64(1), Cell::String("toast".to_owned())]));

    let row = convert_update_tuple_to_updated_table_row(
        &replicated_table_schema,
        &tuple_data,
        Some(&old_table_row),
    )
    .unwrap();

    assert_eq!(
        row,
        UpdatedTableRow::Full(TableRow::new(vec![Cell::I64(2), Cell::String("toast".to_owned())]))
    );
}

#[test]
fn normalize_key_tuple_to_row_rejects_a_schema_without_identity_columns() {
    // This is the failure behind #1118. A keyless partitioned root
    // published with `publish_via_partition_root` yields an empty identity
    // mask, while PostgreSQL enforces the leaf's replica identity, accepts
    // the update, and emits a key image against the root. There is no
    // column to map that image onto.
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "part_root".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false),
            ColumnSchema::new("value".to_owned(), Type::TEXT, -1, 2, false),
        ],
    ));
    let replicated_table_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicatedTableSchema::all(Arc::clone(&table_schema)).replication_mask().clone(),
        crate::schema::IdentityMask::from_bytes(vec![0, 0]),
    );
    let tuple_data =
        [TupleData::Text(b"1".to_vec().into()), TupleData::Text(b"after".to_vec().into())];

    let error = normalize_key_tuple_to_row(&replicated_table_schema, &tuple_data).unwrap_err();

    assert_eq!(error.kind(), ErrorKind::ConversionError);
}

#[test]
fn normalize_key_tuple_to_row_accepts_full_width_tuple_and_filters_identity_columns() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(2),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, false),
            ColumnSchema::new("surname".to_owned(), Type::TEXT, -1, 3, false).with_primary_key(1),
            ColumnSchema::new("payload".to_owned(), Type::TEXT, -1, 4, false),
        ],
    ));
    let replicated_table_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicatedTableSchema::all(Arc::clone(&table_schema)).replication_mask().clone(),
        crate::schema::IdentityMask::from_bytes(vec![1, 0, 1, 0]),
    );
    let tuple_data = [
        TupleData::Text(b"1".to_vec().into()),
        TupleData::Text(b"alice".to_vec().into()),
        TupleData::Text(b"smith".to_vec().into()),
        TupleData::Text(b"toast".to_vec().into()),
    ];

    let row = normalize_key_tuple_to_row(&replicated_table_schema, &tuple_data).unwrap();

    assert_eq!(row, TableRow::new(vec![Cell::I64(1), Cell::String("smith".to_owned())]));
}

#[test]
fn normalize_key_tuple_to_row_accepts_dense_key_tuple() {
    let table_schema = Arc::new(TableSchema::new(
        TableId::new(1),
        TableName::new("public".to_owned(), "users".to_owned()),
        vec![
            ColumnSchema::new("id".to_owned(), Type::INT8, -1, 1, false).with_primary_key(2),
            ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, false),
            ColumnSchema::new("surname".to_owned(), Type::TEXT, -1, 3, false).with_primary_key(1),
            ColumnSchema::new("payload".to_owned(), Type::TEXT, -1, 4, false),
        ],
    ));
    let replicated_table_schema = ReplicatedTableSchema::from_masks(
        Arc::clone(&table_schema),
        ReplicatedTableSchema::all(Arc::clone(&table_schema)).replication_mask().clone(),
        crate::schema::IdentityMask::from_bytes(vec![1, 0, 1, 0]),
    );
    let tuple_data =
        [TupleData::Text(b"1".to_vec().into()), TupleData::Text(b"smith".to_vec().into())];

    let row = normalize_key_tuple_to_row(&replicated_table_schema, &tuple_data).unwrap();

    assert_eq!(row, TableRow::new(vec![Cell::I64(1), Cell::String("smith".to_owned())]));
}

#[test]
fn parse_event_from_update_message_preserves_absent_old_row_for_non_identity_change() {
    let replicated_table_schema = composite_primary_key_schema();
    let update_body = parse_update_body_from_parts(
        42,
        None,
        None,
        &[
            TestTupleData::Text("1"),
            TestTupleData::Text("alice"),
            TestTupleData::Text("smith"),
            TestTupleData::Text("vienna"),
            TestTupleData::Text("toast"),
        ],
    );

    let event = parse_update_event(replicated_table_schema, &update_body);

    assert_eq!(event.old_table_row, None);
    assert_eq!(
        event.updated_table_row,
        UpdatedTableRow::Full(TableRow::new(vec![
            Cell::I64(1),
            Cell::String("alice".to_owned()),
            Cell::String("smith".to_owned()),
            Cell::String("vienna".to_owned()),
            Cell::String("toast".to_owned()),
        ]))
    );
}

#[test]
fn parse_event_from_update_message_marks_unrecoverable_toast_as_partial_without_old_row() {
    let replicated_table_schema = composite_primary_key_schema();
    let update_body = parse_update_body_from_parts(
        42,
        None,
        None,
        &[
            TestTupleData::Text("1"),
            TestTupleData::Text("alice"),
            TestTupleData::Text("smith"),
            TestTupleData::Text("vienna"),
            TestTupleData::UnchangedToast,
        ],
    );

    let event = parse_update_event(replicated_table_schema, &update_body);

    assert_eq!(event.old_table_row, None);
    assert_eq!(
        event.updated_table_row,
        UpdatedTableRow::Partial(PartialTableRow::new(
            5,
            TableRow::new(vec![
                Cell::I64(1),
                Cell::String("alice".to_owned()),
                Cell::String("smith".to_owned()),
                Cell::String("vienna".to_owned()),
            ]),
            vec![4],
        ))
    );
}

#[test]
fn parse_event_from_update_message_preserves_key_tuple_for_identity_change() {
    let replicated_table_schema = composite_primary_key_schema();
    let update_body = parse_update_body_from_parts(
        42,
        None,
        Some(&[
            TestTupleData::Text("1"),
            TestTupleData::Null,
            TestTupleData::Text("smith"),
            TestTupleData::Null,
            TestTupleData::Null,
        ]),
        &[
            TestTupleData::Text("1"),
            TestTupleData::Text("alice"),
            TestTupleData::Text("smithers"),
            TestTupleData::Text("rome"),
            TestTupleData::Text("toast"),
        ],
    );

    let event = parse_update_event(replicated_table_schema, &update_body);

    assert_eq!(
        event.old_table_row,
        Some(OldTableRow::Key(TableRow::new(
            vec![Cell::I64(1), Cell::String("smith".to_owned()),]
        )))
    );
}

#[test]
fn parse_event_from_update_message_preserves_key_tuple_when_old_identity_is_still_sent() {
    let replicated_table_schema = alternative_identity_schema();
    let update_body = parse_update_body_from_parts(
        43,
        None,
        Some(&[
            TestTupleData::Null,
            TestTupleData::Text("alice"),
            TestTupleData::Text("smith"),
            TestTupleData::Null,
        ]),
        &[
            TestTupleData::Text("1"),
            TestTupleData::Text("alice"),
            TestTupleData::Text("smith"),
            TestTupleData::Text("vienna"),
        ],
    );

    let event = parse_update_event(replicated_table_schema, &update_body);

    assert_eq!(
        event.old_table_row,
        Some(OldTableRow::Key(TableRow::new(vec![
            Cell::String("alice".to_owned()),
            Cell::String("smith".to_owned()),
        ])))
    );
    assert_eq!(
        event.updated_table_row,
        UpdatedTableRow::Full(TableRow::new(vec![
            Cell::I64(1),
            Cell::String("alice".to_owned()),
            Cell::String("smith".to_owned()),
            Cell::String("vienna".to_owned()),
        ]))
    );
}

#[test]
fn parse_event_from_update_message_preserves_full_old_tuple_for_full_identity() {
    let replicated_table_schema = full_identity_schema();
    let update_body = parse_update_body_from_parts(
        44,
        Some(&[
            TestTupleData::Text("1"),
            TestTupleData::Text("alice"),
            TestTupleData::Text("smith"),
            TestTupleData::Text("rome"),
        ]),
        None,
        &[
            TestTupleData::Text("1"),
            TestTupleData::Text("alice"),
            TestTupleData::Text("smith"),
            TestTupleData::Text("vienna"),
        ],
    );

    let event = parse_update_event(replicated_table_schema, &update_body);

    assert_eq!(
        event.old_table_row,
        Some(OldTableRow::Full(TableRow::new(vec![
            Cell::I64(1),
            Cell::String("alice".to_owned()),
            Cell::String("smith".to_owned()),
            Cell::String("rome".to_owned()),
        ])))
    );
}

#[test]
fn parse_event_from_delete_message_preserves_key_tuple_for_delete() {
    let replicated_table_schema = alternative_identity_schema();
    let delete_body = parse_delete_body_from_parts(
        43,
        None,
        Some(&[
            TestTupleData::Null,
            TestTupleData::Text("alice"),
            TestTupleData::Text("smith"),
            TestTupleData::Null,
        ]),
    );

    let event = parse_delete_event(replicated_table_schema, &delete_body);

    assert_eq!(
        event.old_table_row,
        Some(OldTableRow::Key(TableRow::new(vec![
            Cell::String("alice".to_owned()),
            Cell::String("smith".to_owned()),
        ])))
    );
}

/// Column type drawn by the update/delete tuple property.
///
/// `int8` is fixed width and can never be TOASTed; `text` is varlena and is
/// the type that can show up as an unchanged TOAST marker.
#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModelColumnType {
    Int8,
    Text,
}

/// Non-null source value of one generated column.
#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, PartialEq, Eq)]
enum ModelValue {
    Int8(i64),
    Text(String),
}

#[cfg(feature = "test-utils")]
impl ModelValue {
    /// Renders the value as pgoutput's text-format tuple payload.
    fn to_pg_text(&self) -> String {
        match self {
            Self::Int8(value) => value.to_string(),
            Self::Text(value) => value.clone(),
        }
    }
}

/// Returns the cell etl must decode for an optional model value.
#[cfg(feature = "test-utils")]
fn model_cell(value: Option<&ModelValue>) -> Cell {
    match value {
        None => Cell::Null,
        Some(ModelValue::Int8(value)) => Cell::I64(*value),
        Some(ModelValue::Text(value)) => Cell::String(value.clone()),
    }
}

/// One column of a generated table, plus its value before and after one
/// `UPDATE` of one row.
#[cfg(feature = "test-utils")]
#[derive(Debug, Clone)]
struct ModelColumn {
    typ: ModelColumnType,
    nullable: bool,
    replicated: bool,
    identity: bool,
    old: Option<ModelValue>,
    new: Option<ModelValue>,
    /// Whether pgoutput sends this column as `u` in the new tuple, which
    /// it does for unchanged values stored out of line in TOAST.
    unchanged_toast: bool,
}

#[cfg(feature = "test-utils")]
impl ModelColumn {
    /// Returns the expected decoded cell for the old value.
    fn old_cell(&self) -> Cell {
        model_cell(self.old.as_ref())
    }

    /// Returns the expected decoded cell for the new value.
    fn new_cell(&self) -> Cell {
        model_cell(self.new.as_ref())
    }
}

/// Generated table schema, publication masks, replica identity, and one
/// row update, constrained to what PostgreSQL can publish.
#[cfg(feature = "test-utils")]
#[derive(Debug, Clone)]
struct UpdateDeleteCase {
    /// `REPLICA IDENTITY FULL` when set; otherwise a key identity
    /// (`DEFAULT` with a primary key, or `USING INDEX`).
    full_identity: bool,
    columns: Vec<ModelColumn>,
}

/// Raw per-column draw before [`UpdateDeleteCase`] normalization:
/// `(is_text, nullable, replicated, identity)`, `(old_null, old_int,
/// old_text)`, `(changed, new_null, new_int, new_text)`, `toasted`.
#[cfg(feature = "test-utils")]
type RawModelColumn =
    ((bool, bool, bool, bool), (bool, i64, String), (bool, bool, i64, String), bool);

/// One field of a tuple as the model encodes it on the wire.
#[cfg(feature = "test-utils")]
#[derive(Debug, Clone)]
enum ModelTupleCell {
    Null,
    UnchangedToast,
    Text(String),
}

#[cfg(feature = "test-utils")]
impl ModelTupleCell {
    /// Encodes an optional model value as a text or null field.
    fn from_value(value: Option<&ModelValue>) -> Self {
        value.map_or(Self::Null, |value| Self::Text(value.to_pg_text()))
    }
}

#[cfg(feature = "test-utils")]
impl UpdateDeleteCase {
    /// Builds a case that PostgreSQL could publish from raw draws.
    ///
    /// The rules mirror source constraints rather than narrowing the
    /// envelope: an update/delete publication must replicate every
    /// replica-identity column, a key identity has at least one column and
    /// its columns are `NOT NULL`, `FULL` flags every replicated column as
    /// identity, and only a non-null, unchanged varlena value can be sent
    /// as unchanged TOAST.
    fn from_raw(full_identity: bool, raw_columns: Vec<RawModelColumn>) -> Self {
        let mut columns: Vec<ModelColumn> = raw_columns
            .iter()
            .map(|((is_text, nullable, replicated, identity), ..)| ModelColumn {
                typ: if *is_text { ModelColumnType::Text } else { ModelColumnType::Int8 },
                nullable: *nullable,
                replicated: *replicated,
                identity: *replicated && (full_identity || *identity),
                old: None,
                new: None,
                unchanged_toast: false,
            })
            .collect();

        if !columns.iter().any(|column| column.replicated) {
            columns[0].replicated = true;
            columns[0].identity = full_identity;
        }
        if !columns.iter().any(|column| column.identity) {
            columns.iter_mut().find(|column| column.replicated).unwrap().identity = true;
        }

        for (column, raw_column) in columns.iter_mut().zip(&raw_columns) {
            let (_, (old_null, old_int, old_text), (changed, new_null, new_int, new_text), toasted) =
                raw_column;
            // Key identities come from a primary key or a unique index over
            // `NOT NULL` columns.
            if column.identity && !full_identity {
                column.nullable = false;
            }

            let typ = column.typ;
            let value = |int: &i64, text: &String| match typ {
                ModelColumnType::Int8 => ModelValue::Int8(*int),
                ModelColumnType::Text => ModelValue::Text(text.clone()),
            };
            column.old = (!(column.nullable && *old_null)).then(|| value(old_int, old_text));
            column.new = if !changed {
                column.old.clone()
            } else if column.nullable && *new_null {
                None
            } else {
                Some(value(new_int, new_text))
            };
            column.unchanged_toast = *toasted
                && typ == ModelColumnType::Text
                && column.replicated
                && column.old.is_some()
                && column.new == column.old;
        }

        Self { full_identity, columns }
    }

    /// Builds the replicated schema etl would hold for this table.
    fn replicated_table_schema(&self) -> ReplicatedTableSchema {
        let mut primary_key_position = 0;
        let column_schemas = self
            .columns
            .iter()
            .enumerate()
            .map(|(index, column)| {
                let typ = match column.typ {
                    ModelColumnType::Int8 => Type::INT8,
                    ModelColumnType::Text => Type::TEXT,
                };
                let column_schema = ColumnSchema::new(
                    format!("c{index}"),
                    typ,
                    -1,
                    i32::try_from(index + 1).unwrap(),
                    column.nullable,
                );
                if column.identity && !self.full_identity {
                    primary_key_position += 1;
                    column_schema.with_primary_key(primary_key_position)
                } else {
                    column_schema
                }
            })
            .collect();
        let table_schema = Arc::new(TableSchema::new(
            TableId::new(42),
            TableName::new("public".to_owned(), "model".to_owned()),
            column_schemas,
        ));
        let mask = |flag: fn(&ModelColumn) -> bool| {
            self.columns.iter().map(|column| u8::from(flag(column))).collect::<Vec<_>>()
        };

        ReplicatedTableSchema::from_masks(
            table_schema,
            ReplicationMask::from_bytes(mask(|column| column.replicated)),
            crate::schema::IdentityMask::from_bytes(mask(|column| column.identity)),
        )
    }

    /// Returns the replicated columns in table order.
    fn replicated_columns(&self) -> impl Iterator<Item = &ModelColumn> {
        self.columns.iter().filter(|column| column.replicated)
    }

    /// Returns whether pgoutput attaches a `K` tuple to the update.
    ///
    /// `heap_update` logs the old key when a key column changed or when a
    /// key column is stored externally, which is the case for every key
    /// column the new tuple sends as unchanged TOAST.
    fn sends_key_tuple(&self) -> bool {
        !self.full_identity
            && self.replicated_columns().any(|column| {
                column.identity && (column.old != column.new || column.unchanged_toast)
            })
    }

    /// Encodes the `O` tuple: the detoasted old row over replicated
    /// columns.
    fn full_old_tuple(&self) -> Vec<ModelTupleCell> {
        self.replicated_columns()
            .map(|column| ModelTupleCell::from_value(column.old.as_ref()))
            .collect()
    }

    /// Encodes the `K` tuple the way pgoutput writes it.
    ///
    /// `ExtractReplicaIdentity` forms a full-width heap tuple with nulls
    /// outside the key, and `logicalrep_write_tuple` writes every published
    /// column of it.
    fn key_tuple(&self) -> Vec<ModelTupleCell> {
        self.replicated_columns()
            .map(|column| {
                if column.identity {
                    ModelTupleCell::from_value(column.old.as_ref())
                } else {
                    ModelTupleCell::Null
                }
            })
            .collect()
    }

    /// Encodes the `N` tuple, with `u` for unchanged TOAST columns.
    fn new_tuple(&self) -> Vec<ModelTupleCell> {
        self.replicated_columns()
            .map(|column| {
                if column.unchanged_toast {
                    ModelTupleCell::UnchangedToast
                } else {
                    ModelTupleCell::from_value(column.new.as_ref())
                }
            })
            .collect()
    }

    /// Returns the old-side tuple for an update, or `None` when pgoutput
    /// sends neither `O` nor `K`.
    fn update_old_side_tuple(&self) -> Option<Vec<ModelTupleCell>> {
        if self.full_identity {
            Some(self.full_old_tuple())
        } else if self.sends_key_tuple() {
            Some(self.key_tuple())
        } else {
            None
        }
    }

    /// Returns the old-side tuple pgoutput sends for a delete.
    fn delete_old_side_tuple(&self) -> Vec<ModelTupleCell> {
        if self.full_identity { self.full_old_tuple() } else { self.key_tuple() }
    }

    /// Returns the old row etl must decode from a delete.
    fn expected_delete_old_row(&self) -> OldTableRow {
        if self.full_identity {
            OldTableRow::Full(TableRow::new(
                self.replicated_columns().map(ModelColumn::old_cell).collect(),
            ))
        } else {
            OldTableRow::Key(TableRow::new(
                self.replicated_columns()
                    .filter(|column| column.identity)
                    .map(ModelColumn::old_cell)
                    .collect(),
            ))
        }
    }

    /// Returns the old row etl must decode from an update.
    fn expected_update_old_row(&self) -> Option<OldTableRow> {
        (self.full_identity || self.sends_key_tuple()).then(|| self.expected_delete_old_row())
    }

    /// Returns the new row etl must decode from an update.
    ///
    /// An unchanged TOAST column is recoverable from a full old row, or
    /// from a key row when it is a key column; every other one is missing.
    fn expected_new_row(&self) -> UpdatedTableRow {
        let sends_key_tuple = self.sends_key_tuple();
        let mut present_values = Vec::new();
        let mut missing_column_indexes = Vec::new();
        for (index, column) in self.replicated_columns().enumerate() {
            let recoverable = self.full_identity || (sends_key_tuple && column.identity);
            if column.unchanged_toast && !recoverable {
                missing_column_indexes.push(index);
            } else {
                present_values.push(column.new_cell());
            }
        }

        if missing_column_indexes.is_empty() {
            UpdatedTableRow::Full(TableRow::new(present_values))
        } else {
            UpdatedTableRow::Partial(PartialTableRow::new(
                self.replicated_columns().count(),
                TableRow::new(present_values),
                missing_column_indexes,
            ))
        }
    }
}

/// Borrows model tuple fields as the shared test encoder's input.
#[cfg(feature = "test-utils")]
fn test_tuple(cells: &[ModelTupleCell]) -> Vec<TestTupleData<'_>> {
    cells
        .iter()
        .map(|cell| match cell {
            ModelTupleCell::Null => TestTupleData::Null,
            ModelTupleCell::UnchangedToast => TestTupleData::UnchangedToast,
            ModelTupleCell::Text(value) => TestTupleData::Text(value),
        })
        .collect()
}

/// Truncates `cells` to `width` or pads it with nulls.
#[cfg(feature = "test-utils")]
fn resize_tuple(cells: &[ModelTupleCell], width: usize) -> Vec<ModelTupleCell> {
    let mut resized = cells.to_vec();
    resized.resize(width, ModelTupleCell::Null);
    resized
}

/// Encodes an update whose old side is `O` for full identity and `K`
/// otherwise.
#[cfg(feature = "test-utils")]
fn model_update_body(
    full_identity: bool,
    old_side: Option<&[ModelTupleCell]>,
    new_tuple: &[ModelTupleCell],
) -> postgres_replication::protocol::UpdateBody {
    let old_side = old_side.map(test_tuple);
    let new_tuple = test_tuple(new_tuple);
    if full_identity {
        parse_update_body_from_parts(42, old_side.as_deref(), None, &new_tuple)
    } else {
        parse_update_body_from_parts(42, None, old_side.as_deref(), &new_tuple)
    }
}

/// Encodes a delete whose old side is `O` for full identity and `K`
/// otherwise.
#[cfg(feature = "test-utils")]
fn model_delete_body(
    full_identity: bool,
    old_side: &[ModelTupleCell],
) -> postgres_replication::protocol::DeleteBody {
    let old_side = test_tuple(old_side);
    if full_identity {
        parse_delete_body_from_parts(42, Some(&old_side), None)
    } else {
        parse_delete_body_from_parts(42, None, Some(&old_side))
    }
}

/// Generates tables of 1 to 10 `int8`/`text` columns with random
/// nullability, publication column list, replica identity, and one row
/// update.
#[cfg(feature = "test-utils")]
fn update_delete_case() -> impl Strategy<Value = UpdateDeleteCase> {
    let raw_column = (
        (any::<bool>(), any::<bool>(), any::<bool>(), any::<bool>()),
        (any::<bool>(), any::<i64>(), pg_text()),
        (any::<bool>(), any::<bool>(), any::<i64>(), pg_text()),
        any::<bool>(),
    );

    (any::<bool>(), collection::vec(raw_column, 1..=10)).prop_map(|(full_identity, raw_columns)| {
        UpdateDeleteCase::from_raw(full_identity, raw_columns)
    })
}

#[cfg(feature = "test-utils")]
#[test]
fn update_and_delete_tuples_decode_like_pgoutput_reference_model() {
    run_property(
        "update_and_delete_tuples_decode_like_pgoutput_reference_model",
        &update_delete_case(),
        |case| {
            let update_body = model_update_body(
                case.full_identity,
                case.update_old_side_tuple().as_deref(),
                &case.new_tuple(),
            );
            let update = parse_event_from_update_message(
                case.replicated_table_schema(),
                PgLsn::from(20),
                0,
                &update_body,
            )
            .unwrap();
            prop_assert_eq!(update.old_table_row, case.expected_update_old_row());
            prop_assert_eq!(update.updated_table_row, case.expected_new_row());

            let delete_body = model_delete_body(case.full_identity, &case.delete_old_side_tuple());
            let delete = parse_event_from_delete_message(
                case.replicated_table_schema(),
                PgLsn::from(20),
                0,
                &delete_body,
            )
            .unwrap();
            prop_assert_eq!(delete.old_table_row, Some(case.expected_delete_old_row()));

            Ok(())
        },
    );
}

#[cfg(feature = "test-utils")]
#[test]
fn update_and_delete_tuples_with_wrong_width_are_rejected() {
    run_property(
        "update_and_delete_tuples_with_wrong_width_are_rejected",
        &update_delete_case(),
        |case| {
            let replicated_count = case.replicated_columns().count();
            let identity_count = case.replicated_columns().filter(|column| column.identity).count();
            let new_tuple = case.new_tuple();
            let old_side = case.delete_old_side_tuple();

            for width in 0..=replicated_count + 1 {
                // Key images are accepted dense or full width; any other
                // width must fail rather than yield a short or shifted row.
                let accepted =
                    width == replicated_count || (!case.full_identity && width == identity_count);
                if !accepted {
                    let resized = resize_tuple(&old_side, width);

                    let update_body =
                        model_update_body(case.full_identity, Some(&resized), &new_tuple);
                    let update = parse_event_from_update_message(
                        case.replicated_table_schema(),
                        PgLsn::from(20),
                        0,
                        &update_body,
                    );
                    prop_assert_eq!(update.unwrap_err().kind(), ErrorKind::ConversionError);

                    let delete_body = model_delete_body(case.full_identity, &resized);
                    let delete = parse_event_from_delete_message(
                        case.replicated_table_schema(),
                        PgLsn::from(20),
                        0,
                        &delete_body,
                    );
                    prop_assert_eq!(delete.unwrap_err().kind(), ErrorKind::ConversionError);
                }

                if width != replicated_count {
                    let update_body = model_update_body(
                        case.full_identity,
                        case.update_old_side_tuple().as_deref(),
                        &resize_tuple(&new_tuple, width),
                    );
                    let update = parse_event_from_update_message(
                        case.replicated_table_schema(),
                        PgLsn::from(20),
                        0,
                        &update_body,
                    );
                    prop_assert_eq!(update.unwrap_err().kind(), ErrorKind::ConversionError);
                }
            }

            Ok(())
        },
    );
}
