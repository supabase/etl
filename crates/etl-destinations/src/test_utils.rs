//! Replicated table fixtures for destination unit tests.

use std::sync::Arc;

use etl::schema::{
    ColumnSchema, IdentityMask, IdentityType, ReplicatedTableSchema, ReplicationMask, TableId,
    TableName, TableSchema, Type,
};

/// Builds the users table with the requested replica identity.
pub(crate) fn replicated_schema(identity_type: IdentityType) -> ReplicatedTableSchema {
    replicated_schema_with_primary_key_type(Type::INT4, identity_type)
}

/// Builds a users table with the requested primary key type and identity.
pub(crate) fn replicated_schema_with_primary_key_type(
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

/// Names the non-key column to exercise destination identifier rules.
#[cfg(any(feature = "bigquery", feature = "clickhouse"))]
pub(crate) fn replicated_schema_with_column_name(column_name: &str) -> ReplicatedTableSchema {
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

/// Publishes only the second column of a composite primary key.
#[cfg(any(feature = "bigquery", feature = "clickhouse"))]
pub(crate) fn replicated_schema_with_partial_primary_key() -> ReplicatedTableSchema {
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
