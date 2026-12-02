//! Stable DuckLake namespace paths shared by replication and maintenance.

use serde::{Deserialize, Serialize};

use crate::shared::{Validate, ValidationError};

/// Durable table identities with a rollback-incompatible namespaced shape.
#[derive(Deserialize, Serialize)]
#[serde(untagged, deny_unknown_fields)]
enum DuckLakeTableMetadata {
    /// Ordered namespace, source schema, and table components.
    Namespaced { namespaced: [String; 3] },
    /// Original representation, including its serialized field order.
    Legacy { schema: String, table: String },
}

/// A physical DuckLake table, with an optional source namespace above its
/// schema.
///
/// Missing namespaces retain the original metadata representation and replay
/// key. Namespaced metadata omits the top-level schema and table fields so
/// pre-namespace binaries reject it instead of writing into the flat layout.
#[derive(Clone, Debug, Eq, Hash, PartialEq, Deserialize, Serialize)]
#[serde(from = "DuckLakeTableMetadata", into = "DuckLakeTableMetadata")]
pub struct DuckLakeTableName {
    /// Source namespace; absent for existing flat destinations.
    namespace: Option<String>,
    /// Source schema, kept as one identifier even when it contains dots.
    schema: String,
    /// Source table name.
    table: String,
}

impl DuckLakeTableName {
    /// Creates a legacy, unnamespaced table reference.
    pub fn new(schema: impl Into<String>, table: impl Into<String>) -> Self {
        Self { namespace: None, schema: schema.into(), table: table.into() }
    }

    /// Sets the destination's persisted source namespace.
    pub fn with_namespace(mut self, namespace: Option<String>) -> Self {
        self.namespace = namespace;
        self
    }

    /// Returns the source namespace.
    pub fn namespace(&self) -> Option<&str> {
        self.namespace.as_deref()
    }

    /// Returns the leaf source schema.
    pub fn schema(&self) -> &str {
        &self.schema
    }

    /// Returns the source table.
    pub fn table(&self) -> &str {
        &self.table
    }

    /// Returns a stable replay key, preserving all pre-namespace keys.
    ///
    /// Hex-encoded components contain no dots, so new keys cannot collide with
    /// any legacy `schema.table` key, even when identifiers contain
    /// dots/colons.
    pub fn id(&self) -> String {
        match &self.namespace {
            None => format!("{}.{}", self.schema, self.table),
            Some(namespace) => format!(
                "{}{}:{}",
                Self::namespace_id_prefix(namespace),
                encode_replay_component(&self.schema),
                encode_replay_component(&self.table),
            ),
        }
    }

    /// Returns a readable name for metric labels, not a durable key.
    ///
    /// Without a namespace this matches the legacy [`Self::id`]. With one, it
    /// is `namespace.schema.table`. Identifiers are used literally, so the
    /// name can be ambiguous when they contain dots. Durable state must
    /// keep using [`Self::id`].
    pub fn metric_label(&self) -> String {
        match &self.namespace {
            None => format!("{}.{}", self.schema, self.table),
            Some(namespace) => format!("{}.{}.{}", namespace, self.schema, self.table),
        }
    }

    /// Prefix used to select replay state owned by one source namespace.
    pub fn namespace_id_prefix(namespace: &str) -> String {
        format!("v2:{}:", encode_replay_component(namespace))
    }

    /// Whether a replay key belongs to the selected layout and namespace.
    pub fn replay_key_matches_namespace(key: &str, namespace: Option<&str>) -> bool {
        match namespace {
            Some(namespace) => {
                !key.contains('.') && key.starts_with(&Self::namespace_id_prefix(namespace))
            }
            None => key.contains('.'),
        }
    }

    /// Renders a schema path for DuckLake functions accepting a schema string.
    pub fn schema_path(&self) -> String {
        match &self.namespace {
            None => self.schema.clone(),
            Some(namespace) => format!(
                "\"{}\".\"{}\"",
                namespace.replace('"', "\"\""),
                self.schema.replace('"', "\"\"")
            ),
        }
    }

    /// Returns whether this is ETL bookkeeping rather than a source table.
    pub fn is_internal_helper(&self) -> bool {
        self.table.starts_with("__etl_")
    }
}

impl From<DuckLakeTableMetadata> for DuckLakeTableName {
    fn from(metadata: DuckLakeTableMetadata) -> Self {
        match metadata {
            DuckLakeTableMetadata::Namespaced { namespaced: [namespace, schema, table] } => {
                Self { namespace: Some(namespace), schema, table }
            }
            DuckLakeTableMetadata::Legacy { schema, table } => {
                Self { namespace: None, schema, table }
            }
        }
    }
}

impl From<DuckLakeTableName> for DuckLakeTableMetadata {
    fn from(table_name: DuckLakeTableName) -> Self {
        match table_name.namespace {
            Some(namespace) => {
                Self::Namespaced { namespaced: [namespace, table_name.schema, table_name.table] }
            }
            None => Self::Legacy { schema: table_name.schema, table: table_name.table },
        }
    }
}

impl std::fmt::Display for DuckLakeTableName {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}.{}", self.schema_path(), self.table)
    }
}

/// Encodes literal identifier bytes without the legacy replay-key separator.
fn encode_replay_component(value: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(value.len() * 2);
    for byte in value.bytes() {
        encoded.push(char::from(HEX[usize::from(byte >> 4)]));
        encoded.push(char::from(HEX[usize::from(byte & 15)]));
    }
    encoded
}

/// Validates a namespace without treating its contents as a SQL path.
///
/// ASCII letters must be lowercase because DuckDB resolves even quoted
/// identifiers case-insensitively, while metadata and replay keys preserve
/// case. Reject aliases instead of normalizing a durable destination identity.
pub fn validate_ducklake_table_namespace(namespace: Option<&str>) -> Result<(), ValidationError> {
    if namespace.is_some_and(|namespace| namespace.is_empty() || namespace.contains('\0')) {
        return Err(ValidationError::InvalidFieldValue {
            field: "table_namespace".to_owned(),
            constraint: "must be nonempty and contain no NUL characters".to_owned(),
        });
    }
    if namespace.is_some_and(|namespace| namespace.bytes().any(|byte| byte.is_ascii_uppercase())) {
        return Err(ValidationError::InvalidFieldValue {
            field: "table_namespace".to_owned(),
            constraint: "must use lowercase ASCII letters to avoid case-insensitive schema aliases"
                .to_owned(),
        });
    }
    Ok(())
}

impl Validate for DuckLakeTableName {
    fn validate(&self) -> Result<(), ValidationError> {
        validate_ducklake_table_namespace(self.namespace())
    }
}

#[cfg(test)]
#[path = "ducklake_namespace_test.rs"]
mod tests;
