mod bool;
mod event;
mod hex;
mod table_row;
mod text;
mod time;

#[cfg(any(all(test, feature = "test-utils"), feature = "fuzzing"))]
pub(crate) use event::RelationSchemaMismatchKind;
#[cfg(any(test, feature = "test-utils"))]
pub(crate) use event::convert_tuple_to_row;
#[cfg(feature = "fuzzing")]
pub(crate) use event::decodes_relation_text_losslessly;
pub(crate) use event::{
    ColumnSchemaMessage, DDL_MESSAGE_PREFIX, IdentityMessage, SchemaChangeMessage,
    build_table_schema, delete_message_payload_bytes, detect_relation_schema_mismatch,
    insert_message_payload_bytes, parse_event_from_begin_message, parse_event_from_commit_message,
    parse_event_from_delete_message, parse_event_from_insert_message,
    parse_event_from_truncate_message, parse_event_from_update_message,
    replicated_table_schema_from_relation, replication_masks_from_ddl,
    schema_snapshot_id_from_message, update_message_payload_bytes,
};
#[cfg(feature = "fuzzing")]
pub(crate) use hex::parse_bytea_hex_string as parse_bytea_hex_string_for_fuzzing;
pub(crate) use table_row::parse_table_row_from_postgres_copy_bytes;
#[cfg(any(test, feature = "test-utils", feature = "fuzzing", feature = "benchmarking"))]
pub(crate) use text::parse_cell_from_postgres_text;
#[cfg(feature = "fuzzing")]
pub(crate) use time::check_fast_paths_match_chrono;
