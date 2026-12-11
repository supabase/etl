//! Replication client and catalog integration tests.
//!
//! These cases use PostgreSQL slots, snapshots, catalogs, and pgoutput to
//! exercise the contracts the pipeline relies on.

mod captured_defaults;
mod client;
mod messages;
mod publication;
mod replica_identity;
mod schema;
mod schema_capture;
mod table_copy;

/// Counts the logical messages observed by the client and capture tests.
#[derive(Default)]
struct MessageCounts {
    begin_count: u64,
    commit_count: u64,
    origin_count: u64,
    message_count: u64,
    ddl_message_count: u64,
    relation_count: u64,
    type_count: u64,
    insert_count: u64,
    update_count: u64,
    delete_count: u64,
    truncate_count: u64,
    other_count: u64,
}
