//! PostgreSQL connections, replication protocol, migrations, and store
//! contracts.

mod copy_locks;
mod migrations;
mod replication;
mod role;
mod source_database;
mod store;
mod stream;

#[path = "../support/mod.rs"]
mod support;
