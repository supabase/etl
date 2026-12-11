//! End-to-end replication against a PostgreSQL source.

mod copy_durability;
mod copy_locks;
mod destination_faults;
mod dirty_restart;
mod failover;
#[cfg(feature = "failpoints")]
mod failpoints;
mod inherited_tables;
mod lifecycle;
mod partitioned_tables;
mod publication;
mod read_replica;
mod recovery;
mod replica_identity;
mod replica_replay;
mod schema_changes;
mod sync_crash;
mod synced_pipeline;
mod table_copy;
mod table_sync;
mod temporary_slots;

#[path = "../support/mod.rs"]
mod support;
