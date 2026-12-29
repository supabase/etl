//! Pipeline behavior from configuration validation through live replication.

mod configuration;
mod copy_durability;
mod copy_locks;
mod destination_faults;
mod dirty_restart;
mod failover_slots;
#[cfg(feature = "failpoints")]
mod failpoints;
mod inherited_tables;
mod lifecycle;
mod partitioned_tables;
mod publication;
mod recovery;
mod replica_identity;
mod schema_changes;
mod slot_invalidation;
mod standby;
mod sync_crash;
mod synced_pipeline;
mod table_copy;
mod table_sync;
mod temporary_slots;
mod unsupported_values;

#[path = "../support/mod.rs"]
mod support;
