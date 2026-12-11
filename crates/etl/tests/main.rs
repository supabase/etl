#![cfg(feature = "test-utils")]

mod copy_cdc_differential;
mod default_expression_property;
mod hostname_connections;
mod migrations;
mod pipeline;
mod pipeline_copy_locks;
mod pipeline_dirty_restart;
mod pipeline_failover;
mod pipeline_read_replica;
mod pipeline_replica_identity;
mod pipeline_sync_crash;
mod pipeline_temporary_slots;
#[cfg(feature = "failpoints")]
mod pipeline_with_failpoints;
mod pipeline_with_faulty_destination;
mod pipeline_with_inherited_table;
mod pipeline_with_partitioned_table;
mod pipeline_with_schema_changes;
mod pipeline_with_unsupported_values;
mod postgres_store;
mod replication;
mod replication_copy_locks;
mod replication_stream;
mod support;
mod value_roundtrip;
