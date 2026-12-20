//! ClickHouse integration coverage for destination writes, PostgreSQL
//! replication, and replay on both table engines.

mod cdc_property;
mod destination;
mod pipeline;
mod pipeline_crash_replay;
mod pipeline_large_rows;
mod pipeline_merge_tree;
mod pipeline_replacing_merge_tree;
