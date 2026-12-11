//! Decoding contracts for COPY data and the logical replication stream.
//!
//! These cases use PostgreSQL wire values and observe the order in which schema
//! and row changes reach the pipeline.

mod ddl;
mod values;
