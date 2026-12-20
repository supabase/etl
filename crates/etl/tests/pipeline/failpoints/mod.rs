//! Pipeline regressions that inject faults at internal worker boundaries.
//!
//! Nextest runs each case in its own process, which isolates the
//! process-global failpoint state.

mod durability;
mod feedback;
mod schema_replay;
mod support;
mod table_sync;
