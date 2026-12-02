//! Naming helpers for per-worker Postgres `application_name` values.
//!
//! Worker connections are tagged as `{base}:apply:{pipeline_id}` and
//! `{base}:table_sync:{pipeline_id}:{table_oid}` so they can be identified in
//! `pg_stat_activity` and targeted individually (e.g. by `pg_terminate_backend`
//! in tests). Connections not owned by a worker keep the plain base name.

use std::fmt::Display;

use tracing::debug;

use crate::schema::TableId;

/// Maximum length of a Postgres `application_name` in bytes.
///
/// Postgres silently truncates longer values, so names are clamped locally to
/// keep the worker suffix intact.
const MAX_APPLICATION_NAME_LENGTH: usize = 63;

/// Separator between the base application name and worker suffix parts.
///
/// `:` keeps suffixes unambiguous to parse, since base names contain `_`.
const SEPARATOR: char = ':';

/// Tag identifying apply worker connections.
pub const APPLY_WORKER_TAG: &str = "apply";
/// Tag identifying table sync worker connections.
pub const TABLE_SYNC_WORKER_TAG: &str = "table_sync";

/// Returns the `application_name` for an apply worker connection.
pub fn apply_worker_application_name(base: &str, pipeline_id: impl Display) -> String {
    with_worker_suffix(base, &format!("{SEPARATOR}{APPLY_WORKER_TAG}{SEPARATOR}{pipeline_id}"))
}

/// Returns the `application_name` for a table sync worker connection.
pub fn table_sync_worker_application_name(
    base: &str,
    pipeline_id: impl Display,
    table_id: TableId,
) -> String {
    with_worker_suffix(
        base,
        &format!(
            "{SEPARATOR}{TABLE_SYNC_WORKER_TAG}{SEPARATOR}{pipeline_id}{SEPARATOR}{}",
            table_id.into_inner()
        ),
    )
}

/// Appends a worker suffix to `base`, clamping `base` so the result fits the
/// Postgres limit with the suffix intact.
///
/// The suffix carries the worker identity that tests and operators match on, so
/// on overflow the base is truncated instead of letting Postgres cut the tail.
/// In-repo bases fit without clamping while pipeline id and table oid stay
/// within 15 digits combined; beyond that the suffix still survives.
fn with_worker_suffix(base: &str, suffix: &str) -> String {
    let max_allowed_len = MAX_APPLICATION_NAME_LENGTH.saturating_sub(suffix.len());
    if base.len() > max_allowed_len {
        debug!(base, suffix, "application_name base clamped to fit worker suffix");
    }

    let end = base.floor_char_boundary(max_allowed_len);

    format!("{}{suffix}", &base[..end])
}

#[cfg(test)]
#[path = "application_name_test.rs"]
mod tests;
