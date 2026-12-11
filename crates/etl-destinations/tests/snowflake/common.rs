//! Snowflake fixtures for authentication, cleanup, and durable-offset checks.

use std::{sync::Arc, time::Duration};

use etl::{
    schema::PgLsn,
    store::{DestinationStore, StateStore, WorkerType},
};
use etl_destinations::snowflake::{
    AuthManager, Config, Destination, HttpExchanger, OffsetToken, RestStreamClient, SqlClient,
    StreamClient, test_utils,
};
use futures::FutureExt;
use sha2::{Digest, Sha256};

/// Returns the physical Snowflake table name of a source table whose name
/// components neither start nor end with `_`.
pub fn snowflake_table_name(src_schema: &str, src_table: &str) -> String {
    let escaped_schema = src_schema.replace('_', "__");
    let escaped_table = src_table.replace('_', "__");
    format!("{escaped_schema}_{escaped_table}").to_uppercase()
}

pub fn build_auth() -> Arc<AuthManager<HttpExchanger>> {
    Arc::new(AuthManager::new(test_utils::load_test_config()).expect("AuthManager creation failed"))
}

/// Drops a raw table and the views ETL manages for it, ignoring failures.
pub async fn drop_table_and_views(sql: &SqlClient<AuthManager<HttpExchanger>>, table: &str) {
    let config = test_utils::load_test_config();
    let view = companion_name(table);
    for name in [&view, &format!("{view}_PENDING")] {
        let _ = sql
            .execute_ddl(&format!(
                "drop view if exists {}.{}.{}",
                quote(config.database()),
                quote(config.schema()),
                quote(name),
            ))
            .await;
    }
    let _ = sql.drop_table(table).await;
}

/// Drops the test tables and their managed views before propagating a panic.
pub async fn with_table_cleanup<F, Fut>(
    sql: &SqlClient<AuthManager<HttpExchanger>>,
    tables: &[&str],
    test_fn: F,
) where
    F: FnOnce() -> Fut,
    Fut: Future<Output = ()>,
{
    let result = std::panic::AssertUnwindSafe(test_fn()).catch_unwind().await;

    for table in tables {
        drop_table_and_views(sql, table).await;
    }

    if let Err(e) = result {
        std::panic::resume_unwind(e);
    }
}

/// Waits for the local apply checkpoint to cover a commit before stopping
/// intake. Callers bound the wait so pipeline shutdown still runs on timeout.
pub async fn wait_for_replication_checkpoint(store: &impl StateStore, commit_lsn: PgLsn) {
    loop {
        if store
            .get_replication_checkpoint(WorkerType::Apply)
            .await
            .unwrap()
            .is_some_and(|lsn| lsn >= commit_lsn)
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Polls for the exact offset through the destination, retrying status errors.
pub async fn poll_destination_offset<S, T, C>(
    destination: &Destination<S, T, C>,
    table_id: etl::schema::TableId,
    expected: &OffsetToken,
    interval: std::time::Duration,
    max_attempts: usize,
) -> Option<OffsetToken>
where
    S: DestinationStore,
    T: etl_destinations::snowflake::TokenProvider + 'static,
    C: StreamClient,
{
    for attempt in 0..max_attempts {
        if attempt > 0 {
            tokio::time::sleep(interval).await;
        }

        if let Ok(Some(offset)) = destination.fetch_committed_offset(table_id).await
            && &offset == expected
        {
            return Some(offset);
        }
    }
    None
}

/// Polls for the exact channel offset, treating status errors as test failures.
pub async fn poll_stream_offset(
    stream: &RestStreamClient<AuthManager<HttpExchanger>>,
    config: &Config,
    table: &str,
    channel: &str,
    expected: &OffsetToken,
    interval: std::time::Duration,
    max_attempts: usize,
) -> Option<OffsetToken> {
    for _ in 0..max_attempts {
        tokio::time::sleep(interval).await;
        let status = stream
            .channel_status(config.database(), config.schema(), table, channel)
            .await
            .expect("channel_status failed");
        if status.offset_token.as_ref() == Some(expected) {
            return status.offset_token;
        }
    }
    None
}

/// Quotes a test SQL identifier without changing its case.
pub fn quote(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Derives the documented companion name, including the long-identifier case.
pub fn companion_name(table: &str) -> String {
    if table.chars().count() + "_CURRENT_PENDING".len() > 255 {
        let hash: String =
            Sha256::digest(table.as_bytes()).iter().map(|byte| format!("{byte:02X}")).collect();
        format!("_ETL_{hash}_CURRENT")
    } else {
        format!("{table}_CURRENT")
    }
}

/// Selects the destination-managed view using only Snowflake-side identifiers.
pub fn companion_query(config: &Config, table: &str) -> String {
    format!(
        "select * from {}.{}.{}",
        quote(config.database()),
        quote(config.schema()),
        quote(&companion_name(table))
    )
}
