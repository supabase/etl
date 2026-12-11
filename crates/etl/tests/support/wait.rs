//! Polling for PostgreSQL conditions that have no test notification.

use std::{
    future::Future,
    time::{Duration, Instant},
};

use tokio::time::sleep;

const CONDITION_TIMEOUT: Duration = Duration::from_secs(60);
const CONDITION_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// Polls a PostgreSQL condition until it returns true.
///
/// Checks the deadline after each completed query.
///
/// # Panics
///
/// Panics if a check fails or the condition does not become true in time.
pub(crate) async fn wait_for_pg_condition<F, Fut>(description: &str, mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<bool, tokio_postgres::Error>>,
{
    let deadline = Instant::now() + CONDITION_TIMEOUT;

    loop {
        if condition().await.unwrap() {
            return;
        }

        assert!(
            Instant::now() < deadline,
            "timed out waiting for {description} after {CONDITION_TIMEOUT:?}",
        );

        sleep(CONDITION_POLL_INTERVAL).await;
    }
}
