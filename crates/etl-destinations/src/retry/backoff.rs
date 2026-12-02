//! Exponential backoff for destination-owned retry loops.
//!
//! This module owns attempt counting, delay growth, and sleeping, while
//! logging and metrics stay at the destination call site. A loop retries only
//! errors that are [`Retryability::Retryable`], so local retries follow the
//! same classification as the pipeline's retry policy.

use std::{future::Future, time::Duration};

use etl::error::Retryability;

use crate::retry::ClassifiedError;

/// Retry policy for one destination-owned operation.
///
/// `max_retries` counts retries after the initial attempt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct RetryPolicy {
    /// Maximum number of retries after the first attempt.
    pub(crate) max_retries: u32,
    /// Delay before the first retry.
    pub(crate) initial_delay: Duration,
    /// Upper bound for the exponential backoff base delay.
    pub(crate) max_delay: Duration,
}

/// Retry metadata emitted before one sleep.
#[derive(Debug)]
pub(crate) struct RetryAttempt<'a, E> {
    /// One-based retry number.
    pub(crate) retry_index: u32,
    /// Configured retry limit.
    pub(crate) max_retries: u32,
    /// Exponential backoff delay before caller-specific shaping.
    #[cfg_attr(not(test), expect(dead_code, reason = "base delay is inspected by retry tests"))]
    pub(crate) base_delay: Duration,
    /// Final delay that will be slept.
    #[cfg_attr(
        all(
            not(test),
            not(any(feature = "bigquery", feature = "clickhouse", feature = "snowflake"))
        ),
        expect(dead_code, reason = "DuckLake logs its own retry delay")
    )]
    pub(crate) sleep_delay: Duration,
    /// Error that triggered the retry.
    pub(crate) error: &'a E,
}

/// Executes an async operation with exponential backoff while it fails with a
/// retryable error.
///
/// The helper owns attempt counting, delay growth, and sleeping, and retries an
/// error only when [`ClassifiedError::retryability`] is
/// [`Retryability::Retryable`]. `stop_early` can end retries sooner, for
/// example during shutdown or when resending in place is unsafe; it cannot
/// retry a permanent error. Callers retain delay shaping, logging, and metrics.
pub(crate) async fn retry_with_backoff<
    T,
    E,
    AttemptFn,
    AttemptFut,
    StopEarly,
    TransformDelay,
    OnRetry,
>(
    policy: RetryPolicy,
    mut stop_early: StopEarly,
    mut transform_delay: TransformDelay,
    mut on_retry: OnRetry,
    mut attempt_fn: AttemptFn,
) -> Result<T, E>
where
    E: ClassifiedError,
    AttemptFn: FnMut() -> AttemptFut,
    AttemptFut: Future<Output = Result<T, E>>,
    StopEarly: FnMut(&E) -> bool,
    TransformDelay: FnMut(Duration) -> Duration,
    OnRetry: FnMut(RetryAttempt<'_, E>),
{
    let mut total_attempts = 0_u32;
    let mut base_delay = policy.initial_delay.min(policy.max_delay);

    loop {
        total_attempts = total_attempts.saturating_add(1);

        match attempt_fn().await {
            Ok(value) => return Ok(value),
            Err(error) => {
                let retry_index = total_attempts;
                if retry_index > policy.max_retries
                    || error.retryability() == Retryability::Permanent
                    || stop_early(&error)
                {
                    return Err(error);
                }

                let sleep_delay = transform_delay(base_delay);
                on_retry(RetryAttempt {
                    retry_index,
                    max_retries: policy.max_retries,
                    base_delay,
                    sleep_delay,
                    error: &error,
                });

                tokio::time::sleep(sleep_delay).await;
                base_delay =
                    base_delay.checked_mul(2).unwrap_or(Duration::MAX).min(policy.max_delay);
            }
        }
    }
}

#[cfg(test)]
#[path = "backoff_test.rs"]
mod tests;
