use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};

use tokio::time::Instant;

use super::*;

/// Error returned by test operations.
#[derive(Debug, PartialEq, Eq)]
struct TestError {
    /// Zero-based attempt that failed.
    attempt: usize,
    /// Whether the failed attempt may succeed again.
    retryability: Retryability,
}

impl ClassifiedError for TestError {
    fn retryability(&self) -> Retryability {
        self.retryability
    }
}

/// Returns a retryable failure of `attempt`.
fn retryable(attempt: usize) -> TestError {
    TestError { attempt, retryability: Retryability::Retryable }
}

/// Retries until the operation succeeds.
#[tokio::test(start_paused = true)]
async fn retry_with_backoff_retries_until_success() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let (seen_retries_tx, seen_retries) = mpsc::channel();

    let attempts_for_task = Arc::clone(&attempts);
    let handle = tokio::spawn(async move {
        retry_with_backoff(
            RetryPolicy {
                max_retries: 3,
                initial_delay: Duration::from_millis(5),
                max_delay: Duration::from_millis(20),
            },
            |_| false,
            |delay| delay,
            move |attempt: RetryAttempt<'_, TestError>| {
                seen_retries_tx
                    .send((attempt.retry_index, attempt.base_delay, attempt.sleep_delay))
                    .unwrap();
            },
            move || {
                let attempts = Arc::clone(&attempts_for_task);
                async move {
                    let current = attempts.fetch_add(1, Ordering::SeqCst);
                    if current < 2 { Err(retryable(current)) } else { Ok("done") }
                }
            },
        )
        .await
    });

    tokio::task::yield_now().await;
    assert_eq!(attempts.load(Ordering::SeqCst), 1);

    tokio::time::advance(Duration::from_millis(5)).await;
    tokio::task::yield_now().await;
    assert_eq!(attempts.load(Ordering::SeqCst), 2);

    tokio::time::advance(Duration::from_millis(10)).await;
    tokio::task::yield_now().await;

    assert_eq!(handle.await.unwrap().unwrap(), "done");
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(
        seen_retries.try_iter().collect::<Vec<_>>(),
        vec![
            (1, Duration::from_millis(5), Duration::from_millis(5),),
            (2, Duration::from_millis(10), Duration::from_millis(10),),
        ]
    );
}

/// Caps exponential delay growth at the configured maximum.
#[tokio::test(start_paused = true)]
async fn retry_with_backoff_caps_delay_growth() {
    let mut attempt_times = Vec::new();
    let mut base_delays = Vec::new();
    let started = Instant::now();

    let failure = retry_with_backoff(
        RetryPolicy {
            max_retries: 3,
            initial_delay: Duration::from_millis(5),
            max_delay: Duration::from_millis(8),
        },
        |_| false,
        |delay| delay,
        |attempt: RetryAttempt<'_, TestError>| base_delays.push(attempt.base_delay),
        || {
            attempt_times.push(started.elapsed());

            async { Err::<(), _>(retryable(0)) }
        },
    )
    .await
    .unwrap_err();

    assert_eq!(failure, retryable(0));
    assert_eq!(
        base_delays,
        [Duration::from_millis(5), Duration::from_millis(8), Duration::from_millis(8)]
    );
    assert_eq!(
        attempt_times,
        [
            Duration::ZERO,
            Duration::from_millis(5),
            Duration::from_millis(13),
            Duration::from_millis(21),
        ]
    );
}

/// Stops immediately on a permanent error, and when `stop_early` asks to,
/// even though the error is retryable.
#[tokio::test]
async fn retry_with_backoff_stops_on_permanent_error_or_early_stop() {
    let on_retry_calls = Arc::new(AtomicUsize::new(0));
    let policy = RetryPolicy {
        max_retries: 5,
        initial_delay: Duration::from_millis(5),
        max_delay: Duration::from_millis(20),
    };
    let permanent = TestError { attempt: 0, retryability: Retryability::Permanent };

    let mut attempts = 0;
    let on_retry_calls_for_permanent = Arc::clone(&on_retry_calls);
    let failure = retry_with_backoff(
        policy,
        |_| false,
        |delay| delay,
        move |_attempt: RetryAttempt<'_, TestError>| {
            on_retry_calls_for_permanent.fetch_add(1, Ordering::SeqCst);
        },
        || {
            attempts += 1;
            async { Err::<(), _>(TestError { attempt: 0, retryability: Retryability::Permanent }) }
        },
    )
    .await
    .unwrap_err();
    assert_eq!(attempts, 1);
    assert_eq!(failure, permanent);

    let mut attempts = 0;
    let on_retry_calls_for_stop = Arc::clone(&on_retry_calls);
    let failure = retry_with_backoff(
        policy,
        |_| true,
        |delay| delay,
        move |_attempt: RetryAttempt<'_, TestError>| {
            on_retry_calls_for_stop.fetch_add(1, Ordering::SeqCst);
        },
        || {
            attempts += 1;
            async { Err::<(), _>(retryable(0)) }
        },
    )
    .await
    .unwrap_err();
    assert_eq!(attempts, 1);
    assert_eq!(failure, retryable(0));

    assert_eq!(on_retry_calls.load(Ordering::SeqCst), 0);
}

/// Applies caller-provided delay shaping before sleeping.
#[tokio::test(start_paused = true)]
async fn retry_with_backoff_applies_transformed_delay() {
    let mut attempts = 0;
    let mut sleep_delays = Vec::new();
    let started = Instant::now();

    let result = retry_with_backoff(
        RetryPolicy {
            max_retries: 1,
            initial_delay: Duration::from_millis(5),
            max_delay: Duration::from_millis(20),
        },
        |_| false,
        |delay| delay + Duration::from_millis(3),
        |attempt: RetryAttempt<'_, TestError>| sleep_delays.push(attempt.sleep_delay),
        || {
            let current = attempts;
            attempts += 1;

            async move { if current == 0 { Err(retryable(current)) } else { Ok("done") } }
        },
    )
    .await;

    assert_eq!(result.unwrap(), "done");
    assert_eq!(attempts, 2);
    assert_eq!(sleep_delays, [Duration::from_millis(8)]);
    assert_eq!(started.elapsed(), Duration::from_millis(8));
}

/// Returns the last error after exhausting retries.
#[tokio::test(start_paused = true)]
async fn retry_with_backoff_returns_last_error_after_exhaustion() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_for_task = Arc::clone(&attempts);
    let handle = tokio::spawn(async move {
        retry_with_backoff(
            RetryPolicy {
                max_retries: 2,
                initial_delay: Duration::from_millis(5),
                max_delay: Duration::from_millis(20),
            },
            |_| false,
            |delay| delay,
            |_attempt: RetryAttempt<'_, TestError>| {},
            move || {
                let attempts = Arc::clone(&attempts_for_task);
                async move { Err::<(), _>(retryable(attempts.fetch_add(1, Ordering::SeqCst))) }
            },
        )
        .await
    });

    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(5)).await;
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_millis(10)).await;
    tokio::task::yield_now().await;

    let failure = handle.await.unwrap().unwrap_err();
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(failure, retryable(2));
}
