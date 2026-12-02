use std::time::Duration;

use chrono::{DateTime, Utc};

use crate::{
    error::ErrorKind, replication::state::TableRetryPolicy,
    runtime::table_sync::worker::timed_retry_policy,
};

/// Checked retry construction preserves the requested delay at both bounds.
#[test]
fn timed_retry_policy_preserves_delay() {
    let now = DateTime::from_timestamp(0, 0).unwrap();
    for delay_ms in [1_000, 86_400_000] {
        let policy = timed_retry_policy(Duration::from_millis(delay_ms), now).unwrap();
        let TableRetryPolicy::TimedRetry { next_retry } = policy else {
            panic!("Expected timed retry policy");
        };
        assert_eq!((next_retry - now).to_std().unwrap(), Duration::from_millis(delay_ms));
    }
}

/// Oversized durations and overflowing deadlines are typed failures, not
/// panics.
#[test]
fn timed_retry_policy_rejects_overflow() {
    let now = DateTime::from_timestamp(0, 0).unwrap();
    for (delay, now) in [
        (Duration::from_millis(u64::MAX), now),
        (Duration::from_millis(u64::try_from(i64::MAX).unwrap()), now),
        (Duration::from_secs(1), DateTime::<Utc>::MAX_UTC),
    ] {
        let err = timed_retry_policy(delay, now).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigError);
    }
}
