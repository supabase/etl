use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

/// Defines the retry strategy for a failed table replication.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TableRetryPolicy {
    /// No retry should be attempted, the system has to be fixed by hand.
    NoRetry,
    /// Retry after it was manually triggered.
    ManualRetry,
    /// Retry after the specified timestamp.
    TimedRetry {
        /// Timestamp at which a timed retry should next run.
        next_retry: DateTime<Utc>,
    },
}

impl TableRetryPolicy {
    /// Creates a timed retry policy relative to the current time.
    pub fn retry_in(duration: Duration) -> Self {
        Self::TimedRetry { next_retry: Utc::now() + duration }
    }
}

#[cfg(test)]
#[path = "retry_policy_test.rs"]
mod tests;
