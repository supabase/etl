use chrono::Utc;

use super::TableRetryPolicy;

#[test]
fn retry_policy_serialization() {
    let no_retry = TableRetryPolicy::NoRetry;
    let json = serde_json::to_value(&no_retry).unwrap();
    assert_eq!(json, serde_json::json!({"type": "no_retry"}));
    let deserialized: TableRetryPolicy = serde_json::from_value(json).unwrap();
    assert!(matches!(deserialized, TableRetryPolicy::NoRetry));

    let manual_retry = TableRetryPolicy::ManualRetry;
    let json = serde_json::to_value(&manual_retry).unwrap();
    assert_eq!(json, serde_json::json!({"type": "manual_retry"}));
    let deserialized: TableRetryPolicy = serde_json::from_value(json).unwrap();
    assert!(matches!(deserialized, TableRetryPolicy::ManualRetry));

    let timestamp = Utc::now();
    let timed_retry = TableRetryPolicy::TimedRetry { next_retry: timestamp };
    let json = serde_json::to_value(&timed_retry).unwrap();
    assert_eq!(json, serde_json::json!({"type": "timed_retry", "next_retry": timestamp}));
    let deserialized: TableRetryPolicy = serde_json::from_value(json).unwrap();
    if let TableRetryPolicy::TimedRetry { next_retry } = deserialized {
        assert_eq!(next_retry, timestamp);
    } else {
        panic!("Expected TimedRetry variant");
    }
}
