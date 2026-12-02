use std::num::{NonZeroU16, NonZeroU64};

use crate::shared::ReplicatorHealthConfig;

/// Partial listener configuration retains the defaults for omitted fields.
#[test]
fn defaults_and_overrides() {
    let config: ReplicatorHealthConfig = serde_json::from_str("{}").unwrap();
    assert_eq!(
        config,
        ReplicatorHealthConfig {
            port: NonZeroU16::new(9001).unwrap(),
            stall_timeout_ms: NonZeroU64::new(300_000).unwrap(),
        }
    );

    let config: ReplicatorHealthConfig =
        serde_json::from_str(r#"{"stall_timeout_ms":120000}"#).unwrap();
    assert_eq!(config.port.get(), 9001);
    assert_eq!(config.stall_timeout_ms.get(), 120_000);
}

/// A listener requires a nonzero port and inactivity allowance, which the
/// field types enforce while deserializing.
#[test]
fn rejects_zero_values() {
    for json in [r#"{"port":0}"#, r#"{"stall_timeout_ms":0}"#] {
        serde_json::from_str::<ReplicatorHealthConfig>(json).unwrap_err();
    }
}
