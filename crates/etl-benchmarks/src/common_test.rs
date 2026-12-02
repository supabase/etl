use anyhow::anyhow;
use clap::ValueEnum;

use crate::common::{DestinationType, finish_run, parse_clickhouse_database_prefix};

#[cfg(feature = "snowflake")]
#[test]
fn snowflake_sweep_recognizes_reserved_run_schemas() {
    use crate::common::{
        DEFAULT_COPY_PIPELINE_ID, DEFAULT_STREAMING_PIPELINE_ID, is_snowflake_run_schema,
    };

    for id in ["1", "150", DEFAULT_COPY_PIPELINE_ID, DEFAULT_STREAMING_PIPELINE_ID] {
        assert!(is_snowflake_run_schema(&format!("bench_{id}"), "bench_"));
    }
    for name in ["bench_", "bench_manual", "bench_1_archive", "other_150"] {
        assert!(!is_snowflake_run_schema(name, "bench_"));
    }
}

#[test]
fn bigquery_destination_uses_bigquery_for_cli() {
    assert_eq!(DestinationType::from_str("bigquery", false), Ok(DestinationType::BigQuery));
}

#[test]
fn bigquery_destination_uses_snake_case_for_serde() {
    let value = serde_json::to_value(DestinationType::BigQuery).unwrap();
    assert_eq!(value, "big_query");
}

#[test]
fn clickhouse_database_prefix_accepts_only_unquoted_identifiers() {
    for value in ["bench", "_bench", "Bench_2"] {
        assert_eq!(parse_clickhouse_database_prefix(value).as_deref(), Ok(value));
    }

    for value in ["", "123", "1bench", "a`b", "x\\x41", "bench-1", "bé", "a b", "bench;drop"] {
        assert!(parse_clickhouse_database_prefix(value).is_err(), "{value:?}");
    }
}

#[test]
fn finish_run_returns_run_error_before_cleanup_errors() {
    assert_eq!(finish_run(Ok(1), [Ok(()), Ok(())]).unwrap(), 1);

    let error = finish_run(Ok(1), [Err(anyhow!("slots")), Ok(())]).unwrap_err();
    assert_eq!(error.to_string(), "slots");

    let error =
        finish_run(Ok(1), [Err(anyhow!("slots")), Err(anyhow!("destination"))]).unwrap_err();
    assert_eq!(error.to_string(), "slots");

    let error = finish_run::<()>(Err(anyhow!("run")), [Err(anyhow!("slots"))]).unwrap_err();
    assert_eq!(error.to_string(), "run");
}
