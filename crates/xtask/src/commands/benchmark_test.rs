use clap::Parser;
use serde_json::json;

use crate::commands::benchmark::{BenchmarkArgs, Checkout, aggregate_reports};

/// Parses benchmark arguments as the task runner would.
#[derive(Parser)]
struct TestCli {
    #[command(flatten)]
    args: BenchmarkArgs,
}

#[test]
fn baseline_comparison_gives_each_checkout_the_first_slot_equally_often() {
    for warmups in 0..4_usize {
        for samples in [2_usize, 4, 6] {
            let cli = TestCli::parse_from([
                "benchmark",
                "--baseline-dir",
                "baseline",
                "--samples",
                &samples.to_string(),
                "--warmup-samples",
                &warmups.to_string(),
            ]);

            let baseline_first = (warmups..warmups + samples)
                .filter(|sample_idx| {
                    cli.args.sample_checkouts(*sample_idx).first() == Some(&Checkout::Baseline)
                })
                .count();

            assert_eq!(baseline_first * 2, samples, "warmups {warmups}, samples {samples}");
        }
    }
}

#[test]
fn baseline_comparison_requires_an_even_sample_count() {
    // This crate's directory has a `Cargo.toml`, so it passes as a checkout
    // and only the sample count differs between the two cases.
    let validate = |samples: &str| {
        TestCli::parse_from([
            "benchmark",
            "--baseline-dir",
            env!("CARGO_MANIFEST_DIR"),
            "--samples",
            samples,
        ])
        .args
        .validate()
    };

    validate("4").unwrap();
    validate("3").unwrap_err();
}

#[test]
fn aggregate_reports_uses_medians_and_records_spread() {
    let reports = vec![
        json!({
            "benchmark": "table_streaming",
            "destination": "null",
            "end_to_end_with_shutdown_events_per_second": 100.0,
            "end_to_end_with_shutdown_estimated_mib_per_second": 10.0,
            "total_ms": 1_000,
            "destination_stats": {
                "inserts": 10,
                "updates": 20
            }
        }),
        json!({
            "benchmark": "table_streaming",
            "destination": "null",
            "end_to_end_with_shutdown_events_per_second": 80.0,
            "end_to_end_with_shutdown_estimated_mib_per_second": 8.0,
            "total_ms": 1_200,
            "destination_stats": {
                "inserts": 8,
                "updates": 16
            }
        }),
        json!({
            "benchmark": "table_streaming",
            "destination": "null",
            "end_to_end_with_shutdown_events_per_second": 120.0,
            "end_to_end_with_shutdown_estimated_mib_per_second": 12.0,
            "total_ms": 900,
            "destination_stats": {
                "inserts": 12,
                "updates": 24
            }
        }),
    ];

    let aggregate = aggregate_reports("table_streaming", 3, 1, &reports).unwrap();

    assert_eq!(aggregate["aggregation"], "median");
    assert_eq!(aggregate["sample_count"], 3);
    assert_eq!(aggregate["warmup_sample_count"], 1);
    assert_eq!(aggregate["end_to_end_with_shutdown_events_per_second"], 100);
    assert_eq!(aggregate["end_to_end_with_shutdown_estimated_mib_per_second"], 10);
    assert_eq!(aggregate["total_ms"], 1000);
    assert_eq!(aggregate["destination_stats"]["inserts"], 10);
    let events_per_second =
        &aggregate["sample_summary"]["end_to_end_with_shutdown_events_per_second"];
    assert_eq!(events_per_second["spread_pct"], 50);
    // Measured samples stay in run order so two reports can be paired.
    assert_eq!(events_per_second["values"], json!([100, 80, 120]));
}
