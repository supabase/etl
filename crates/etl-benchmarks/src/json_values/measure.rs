//! Measure parsing, encoding and dropping a batch of JSON documents separately.

use std::{hint::black_box, time::Instant};

use anyhow::Result;
use serde::Serialize;
use serde_json::Value;
#[cfg(not(target_env = "msvc"))]
use tikv_jemalloc_ctl::thread::{allocatedp, deallocatedp};

/// Number of measured batches after warming up.
const SAMPLES: usize = 9;

/// Returns median wall time per value, excluding setup and output validation.
fn median(samples: &mut [f64]) -> f64 {
    samples.sort_unstable_by(f64::total_cmp);
    samples[samples.len() / 2]
}

/// Use the same embedded JSON writer as the Snowflake path.
pub(super) fn compare<T: Serialize, E: std::error::Error + Send + Sync + 'static>(
    fixture: &str,
    name: &str,
    inputs: &[String],
    parse: impl FnMut(&str) -> Result<T, E>,
) -> Result<()> {
    compare_with_writer(fixture, name, inputs, parse, |output, value| {
        serde_json::to_writer(output, value)
    })
}

/// Measures owned values with the replicator allocator. Each case preallocates
/// the batch vector and grows its reusable output buffer during warmup.
pub(super) fn compare_with_writer<T, E, W>(
    fixture: &str,
    name: &str,
    inputs: &[String],
    mut parse: impl FnMut(&str) -> Result<T, E>,
    write: impl Fn(&mut Vec<u8>, &T) -> Result<(), W>,
) -> Result<()>
where
    E: std::error::Error + Send + Sync + 'static,
    W: std::error::Error + Send + Sync + 'static,
{
    let mut batch = Vec::with_capacity(inputs.len());
    let mut output = Vec::new();
    let mut parse_times = Vec::with_capacity(SAMPLES);
    let mut encode_times = Vec::with_capacity(SAMPLES);
    let mut drop_times = Vec::with_capacity(SAMPLES);
    let mut total_times = Vec::with_capacity(SAMPLES);
    let mut matches = true;
    let units = inputs.len() as f64;

    #[cfg(not(target_env = "msvc"))]
    let (allocated, freed) = (
        allocatedp::read().map_err(|err| anyhow::anyhow!("Cannot read allocated bytes: {err}"))?,
        deallocatedp::read().map_err(|err| anyhow::anyhow!("Cannot read freed bytes: {err}"))?,
    );
    #[cfg(not(target_env = "msvc"))]
    let mut memory = String::new();
    #[cfg(not(target_env = "msvc"))]
    let mut cold = 0.0;
    #[cfg(target_env = "msvc")]
    let memory = "          n/a           n/a       n/a";

    for pass in 0..=SAMPLES {
        #[cfg(not(target_env = "msvc"))]
        let before = (allocated.get(), freed.get());
        let start = Instant::now();
        for input in inputs {
            batch.push(parse(black_box(input))?);
        }
        let parse_ns = start.elapsed().as_nanos() as f64 / units;

        #[cfg(not(target_env = "msvc"))]
        if pass == 0 || pass == SAMPLES {
            let bytes = allocated.get() - before.0;
            let retained = bytes.saturating_sub(freed.get() - before.1) as f64 / units;
            if pass == 0 {
                // Capture first-use scratch storage as well as root storage.
                cold = retained + size_of::<T>() as f64;
            } else {
                memory = format!("{:>13.1} {retained:>13.1} {cold:>9.1}", bytes as f64 / units);
            }
        }

        let start = Instant::now();
        for value in &batch {
            output.clear();
            write(&mut output, value)?;
            black_box(&output);
        }
        let encode_ns = start.elapsed().as_nanos() as f64 / units;

        if pass == 0 {
            for (input, value) in inputs.iter().zip(&batch) {
                let reference: Value = serde_json::from_str(input)?;
                output.clear();
                write(&mut output, value)?;
                matches &= output == serde_json::to_vec(&reference)?;
            }
        }

        let start = Instant::now();
        batch.clear();
        let drop_ns = start.elapsed().as_nanos() as f64 / units;

        if pass != 0 {
            drop_times.push(drop_ns);
            total_times.push(parse_ns + encode_ns + drop_ns);
            parse_times.push(parse_ns);
            encode_times.push(encode_ns);
        }
    }

    println!(
        "{fixture:<11} {name:<16} {:>9.1} {:>12.1} {:>10.1} {:>11.1} {memory}    {matches}",
        median(&mut parse_times),
        median(&mut encode_times),
        median(&mut drop_times),
        median(&mut total_times)
    );
    Ok(())
}
