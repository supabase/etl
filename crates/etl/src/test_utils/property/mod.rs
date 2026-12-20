//! Budget-based property testing and reusable value generators.
//!
//! [`run_property`] runs cheap cases with a default two-second budget.
//! [`run_expensive_property`] checks the budget after every case and defaults
//! to 32 seconds. `PROPERTY_TEST_BUDGET_SECS` overrides either budget, so CI or
//! local deep runs can raise it to minutes.
//!
//! On failure the panic names the failing chunk's RNG seed. Set
//! `PROPERTY_TEST_SEED` to that value to replay the chunk deterministically.

use std::time::{Duration, Instant};

use proptest::{
    strategy::Strategy,
    test_runner::{Config, RngAlgorithm, TestCaseError, TestRng, TestRunner},
};

mod roundtrip;

pub use roundtrip::{
    any_f32, any_f64, f32_matches, f64_matches, opt_f32_matches, opt_f64_matches, pg_text, pg_time,
};

/// Number of generated cases between deadline checks.
const CASES_PER_CHUNK: u32 = 64;

/// Number of expensive cases between deadline checks.
const EXPENSIVE_CASES_PER_CHUNK: u32 = 1;

/// Default wall-clock budget for cheap properties.
const DEFAULT_PROPERTY_BUDGET_SECS: u64 = 2;

/// Default wall-clock budget for expensive properties.
const DEFAULT_EXPENSIVE_PROPERTY_BUDGET_SECS: u64 = 32;

/// Returns the wall-clock budget for one property.
///
/// Panics on a malformed value instead of falling back to `default_secs`, so a
/// deep run with a typoed budget fails loudly.
fn property_budget(default_secs: u64) -> Duration {
    let secs = std::env::var("PROPERTY_TEST_BUDGET_SECS").map_or(default_secs, |value| {
        value.parse().expect("PROPERTY_TEST_BUDGET_SECS must be an integer number of seconds")
    });

    Duration::from_secs(secs)
}

/// Returns the pinned chunk seed from `PROPERTY_TEST_SEED`, if set.
fn replay_seed() -> Option<u64> {
    let value = std::env::var("PROPERTY_TEST_SEED").ok()?;
    Some(value.parse().expect("PROPERTY_TEST_SEED must be a u64 seed"))
}

/// Builds the deterministic RNG for one chunk of cases from a `u64` seed.
fn chunk_rng(seed: u64) -> TestRng {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&seed.to_le_bytes());
    TestRng::from_seed(RngAlgorithm::ChaCha, &bytes)
}

/// Runs generated chunks until the property budget elapses.
fn run_property_with_config<S: Strategy>(
    name: &str,
    strategy: &S,
    cases_per_chunk: u32,
    default_budget_secs: u64,
    max_shrink_iters: u32,
    check: impl Fn(&S::Value) -> Result<(), TestCaseError>,
) {
    let deadline = Instant::now() + property_budget(default_budget_secs);
    let replay_seed = replay_seed();
    let mut total_cases = 0u64;

    loop {
        let seed = replay_seed.unwrap_or_else(rand::random);
        let config = Config {
            cases: cases_per_chunk,
            max_shrink_iters,
            failure_persistence: None,
            ..Default::default()
        };
        let mut runner = TestRunner::new_with_rng(config, chunk_rng(seed));

        match runner.run(strategy, |value| check(&value)) {
            Ok(()) => total_cases += u64::from(cases_per_chunk),
            Err(err) => panic!(
                "property '{name}' failed after ~{total_cases} passing cases; rerun with \
                 PROPERTY_TEST_SEED={seed} to replay the failing chunk:\n{err}"
            ),
        }

        // A pinned replay seed regenerates the same cases, so it runs exactly
        // one chunk.
        if replay_seed.is_some() || Instant::now() >= deadline {
            break;
        }
    }

    println!("property '{name}': {total_cases} cases passed");
}

/// Runs `check` on cheap generated values until the property budget elapses.
///
/// Each chunk runs a fixed number of cases (`CASES_PER_CHUNK`) from a fresh
/// random seed. On failure the value is shrunk by proptest and reported through
/// a panic that also names the chunk seed, so the minimal failing input shows
/// up in the test output and the chunk can be replayed with
/// `PROPERTY_TEST_SEED`.
///
/// # Panics
///
/// Panics if the property fails or the budget or seed is invalid.
pub fn run_property<S: Strategy>(
    name: &str,
    strategy: &S,
    check: impl Fn(&S::Value) -> Result<(), TestCaseError>,
) {
    run_property_with_config(
        name,
        strategy,
        CASES_PER_CHUNK,
        DEFAULT_PROPERTY_BUDGET_SECS,
        Config::default().max_shrink_iters,
        check,
    );
}

/// Runs `check` once between property-budget checks.
///
/// Use this runner when each case has expensive setup or I/O. It uses a
/// 32-second default budget and does not shrink because each shrink attempt
/// would run the full case again. The reported seed replays the exact case.
///
/// # Panics
///
/// Panics if the property fails or the budget or seed is invalid.
pub fn run_expensive_property<S: Strategy>(
    name: &str,
    strategy: &S,
    check: impl Fn(&S::Value) -> Result<(), TestCaseError>,
) {
    run_property_with_config(
        name,
        strategy,
        EXPENSIVE_CASES_PER_CHUNK,
        DEFAULT_EXPENSIVE_PROPERTY_BUDGET_SECS,
        0,
        check,
    );
}

/// Runs an async future to completion from inside a synchronous proptest
/// closure.
///
/// Use from a multi-threaded Tokio runtime so background I/O can continue
/// while the property closure waits.
///
/// # Panics
///
/// Panics outside a multi-threaded Tokio runtime.
pub fn block_on<F: Future>(future: F) -> F::Output {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(future))
}
