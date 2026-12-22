# `etl-benchmarks`

`cargo --locked x benchmark` prepares a TPC-C database, creates publications,
and measures initial copy (`table_copy`) and CDC (`table_streaming`). The
default `null` destination discards writes to isolate ETL overhead. Use a
[real destination](#destinations) to include write latency.

## Quick smoke run

Install the [development tools](../../DEVELOPMENT.md#start-here) and Go.
Start Docker and run these commands from the repository root. Skip
`postgres start` if the [local stack](../../DEVELOPMENT.md#local-stack)
already uses port 5430.

```bash
go install github.com/pingcap/go-tpc/cmd/go-tpc@v1.0.12
export PATH="$(go env GOPATH)/bin:$PATH"
cargo --locked x postgres start --shards 1 --base-port 5430 --source-only
cargo --locked x benchmark --warehouses 1 --streaming-duration-seconds 10 \
  --batch-max-fill-ms 100 --max-table-sync-workers 2 \
  --max-copy-connections-per-table 1 --output-dir target/bench-results-smoke
```

Use a disposable source. The runner creates `bench` on `localhost:5430`
and reuses existing TPC-C tables. **`--force-prepare` drops and rebuilds
those tables.** Use it when changing the warehouse count. Streaming needs
permission to create databases and exclusive access to the prepared source
when cloning it. Close any other connections to that database.

On macOS, set `CARGO_PROFILE_RELEASE_STRIP=none` if linking fails with
[mis-aligned LINKEDIT string pool](https://github.com/rust-lang/rust/issues/157750).

## Choose the workload

| Goal | Options |
| --- | --- |
| Measure only the initial copy | `--skip-table-streaming`. Use `--tpcc-tables` to select tables. The default omits keyless `history`. |
| Stream from prepared data | `--skip-prepare --skip-table-copy`. Match `--warehouses` to the existing dataset. |
| Increase dataset size | Raise `--warehouses`. Use `--tpcc-threads` for generator concurrency. |
| Wait for late events | Increase `--streaming-drain-quiet-ms`. The runner counts observed events after this quiet period. |
| Repeat measurements | `--warmup-samples 1 --samples 3` discards the warmup and reports the median. |

The TPC-C generator runs for 60 seconds by default, with concurrency based
on warehouses and CPU count. DuckLake defaults to one streaming thread for
two seconds because its catalog commits small batches of mixed changes.
Preparation stays parallel. Use `--tpcc-threads` and
`--streaming-duration-seconds` to override these defaults. Compare samples
with matching settings and check the observed event count and drain time.

Dynamic batching shares `--memory-budget-ratio` of detected memory across
active batch slots, capped at 32 MiB per batch. A single row can exceed
the target. Benchmarks disable emergency backpressure by default. Pass
`--enable-memory-backpressure` to measure it too.

For bulk data without TPC-C transactions, see
`cargo --locked x pg-fill-table --help`. The target measures generated payload. Check `pg_total_relation_size`
for actual disk use. Keep the table logged for replication.

## Destinations

Pass `--destination` with one of the following names. Use isolated test
resources. Remote runs can incur charges. Each warmup, measured sample and
baseline gets its own destination. Setup fails if the name is already in
use. Cleanup runs after shutdown, outside the measurements, and reports
failures as warnings. The default `null` destination has no storage.

- **`clickhouse`** — Start the local service with
  `docker compose -f scripts/docker/docker-compose.yaml up -d clickhouse`.
  The `BENCH_CLICKHOUSE_*`
  values in [`.env.example`](../../.env.example) match the local service.
  Grant permission to create and drop `<database>_etl_benchmarks_<uuid>`.
  Cleanup waits for the database to be dropped with `SYNC`.
- **`bigquery`** — Set `BENCH_BIGQUERY_PROJECT_ID` and `BENCH_BIGQUERY_SA_KEY_FILE`.
  Each sample creates a unique dataset and deletes it with its tables.
  Fresh names avoid races with streaming writes from a previous run.
- **`ducklake`** — Use a disposable local Postgres server with permission to
  create databases. Each sample creates a fresh catalog database on that
  server and writes Parquet files to a temporary directory. Both are removed
  after the binary exits. See [DuckDB extensions](../../DEVELOPMENT.md#duckdb-version)
  for offline setup. CPU measurements include embedded DuckDB.
- **`snowflake`** — Set [`BENCH_SNOWFLAKE_CONNECTION`](../etl-destinations/src/snowflake/README.md#connection-string).
  The base schema must exist. Grant `CREATE SCHEMA` on the database for the
  temporary `<SCHEMA>_ETL_BENCHMARKS_<UUID>` schema. The benchmark generates
  an uppercase name for Snowpipe Streaming. It drops the temporary schema
  and its contents after each sample, leaving the base schema intact. The first
  nightly copy sample also retries cleanup of schemas older than 24 hours
  with the generated name and the `etl_ci_temporary_benchmark` comment.

## Reading the output

Open `table_copy.json` and `table_streaming.json` in the output directory
(default `target/bench-results`). Check row counts, event mix, and
`sample_summary` spread before comparing medians.

- **Rows/s or events/s** measures throughput. The database, generator, and
  destination can all limit it.
- **CPU µs per row or event** includes ETL and its destination client.
  Postgres and `go-tpc` run separately. Copy includes startup and streaming
  includes the drain.
- **Decoded MiB/s** estimates in-memory data size. Use separate measurements
  for WAL volume, network traffic, or billing.

The underlying binaries expect prepared tables, publication names, and table
OIDs. Inspect either binary with `--help`. Set `--report-path` to save JSON.

```bash
cargo run --locked --release -p etl-benchmarks --bin table_copy -- run --help
```

## Comparing two commits on one machine

Use the same host and database to reduce noise. Point `--baseline-dir` at
a checkout that accepts the same benchmark flags. Choose an even sample
count so each revision runs first equally often. Every streaming sample
starts from a new clone of the prepared TPC-C database. Cloning and cleanup
are outside the throughput measurements. Total sample time includes setup
through pipeline shutdown and excludes cleanup and file inspection. The
generator runs for a fixed duration, so event counts and mixes still vary. Compare the sample spread
and repeat suspected regressions on the same runner.

After the generator exits, ETL must reach a durable checkpoint past a
transactional logical message and observe the configured quiet period.
The marker adds no row events. A drain that exceeds 15 minutes fails the
sample. A revision with the older quiet-only drain uses a different method.

```bash
cargo --locked x benchmark --samples 6 --warmup-samples 1 --baseline-dir ../etl-baseline
cargo --locked x benchmark-compare \
  --previous-dir target/bench-results/baseline --current-dir target/bench-results
```

Pair results in run order using `sample_summary.<metric>.values`.

## GitHub Actions

The [Benchmark workflow](../../.github/workflows/benchmark.yml) runs nightly
and on demand. The nightly matrix and `destination=all` cover `null`,
ClickHouse, Snowflake, DuckLake and BigQuery. DuckLake uses runner-local
storage. Snowflake needs `BENCH_SNOWFLAKE_CONNECTION`.

### BigQuery CI settings

Set these repository values in GitHub Actions before enabling the new
workflows. The tests and benchmarks share one service account.

| Type | Name | Value |
| --- | --- | --- |
| Secret | `CI_BIGQUERY_SA_KEY_JSON` | Full service account JSON |
| Variable | `CI_BIGQUERY_PROJECT_ID` | Google Cloud project ID for CI |

The test workflows map the shared values to `TESTS_BIGQUERY_PROJECT_ID`
and `TESTS_BIGQUERY_SA_KEY_JSON` during setup. They write the JSON to a
temporary file and pass `TESTS_BIGQUERY_SA_KEY_PATH` to the test runner.
No additional GitHub settings are needed for tests.

Grant BigQuery User (`roles/bigquery.user`) on a dedicated CI project.
The account owns the datasets it creates. No fixed dataset or additional
dataset grants are required. The project variable enables the nightly
BigQuery job. Manual runs can override it with `bigquery_project_id`.
Use a revision with temporary dataset support on both sides of BigQuery
comparisons.

Tests use `etl_tests_<uuid>` and benchmarks use `etl_benchmarks_<uuid>`.
Cleanup is best-effort on teardown. The first nightly BigQuery copy sample
also retries cleanup of datasets at least 24 hours old. Recovery requires
the generated name, the `etl_ci=temporary` label and a creation timestamp
in `etl_created_at`. Unlabeled datasets from older runs are left alone.

### Benchmark history

The ETL CI dashboard shows benchmark job outcomes and daily performance
by UTC run date. Each destination contributes its last successful nightly
artifact per day, even when several nights measured the same commit.
Throughput changes compare against the median of the previous seven
available nights in range with the same runner label and numeric workload
settings, with at least three previous nights required. A missing runner
label or settings value matches only another missing value for that field.

Use **Benchmark detail** to inspect one destination. Sample spread is the
range divided by the minimum, expressed as a percentage. Single samples
and nonpositive minima have no spread. New spread, batch, event mix and
Parquet file measurements appear as the collector imports new artifacts.
Previously imported artifacts stay unchanged.

**Benchmarks by commit** plots nightly and backfill results at the measured
commit time. Manual runs without a `commit` stay out of both views.

- Set `baseline_commit` and an even sample count for a same-runner comparison.
- Set `commit` to a full SHA to backfill a revision using the selected
  workflow's flags. For backfills and same-runner comparisons, `all` runs
  only destinations supported by both revisions. Revisions predating the
  CI destination list support Null, ClickHouse and Snowflake. An explicit
  request for an unsupported destination fails during planning.
- Each artifact includes reports and `manifest.json`. Only successful
  `benchmark-results-<destination>` artifacts serve as automatic baselines.
  Backfills and failed runs have separate artifact names.

Automatic comparisons use the same ref, trigger, and destination. Changed
settings skip regression checks. Warnings are advisory because shared
runners and remote services add noise.

## Hot-path instruction benchmark

```bash
cargo run --locked --release -p etl-benchmarks --bin hot_paths -- --repeat 9
```

Use `--filter` to select scenarios, `--seed` for reproducible fixtures, and
`--json` for machine-readable results. Enable the matching destination
feature for row encoders. Keep the toolchain, fixture sizes, and seed fixed.

Match checksums before comparing instructions, allocation counts, and bytes
per row or cell. Treat differences within the reported spread as noise.
Instruction counts use `proc_pid_rusage` on macOS. Elsewhere, use `perf stat`
or Cachegrind on one scenario and subtract a single-pass run for setup.
Confirm improvements with a pipeline benchmark.

## Parsed JSON comparison

```bash
cargo run --locked --release -p etl-benchmarks --features json-values --bin json_values
```

Set `CARGO_PROFILE_RELEASE_STRIP=none` on macOS if the linker reports a
mis-aligned LINKEDIT string pool. All fixtures are synthetic and local.

Compare `etl::data::Json` and `serde_json::Value` with text formatting
and embedded JSON serialization. The `etl-compact` case writes directly to
the byte buffer as BigQuery and ClickHouse do before adding field lengths.

Each run parses a batch, writes each value into a reusable buffer, then
drops the batch. The benchmark checks the bytes against serde_json and
reports median nanoseconds per value over nine warm batches. The total is
the median of the sums.

Jemalloc counters measure heap bytes per document during parsing. Retained
bytes exclude the input, preallocated root vector, and output buffer. Cold
bytes include the inline root and any parser scratch growth on the first
pass. Earlier cases may have warmed the thread's scratch buffers. These
figures exclude network I/O, batching decisions and process RSS. Allocation
counters are unavailable on MSVC.

## Snowflake encoder micro-benchmark

```bash
cargo run --locked --release -p etl-benchmarks --features snowflake \
  --bin snowflake_encoder -- --repeat 3
```

This runs offline. It measures encoding and finalization on prebuilt rows,
discards one warmup, and reports the median run by elapsed time. Use
`--filter` to isolate a workload and `--json` to retain individual timings.

Compare the same fixtures across revisions. Near-duplicate rows favor shared
compression, while large rows exercise request boundaries. Throughput uses
TEXT payload bytes. Request fill excludes the final request. Sampled buffer
capacities can miss allocation peaks. A rejected row fails the run. Production
batch boundaries can change request counts.

## Lock contention profile

```bash
nix run .#lock-contention
```

With `cargo`, `initdb`, and `pg_ctl` on `PATH`, you can also run
`scripts/lock-contention.sh --tables 16 --writers 8 --duration-seconds 60`.
The script starts a disposable cluster on `127.0.0.1:5450` (override
`LOCK_CONTENTION_PG_PORT`), runs concurrent copy and writes, then stops the
cluster. Logs remain in `target/lock-contention/`.

The report ranks Tokio locks by total wait and shows approximate p50 and
p99 upper bounds. Semaphores often reflect intentional concurrency limits.
Tracing adds overhead, so compare identical workloads. Synchronous locks
are outside this profile.
