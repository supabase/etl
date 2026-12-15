# Development Guide

## Start here

For a local demo, follow the [ClickHouse quickstart](README.md#quickstart).
For the full development stack, install the Rust toolchain pinned in `rust-toolchain.toml`, `psql`, Docker
Compose, and SQLx CLI. Install cargo-nextest if you plan to run tests.

```bash
cargo install --version 0.9.1 sqlx-cli --no-default-features --features rustls,postgres --locked
```

Start the PostgreSQL 19 primary, read replica, and ClickHouse, then apply
migrations:

```bash
cargo --locked x init
```

Continue with a [Rust example](crates/etl-examples/README.md). See [local stack](#local-stack)
for ports, [tests](#tests) for nextest, and [documentation](#documentation)
for the site.

## Replicator

`cargo --locked x setup replicator` writes gitignored files under
`crates/etl-replicator/configuration/`. Use `--interactive` for connection
settings and `--force` to replace existing files.

ClickHouse works with the local defaults. For `--destination bigquery`,
`ducklake`, or `snowflake`, replace sample identifiers and supply
[secret overrides](https://supabase.github.io/etl/guides/standalone-replicator/#create-the-configuration).
See the [destination prerequisites](crates/etl-examples/README.md).

Run `cargo --locked x seed`, then `cargo --locked x run replicator`. The
runner selects `dev` and builds the configured destination. Stop with Ctrl+C.

## Source migrations without replication

Run `etl-replicator migrate` using the image you intend to deploy. It loads
top-level `pg_connection` and optional `store_pg_connection` through the
usual base/environment files and `APP_` overrides, applies embedded store and
source migrations, and exits. No pipeline ID or destination credentials are
required; it starts no replication workers and creates no replication slots.

Use a migration-specific configuration directory. For example, `base.yaml`:

```yaml
pg_connection:
  host: localhost
  port: 5430
  name: postgres
  username: postgres
  tls:
    enabled: false
    trusted_root_certs: ""
```

Add `dev.yaml` (which may contain `{}`) for environment overrides. Supply the
password through `APP_PG_CONNECTION__PASSWORD`. An optional top-level
`store_pg_connection` has the same fields; if omitted, the store uses the source.

Run with that directory:

```bash
APP_CONFIG_DIR="$PWD/migration-config" APP_ENVIRONMENT=dev \
  cargo run --locked -p etl-replicator --no-default-features \
  --bin etl-replicator -- migrate
```

Use a writable primary. The command checks this before modifying a
separate store and applies source migrations even if startup normally skips
them. Stop affected pipelines for incompatible upgrades. On failure,
committed migrations remain applied. Rerun to resume and verify schema
compatibility before rolling back the image.

## Everyday commands

- `cargo --locked x fmt` runs the pinned nightly formatter. Add `--check` to verify.
- `cargo --locked x check` checks formatting, sorting, and Clippy.
- `cargo --locked x --help` lists all tasks, including local Kubernetes
  deployment with OrbStack. See [chaos tests](crates/xtask/README.md#chaos-testing)
  and [benchmarks](crates/etl-benchmarks/README.md) for specialized runs.

## Local stack

`cargo --locked x init` defaults:

| Service | Address |
| --- | --- |
| Postgres | `localhost:5430` (`postgres` / `postgres`) |
| Postgres replica | `localhost:6430` |
| ClickHouse | `http://localhost:8123` (`etl` / `etl`) |

Set `POSTGRES_VERSION` to run a different major version or `POSTGRES_IMAGE`
to use a custom image. Compose uses separate projects and named volumes for
each major version. To free the default ports while keeping the old data,
stop the old project before starting the new one. For example, from the
repository root:

```bash
POSTGRES_VERSION=18 docker compose -f scripts/docker/docker-compose.yaml stop
cargo --locked x init
```

To run stacks side by side, set distinct `POSTGRES_PORT`,
`POSTGRES_REPLICA_PORT`, `CLICKHOUSE_HTTP_PORT`, and
`CLICKHOUSE_NATIVE_PORT` values. Keep custom `POSTGRES_DATA_VOLUME` and
`POSTGRES_REPLICA_DATA_VOLUME` paths separate across major versions. When changing the local Postgres
port, also set `TESTS_DATABASE_PORT` for `seed`, examples, and tests.
Set `TESTS_DATABASE_REPLICA_PORT` for standby tests and adjust
`TESTS_CLICKHOUSE_URL` for examples and tests using ClickHouse.

To use an existing Postgres server, set `SKIP_DOCKER=1` and the matching
`POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, and
`POSTGRES_DB`.

`cargo xtask postgres start` starts sharded test services. Pass
`--source-only` to skip ClickHouse.
`cargo xtask multigres --help` covers the optional Multigres cluster.

### DuckDB version

DuckDB `1.20001.0` bundles engine **2.0.1**. Match extensions to that
exact version. When upgrading, update the destination, maintenance runner,
test helpers, source-hash assertion, and [vendor script](scripts/bin/vendor-duckdb-extensions.sh)
together. Keep the `libduckdb-sys` profile overrides in consuming workspaces
to avoid debug allocator mismatches with release extensions. Never override
the engine version with `CXXFLAGS`.

To load extensions offline on Apple Silicon, run the following. Substitute
`osx_amd64`, `linux_arm64`, or `linux_amd64` for other platforms.

```bash
cargo --locked x vendor-duckdb --platform osx_arm64
export ETL_DUCKDB_EXTENSION_ROOT="$PWD/vendor/duckdb/extensions"
```

The writer and maintenance runner disable automatic catalog migration.
Leave `ducklake_default_version` unset and coordinate all clients sharing a
catalog before upgrading.

| Catalog | Action |
| --- | --- |
| Below 1.0 | Upgrade to 1.0 with the DuckDB 1.5.6 build before deploying 2.0. Verify the version first. |
| 1.0 | Existing catalogs stay on 1.0 and remain readable after rollback to 1.5.6. |
| 1.1 | Default for new catalogs and required for [namespaces](crates/etl-destinations/README.md#ducklake-source-namespaces). Downgrades are unsupported. |

### Preparing existing DuckLake pipelines

Deploy the preparatory writer before enabling strict source ownership.
Older writers can acknowledge idle WAL beyond the last stored commit.
Start preparation only on a trusted deployment with its original slot.
Stop the old writer before starting this version. Never run both at once.

On its first connection the preparatory writer accepts feedback from the
original, idle, permanent slot. Both its WAL retention position and its
confirmed position can be ahead of the stored commit after idle traffic.
Legacy metadata cannot distinguish this from a slot replaced or manually
advanced before rollout. Use a fresh copy if the deployment is untrusted.
A missing slot or a missing checkpoint for a ready table blocks preparation.
Subsequent connections require checkpoint coverage.

Wait until the apply checkpoint covers the permanent slot's
`confirmed_flush_lsn` before moving to strict ownership. Normal CDC and
idle feedback both persist progress. Do not edit the checkpoint to force
an upgrade.

### Catalog connection pooling

Set `APP_DESTINATION__DUCKLAKE__CATALOG_POOLER_URL` for background SQLx
reads such as metrics and maintenance discovery. DuckDB writes, checkpoints,
destination replay state, layout changes, and maintenance coordination use
`catalog_url` directly. Each destination has one direct SQLx connection
and, if configured, one pooled connection.

[Metadata reads](crates/etl-maintenance/src/ducklake/metadata.rs) use unnamed
statements in an explicit transaction to pin preparation and execution to one
backend. Allow 15 seconds for checkout and 7 seconds for the transaction,
including a 6-second server statement timeout. Interrupted connections are
discarded. A failed pooled read retries directly. That reader and its clones
stay direct until the destination or maintenance run is recreated.

| Metric | Interpretation |
| --- | --- |
| `etl_ducklake_catalog_metadata_read_errors_total` | Counts each failed attempt by route and reason, including a failed direct retry. `query_canceled` covers SQLSTATE `57014`, including statement timeouts. |
| `etl_ducklake_catalog_pooler_fallbacks_total` | Counts each replicator switch to direct reads once, even when the retry fails. External maintenance is excluded. |

To test a transaction pooler, point `TESTS_DUCKLAKE_DIRECT_URL` and
`TESTS_DUCKLAKE_POOLER_URL` at the same disposable catalog.

```bash
cargo nextest run --locked -p etl-destinations --all-features --test main \
  --run-ignored ignored-only -E 'test(transaction_pooler_catalog_roundtrip)'
```

`TESTS_DUCKLAKE_POOLED_WRITER=1` also tests the experimental writer path.
Include a run with less pooler capacity than writer demand.

## Migrations

`cargo --locked x migrate` creates the local database if needed and applies
[source and store migrations](crates/etl/migrations/README.md). `init` runs it
automatically. The maintenance store owns its [coordination migrations](crates/etl-maintenance/migrations/README.md).

## Tests

Start the test clusters, then run the sharded suite:

```bash
cargo --locked xtask postgres start
cargo --locked xtask nextest run
```

For workspace unit tests, use the [full local stack](#start-here).
Some tests need a running read replica. If the quickstart is still running,
stop it first to free the ports.

```bash
cargo --locked x init
cargo nextest run --locked --workspace --all-features --lib
```

The Postgres fixtures default to the [local stack](#local-stack).
For custom connections, see [the test environment variables](.env.example).
ClickHouse tests also need `TESTS_CLICKHOUSE_URL`, `TESTS_CLICKHOUSE_USER`, and
`TESTS_CLICKHOUSE_PASSWORD`. BigQuery tests need `TESTS_BIGQUERY_PROJECT_ID` and
`TESTS_BIGQUERY_SA_KEY_PATH`.

Debug a failing test with `ENABLE_TRACING=1` and a focused `RUST_LOG`.

Use cargo-nextest 0.9.148 or newer for the [capture-pipe fix](https://github.com/nextest-rs/nextest/pull/3553).
The Nix shell includes it.

### Test organization

Select a [suite](crates/etl/tests/) with `--test <target>`. Register new
modules in its `main.rs` or the relevant `mod.rs`.

| Target | Coverage |
| --- | --- |
| [`pipeline/`](crates/etl/tests/pipeline/) | End-to-end replication, table synchronization, destination failures, and recovery through a running pipeline. |
| [`postgres/`](crates/etl/tests/postgres/) | PostgreSQL connections, replication clients and streams, migrations, and persistent store contracts. |
| [`properties/`](crates/etl/tests/properties/) | Generated value roundtrips, default expressions, and COPY/CDC comparisons. |
| [`network/`](crates/etl/tests/network/) | Opt-in hostname, address fallback, and TLS tests with the [network lab](scripts/network-tests/). |
| [`multigres/`](crates/etl/tests/multigres/) | Opt-in replication and failover tests with a dedicated Multigres cluster. |

Run these commands with the local PostgreSQL test services running.

```bash
cargo nextest run --locked -p etl --all-features --test pipeline
cargo nextest run --locked -p etl --all-features --test postgres -E 'test(/^migrations::/)'
cargo nextest run --locked -p etl --all-features --test properties
```

Use `TestStore` for pipeline tests, `MemoryStore` for the public in-memory
implementation, and `PostgresStore` for persisted recovery and PostgreSQL
behavior. Register notifications before starting the producer.

Keep fixtures beside their suite. Share them between integration targets in
[tests/support](crates/etl/tests/support/) or across crates, unit tests, and
benchmarks in [test_utils](crates/etl/src/test_utils/).

### PostgreSQL test fixtures

Use a disposable local cluster from `cargo --locked x init`. These helpers
create databases on that server. They do not start a new server. For tests
that own a `PgDatabase`, use `#[tokio::test(flavor = "multi_thread")]` so
cleanup can run when the owner drops.

| Scenario | Fixture | Working example |
| --- | --- | --- |
| Copy or stream from a prepared source | [`etl::test_utils::database::spawn_source_database()`](crates/etl/src/test_utils/database.rs) creates a uniquely named database, the `test` schema, and source helpers. Add the tables and publication for your case. | [`copy_converges_with_concurrent_writers`](crates/etl/tests/pipeline/copy_locks.rs) |
| Use a Tokio client before migrations | [`etl_postgres::tokio::test_utils::PgDatabase::new(config)`](crates/etl-postgres/src/tokio/test_utils.rs) owns a fresh database. Use `duplicate()` for another session or `try_connect()` to borrow an existing database. | [`pipeline_start_runs_source_migrations_without_postgres_store_tables`](crates/etl/tests/postgres/migrations.rs) uses `spawn_unmigrated_database()`. |
| Exercise SQLx queries or transactions | [`etl_postgres::sqlx::test_utils`](crates/etl-postgres/src/sqlx/test_utils.rs) provides `create_pg_database(&config)` for a fresh `PgPool`. Close it and call `drop_pg_database(&config)` explicitly. | [`store_migration_readiness_waits_for_commit`](crates/etl/tests/postgres/migrations.rs) shows how to open SQLx sessions with `migration_connection` when a Tokio fixture already owns the database. |

Enable `test-utils` on the owning crate. Direct users of `etl-postgres` also
enable `tokio` or `sqlx` to match their client. For either low-level constructor,
supply a unique database name for every test. Cleanup can terminate all
sessions on that database. Never point it at a shared database.

For a SQLx-only test, use a fresh `PgConnectionConfig` with a unique
database name. Keep the query result until after cleanup so an assertion
failure cannot skip the drop.

```rust
use etl_config::shared::PgConnectionConfig;
use etl_postgres::sqlx::test_utils::{create_pg_database, drop_pg_database};

async fn check_database(config: PgConnectionConfig) {
    let pool = create_pg_database(&config).await;
    let name = sqlx::query_scalar::<_, String>("select current_database()::text")
        .fetch_one(&pool)
        .await;

    pool.close().await;
    drop_pg_database(&config).await;

    assert_eq!(name.unwrap(), config.name);
}
```

Run the three examples from the repository root.

```bash
cargo nextest run --locked -p etl --all-features --test pipeline --test postgres \
  -E 'test(copy_converges_with_concurrent_writers) | test(pipeline_start_runs_source_migrations_without_postgres_store_tables) | test(store_migration_readiness_waits_for_commit)'
```

### Properties, fuzzing, and proofs

Keep generators specific to a property with that property. Share Postgres
value generators and roundtrip comparisons through
[`etl::test_utils::property`](crates/etl/src/test_utils/property/).
The shared runner budgets two seconds for cheap cases and 32 seconds for
expensive cases by default. Override the budget with `PROPERTY_TEST_BUDGET_SECS`
and replay a reported failing chunk with `PROPERTY_TEST_SEED`. The nightly
property workflow uses a 300-second budget and accepts an override when
dispatched manually. [Property workflow](.github/workflows/property-tests.yml)

Keep libFuzzer entrypoints in [`fuzz/fuzz_targets`](fuzz/fuzz_targets/).
They call the feature-gated adapters in
[`etl::fuzzing`](crates/etl/src/fuzzing.rs), which exercise private codecs.
Each target has a corresponding directory in [`fuzz/corpus`](fuzz/corpus/).
CI replays the checked-in corpus once per change. The nightly fuzz workflow
explores inputs for two minutes per target. [Fuzz workflow](.github/workflows/fuzz.yml)

Keep Kani proofs in a `verification.rs` file beside the module they verify,
enabled with `#[cfg(kani)]`. The proof workflow pins Kani and runs the harnesses
by owning crate. [Kani workflow](.github/workflows/kani.yml)

### Sharded execution

The sharded runner assigns one test thread per cluster using
`NEXTEST_TEST_GLOBAL_SLOT`. Plain nextest serializes database tests on one
cluster. The `exclusive_` prefix puts database-backed unit tests in that
group. BigQuery destination-only tests use isolated datasets. Credentialed
Snowflake and Multigres tests run separately.

Reuse an archive on the same OS and architecture. For CI parity, set
`CARGO_INCREMENTAL=0` and `CARGO_PROFILE_DEV_DEBUG=0` before building.

```bash
mkdir -p target/ci
cargo nextest archive --locked --workspace --all-features --archive-file target/ci/tests.tar.zst
cargo --locked xtask nextest run --archive-file target/ci/tests.tar.zst
cargo --locked xtask multigres test --archive-file target/ci/tests.tar.zst
```

For coverage, run `cargo --locked xtask nextest llvm-cov` followed by
`cargo llvm-cov report --locked --lcov --output-path target/ci/lcov.info`.

## Container images

Check workflows with `actionlint`. Build for the local Docker architecture
with the production Dockerfile.

```bash
docker buildx build --load \
  -f crates/etl-replicator/Dockerfile -t etl-replicator:local .
```

The [publish workflow](.github/workflows/publish-image.yml) builds AMD64
and ARM64 images. Merged changes use the full commit SHA. Manual builds
use `<full-sha>-experimental`. Only the current `main` tip can update `latest`.

## Documentation

The docs site uses Next.js and Fumadocs. Use Node.js 22 and its bundled npm,
matching CI, including when updating the lockfile. From the repository root:

```bash
cd site
npm ci
npm run dev
```

Open [http://localhost:3000/etl/](http://localhost:3000/etl/). Pages live in
`site/content/docs/` and reload as you edit them. Keep `/etl/` in the URL;
the root path returns 404. Use `localhost` to avoid development origin errors
with the network address printed by Next.js.

Keep runnable Rust examples in the guides or [examples crate](crates/etl-examples/README.md).
The tutorial check extracts the titled `Cargo.toml` and Rust files from
[First Pipeline](site/content/docs/guides/first-pipeline.mdx) and
[Custom Implementations](site/content/docs/guides/custom-implementations.mdx).
It substitutes the local `etl` crate and compiles both projects. Preserve the
file titles when editing. Set `ETL_TUTORIAL_OUTPUT_DIR` to a new directory
outside the workspace to keep the projects for a local run.

From `site/`, check the tutorials, build the export, and test the rendered
pages and generated Markdown.

```bash
npm run check:tutorials
npm run build
npx playwright install chromium
npm run smoke:docs
```

For a manual preview of the build, run `npm run preview` and open the URL
printed by the server.

For compatible dependency updates, run `npm update` from `site/`, then verify
`npm ci` and the build and smoke checks above. Raise the `next` and
`eslint-config-next` minimum versions together when applying a security fix.
Commit both `package.json` and the generated `package-lock.json`.

## Troubleshooting

- Nothing listens on 5430: run `cargo --locked x init` (or `SKIP_DOCKER=1` with
  `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, and
  `POSTGRES_DB`).
- Replicator config missing: `cargo --locked x setup replicator` (ClickHouse) or
  `--destination <name>`.
- `cargo --locked x seed` keeps `etl_testdata` if it already exists. Recreate with
  `cargo --locked x seed --force`.
- If an apply slot belongs to a different database, check `slot_name`,
  `database`, and `active` in `pg_replication_slots`. Slot names are
  cluster-wide. The local replicator and example binaries use the same
  pipeline ID. Use a separate cluster for independent demos. On a disposable
  stack, `cargo --locked x setup replicator` can drop an inactive conflicting
  slot from a different database. This discards its saved position.

## Shutdown and replay validation

For [controlled shutdown](https://supabase.github.io/etl/guides/standalone-replicator/#shutdown),
set `terminationGracePeriodSeconds` above the worker drain budget plus
destination cleanup and scheduling headroom. Local deployment allows 90
seconds by default. DuckLake aborts the process if native work fails to
exit within its separate 30-second cleanup window.

With `cargo --locked x init` running, exercise a partial commit under
concurrent inserts, updates, and deletes.

```bash
TESTS_DATABASE_HOST=127.0.0.1 TESTS_DATABASE_PORT=5430 \
TESTS_DATABASE_USERNAME=postgres TESTS_DATABASE_PASSWORD=postgres \
TESTS_DATABASE_TLS_ENABLED=false \
cargo nextest run --locked -p etl-destinations --features ducklake,test-utils \
  --test main -E 'test(bounded_shutdown_replays_partial_commits_under_mixed_traffic)' \
  --success-output immediate
```

The test uses isolated databases, a temporary DuckLake directory, and a
250 ms drain budget. It checks slot release, verifies unfinished work was
never checkpointed, and compares all rows after two restarts.
