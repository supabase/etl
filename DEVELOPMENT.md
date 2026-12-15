# Development Guide

## Start here

Install the Rust toolchain pinned in `rust-toolchain.toml`, `psql`, Docker
Compose, and SQLx CLI. Install cargo-nextest if you plan to run tests.

```bash
cargo install --version 0.9.1 sqlx-cli --no-default-features --features rustls,postgres --locked
```

Start the PostgreSQL 19 primary, read replica, and ClickHouse, then apply
migrations:

```bash
cargo x init
```

To run a pipeline, generate config, seed a publication, and start the replicator:

```bash
cargo x setup replicator
cargo x seed
cargo x run replicator
```

Generated files in `crates/etl-replicator/configuration/` are gitignored.
Re-run setup with `--force` to replace them. Do not commit generated configuration.

`cargo x deploy-local` uses `kubectl` and OrbStack for optional deployment to
local Kubernetes.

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

The source must be a writable primary. Unlike normal replication startup, this
explicit command fails for a physical standby instead of silently skipping source
migrations, and checks this before modifying a separate store. Other command-line
arguments retain their previous behavior; only the exact `migrate` invocation
selects migration mode.

Keep pipelines using that source stopped during incompatible schema upgrades.
Errors produce a nonzero exit code; committed migrations remain applied, and
rerunning resumes from the migration ledger. Check schema compatibility before
restoring an older image. This explicit command runs source migrations even when
normal startup has `run_source_migrations` disabled.

## Replicator

ClickHouse is the default and uses the Docker service from `cargo x init`. No
cloud credentials are required. Cloud
destinations write fake identifiers and placeholder secrets; override them with
`APP_DESTINATION__*` for a real run.

| Destination | Setup | Then |
| --- | --- | --- |
| `clickhouse` (default) | `cargo x setup replicator` | `cargo x seed && cargo x run replicator` |
| `bigquery` | `cargo x setup replicator --destination bigquery` | export `APP_DESTINATION__BIG_QUERY__SERVICE_ACCOUNT_KEY`, then `cargo x run replicator` |
| `ducklake` | `cargo x setup replicator --destination ducklake` | export `APP_DESTINATION__DUCKLAKE__S3_*`, then `cargo x run replicator` |
| `snowflake` | `cargo x setup replicator --destination snowflake` | export `APP_DESTINATION__SNOWFLAKE__PRIVATE_KEY`, then `cargo x run replicator` |

`cargo x setup replicator --help` lists flags. `--interactive` prompts for hosts
and names. `cargo x run replicator` compiles the destination from the generated
config. The replicator does not need Kubernetes. Re-run `cargo x seed` as often
as you like; it keeps the existing database unless you pass `--force`.

When the replicator is running, seed tables show up in ClickHouse as
`public_users`, `public_orders`, and `public_events`, plus `__current` views:

```bash
curl -sS 'http://localhost:8123/?user=etl&password=etl' \
  --data-binary 'SELECT count() FROM "public_users__current"'
```

Stop the replicator with Ctrl+C.

## Everyday commands

`cargo x` is the task runner. `cargo x --help` lists every command.

```bash
cargo x fmt              # nightly rustfmt (pinned)
cargo x fmt --check
cargo x check            # fmt, sort, clippy
cargo x fix
cargo x msrv             # verify MSRV consistency
cargo x migrate          # source and state-store migrations
cargo x deploy-local \
  --cpu-request 125m \
  --memory-request 250Mi # deploy replicator to local OrbStack k8s
cargo x test-clickhouse  # run ClickHouse integration tests
cargo x test-snowflake   # run Snowflake tests
cargo x vendor-duckdb    # download and vendor DuckDB extensions
cargo xtask nextest run  # full sharded test suite (needs Postgres)
```

## Local stack

`cargo x init` defaults:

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
cargo x init
```

To run stacks side by side, set distinct `POSTGRES_PORT`,
`POSTGRES_REPLICA_PORT`, `CLICKHOUSE_HTTP_PORT`, and
`CLICKHOUSE_NATIVE_PORT` values. Keep custom `POSTGRES_DATA_VOLUME` and
`POSTGRES_REPLICA_DATA_VOLUME` paths separate across major versions.

To use an existing Postgres server, set `SKIP_DOCKER=1` and the matching
`POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, and
`POSTGRES_DB`.

`cargo xtask postgres start` starts sharded test services. Pass
`--source-only` to skip ClickHouse.
`cargo xtask multigres --help` covers the optional Multigres cluster.

### DuckDB version

DuckLake uses the `duckdb-rs` crates.io release pinned in `Cargo.toml`, whose
version encodes the bundled engine: `1.20001.0` is stable DuckDB **v2.0.1**
(`8d78114e90`). The destination and maintenance runner must load extensions
for that exact engine version; update their extension-version constants, the
test helpers, the source-hash assertion in the version unit test, and
`scripts/bin/vendor-duckdb-extensions.sh` together when changing the
dependency.

The destination and maintenance runner attach with `AUTOMATIC_MIGRATION false`
and omit `DUCKLAKE_VERSION`. Existing `1.0` catalogs stay on that format, while
new catalogs use the DuckLake extension's default format, currently `1.1`.
Existing `1.1` catalogs also remain unchanged. Do not set a global
`ducklake_default_version` override: it also affects existing catalogs.
The previous DuckDB 1.5.6 extension can still read existing `1.0` catalogs
after a rollback, but new `1.1` catalogs require compatible clients and cannot
be downgraded. Other clients sharing a `1.0` catalog must also avoid migrating it.

Catalogs below `1.0` must be migrated before deploying this build. Startup in
both the destination and maintenance runner rejects them with a catalog-version
mismatch showing the existing and required versions; it leaves the catalog
unchanged. Use the previous DuckDB 1.5.6 build with automatic migration enabled
to upgrade such catalogs to `1.0`, verify the version, then deploy DuckDB 2.0.
Do not enable automatic migration under DuckDB 2.0 as a workaround for this
error. Quaxy attaches with `READ_ONLY`, so it cannot create or migrate catalogs.

The bundled sources report the published release label, so signed extensions
load without any build-time version override. Do not set `CXXFLAGS` version
definitions such as `DUCKDB_VERSION` or `DUCKDB_PATCH_VERSION` in this
workspace or in another workspace consuming these crates; the destination and
maintenance runner check the linked release label before loading extensions and
return a rebuild instruction on mismatch. The version unit test also checks the
source hash to catch a stale or overridden build.

The `libduckdb-sys` profile overrides in `Cargo.toml` keep the bundled C++ engine
compatible with the published release extensions during development, tests, and
benchmarks. The bundled build enables DuckDB's debug allocator bookkeeping when
Cargo requests debug information, which conflicts with release extensions.
Other workspaces consuming these crates must also apply those overrides.

Run `cargo x vendor-duckdb --platform osx_arm64` for local Apple Silicon testing
and set `ETL_DUCKDB_EXTENSION_ROOT` to the absolute path of
`vendor/duckdb/extensions`. The stable release publishes extensions for
`linux_amd64`, `linux_arm64`, `osx_amd64`, and `osx_arm64`.

### DuckLake source recovery

DuckLake records the pipeline, namespace, source database, timeline ancestry
and PostgreSQL server start time in the destination catalog. Independent
restores can have identical timeline and WAL coordinates. Automatic resume
therefore requires the same running source server and branch. A PostgreSQL
restart, promotion or restore requires a full resync of synchronized tables.
Restarting only the ETL process can reuse a surviving apply slot whose
confirmed position is covered by durable ETL progress. A missing or advanced
slot stops replication before ETL clears the checkpoint or creates a slot.
While the pipeline is idle, ETL records safe progress before advancing slot
feedback, with at most one extra checkpoint per second.

Use the direct PostgreSQL catalog endpoint for writes. It must preserve
session startup options and allow creating functions and triggers on the
DuckLake metadata schema. The catalog checks the writer inside each snapshot
and replay-epoch transaction. A replacement waits for transactions already
holding the old writer row and rejects later commits under the old identity.
The catalog retains retired writer IDs to reject delayed work.

#### Upgrading a verified legacy pipeline without copying

A legacy checkpoint alone cannot identify the original source or a table
replaced under the same name. Use this path only if you can independently
verify the last healthy deployment, its source, its slot, and every physical
target. If any identity is uncertain, use the full copy procedure below.

1. Drain writes, verify the lake against the source, then stop the old writer.
   Preserve the store and catalog, keep the same PostgreSQL process running,
   and prevent catalog changes until cutover. Check that the original apply
   slot is present and its `confirmed_flush_lsn` does not exceed the durable
   apply checkpoint. Resolve pending schema or copy operations first.
2. Run [the optional staging script](scripts/ducklake-legacy-adoptions.sql)
   once with the DuckLake metadata schema first on the catalog connection's
   search path. Restrict writes to the upgrade operator and ETL. Insert one
   row per `Ready` or `SyncDone` table in a single transaction using the
   verified values below. Never generate approvals from a restored database
   or matching table names alone.

   | Column | Value from the verified deployment |
   | --- | --- |
   | `namespace`, `pipeline_id` | Destination namespace (empty string for a flat catalog) and pipeline ID |
   | `branch`, `server_start` | Exact `SourceWalHistory::branch()` and `server_start()` from `PgReplicationClient::source().history()` |
   | `checkpoint` | Apply LSN from the store, e.g. `etl.replication_progress.flush_lsn` for this pipeline with `table_id is null` |
   | `source_relation`, `table_name` | Source table OID and its mapped `DuckLakeTableName::id()` replay key |
   | `object_id` | ID of the original live object in `ducklake_table.table_id` |
   | `replay_epoch` | Current `__etl_replay_epochs.replay_epoch` for this key, or `__legacy__` only if no epoch row exists |

3. Start the new writer. On the first binding ETL checks the complete set,
   preserves the existing epochs and consumes the approval rows in one
   catalog transaction. A mismatch rolls back the transaction. An existing
   binding always takes precedence. The apply worker still rejects missing
   slots or gaps before streaming.
4. Verify catch-up and a subsequent insert and update. Remove any unused
   approvals if you abandon the cutover. Drop `__etl_legacy_adoptions` once
   all pipelines using it have finished. ETL never creates this staging
   table on its own.

#### Full copy and recovery

1. Schedule one pipeline at a time. Budget for a snapshot of every selected
   table and WAL retention during copy. Stop the old writer before upgrading.
   Keep the old binary and a backup of the store and catalog for rollback.
2. On the first upgrade, move the existing tables aside before copying or
   create a fresh destination and store in a new namespace. Legacy mappings
   have no physical object IDs.
   Preserve those tables until the new copy is verified. For a later resync,
   ETL can replace a table whose recorded source relation and DuckLake
   object still match. A new source generation can remap relation OIDs.
3. Call the store's `reset_table_states_for_resync()` with the pipeline stopped.
   This resets all tables together and clears the pipeline apply checkpoint.
   Enable initial copy for any tables that need historical rows. A fresh
   store or a restartable incomplete copy with no apply checkpoint can start
   directly. A partial table reset preserves shared apply progress.
4. Restart and verify each table reaches synchronization, compare row counts
   and primary keys, and check a subsequent insert and update before cutover.
   If verification fails, stop the new writer and restore the old deployment
   with its matching store, catalog and source slot, or repeat the full copy.
   Avoid concurrent runs of old and new binaries against the same targets.

The physical recovery tests launch temporary loopback PostgreSQL servers and
take online base backups. With the local ETL test stack running, put
`initdb`, `postgres`, `pg_ctl`, and `pg_basebackup` from the same
PostgreSQL installation on `PATH` and run as a non-root user:

```bash
cargo nextest run --locked -p etl-destinations --features ducklake,test-utils \
  --test main --run-ignored only -E 'test(::source_recovery::physical::)'
```

### Catalog connection pooling

DuckLake destinations accept an optional secret `catalog_pooler_url`, also
configurable as `APP_DESTINATION__DUCKLAKE__CATALOG_POOLER_URL`. The replicator
and external maintenance runner use it for SQLx background catalog queries,
including metrics and maintenance discovery. These queries use unnamed
statements inside explicit transactions. SQLx prepares and executes in separate
protocol exchanges; the transaction pins both to the same backend. Disabling
statement persistence alone does not prevent backend reassignment. Pooler
connections omit the `extra_float_digits` startup parameter for PgBouncer
compatibility. Each attempt has seven seconds after checkout to run the read
transaction and release its connection, in addition to the pool's 15-second
checkout limit. Inside that transaction, `statement_timeout` is set to six
seconds so PostgreSQL also stops work after a client disconnect. The lower
server limit leaves nominal headroom for the cancellation response and
connection cleanup; the setting does not change subsequent foreground
operations. Interrupted connections are discarded instead of returned to the
pool. Legitimate metadata statements exceeding six seconds will fail under
this policy. The read and statement limits are centralized in `METADATA_READ_TIMEOUT` and
`METADATA_STATEMENT_TIMEOUT` in
[`metadata.rs`](crates/etl-maintenance/src/ducklake/metadata.rs).

If a pooled metadata read fails or times out, the reader logs a warning with
its operation, error category, and any SQLSTATE, then retries the entire read
through `catalog_url`. Provider error text and connection strings are omitted
from this warning. The reader and its clones use the direct pool until the
destination is recreated or a new maintenance run begins. Only read-only
catalog operations use this fallback. If the direct retry fails, its error is
returned to the caller.

Each failed metadata attempt increments
`etl_ducklake_catalog_metadata_read_errors_total`, labeled by `route` (`pooler`
or `direct`) and `reason` (`client_timeout`, `checkout_timeout`,
`query_canceled`, or `other`). Client timeouts include the read deadline and
client I/O timeouts. PostgreSQL reports statement timeouts and other query
cancellations with SQLSTATE `57014`, so `query_canceled` includes both. A failed
pooled attempt is counted even if its direct retry succeeds; a failed retry
adds a separate direct error. Repeated direct failures remain visible after
fallback. Successful attempts and task cancellation do not increment this
counter. Series appear when their first failure occurs.

The replicator increments `etl_ducklake_catalog_pooler_fallbacks_total` once
when a destination switches to direct reads, even if the direct retry also
fails. Healthy pooled reads and subsequent direct reads do not increment it.
The counter starts at zero and uses the replicator's existing project and
pipeline labels. It counts fallback transitions, not time spent using the
direct connection. External maintenance runs do not increment this counter.

Destination replay-epoch reads and transitions keep using `catalog_url`, with
autocommit and normal prepared-statement caching. This avoids adding explicit
transaction round trips to copy batches and streaming replay checks. Each
transition remains atomic as a single SQL statement. Foreground sort-order and
partition reconciliation also use the direct pool so table creation, schema
changes, and DDL recovery do not depend on pooler availability. Postgres
maintenance coordination shares this direct SQLx pool because its migrations
and prepared queries rely on session state. The direct pool is capped at one
connection per destination. Background metadata uses its own one-connection
pool when a pooler is configured; otherwise it shares the direct pool and its
connection limit.
The maintenance runner's replay-state discovery remains pooled.

DuckDB writes, initial-copy flushes, checkpoints, and file maintenance continue
to use `catalog_url`. Source logical replication is also unchanged. Switching
DuckDB writers requires separate validation of transaction, retry, and
connection-limit behavior against the deployed DuckDB/Postgres extension and
pooler versions.

The regular
`catalog_metadata_pins_backend_and_keeps_replay_and_coordination_direct` test
uses a protocol guard that rejects named statements, preparation outside an
explicit transaction, and the `extra_float_digits` startup parameter. It verifies
that destination replay bookkeeping and layout reconciliation bypass the
pooler while background reads and maintenance discovery reach it. It also
exercises post-commit retries, replay reset, restart, checkpoints, and direct
coordination migrations.

The `catalog_metadata_without_coordination_samples_metrics_through_pooler` test
covers the pooled-writer experiment's metadata path with coordination disabled.
It runs one metrics sampler pass on demand before asserting pooled reads.

The ignored `transaction_pooler_catalog_roundtrip` runs the same checks against
a real transaction pooler. Point
`TESTS_DUCKLAKE_DIRECT_URL` and `TESTS_DUCKLAKE_POOLER_URL` at the same disposable
local catalog, then run:

```bash
cargo nextest run --locked -p etl-destinations --all-features --test main \
  --run-ignored ignored-only -E 'test(transaction_pooler_catalog_roundtrip)'
```

The default test uses the direct writer and pooled SQLx metadata. To investigate
writer compatibility separately, set `TESTS_DUCKLAKE_POOLED_WRITER=1`. Run with
pooler capacity below the writer's connection demand as well as normal capacity;
a passing unconstrained smoke test alone does not establish production safety.

## Migrations

SQL is grouped by its owning subsystem:

| Directory | Purpose |
| --- | --- |
| `crates/etl/migrations/source/` | Helpers required in replication source databases. |
| `crates/etl/migrations/postgres_store/` | Durable state for `PostgresStore`. |
| `crates/etl-maintenance/migrations/postgres/` | External-maintenance coordination state. |

`cargo x migrate` creates the local database if needed and applies the first two
sets; `cargo x init` also runs it. Maintenance initialization belongs to its store.
See [replication migrations](crates/etl/migrations/README.md) and
[maintenance migrations](crates/etl-maintenance/migrations/README.md) for runtime
entrypoints, shared migration history, compatibility, and focused tests.

## Configuration

The replicator loads `configuration/base.yaml`, then
`configuration/{environment}.yaml`, then `APP_` environment variables (nested
keys use `__`). `APP_ENVIRONMENT` defaults to `prod`. `cargo x run` sets `dev`
and points `APP_CONFIG_DIR` at the generated directory.

Generated files include only required fields. Local Docker passwords are the
published Compose defaults. Cloud destination secrets are fake placeholders.

## Tests

Start the test clusters, then run the sharded suite:

```bash
cargo --locked xtask postgres start
cargo --locked xtask nextest run
```

Unit tests that do not need Postgres:

```bash
cargo nextest run --locked --workspace --all-features --lib
```

Integration tests need `TESTS_DATABASE_HOST`, `TESTS_DATABASE_PORT`, and
`TESTS_DATABASE_USERNAME` (local defaults: `localhost`, `5430`, `postgres`).
ClickHouse tests also need `TESTS_CLICKHOUSE_URL`, `TESTS_CLICKHOUSE_USER`, and
`TESTS_CLICKHOUSE_PASSWORD`. BigQuery tests need `TESTS_BIGQUERY_PROJECT_ID` and
`TESTS_BIGQUERY_SA_KEY_PATH`.

Debug a failing test with `ENABLE_TRACING=1` and a focused `RUST_LOG`.

Use cargo-nextest 0.9.148 or newer; CI pins 0.9.148. The repository requires
this version to include the [capture-pipe inheritance fix](https://github.com/nextest-rs/nextest/pull/3553)
that prevents false `LEAK` reports during parallel test runs on macOS. The Nix
development shell supplies the same version. Outside Nix, upgrade an existing
installation with `cargo nextest self update --version 0.9.148`.

### Test organization

Each [ETL integration suite](crates/etl/tests/) has a Cargo test target. Select
a target with `--test <target>` to build and run that suite on its own.
The `[[test]]` entries in [Cargo.toml](crates/etl/Cargo.toml) point to each
suite's `main.rs`. Register leaf test files there or under a domain's
`mod.rs`.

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

Use `--lib` for unit tests next to the code they exercise. Generated tests
that exercise a running pipeline live with their scenarios in `pipeline/`.
Within `pipeline/`, `configuration` completes before opening a source
connection, `standby` requires a physical replica, and `slot_invalidation`
changes WAL retention for the source cluster. Select one of these modules
with a filter such as `--test pipeline -E 'test(/^standby::/)'`. The
`failpoints` module uses process-local fault injection. Nextest runs each
case in a separate process to isolate its failpoint state.

Pipeline configuration checks run in the non-Postgres lane. The remaining
pipeline tests and the Postgres and property suites share the Postgres group
on one local cluster. The sharded runner isolates concurrent cases in
different clusters. The `exclusive_` test name prefix opts database-backed
unit tests into the same group.

`etl::test_utils::store::TestStore` is the in-memory pipeline test store. It
shares the storage logic of `MemoryStore` and adds notifications, table-state
history, and one-shot store failures. Use `MemoryStore` for direct coverage of
the public implementation. Use `PostgresStore` for cold restarts, migrations
of persisted store data, and other checks that depend on the PostgreSQL store.

Put helpers used by unit tests, destination crates, or benchmarks in
[`crates/etl/src/test_utils`](crates/etl/src/test_utils/). Keep a suite's
fixtures in its directory. Put fixtures shared by multiple integration
targets in [`crates/etl/tests/support`](crates/etl/tests/support/). Put a
file-local helper before the tests that use it. Give each test module a brief
module doc that identifies the behavior it covers.

Register state and destination notifications before the operation that will
satisfy them. Poll for external database or store conditions that have no
notification. Separate setup, pipeline startup, waits, and assertions with
blank lines. Document the reason for ordering or synchronization when it matters
to the test.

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

CI builds one nextest archive for the Postgres compatibility matrix and
Multigres; coverage uses a separate instrumented build. Every Postgres and
OrioleDB lane runs the full regular suite, including destination tests and
BigQuery integration tests when credentials are available. Credentialed
Snowflake tests and Multigres tests run separately. Postgres shards start
concurrently and must all pass readiness checks before tests run. All
Postgres-backed tests run in one nextest invocation with the `pg-sharded`
profile and one test thread per cluster: each free thread takes the next test,
and the test connects to the cluster at its `NEXTEST_TEST_GLOBAL_SLOT`, so no
two running tests share a cluster. The slowest tests start first; the rest are
ordered by test-name length mod 40, a fixed pseudo-random order that keeps
DuckLake and ClickHouse tests from all running at once. A plain
`cargo nextest run` keeps them serial on one cluster. BigQuery
destination-only tests use isolated datasets and an in-memory store. They run
serially in the non-Postgres lane, with priority over short unit tests to
overlap remote work. BigQuery pipeline tests remain on the Postgres shards.
This scheduling is the same locally and in every compatibility and coverage
job. To reuse a local build:

```bash
mkdir -p target/ci
cargo nextest archive --locked --workspace --all-features --archive-file target/ci/tests.tar.zst
cargo --locked xtask nextest run --archive-file target/ci/tests.tar.zst
cargo --locked xtask multigres test --archive-file target/ci/tests.tar.zst
```

Archive consumers must use compatible operating systems and architectures.
CI sets `CARGO_INCREMENTAL=0` and `CARGO_PROFILE_DEV_DEBUG=0`; use both locally
when reproducing CI to reuse the same build profile instead of recompiling
dependencies with local debug settings.
Coverage: `cargo --locked xtask nextest llvm-cov`, followed by
`cargo llvm-cov report --locked --lcov --output-path target/ci/lcov.info`.

Check workflow syntax with `actionlint`. Build the production image on the
Docker daemon's native architecture:

```bash
docker buildx build --load --build-arg ENABLE_EGRESS=true \
  -f crates/etl-replicator/Dockerfile -t etl-replicator:local .
```

When a workspace dependency disables default features, consumers that need them
request `features = ["default"]`.

CI builds AMD64 and ARM64 on separate native workers, pushes each image by
digest, and verifies the combined manifest before tagging it at
`public.ecr.aws/supabase/etl-replicator`. Both builds check out the same resolved
source SHA. CI image checks and publishing share the build action but use
separate persistent Blacksmith caches: one for CI, one for manual experimental
publishes, and one for merged-main publishes. State written by pull-request or
experimental builds never reaches a stable image. Publishing runs on pushes to
`main` so Blacksmith can persist its cache. A single merged-PR lookup selects
ordinary or release publishing, so both paths use the same routing decision.

Publishing assumes one merged PR per push to `main`. If enabling a merge queue,
set "Maximum pull requests to merge" to 1. Supporting larger batches requires
updating release routing to process every merged PR in the push.

The Dockerfile keeps Cargo's registry and target directory in BuildKit cache
mounts, so a lockfile change
rebuilds only the crates it affects; workspace crates always recompile. Pulling these images requires no private registry access. Only a merged-main PR at the current main tip can promote
`latest`; manual builds never do. Require `CI passed` in branch protection
after its first run, replacing old required job names including `Snowflake Gate`.

Run **Publish image** with **Use workflow from: main** to use the current CI.
Set optional `commit` to a full 40-character lowercase SHA available in this
repository; leave it empty to build the selected workflow branch/tag's commit.
The source supplies the Dockerfile and application; publishing actions come from
the selected workflow revision, so older sources need not contain the new CI.

Every manual build publishes only `<full-sha>-experimental`, including rebuilds
of commits already on `main`. Only a PR merged into `main` publishes the plain
SHA tag, and only its current tip can update `latest`. Both architectures always
build the same resolved commit; there is no manual tag-mode override.

With `COMMIT` set to the desired source SHA:

```bash
gh workflow run publish-image.yml --repo supabase/etl --ref main \
  -f commit="$COMMIT"
```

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

To check the exported site, run these commands from `site/`:

```bash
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

- Nothing listens on 5430: run `cargo x init` (or `SKIP_DOCKER=1` with
  `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, and
  `POSTGRES_DB`).
- Replicator config missing: `cargo x setup replicator` (ClickHouse) or
  `--destination <name>`.
- `cargo x seed` keeps `etl_testdata` if it already exists. Recreate with
  `cargo x seed --force`.
- Replicator fails with `replication slot "supabase_etl_apply_1" was not
  created in this database`: another pipeline used id `1` on this Postgres
  cluster (for example the first-pipeline tutorial). `cargo x setup
  replicator` drops an inactive leftover slot. If the slot is still active,
  stop that process, then re-run setup.

### Blacksmith caching

Image builds use native 8-vCPU AMD64 and ARM64 runners. Each Dockerfile and
architecture has one persistent BuildKit cache shared by CI and publication;
changing a workflow or commit does not create another cache. Dependency layers
stay ahead of application source, and package-manager cache mounts retain downloads
when a lockfile changes. Do not add `cache-from`/`cache-to` exports to these builds.

Regular dependency caches use upstream actions, which Blacksmith accelerates
automatically. Rust checks keep separate caches for compilation modes (Clippy,
tests, and coverage); only successful main-branch jobs save dependency caches.
Formatting, workflow lint, and publication orchestration use 2-vCPU runners;
Clippy and precompiled test execution use 4-vCPU runners; test archive builds
and coverage use 8-vCPU runners. Enable Blacksmith's **Branch Protection
for sticky disks** so pull requests can read trusted Docker caches without updating
the snapshots used for publication. Main-branch CI warms those snapshots.

The first build for a new cache key is cold. Check cache hits and build duration in
Blacksmith before increasing runner sizes; local rebuild timings do not measure
Blacksmith performance. See [Docker caching](https://docs.blacksmith.sh/blacksmith-caching/docker-builds),
[dependency caching](https://docs.blacksmith.sh/blacksmith-caching/dependencies-actions),
and [sticky disk protection](https://docs.blacksmith.sh/blacksmith-caching/dependencies-sticky-disks).

## Shutdown and replay validation

`pipeline.shutdown_drain_timeout_ms` defaults to `30000`. The first shutdown
request stops intake and starts one shared drain budget for apply and table-sync
workers. Repeated shutdown calls and late completion waiters do not extend it.
When it expires, the owner cancels and joins workers, then tears down the
destination. `drain_on_shutdown = false` still skips the apply drain; setting the
timeout to zero skips the worker grace period altogether.

DuckLake teardown stops admission, interrupts active connections, cancels its
async tasks, and waits for native work to release its permits. If native cleanup
still has not finished after 30 seconds, it aborts the process instead of
returning success or hanging in runtime teardown. Keep the container termination
grace above the drain budget plus native cleanup time and scheduling headroom.
`cargo x deploy-local` reserves the default drain budget plus 60 seconds for
cleanup and scheduling headroom, giving pods 90 seconds with the current default.
Custom manifests must set `terminationGracePeriodSeconds` explicitly; Kubernetes'
30-second default is too short for both phases. Increase the pod grace when
increasing the drain budget. Other destinations retain their own teardown
contracts and limits.

Only acknowledged durable work can advance source checkpoints. DuckLake commits
its row changes and replay watermark atomically, so a restarted instance can
replay an interrupted sequence without duplicating its already committed prefix.
Shutdown logs identify forced draining, destination cleanup duration, and total
shutdown duration.

Run the local regression with the test Postgres service from `cargo x init`:

```bash
TESTS_DATABASE_HOST=127.0.0.1 TESTS_DATABASE_PORT=5430 \
TESTS_DATABASE_USERNAME=postgres TESTS_DATABASE_PASSWORD=postgres \
TESTS_DATABASE_TLS_ENABLED=false \
cargo nextest run --locked -p etl-destinations --features ducklake,test-utils \
  --test main -E 'test(bounded_shutdown_replays_partial_commits_under_mixed_traffic)' \
  --success-output immediate
```

This uses synthetic data, a temporary local DuckLake data directory, and isolated
source and catalog databases. It stops after a real partial commit, continues
mixed insert/update/delete traffic across shutdown, recreates the Postgres state
store and DuckDB instance, and compares every row after two restarts. It also
checks that the old source slot is released and unfinished writes were not
checkpointed. The test uses a 250 ms drain budget to exercise escalation quickly;
unit coverage checks the default 30-second deadline using a paused clock.
