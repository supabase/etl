# `etl-replicator`

Run one Postgres publication through a built-in destination with a durable
`PostgresStore`. Follow the [local replicator setup](../../DEVELOPMENT.md#replicator)
and use the [quickstart queries](../../README.md#quickstart) to verify replication.

## Choose a destination

The default build includes all four destinations. For a smaller build, pick
one [destination feature](../etl-destinations/README.md) and name the binary
explicitly. The `ducklake` feature also builds a separate maintenance binary
when you build the entire package.

```bash
cargo build --locked -p etl-replicator --bin etl-replicator --no-default-features --features clickhouse
```

For Linux AMD64 or ARM64, set `IMAGE_TAG` to a published commit SHA.
The `latest` tag tracks `main`.

```bash
docker pull "public.ecr.aws/supabase/etl-replicator:$IMAGE_TAG"
```

## Configuration

The replicator reads `base`, then `dev`, `staging`, or `prod` (default), then
`APP_` overrides. Both files are required. The default directory is
`configuration/` under the working directory. To use the gitignored files
from `cargo --locked x setup replicator` with the build above, run from the
repository root after [local setup](../../DEVELOPMENT.md#start-here).

```bash
APP_CONFIG_DIR="$PWD/crates/etl-replicator/configuration" APP_ENVIRONMENT=dev \
  ./target/debug/etl-replicator
```

See [Standalone Replicator](https://supabase.github.io/etl/guides/standalone-replicator/#create-the-configuration)
for a complete configuration, environment overrides, probes, and monitoring.
The [`migrate` command](../../DEVELOPMENT.md#source-migrations-without-replication)
uses a separate configuration to apply migrations without starting workers.

## Shutdown

SIGINT and SIGTERM cancel pending startup or request a controlled shutdown.
Workers share one `pipeline.shutdown_drain_timeout_ms` budget (30 seconds by
default). At the deadline the pipeline cancels and joins remaining workers
before destination cleanup. Leave additional time for cleanup in the process
manager. Disabling `pipeline.drain_on_shutdown` leaves pending apply work for
replay.

A worker failure can skip destination cleanup. Restart from the same
configuration and durable state. Uncheckpointed writes can replay, and a
restart alone does not clear a persisted table error. See
[shutdown and replay validation](../../DEVELOPMENT.md#shutdown-and-replay-validation)
and [restarting table sync](https://supabase.github.io/etl/guides/standalone-replicator/#restarting-table-sync).
