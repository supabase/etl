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

### PostgreSQL TLS

Set `ETL_POSTGRES_TLS_POLICY=strict` on each process that requires verified
hybrid TLS. The replicator, its `migrate` command and the DuckLake maintenance
job read this setting at startup. Restart the process to change it.
Omit it or use `compatibility` to keep the configured TLS behavior. Other
values fail startup.

Strict mode requires hostname and certificate verification, TLS 1.3 and
`X25519MLKEM768` before PostgreSQL login. Enable TLS on the source and store
and use `sslmode=verify-full` on SQLx catalog URLs. The policy covers ETL's
SQLx and tokio-postgres connections. DuckDB's own connections and connections
from a pooler to PostgreSQL require separate verification.

Use `etl_postgres_tls_connections_total` and the `etl_postgres::tls` logs
to check negotiated groups by path before enabling strict mode. `accepted`
means the TLS policy allowed the connection. Confirm login and progress
separately. Check `rejected`, `failed` and `unknown` results before rollout.

### Configuration files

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
