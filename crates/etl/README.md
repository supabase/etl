# `etl`

Core library for [Supabase ETL](https://supabase.github.io/etl/). It exposes the
public pipeline, configuration, destination, store, schema, event, and row-data
APIs used to embed Postgres logical replication in a Rust application.

Start with the [First Pipeline](https://supabase.github.io/etl/guides/first-pipeline/)
tutorial, then see [Extension Points](https://supabase.github.io/etl/explanation/traits/)
when you implement a store or destination.

## Embedding ETL

1. Use `etl::config::PipelineConfig::new(id, publication, connection)` with a publication that
   [excludes the `etl` schema](https://supabase.github.io/etl/guides/configure-postgres/#protected-schemas).
   Use a stable pipeline ID unique to the source Postgres cluster.
2. Construct a `PostgresStore` with the same ID and a writable connection.
   Share clones of that store with the destination and pipeline. For
   disposable data, `MemoryStore` and temporary slots allow a fresh copy
   on each start.
3. Pass the config, store, and destination to `Pipeline::new`. Call `start()`
   and await `wait()` to observe worker failures. A successful start can
   precede completion of the initial copy.
4. To stop, call `shutdown()` and continue awaiting the same completion
   future. Use `shutdown_and_wait()` if you have no wait in progress.

Generate the API reference for the code in your checkout from the repository
root.

```bash
cargo doc --locked -p etl --no-deps --open
```

## Features

| Feature | Use |
| --- | --- |
| `tls-rustls-ring` | Default TLS backend for SQLx |
| `tls-rustls-aws-lc-rs` | Alternative TLS backend. Disable default features to use it alone. |
| `test-utils` | [Test fixtures](../../DEVELOPMENT.md#postgresql-test-fixtures) |
| `failpoints` | Failure injection for tests |
| `egress` | Log source bytes acknowledged by the destination |

## Architecture

Each table catches up with changes committed during its snapshot copy before
the apply worker takes over. The [architecture overview](https://supabase.github.io/etl/explanation/architecture/)
covers worker coordination, delivery guarantees, and restart behavior.

### Source impact

During initial copy, ETL holds an `ACCESS SHARE` lock and a snapshot for
each copy unit. Ordinary writes can continue on a primary, but a queued
exclusive schema change can delay later queries. Slow destinations can
extend WAL retention. Permanent slots can retain WAL even after shutdown.

- [Plan long initial copies](https://supabase.github.io/etl/guides/configure-postgres/#planning-long-initial-copies)
  before scheduling migrations.
- Review [schema changes](https://supabase.github.io/etl/explanation/schema-changes/)
  for supported operations and limitations.
- See the [schema capture contract](migrations/README.md#schema-capture-contract)
  for source helper and trigger behavior.
