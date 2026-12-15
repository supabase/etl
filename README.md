# Supabase ETL

An open-source Postgres replication engine written in Rust. Copy existing
rows to ClickHouse, BigQuery, DuckLake, or Snowflake, then stream changes
as they happen.

[Run the replicator](https://supabase.github.io/etl/guides/standalone-replicator/) · [Embed ETL in Rust](https://supabase.github.io/etl/guides/first-pipeline/) · [Browse examples](crates/etl-examples/README.md)

## Quickstart

Track an order from Postgres to ClickHouse. You’ll need [Rust](rust-toolchain.toml),
Docker Compose, `psql`, and `curl`. No `.env` file is needed.

```bash
git clone https://github.com/supabase/etl.git
cd etl
docker compose -p etl-quickstart -f scripts/docker/docker-compose.yaml \
  up -d --wait source-postgres clickhouse
cargo --locked x seed
cargo --locked x example clickhouse
```

Leave the example running. In another terminal, query ClickHouse for order 1.
A fresh stack shows `pending`. If you get HTTP 404 while ETL creates the view,
retry in a few seconds.

```bash
curl -fsS -u etl:etl http://localhost:8123/ \
  --data-binary 'select id, status from public_orders__current where id = 1'
```

Mark the order as shipped in Postgres. Run the ClickHouse query again
a few seconds later to see `shipped`.

```bash
PGPASSWORD=postgres psql -h localhost -p 5430 -U postgres -d etl_testdata \
  -c "update orders set status = 'shipped' where id = 1"
```

Press Ctrl+C in the first terminal, then stop the databases. This keeps your
data for the next run. While Postgres is running, an inactive replication
slot can [retain WAL](https://supabase.github.io/etl/guides/configure-postgres/#wal-buildup-and-disk-usage).

```bash
docker compose -p etl-quickstart -f scripts/docker/docker-compose.yaml stop
```

## Next steps

Explore the [docs](https://supabase.github.io/etl/) to run ETL yourself.
[Supabase Pipelines](https://supabase.com/docs/guides/database/replication/pipelines)
is the managed version of Supabase ETL.

[Configure Postgres](https://supabase.github.io/etl/guides/configure-postgres/) · [Compare destinations](https://supabase.github.io/etl/reference/destinations/) · [Write a destination](https://supabase.github.io/etl/guides/custom-implementations/)

> Supabase ETL is under active development. We’re refining the API and setup
> before the first versioned release.

[Development](DEVELOPMENT.md) · [Benchmarks](https://supabase.github.io/etl/reference/benchmarks/) · [Security](SECURITY.md) · [Apache 2.0](LICENSE)
