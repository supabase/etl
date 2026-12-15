<p align="center">
  <img alt="" width="76" height="76" src="site/public/assets/etl-favicon.svg">
</p>

<h1 align="center">Supabase ETL</h1>

<p align="center">
  <strong>Open-source Postgres replication in Rust</strong><br>
  Copy existing rows and stream changes to ClickHouse, BigQuery, DuckLake, or Snowflake.
</p>

<p align="center">
  <a href="#quickstart">Quickstart</a> ·
  <a href="https://supabase.github.io/etl/">Docs</a> ·
  <a href="crates/etl-examples/README.md">Rust&nbsp;examples</a>
</p>

<p align="center">
  <a href="https://github.com/supabase/etl/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/supabase/etl/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="https://coveralls.io/github/supabase/etl?branch=main"><img alt="Coverage" src="https://coveralls.io/repos/github/supabase/etl/badge.svg?branch=main"></a>
</p>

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

[Run the standalone replicator](https://supabase.github.io/etl/guides/standalone-replicator/)
or [embed ETL in Rust](https://supabase.github.io/etl/guides/first-pipeline/).
[Supabase Pipelines](https://supabase.com/docs/guides/database/replication/pipelines)
is the managed version of Supabase ETL.

[Configure Postgres](https://supabase.github.io/etl/guides/configure-postgres/) · [Compare destinations](https://supabase.github.io/etl/reference/destinations/) · [Write a destination](https://supabase.github.io/etl/guides/custom-implementations/)

> [!NOTE]
> Supabase ETL is under active development. We’re refining the API and setup
> before the first versioned release.

[Development](DEVELOPMENT.md) · [Benchmarks](https://supabase.github.io/etl/reference/benchmarks/) · [Security](SECURITY.md) · [Apache 2.0](LICENSE)
