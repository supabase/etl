<p align="center">
  <img alt="" width="76" height="76" src="site/public/assets/etl-favicon.svg">
</p>

<h1 align="center">Supabase ETL</h1>

<p align="center">
  <strong>Open-source Postgres replication in Rust</strong><br>
  Stream changes to ClickHouse, BigQuery, DuckLake, or Snowflake.
</p>

<p align="center">
  <a href="#quickstart">Quickstart</a> ·
  <a href="https://supabase.github.io/etl/">Docs</a> ·
  <a href="crates/etl-examples/README.md">Rust&nbsp;examples</a> ·
  <a href="CONTRIBUTING.md">Contributing</a>
</p>

<p align="center">
  <a href="https://github.com/supabase/etl/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/supabase/etl/actions/workflows/ci.yml/badge.svg?branch=main"></a>
  <a href="https://coveralls.io/github/supabase/etl?branch=main"><img alt="Coverage" src="https://coveralls.io/repos/github/supabase/etl/badge.svg?branch=main"></a>
</p>

> [!NOTE]
> Supabase ETL is under active development. We’re refining the API and setup
> before the first versioned release.

Supabase ETL keeps your analytics database in sync with Postgres. It copies
existing rows from the tables you choose, then streams inserts, updates, and
deletes. When you mark an order as shipped, your reports can show the new
status without reloading the whole table.

[Run the standalone replicator](https://supabase.github.io/etl/guides/standalone-replicator/)
or [embed ETL in Rust](https://supabase.github.io/etl/guides/first-pipeline/).
You don’t need a Supabase account. [Supabase Pipelines](https://supabase.com/docs/guides/database/replication/pipelines)
is the managed version of Supabase ETL.

## Supported destinations

You’ll need [PostgreSQL 15–19 with logical replication enabled](https://supabase.github.io/etl/guides/configure-postgres/).
The standalone replicator and Rust library support the same destinations.

| Destination | How it works |
| --- | --- |
| [ClickHouse](https://supabase.github.io/etl/reference/destinations/#clickhouse) | Query current rows or keep an append-only change log. The default engine requires ClickHouse 23.5+ and a nondeferrable primary key. |
| [BigQuery](https://supabase.github.io/etl/reference/destinations/#bigquery) | Query current rows through a view in your dataset. Each source table needs a nondeferrable primary key. |
| [DuckLake](https://supabase.github.io/etl/reference/destinations/#ducklake) | Store tables as Parquet files on disk, in S3, or in Google Cloud Storage. Postgres holds the catalog. |
| [Snowflake](https://supabase.github.io/etl/reference/destinations/#snowflake) | Keep change history with Snowpipe Streaming and key-pair authentication. Eligible tables also get a view of current rows. |

You can also [write a custom destination in Rust](https://supabase.github.io/etl/guides/custom-implementations/).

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

## Contributing

Read the [contribution guidelines](CONTRIBUTING.md) before starting work.
Focused bug fixes and documentation corrections are welcome as pull requests.
Get explicit maintainer agreement on the scope and approach before implementing
a feature, an extension, or any other non-trivial change.

## Next steps

[Try another destination](crates/etl-examples/README.md) or
[configure your own Postgres source](https://supabase.github.io/etl/guides/configure-postgres/).

[Development](DEVELOPMENT.md) · [Benchmarks](https://supabase.github.io/etl/reference/benchmarks/) · [Security](SECURITY.md) · [Apache 2.0](LICENSE)
