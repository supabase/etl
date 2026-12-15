# `etl-examples`

Try [ClickHouse](#clickhouse) or [DuckLake](#ducklake) locally. If you have
a cloud warehouse, use [BigQuery](#bigquery) or [Snowflake](#snowflake).
Each example embeds [`etl`](../etl/README.md) and replicates the same
sample customers, orders, and events.

## Quick database setup

For ClickHouse, follow the [quickstart](../../README.md#quickstart). Stop its
databases before starting a different destination on the same ports. From
the repository root, start Postgres and seed it for the other examples.

```bash
docker compose -f scripts/docker/docker-compose.yaml up -d --wait source-postgres
cargo --locked x seed
```

The examples use the local `etl_testdata` database and `seed_pub` publication
(`users`, `orders`, `events`). They disable source TLS. Use a disposable local
source. Flags override [environment variables](../../.env.example) and built-in
defaults. Use `cargo --locked x example <name> --help` to inspect the options.

**Use a fresh stack for each destination.** The examples and local replicator
share a pipeline ID, slots, and checkpoints. Ctrl+C stops the process and
preserves progress for the same destination. Running `seed` again keeps
existing data.

## ClickHouse

The [quickstart](../../README.md#quickstart) tracks an order as it ships.
On a prepared stack, start or resume the example with the same command.

```bash
cargo --locked x example clickhouse
```

See the [Rust code](src/bin/clickhouse.rs) and [shared setup](src/bin/support/mod.rs).
The default `replacing_merge_tree` engine requires a source primary key.
For an append-only log, use `--clickhouse-engine merge_tree` on a fresh stack.
See [table engines](../etl-destinations/src/clickhouse/README.md#table-engines).

## BigQuery

Enable the BigQuery API and create a dataset. Give the service account
BigQuery Data Editor and BigQuery Job User access. Set
`TESTS_BIGQUERY_PROJECT_ID` and `TESTS_BIGQUERY_SA_KEY_PATH` to the project
ID and the path to its service account JSON file. Pass the dataset separately.

```bash
cargo --locked x example bigquery --bq-dataset-id example_dataset
```

Read from the [logical view](https://supabase.github.io/etl/reference/destinations/#physical-table-versions-and-upgrades)
so your query follows the active table after a fresh copy.

## DuckLake

Create a separate Postgres catalog. The example writes Parquet files under
`target/ducklake/`. Keep those files with the catalog between runs.
Running `cargo clean` removes them.

```bash
PGPASSWORD=postgres psql -h localhost -p 5430 -U postgres -d postgres \
  -c 'create database ducklake_catalog'
cargo --locked x example ducklake \
  --catalog-url 'postgres://postgres:postgres@localhost:5430/ducklake_catalog?sslmode=disable' \
  --metadata-schema ducklake
```

In DuckDB, attach the catalog read-only. The default seed has 1,000 orders.

```sql
load ducklake;
load postgres;

attach 'ducklake:postgres:host=localhost port=5430 dbname=ducklake_catalog user=postgres password=postgres sslmode=disable'
  as lake (metadata_schema 'ducklake', read_only);

select count(*) from lake.public.orders;
```

For S3, use `--data-path s3://example-bucket/orders/` and `--s3-use-ssl`.
Set `DUCKLAKE_S3_ACCESS_KEY_ID` and `DUCKLAKE_S3_SECRET_ACCESS_KEY` in the
example’s environment. Use `DUCKLAKE_CATALOG_URL` instead of `--catalog-url`
to keep a catalog password out of command history. See
`cargo --locked x example ducklake --help` for endpoint and region settings.

## Snowflake

Configure [key-pair authentication and role grants](../etl-destinations/src/snowflake/README.md#key-pair-authentication-setup).
Set [`TESTS_SNOWFLAKE_CONNECTION`](../etl-destinations/src/snowflake/README.md#connection-string)
in your environment. Include `account`, `user`, `database`, `schema`, and
`private_key`. The role and private key passphrase are optional.

```bash
cargo --locked x example snowflake
```

Use the [companion view](../etl-destinations/src/snowflake/README.md#querying-current-state)
to read current rows.
