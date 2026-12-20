# `etl-destinations`

Built-in destination implementations for [Supabase ETL](https://supabase.github.io/etl/).
Enable the destination feature you need. For example, to embed ClickHouse,
add `etl-destinations` with `features = ["clickhouse"]` at the same revision
as `etl`. Keep the [Cargo patches](https://supabase.github.io/etl/guides/first-pipeline/#create-the-project)
in your workspace root. Import the destination and its settings from
`etl_destinations::clickhouse`.

| Feature | Setup and example | Implementation notes |
| --- | --- | --- |
| `clickhouse` | [Local ClickHouse](../etl-examples/README.md#clickhouse) | [Engines and upgrades](src/clickhouse/README.md) |
| `bigquery` | [BigQuery dataset](../etl-examples/README.md#bigquery) | [Views and physical versions](https://supabase.github.io/etl/reference/destinations/#bigquery) |
| `ducklake` | [Postgres catalog and local files](../etl-examples/README.md#ducklake) | [Source namespaces](#ducklake-source-namespaces) |
| `snowflake` | [Snowpipe Streaming](../etl-examples/README.md#snowflake) | [Keys, roles, and views](src/snowflake/README.md) |

Use the [destination reference](https://supabase.github.io/etl/reference/destinations/)
to compare key requirements, schema changes, and limitations.

## DuckLake maintenance

DuckLake external maintenance is configured at runtime with
`maintenance_mode`: `disabled`, `kubernetes`, or `postgres`. The default is
`disabled`. Kubernetes coordination expects
`ETL_DUCKLAKE_MAINTENANCE_CR_NAME` and
`ETL_DUCKLAKE_MAINTENANCE_CR_NAMESPACE`. Postgres coordination uses the same
Postgres catalog connection as DuckLake and stores coordination state in the
`etl` schema. Use the [DuckLake metrics](src/ducklake/METRICS.md) to check
write latency, maintenance pauses, and file growth.

## DuckLake source namespaces

Set `destination.ducklake.table_namespace` to a stable source identifier for a
new destination. For example, `project_a` maps source `public.orders` to
`lake.project_a.public.orders`. These are nested schemas; dots and quotes inside
any identifier are preserved as part of that identifier. Parent schemas are
created before their children.

Omitting `table_namespace` retains the flat `lake.public.orders` layout,
existing serialized table identities, and replay keys. The namespace is durable
layout identity: changing, adding, or removing it on an existing pipeline is
rejected when stored table metadata is loaded. Create a new destination and
replication state and perform a fresh copy to change layouts.

Namespaced table metadata uses a separate JSON shape without top-level `schema`
and `table` fields. Pre-namespace replicators reject these persisted identities
instead of silently treating them as flat tables after an image rollback. Keep
using a namespace-capable image for these destinations; legacy flat metadata
remains byte-identical and readable by older binaries.

Namespaces require DuckDB 2.0 and DuckLake catalog format 1.1. Writers and external
maintenance check the format and never automatically upgrade a 1.0 catalog.
Existing flat destinations can continue using format 1.0. An explicit catalog
upgrade is irreversible; use the DuckLake migration procedure or recreate a
Warehouse catalog as part of a coordinated cutover.

Table discovery, schema evolution, replay identity, metrics, and per-table
maintenance include the namespace. Snapshot expiration, old-file cleanup,
writer options, and ETL helper tables remain catalog-wide. This feature does
not provide access control or independent maintenance ownership for multiple
pipelines sharing one catalog; that requires separate coordination work.
