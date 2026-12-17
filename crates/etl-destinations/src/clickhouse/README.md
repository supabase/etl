# ClickHouse Destination

## Requirements

The default engine requires ClickHouse 23.5 or later and a primary key.
For both engines, publish all primary-key columns and avoid deferrable
keys. See [ClickHouse limitations](https://supabase.github.io/etl/reference/destinations/#clickhouse)
for supported identities, types, and schema changes.

## Running the example

Follow the [ClickHouse example](../../../etl-examples/README.md#clickhouse)
to start the local stack and verify replication. Use
`cargo --locked x example clickhouse --help` to see flags and defaults.

## Table engines

Select a layout with the example's `--clickhouse-engine` flag or the standalone
replicator's `destination.clickhouse.engine` setting:

| Engine value                     | Engine               | Use it for                                       |
| -------------------------------- | -------------------- | ------------------------------------------------ |
| `replacing_merge_tree` (default) | `ReplacingMergeTree` | Current-state replica. Requires a primary key.   |
| `merge_tree`                     | `MergeTree`          | Append-only event log. No primary key required.  |

Table names are `<schema>_<table>` with underscores in either part doubled:
`public.orders` → `public_orders`, `my_schema.t` → `my__schema_t`.
If either component starts or ends with `_`, names containing only ASCII
letters (either case), digits, and underscores use
`_SSTT_<schema>_<table>`, where `SS` and `TT` are the respective byte lengths,
each written as two decimal digits. For example,
`_public.orders` → `_0706__public_orders` and
`Public._Orders` → `_0607_Public__Orders`. The lengths make the boundary
unambiguous while keeping the original names readable. Each component must fit
in 99 bytes; unsupported characters or lengths produce a validation error.

There is no fallback encoding. Existing names without boundary underscores
retain their original mapping. Schema and table names cannot contain `"` or `;`.

ClickHouse enforces a database-dependent table-name length limit, including
room for the `__current` view suffix. Names that exceed the server's limit
return its native error; ETL does not truncate or hash them.

### ReplacingMergeTree (default)

`ReplacingMergeTree(_etl_version, _etl_deleted)` keeps the latest version for
each source primary key:

- `_etl_version UInt128`: `(commit_lsn << 64) | tx_ordinal`. Higher versions
  win for the same key.
- `_etl_deleted UInt8`: `1` marks a tombstone; `0` marks a live row.

Initial-copy rows use version `0`.

Query the `<table>__current` view for current state. It applies `final`,
filters tombstones, and returns only source columns:

```sql
select * from public_orders__current;
```

The replicator never runs `OPTIMIZE ... FINAL CLEANUP`. Background merges
collapse older versions but retain tombstones.

Cleanup removes tombstones. A row with an older version inserted afterward
becomes visible again. Restart replay can cause this: ETL replays every event
written after the persisted checkpoint, and insert deduplication can drop a
replayed tombstone whose block hash is still in the deduplication log while
accepting the live row in a differently batched block.

Run cleanup only when nothing can replay:

1. Stop the pipeline and wait for it to exit.
2. Confirm the checkpoint covers every write. In the Postgres store,
   replace `example_pipeline` with the configured pipeline ID.

   ```sql
   select flush_lsn - '0/0'::pg_lsn
   from etl.replication_progress
   where pipeline_id_v2 = 'example_pipeline' and worker_type = 'apply'
     and table_id is null;
   ```

   Compare with the highest commit position in ClickHouse.

   ```sql
   select max(bitShiftRight(_etl_version, 64)) from "public_orders";
   ```

   Stop if either value is missing. The ClickHouse value must be lower.
   Otherwise, restart the pipeline, let it pass a commit boundary,
   then stop it and compare again.
3. On replicated or ClickHouse Cloud tables, run
   `system sync replica "public_orders"`.
4. Run the statements below, then restart the pipeline.

See [ClickHouse's cleanup requirements](https://clickhouse.com/docs/concepts/features/operations/update/replacing-merge-tree#automatic-upserts-of-inserted-rows).

```sql
alter table "public_orders"
    modify setting allow_experimental_replacing_merge_with_cleanup = 1;
optimize table "public_orders" final cleanup;
```

### MergeTree

Each replicated table uses `MergeTree() ORDER BY tuple()`. Three CDC metadata
columns follow each row:

- `cdc_operation`: `INSERT`, `UPDATE`, or `DELETE`.
- `cdc_lsn`: the Postgres commit LSN at the time of the change.
- `cdc_tx_ordinal`: the zero-based event position within the Postgres
  transaction.

Initial-copy rows use `INSERT` with `cdc_lsn = 0` and `cdc_tx_ordinal = 0`.
A replicated source `TRUNCATE` clears the table and its event history; it is
not stored as a log entry.

The table is the event log. For current state per primary key, take the latest
event and drop tombstones:

```sql
select id, user_id, total, status, created_at from (
    select * from "public_orders"
    order by cdc_lsn desc, cdc_tx_ordinal desc
    limit 1 by (id)
)
where cdc_operation != 'DELETE';
```

## Update requirements

An update that changes a primary key writes a tombstone for the old key and
then the row under the new key, so current-state queries see only the new key.
Both rows share the source event's sequence.

Use `REPLICA IDENTITY FULL` on tables and partitions where updates may
omit unchanged TOAST values. After a rejected update, resynchronize the
table. Changing identity only affects future writes.

## Upgrading existing tables

Older `MergeTree` tables without `cdc_tx_ordinal` must be upgraded before ETL
can write to them. `ReplacingMergeTree` does not need this schema change.

For a non-destructive `MergeTree` upgrade:

1. Stop all writers to every affected destination table.
2. Confirm the table ends with `cdc_operation String, cdc_lsn UInt64` and has
   no user column named `cdc_tx_ordinal`.
3. Add the column after `cdc_lsn`:

   ```sql
   alter table default.public_orders
       add column cdc_tx_ordinal UInt64 default 0 after cdc_lsn;
   ```

4. Restart the pipeline. Do not reset ETL state. Update current-state queries
   to order by `cdc_lsn desc, cdc_tx_ordinal desc`.

Existing events receive ordinal `0`; their order within a transaction cannot
be recovered. Upgrading does not remove stale old-key rows left by earlier
primary-key changes in either engine.

For an exact current-state baseline, reset the table instead: ETL drops and
recreates it and re-copies the source. **This discards the event history**,
so export it first if you need it. `TRUNCATE` on its own neither
migrates the layout nor resets ETL checkpoints.

### `timestamp` columns

ETL maps PostgreSQL `timestamp` and `timestamp[]` to `DateTime64(6, 'UTC')`.
Tables created by earlier versions use `DateTime64(6)`, which ClickHouse
renders in the reader's server or session time zone, and ETL now rejects them
with a column type mismatch. The stored values are already UTC, so changing
the column's time zone fixes the table without rewriting data or resetting ETL
state:

1. Stop all writers to the table.
2. Change every `timestamp` column, keeping any `Nullable` wrapper:

   ```sql
   alter table default.public_orders
       modify column created_at DateTime64(6, 'UTC'),
       modify column delivery_windows Array(Nullable(DateTime64(6, 'UTC')));
   ```

3. For `ReplacingMergeTree`, recreate the `__current` view, which keeps the
   column types it was created with. `show create table` includes that column
   list, so rebuild the view from its query alone:

   ```sql
   select as_select from system.tables
   where database = 'default' and name = 'public_orders__current';
   -- Run the returned query as:
   create or replace view default.public_orders__current as <as_select>;
   ```
4. Restart the pipeline.

## Connection notes

For HTTPS connections, provide an `https://` URL. TLS uses `webpki` root
certificates automatically.

For HTTPS, the standalone replicator requires every resolved address to be
publicly routable. It rejects loopback, private, link-local, and other IANA
special-purpose ranges. Managed configurations also require HTTPS.
Standalone HTTP and the example binary allow local connections.

Set `TESTS_DATABASE_PASSWORD` and `TESTS_CLICKHOUSE_PASSWORD` rather than
passing password flags to keep secrets out of process arguments.

## Metrics

See [Metrics](./METRICS.md).

## Diagnostic logs

The `clickhouse server detected` log records deployment type, version,
replica uptime, and round-trip time. Low uptime can indicate a restart.

Each failed INSERT statement logs `clickhouse insert statement failed` with
its `query_id`. Look that ID up in the server's `system.query_log` to see
whether a timed-out insert committed:

```sql
select event_time, type, written_rows, exception_code
from system.query_log
where query_id = '<query_id>'
order by event_time;
```

`system.query_log` is local to each replica, and on a multi-replica service such
as ClickHouse Cloud the load balancer picks which one answers. No rows from one
replica proves nothing, so read every replica there:
`clusterAllReplicas('default', system.query_log)`.
