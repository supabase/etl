# ClickHouse metrics

Check replication lag and recent writes together. A stalled pipeline can
report zero insert failures simply because it stopped sending data.

## Write path

Group by `replication_path` to distinguish initial copy (`copy`) from
ongoing changes (`cdc`).

| Metric | What to check |
| --- | --- |
| `etl_clickhouse_insert_duration_seconds` | Time from first write to acknowledgment for a successful RowBinary insert. Compare with rows and bytes to distinguish larger batches from slower writes. |
| `etl_clickhouse_insert_rows` | Rows committed per statement. |
| `etl_clickhouse_insert_bytes` | Uncompressed RowBinary bytes per statement. |
| `etl_clickhouse_statements_per_batch` | Values above one indicate splits at `max_bytes_per_insert`. |
| `etl_clickhouse_insert_encoding_errors_total` | Rows rejected before transmission. Check column types, nullability, and row width. |
| `etl_clickhouse_insert_errors_total` | Failed insert requests. For `outcome="timeout"` check deadlines, network latency, and server load. For `failed` inspect the error in the logs. |

## DDL

`etl_clickhouse_ddl_duration_seconds` includes failed attempts.
`etl_clickhouse_ddl_errors_total` counts failures by `outcome` and `kind`.
Use `kind` to identify the operation that failed.

- Tables use `create_table`, `drop_table`, or `truncate_table`.
- Views use `create_view` or `drop_view`.
- Columns use `add_column`, `drop_column`, or `rename_column`.

## Probes

These durations include failures and have no operation labels.

- `etl_clickhouse_connectivity_check_duration_seconds` tracks connectivity,
  database existence, and startup status checks.
- `etl_clickhouse_schema_query_duration_seconds` tracks schema lookups in
  `system.columns` and `system.tables`.
