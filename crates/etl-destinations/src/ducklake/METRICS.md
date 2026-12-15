# DuckLake Metrics

Use write latency and queueing to diagnose slow replication. Use table and
catalog samples to decide which maintenance work would help.

## Metric groups

### Connection and blocking metrics

- `etl_ducklake_pool_size`
- `etl_ducklake_blocking_slot_wait_seconds`
- `etl_ducklake_pool_checkout_wait_seconds`
- `etl_ducklake_blocking_operation_duration_seconds`

Compare time waiting for a blocking slot or a pooled connection with
time spent executing the operation. High wait times can indicate
concurrency limits even when individual operations are fast.

`etl_ducklake_catalog_pooler_fallbacks_total` counts a switch to direct
catalog reads after a pooler read failure, once per destination instance.

### Legacy upgrades

`etl_ducklake_legacy_adoption_attempts_total` counts first binding attempts
for existing synchronized pipelines, including retries. ETL increments
`etl_ducklake_legacy_adoptions_total` only after the catalog commit.
Repeated attempts without a commit warrant checking the startup errors
for slot gaps, pending schema changes or conflicting table ownership.
Restarts with an existing binding increment neither counter.

### Batch and retry metrics

- `etl_ducklake_batch_commit_duration_seconds`
- `etl_ducklake_batch_prepared_mutations`
- `etl_ducklake_upsert_rows`
- `etl_ducklake_delete_predicates`
- `etl_ducklake_retries_total`
- `etl_ducklake_failed_batches_total`
- `etl_ducklake_replayed_batches_total`

Compare commit time with the number of mutations, upserts, and deletes.
If retries rise, check for transaction conflicts and file visibility errors.

### Inline flush metrics

- `etl_ducklake_inline_flush_rows`
- `etl_ducklake_inline_flush_duration_seconds`

Initial copy writes Parquet directly. Streaming can keep rows in the
catalog until maintenance flushes them. The maintenance runner labels each
flush `result="flushed"` or `result="noop"`. Frequent small flushes can
create small files. Compare flushed rows with upserts per batch to see
whether a flush combines several batches.

### External maintenance metrics

- `etl_ducklake_external_maintenance_pause_active` is `1` while foreground
  writes are draining or paused and `0` otherwise.
- `etl_ducklake_external_maintenance_pause_duration_seconds` measures the
  pause after draining completes. The `outcome` is `cleared`, `expired`,
  `replaced`, or `state_missing`.
- `etl_ducklake_external_maintenance_triggered_total` counts new requests.
  Reusing a pending request does not increment the counter. The `reason` is
  `pending_inlined_data_bytes_threshold`, `active_data_files_threshold`,
  `deleted_row_ratio_threshold`, or `snapshot_retention_threshold`.

The pause metrics label each `operation` as `flush_inlined_data`,
`merge_adjacent_files`, `rewrite_data_files`, `expire_snapshots`,
`cleanup_old_files`, or `unknown`. Requests cover flush, rewrite, and expiry.

File rewrites are requested when a table exceeds the configured active data-file
count or more than 95% of its active data-file rows are deleted. The same policy
selects tables in the maintenance runner, so a heavily deleted table with only
one or two files is eligible. The ratio threshold matches DuckLake's default
`rewrite_delete_threshold`. The reason label records the first table that
triggers the request; file-count pressure takes precedence when that table meets
both conditions. Initial-copy deferral still applies to both triggers.

### Table-health sampling metrics

- `etl_ducklake_table_active_data_files`
- `etl_ducklake_table_active_data_bytes`
- `etl_ducklake_table_active_inlined_data_bytes`
- `etl_ducklake_table_active_data_file_avg_size_bytes`
- `etl_ducklake_table_small_file_ratio`
- `etl_ducklake_table_active_delete_files`
- `etl_ducklake_table_active_delete_bytes`
- `etl_ducklake_table_deleted_row_ratio`

The sampler reads the Postgres catalog. The `table` label is `schema.table`
or `namespace.schema.table`. Check the inlined bytes before estimating
storage from Parquet files alone.

File rewrite and merge requests are deferred while any initial table copy is
active. Initial copies intentionally create Parquet files per batch; waiting
until they finish avoids compaction competing with the writer or repeatedly
rewriting a growing table.

### Catalog backlog gauges

- `etl_ducklake_snapshots_total`
- `etl_ducklake_oldest_snapshot_age_seconds`
- `etl_ducklake_active_data_files_total`
- `etl_ducklake_files_scheduled_for_deletion_total`
- `etl_ducklake_files_scheduled_for_deletion_bytes`
- `etl_ducklake_oldest_scheduled_deletion_age_seconds`

These gauges cover the entire catalog. Use `active_data_files_total` for
the catalog total. Per-table samples only cover tables known to this writer.

## Maintenance tuning playbook

| Symptom | Action |
| --- | --- |
| Many files below 5 MiB and low average size | Review `merge_adjacent_files` and `target_file_size`. |
| Rising delete-file counts and a high deleted-row ratio | Check `rewrite_data_files` and the rewrite threshold. |
| Snapshot count and oldest age keep rising | Review `expire_snapshots` against rollback, recovery, and time-travel requirements. |
| The oldest scheduled deletion keeps getting older | Check cleanup frequency. Keep `delete_older_than` longer than the maximum reader or maintenance overlap. |
