# DuckLake Metrics

This directory exposes DuckLake-specific metrics to help tune write-path
behavior and the maintenance settings described in the DuckLake docs.

The metrics fall into four groups:

- write-path metrics: show how the ETL writer is batching, waiting, retrying,
  and flushing inline data.
- external maintenance metrics: operation-trigger counts and duration samples
  for time foreground ingestion was quiesced by the Kubernetes maintenance
  plane.
- table-health samples: gauges recorded by a background sampler every 30 seconds
  from the PostgreSQL DuckLake metadata catalog. They describe the current shape
  of tables known to the current destination instance.
- catalog-backlog gauges: current global snapshot and deletion backlog in the
  attached DuckLake catalog.

Table-health metrics carry a `table` label because they are used to diagnose and
trigger table-specific maintenance behavior. Its value is `schema.table`, or
`namespace.schema.table` for destinations with a table namespace. It is a
readable name, not the table's durable replay key.

## Metric groups

### Connection and blocking metrics

- `etl_ducklake_pool_size`
- `etl_ducklake_blocking_slot_wait_seconds`
- `etl_ducklake_pool_checkout_wait_seconds`
- `etl_ducklake_blocking_operation_duration_seconds`

Use these first to separate storage-shape problems from pure concurrency or pool
pressure. If these are high, maintenance may not be your real bottleneck.

### Batch and retry metrics

- `etl_ducklake_batch_commit_duration_seconds`
- `etl_ducklake_batch_phase_duration_seconds`
- `etl_ducklake_batch_prepared_mutations`
- `etl_ducklake_upsert_rows`
- `etl_ducklake_delete_predicates`
- `etl_ducklake_retries_total`
- `etl_ducklake_failed_batches_total`
- `etl_ducklake_replayed_batches_total`

These explain the pressure your writer is putting on DuckLake:

- larger `upsert_rows` usually means fewer, larger files.
- larger `delete_predicates` usually means more delete pressure and more need
  for `rewrite_data_files`.
- growing retries usually points to transaction conflicts or file-visibility
  issues before it points to bad maintenance thresholds.

The phase histogram shows how committed streaming batches spend their time
across deletes, inserts, updates, watermark writes, and commits. Group by
`phase` and `sub_batch_kind` to compare batch types. Phase times include any
catalog or object-storage waits during those calls.

### Inline flush metrics

- `etl_ducklake_inline_flush_rows`
- `etl_ducklake_inline_flush_duration_seconds`

The destination uses separate DuckLake connection pools for each write phase.
Streaming connections attach with `DATA_INLINING_ROW_LIMIT = 1000000`, while
initial-copy connections attach with a limit of `0` so COPY batches are
materialized as Parquet without changing persistent catalog options. External
maintenance jobs flush streaming inlined data during coordinated pauses. These
metrics tell you whether that strategy is helping.

The `result` label on these metrics uses:

- `flushed` when rows were materialized
- `noop` when no rows needed materialization

How to read them:

- if `inline_flush_rows` is usually `0`, the workload is often bypassing inline
  storage already, so the current inline limit is not doing much.
- if `inline_flush_rows` is usually tiny, you are still materializing small
  files after commit. That points to upstream batch shape or flush cadence, and
  sometimes to an overly large `target_file_size`.
- if `inline_flush_rows` is often meaningfully larger than `upsert_rows`, the
  inlining limit is helping consolidate multiple atomic batches before files are
  materialized.
### External maintenance metrics

- `etl_ducklake_external_maintenance_pause_duration_seconds`
- `etl_ducklake_external_maintenance_pause_active`
- `etl_ducklake_external_maintenance_triggered_total`

`etl_ducklake_external_maintenance_pause_duration_seconds` is emitted by the
replicator when a Kubernetes-driven external maintenance pause ends. It measures
only the time after the destination has drained foreground mutations and reported
`Quiesced`; time spent waiting for external maintenance is intentionally excluded.

It carries these labels:

- `operation`: `flush_inlined_data`, `merge_adjacent_files`,
  `rewrite_data_files`, `expire_snapshots`, `cleanup_old_files`, or `unknown`
- `outcome`: `cleared`, `expired`, `replaced`, or `state_missing`

`etl_ducklake_external_maintenance_pause_active` is a 0/1 gauge emitted by the
replicator while foreground ingestion is blocked or draining for an external
maintenance pause. A value of `1` means ingestion is paused for external
maintenance; `0` means the replicator is not currently paused by external
maintenance. It carries the same `operation` label as
`etl_ducklake_external_maintenance_pause_duration_seconds`.

`etl_ducklake_external_maintenance_triggered_total` counts external maintenance
operation requests emitted by the replicator after it samples DuckLake catalog
state. The watcher reuses an existing pending request when it already covers the
sampled operations, so this counter is not incremented on every poll while a CR
waits for external maintenance.

It carries these labels:

- `operation`: `flush_inlined_data`, `rewrite_data_files`, or
  `expire_snapshots`
- `reason`: `pending_inlined_data_bytes_threshold`,
  `active_data_files_threshold`, `deleted_row_ratio_threshold`, or
  `snapshot_retention_threshold`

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
- `etl_ducklake_table_active_data_file_avg_size_bytes`
- `etl_ducklake_table_small_file_ratio`
- `etl_ducklake_table_active_delete_files`
- `etl_ducklake_table_active_delete_bytes`
- `etl_ducklake_table_deleted_row_ratio`

These are sampled from DuckLake metadata by the periodic background sampler.

How to read them:

- high `active_data_files` with low `active_data_file_avg_size_bytes` means the
  table is fragmented.
- high `small_file_ratio` means many files are below 5 MiB. DuckLake recommends
  files be at least a few MiB, so this is the clearest signal that
  `merge_adjacent_files` or `target_file_size` needs attention.
- high `deleted_row_ratio` means a meaningful portion of active rows are being
  masked by delete files. If this stays elevated, lowering
  `rewrite_delete_threshold` or running `rewrite_data_files` more often is
  usually justified.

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

These are global to the DuckLake catalog.

How to read them:

- `active_data_files_total` is the exact current total active data-file count
  in the catalog. Use it when you need a true total rather than the sampled
  per-table distribution from `etl_ducklake_table_active_data_files`.
- rising `snapshots_total` and `oldest_snapshot_age_seconds` indicate snapshot
  retention is growing. If this is not intentional for time travel or recovery,
  tighten `expire_snapshots` or run it more frequently.
- rising `files_scheduled_for_deletion_*` metrics mean cleanup is falling
  behind. If the oldest scheduled deletion age keeps growing, run cleanup more
  frequently or reduce `delete_older_than` when it is safe.

## Maintenance tuning playbook

### `merge_adjacent_files`

Watch:

- `etl_ducklake_table_active_data_files`
- `etl_ducklake_table_active_data_file_avg_size_bytes`
- `etl_ducklake_table_small_file_ratio`

Interpretation:

- if `small_file_ratio` stays high and average file size stays low, merge more
  aggressively or lower `target_file_size`.
- if average file size is already healthy and `small_file_ratio` is low, a more
  aggressive merge policy will likely buy little.

### `rewrite_data_files`

Watch:

- `etl_ducklake_table_active_delete_files`
- `etl_ducklake_table_active_delete_bytes`
- `etl_ducklake_table_deleted_row_ratio`

Interpretation:

- if `deleted_row_ratio` stays close to zero, the default threshold can stay
  conservative.
- if `deleted_row_ratio` frequently gets large before rewrite happens, lower
  `rewrite_delete_threshold` or run rewrite more frequently.

### `expire_snapshots`

Watch:

- `etl_ducklake_snapshots_total`
- `etl_ducklake_oldest_snapshot_age_seconds`

Interpretation:

- if both metrics grow without a matching retention need, snapshots are
  lingering too long.
- do not lower expiration purely from these metrics. The safe lower bound comes
  from your rollback, recovery, and time-travel requirements.

### `cleanup_of_files`

Watch:

- `etl_ducklake_files_scheduled_for_deletion_total`
- `etl_ducklake_files_scheduled_for_deletion_bytes`
- `etl_ducklake_oldest_scheduled_deletion_age_seconds`

Interpretation:

- if the backlog grows but `expire_snapshots` is healthy, cleanup cadence is too
  low.
- do not lower `delete_older_than` below the maximum expected reader or
  maintenance overlap window.

### `checkpoint`

`CHECKPOINT` bundles multiple maintenance steps. Use the table-health metrics
plus the catalog-backlog gauges to decide whether checkpoint cadence is too low:

- fragmented table metrics suggest merge and rewrite work is pending.
- growing snapshot and deletion backlogs suggest expire and cleanup work is
  pending.

## Practical advice

- Start by fixing pool or retry pressure before tuning maintenance knobs.
- Tune one maintenance setting at a time and watch the corresponding metrics for
  at least one full workload cycle.
- Use these metrics with table-specific logs when you need to identify the worst
  offenders. The metrics are intentionally low-cardinality.
