---
title: Extension Points
description: Traits you implement to customize Supabase ETL behavior.
icon: Puzzle
---

Implement [`Destination`](#destination) to receive rows and changes. Use a
[built-in store](#combining-traits) unless you need to manage replication
state yourself. The [Custom Implementations guide](/guides/custom-implementations/)
includes a complete example of both.

For the exact signatures at your checkout, run
`cargo doc --locked -p etl --no-deps --open` and open `etl::destination`
or `etl::store`.

## Destination

Implement `Destination` on a type that satisfies `Clone + Send + Sync + 'static`.
ETL then provides `PipelineDestination` automatically. Clones must share
ordering and durability state because multiple workers can call them concurrently.

### Methods

| Required method | Responsibility |
| --- | --- |
| `name()` | Return a stable identifier for logs and metrics. |
| `drop_table_for_copy()` | Use the previous replicated schema to remove the destination object and its replay markers before a fresh copy. |
| `write_table_rows()` | Write a batch of snapshot rows or confirm that earlier batches are durable. |
| `write_events()` | Apply [events](/explanation/events/) during catch-up and ongoing replication, or confirm durability. |

| Optional method | When to override it |
| --- | --- |
| `unpublish_policy()` | Return `UnpublishPolicy::RetainMapping` if a future copy needs the old destination mapping and schemas. The default is `UnpublishPolicy::Delete`. Both policies leave destination rows intact on removal. |
| `detached_table_for_copy()` | Identify a unique retained mapping for a recreated table at the same name. The default returns `None`. ETL checks that the old Postgres OID is gone before dropping the old copy. |
| `update_row_requirement()` | Return `RequiresFullRows` if you cannot apply partial updates. ETL uses this to warn about incompatible replica identity. The default accepts partial rows. |
| `startup()` | Recover pending operations or rebuild local state after ETL loads the cache and removes state for tables outside the publication. |
| `abort_table_copy()` | Release volatile staging for an abandoned copy. Preserve committed rows and replay markers until `drop_table_for_copy()`. |
| `shutdown()` | Stop producers, cancel abandoned writes, and join destination tasks after workers stop. |

### Implementation Notes

Each write or drop has two results. Return an immediate error if dispatch
fails. After taking ownership, return `Ok(())` and complete the supplied result
handle exactly once, even on failure. Dropping it reports a destination error.
A successful dispatch alone never advances a checkpoint.

| Write status | Meaning |
| --- | --- |
| `Accepted` | The destination owns the batch. Bound the outstanding work and delay acceptance when at capacity. |
| `Durable` | ETL can advance progress for the covered work. For a stream, this includes all earlier accepted writes in the same ordered stream. |

### Initial copy

Copy workers can write in parallel and perform I/O inline. Each worker waits
for the method and its result before requesting another batch. Nonempty
batches carry a `TableCopyBatchId`. Retries reuse it. Its sequence is unique
within the snapshot attempt and does not imply source order. Use the full
ID for deduplication.

An empty batch with no ID can represent an empty table. If any worker
reported `Accepted`, ETL also sends an empty batch after all copy workers
finish. Return `Durable` only once the entire attempt is durable.

Cancellation can interrupt any call or result wait, including that final
batch. A new copy uses a new snapshot and attempt ID. Keep guards for
offloaded writes until they finish. Before reporting a successful
`drop_table_for_copy()`, ensure earlier writes cannot change the replacement
table. ETL clears copy metadata only after this idempotent drop succeeds.

### Streaming writes

Dispatch slow `write_events()` work to an owned queue or task and return
promptly. Inline I/O stalls the apply loop. The loop can read WAL while
waiting for a result, but it waits for that result before the next dispatch.

- `MayDefer` allows `Accepted` or `Durable`. `RequireDurable` requires
  cumulative durability, even for an empty batch. Only `RequireDurable` can
  arrive without events. A destination can flush a wider scope if necessary.
- Preserve per-table order and tolerate replay. During catch-up, transaction
  markers can repeat across workers. A single batch can cover multiple tables
  and schema changes. Process [relation events](/explanation/events/#relation)
  in order and skip transitions for identical snapshots and replication masks.

### Failure and shutdown

Classify errors at the point of failure. ETL retries `Retryability::Retryable`
errors up to the configured limit. `ErrorKind` sets the default, and
`EtlError::with_retryability()` can refine it. An aggregate is retryable only
if every member is retryable. Preserve that classification when adding context.

Use `etl::task::TaskRegistry` to register, reap, and drain background tasks.
Keep the registry out of its own tasks to avoid ownership cycles. The
[shutdown deadline](/guides/standalone-replicator/#shutdown) bounds worker
draining. The destination must bound its own cleanup. Worker failures can
skip `shutdown()`, so arrange cancellation on drop or explicit owner cleanup.
After failed or cancelled startup, `Pipeline::shutdown_and_wait()` still calls
the destination hook.

On restart, recover pending `Creating` or recoverable `Applying` operations.
Trust `Applied` metadata. See [destination ownership](/reference/destinations/#destination-ownership)
for the limits of automatic recovery.

## CachedStore

ETL calls `load_cache()` before destination startup and worker reads.
Serialize loads with mutations. Publish a consistent snapshot of all
domains together. After a failed or cancelled load, recover or return an
error. In-memory implementations can return immediately.

### PostgreSQL ownership and concurrency

Use **one `PostgresStore` and its clones per pipeline**. They share a mutex
and cache. Independent owners and external writes can leave caches stale.
Healthy getters read memory, including on a miss. Separate calls can observe
different snapshots.

### Cancellation and recovery

A database commit can succeed after its caller disconnects. `PostgresStore`
marks the cache unusable before a write and updates it only after commit.
After an uncertain outcome, the next access reloads all domains under the
same transaction advisory lock as writers. Failed reloads leave the cache
unavailable.

### Isolation level

Reloads use `READ COMMITTED`. Acquiring the lock and reading the data in
separate statements makes commits completed during the wait visible. The
lock excludes other store mutations until the reload transaction ends.

## SchemaStore

Keep schemas ordered by `SnapshotId` (commit LSN, then message LSN).
Compare the type directly. Its decimal display string sorts incorrectly.
A lookup returns the latest version at or before the requested snapshot.
Pruning retains that boundary version and all newer versions for each table.

## StateStore

### Table State Methods

Persist a batch of table state changes atomically before updating the cache.
A reset or timed retry writes `Init` to start a fresh copy. `PostgresStore`
retains previous states in its history.

### Replication Checkpoint Methods

Persist `Commit.end_lsn` only after the destination confirms durability.
Upserts must return the actual stored LSN, which can exceed the requested
value. Never move a checkpoint backwards. Clear it when replacing the slot.

| Apply slot | Where to resume |
| --- | --- |
| Existing and valid | The greater of `confirmed_flush_lsn` and the stored checkpoint, or `confirmed_flush_lsn` alone if no checkpoint exists. |
| New | The slot's `consistent_point`. |

When idle, feedback can acknowledge received WAL beyond the last stored
commit. A transaction whose commit record **starts at** `start_lsn` can
still replay, even if its first row appears earlier in WAL.

For steady replication, decode with schemas committed strictly before
`start_lsn`. Use `SnapshotId::before_lsn` for that bound and
`SnapshotId::at_lsn` for inclusive lookups. A table joining from initial
sync uses its `SyncDone` boundary and saved decoder instead.

### Destination Metadata Methods

Store the destination identity, schema snapshots, and replication masks by
source table ID. Preserve the difference between `Creating`, `Applying`,
and `Applied` across restarts. See [destination ownership](/reference/destinations/#destination-ownership)
for recovery rules.

### Table States

Persist all [table states](/explanation/architecture/#table-states) except
`SyncWait` and `Catchup`. Save the handoff LSN and decoder together in
`SyncDone` so the apply worker can recover both after a restart.

## TableStateLifecycleStore

Coordinates ETL table-state lifecycle operations across state, schema,
destination metadata, persisted checkpoints, and any store caches.

| Method | Purpose |
|--------|---------|
| `apply_table_state_operation()` | Custom stores implement `PrepareForCopy`, `ResetForResync`, `Detach`, and `Delete` here |
| `prepare_table_state_for_copy()` | Deletes destination metadata, schema versions, and the table-sync checkpoint while preserving the table state. This is called only after the destination object was dropped for a fresh copy |
| `reset_table_states_for_resync()` | Resets all current table states to `Init` and deletes the apply-worker checkpoint while preserving destination metadata, schema versions, and table-sync checkpoints |
| `delete_table_state()` | Deletes all stored ETL-owned state for a table removed from the publication. Does not modify destination tables |

When a table leaves the publication, ETL uses `Detach` if the destination
requests `RetainMapping` and a mapping exists. Remove the table's replication
state, history, and table-sync checkpoint. Keep the mapping, schema versions,
and shared apply checkpoint. A pipeline reset must leave detached tables
inactive until they rejoin the publication.

## Combining Traits

Implement the four store capabilities on one type. ETL supplies the following
combinations automatically when the type satisfies their bounds.

| Trait | Adds |
| --- | --- |
| `SharedStateStore` | `StateStore` plus `Clone + Send + Sync + 'static` for worker tasks |
| `DestinationStore` | `SchemaStore` on top of `SharedStateStore` |
| `PipelineStore` | `TableStateLifecycleStore` on top of `DestinationStore` |

Use `MemoryStore` for disposable state and `PostgresStore` to resume after
restarts. The latter runs store migrations when constructed. The pipeline
installs [source helpers](/guides/configure-postgres/#replication-user)
separately at startup.

## Thread Safety

Workers call clones concurrently. Share state and synchronize changes
across clones, including during cancellation.
