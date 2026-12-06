---
title: Logical Replication
description: Essential Postgres logical replication concepts for working with Supabase ETL.
icon: BookOpenText
---

Read this first if Postgres logical replication is new to you.

## What is Logical Replication?

Postgres supports two types of replication:

| Type | What it copies | Use case |
|------|----------------|----------|
| **Physical** | Exact byte-for-byte copy of data files | Disaster recovery, read replicas |
| **Logical** | Decoded row changes (INSERT, UPDATE, DELETE) | Data integration, ETL, CDC |

ETL uses logical replication because decoded row changes can be sent to systems
other than Postgres.

## The Write-Ahead Log (WAL)

Before Postgres modifies data on disk, it first writes the change to the **Write-Ahead Log (WAL)**. This guarantees durability: if Postgres crashes, it can replay the WAL to recover.

```mermaid
flowchart LR
    A[Transaction commits] --> B[Written to WAL] --> C[Later flushed to data files]
```

For logical replication, Postgres decodes the WAL back into **logical changes**:

```mermaid
flowchart LR
    A[WAL bytes] --> B["Decoder (pgoutput)"] --> C[INSERT/UPDATE/DELETE events]
```

ETL receives these decoded events and forwards them to downstream consumers.

### WAL Level

Postgres must be configured to record enough information for logical decoding:

```ini
# In postgresql.conf
wal_level = logical
```

With `wal_level = logical`, Postgres records additional metadata needed to reconstruct row changes. Lower levels (`replica`, `minimal`) **do not capture enough detail**.

## Publications

A **publication** defines which tables to replicate. Think of it as a filter that says "replicate changes from these tables."

```sql
-- Replicate specific tables
CREATE PUBLICATION my_publication FOR TABLE users, orders;

-- Replicate all tables (use with caution)
CREATE PUBLICATION my_publication FOR ALL TABLES;
```

When you create an ETL pipeline, you specify which publication to consume.
The publication selects tables and columns for replication. Its operation
settings filter subsequent changes; they do not filter the initial copy of
existing rows.

### What Publications Control

- **Which tables**: Only tables in the publication are replicated
- **Which operations**: Select INSERT, UPDATE, DELETE, and TRUNCATE operations
- **Which columns** (Postgres 15+): Replicate only specific columns
- **Which rows** (Postgres 15+): Filter rows with a WHERE clause

## Replication Slots

A **replication slot** is a bookmark that tracks how far a consumer has read in the WAL.

### Why Slots Exist

Without slots, Postgres would delete old WAL files when it no longer needs them for crash recovery. If ETL disconnects temporarily, it needs those WAL files to catch up when it reconnects.

Replication slots tell Postgres: **"Don't delete WAL files until this consumer has processed them."**

```sql
-- View existing slots
SELECT slot_name, confirmed_flush_lsn, active
FROM pg_replication_slots;
```

### How ETL Uses Slots

ETL creates replication slots automatically:

| Slot | Purpose |
|------|---------|
| `supabase_etl_apply_{pipeline_id}` | Main slot for ongoing replication |
| `supabase_etl_table_sync_{pipeline_id}_{table_id}` | Per-table slots for initial sync |

Both kinds are persistent PostgreSQL slots. Table sync workers drop their
slots after catch-up completes; a failed or interrupted sync can leave a slot
behind. They are not session-scoped `TEMPORARY` slots.

### Slot Risks

Slots prevent WAL cleanup. If ETL stops consuming because of crashes, network issues, or a slow consumer, WAL files accumulate on disk. **This can fill your disk.**

To mitigate this risk:

- Monitor slot lag with `pg_replication_slots`
- Set `max_slot_wal_keep_size` to limit WAL retention
- Alert when slots fall behind

See [Configure Postgres](/guides/configure-postgres/#wal-buildup-and-disk-usage) for details.

## The pgoutput Decoder

When Postgres decodes WAL for logical replication, it uses a **decoder plugin**. ETL uses `pgoutput`, Postgres's built-in decoder.

The decoder transforms WAL into logical messages, which do not necessarily
correspond one-to-one to physical WAL records:

| Message | Origin |
|---------|--------|
| `BEGIN` | Synthesized transaction framing |
| `RELATION`, `TYPE` | Synthesized relation and type catalog metadata |
| `ORIGIN` | Synthesized transaction provenance |
| `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE` | Decoded WAL changes selected for the publication |
| `COMMIT` | Decoded COMMIT WAL record |
| `MESSAGE` | Decoded logical-message WAL record |

Publication row filters can transform an `UPDATE` into an `INSERT` or `DELETE`.
ETL also derives its own `RelationEvent` schema barriers, which need not map
one-to-one to pgoutput `RELATION` messages. See
[Events](/explanation/events/) for event and field semantics.

## Why Two Phases?

ETL replicates data in two phases: **initial sync** and **ongoing
replication**.

### Phase 1: Initial Sync

Logical replication only captures **changes**. It does not know about data that existed before replication started.

So ETL first copies existing rows using Postgres's `COPY` command, then catches
up WAL changes that arrived during the copy:

1. Create a replication slot (captures a consistent snapshot point)
2. Copy existing rows selected by the publication via `write_table_rows()`
3. Catch up later changes via `write_events()` until the table is ready

The slot ensures **no changes are lost** between the snapshot and ongoing
replication.

### Phase 2: Ongoing Replication

After initial sync, ETL begins ongoing replication. It captures subsequent
changes from the WAL and delivers them to the destination:

```mermaid
flowchart LR
    A[Postgres WAL] --> B[Decoder] --> C[ETL] --> D[Destination]
```

Each change is delivered as an `Event` through `write_events()`.

Large tables can spend significant time in initial sync. ETL exposes separate
`write_table_rows()` and `write_events()` methods so destinations can optimize
initial-copy rows and change events independently.

## Replica Identity

**REPLICA IDENTITY** controls what old-row data Postgres includes in `UPDATE`
and `DELETE` events.

```sql
-- See current setting (d=default, f=full, n=nothing, i=index)
SELECT relname, relreplident FROM pg_class WHERE relname = 'your_table';

-- Change setting
ALTER TABLE your_table REPLICA IDENTITY FULL;
```

| Setting | What consumers get |
|---------|--------------------|
| `DEFAULT` with a primary key | Key columns on deletes; key columns on updates only when Postgres needs them |
| `FULL` | Full old row on every published update and delete |
| `USING INDEX` | Index columns instead of the primary key, with the same update caveat as `DEFAULT` |
| `NOTHING`, or `DEFAULT` without a primary key | Source `UPDATE`/`DELETE` is rejected when those operations are published |

Set `REPLICA IDENTITY FULL` when destinations need complete old rows, before/after
comparison, or reliable reconstruction of unchanged TOAST columns. See
[Events](/explanation/events/#old-row-mapping) for the exact pgoutput mapping
and partial-update behavior.

### Keyless partitioned roots published via the root

Postgres enforces the **leaf** partition's replica identity, never the root's.
A publication created with `publish_via_partition_root = true` exposes only the
root, so ETL reads the root's identity even though the leaves are what Postgres
checks.

If the root has no identity but a leaf has one, Postgres accepts an `UPDATE` or
`DELETE` because the leaf can identify the row, and emits it against the root.
ETL has no columns to map that old-row image onto. ETL detects this during table
sync and rejects the table with a `SourceReplicaIdentityError`. The table shows
`Errored` with a manual retry policy, it never reaches `Ready`, and the other
tables keep replicating.

A keyless root whose leaves also have no identity is not rejected, and neither
is a publication that only publishes inserts, because neither can produce an
old-row image.

To fix a rejected table, give the root a primary key, or set `REPLICA IDENTITY
FULL` on the root and on every leaf, or publish the partitions directly with
`publish_via_partition_root = false`. Then resynchronize the table.

A rejection during the resynchronization of a table that was copied before
leaves its destination table empty, because ETL drops it before the check. The
table sync replication slot also stays and keeps retaining WAL until the table is
resynchronized or removed from the publication.

ETL cannot detect a leaf identity change or a newly attached leaf after the table
is `Ready`. The next update or delete then stops the apply worker with a
`SourceReplicaIdentityError`. Fix the source identity and resynchronize the table.

## LSN (Log Sequence Number)

Every position in the WAL has a unique **LSN** - a monotonically increasing pointer.

```text
Format: 0/16B3748 (segment/offset)
```

### LSNs in Events

Sequenced ETL events include a commit LSN and transaction-local ordinal:

| Field | Meaning |
|-------|---------|
| `commit_lsn` | Start of the transaction's COMMIT WAL record |
| `tx_ordinal` | Zero-based event order within the transaction |

Multiple events in the same transaction share the same `commit_lsn`; their
`tx_ordinal` values distinguish their order. Relation events are connection-local
metadata and do not have an event position.

## Persisted State

A durable store persists the state needed to resume safely after a restart:

| State | Purpose |
|-------|---------|
| Table state | Track each table from initial sync through ongoing replication |
| Persisted replication checkpoint | Resume workers from a safe replay frontier |
| Table schemas | Decode events against the correct versioned schema |
| Destination table metadata | Track destination table IDs, applied schema snapshots, and replication masks |

The built-in `PostgresStore` persists to your Postgres database and runs its
state-store migrations when it is created. If the pipeline reads from a
read-only replica, configure `store_pg_connection` to point at a writable
Postgres endpoint for this state. `MemoryStore` is for testing only - state is
lost on restart. By default, `Pipeline::start()` runs the ETL source migrations
that install schema helpers and the DDL event trigger. For a read-only source
replica or `run_source_migrations: false`, apply them on the primary beforehand. See
[Architecture](/explanation/architecture/) for the worker lifecycle and
[Configure Postgres](/guides/configure-postgres/) for production settings.
