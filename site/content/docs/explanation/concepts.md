---
title: Logical Replication
description: Essential Postgres logical replication concepts for working with Supabase ETL.
icon: BookOpenText
---

## What is Logical Replication?

Physical replication copies database files for a Postgres standby. Logical
replication sends row changes, so ETL can write to a different database
or a lakehouse.

## The Write-Ahead Log (WAL)

Postgres records changes in its write-ahead log before writing the affected
data pages to disk. Logical decoding turns those records into messages.

```mermaid
flowchart LR
    A[Postgres WAL] --> B[pgoutput] --> C[ETL] --> D[Destination]
```

### WAL Level

[Set `wal_level = logical`](/guides/configure-postgres/#enable-logical-wal)
so Postgres records enough detail to reconstruct row changes.

## Publications

A **publication** tells Postgres which tables and changes to send. For example,
this publication includes two tables and streams only inserts.

```sql
create publication my_publication for table public.users, public.orders
with (publish = 'insert');
```

ETL copies the existing rows in both tables during initial sync. The operation
list controls which later changes it streams. By default, Postgres publishes
inserts, updates, deletes, and truncates. On PostgreSQL 15 and later, column
lists and row filters can narrow both the copy and the stream.

Choose tables explicitly and [exclude the `etl` schema](/guides/configure-postgres/#protected-schemas)
so the pipeline doesn’t replicate its own progress updates.

## Replication Slots

A replication slot tracks a consumer's progress and retains the WAL it
needs to catch up. ETL creates one slot for ongoing replication and a
temporary or permanent slot for each table being copied.

Slots are permanent by default. A stopped pipeline can still
[fill the source disk](/guides/configure-postgres/#wal-buildup-and-disk-usage).
Use [temporary slots](/guides/configure-postgres/#temporary-slots) only
when a fresh copy on every start is acceptable.

## The pgoutput Decoder

Postgres's built-in `pgoutput` decoder sends transaction boundaries,
relation metadata, and the changes selected by the publication. A row
crossing a filter boundary can turn an update into an insert or delete.
ETL emits its own [schema events](/explanation/events/#relation) before
rows that use the new schema.

## Why Two Phases?

A change stream omits rows that existed before replication started.
For each table, ETL copies a consistent snapshot, then replays changes
committed during the copy. Once caught up, the table joins the main
stream. [Other tables can already be streaming](/explanation/architecture/#how-it-works).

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

### Known limitation: keyless partitioned roots published via the root

With `publish_via_partition_root = true`, Postgres checks replica identity
on the leaf while ETL decodes changes against the root. A keyless root can
stop the pipeline on an update even if every leaf has a key. Give the root
a primary key, publish the leaves directly, or publish only inserts.

## LSN (Log Sequence Number)

A log sequence number (LSN) identifies a byte position in the WAL. Postgres
prints the high and low halves of this 64-bit position in hexadecimal,
separated by a slash, for example `0/16B3748`.

### LSNs in Events

Sequenced events in one transaction share a `commit_lsn`. Their
[`tx_ordinal`](/explanation/events/#understanding-event-positions)
distinguishes them. Relation events have no event position.

## Persisted State

`PostgresStore` saves table states, checkpoints, schema versions, and
destination metadata so a pipeline can resume. It requires a writable
connection, even when [reading from a standby](/guides/configure-postgres/#read-replicas).
`MemoryStore` loses that state when the process exits.
