# Replication migrations

Migrations stay beside the crate that embeds and applies them. This directory has
two independent sets:

| Directory | Owns | Applied by |
| --- | --- | --- |
| [`source/`](source/) | Source schema snapshots, DDL event triggers, and publication-aware schema-change messages. | `Pipeline::start` calls `etl::migrations::run_source_migrations` by default. On a standby, install on the primary first. |
| [`postgres_store/`](postgres_store/) | Durable replication progress, table state, stored schemas, and destination metadata. | `etl::store::PostgresStore::new`. |

Every pipeline needs the source helpers, including pipelines using a custom state
store. Only `PostgresStore` needs the durable-store migrations. Maintenance
coordination has its own [migration set](../../etl-maintenance/migrations/README.md)
owned by `etl-maintenance`.

## Schema capture contract

The `ddl_command_end` trigger emits transactional `supabase_etl_ddl` messages
for supported `ALTER TABLE` and
`ALTER PUBLICATION` commands. Messages roll back with their DDL and are assumed
to come from the trusted ETL source trigger.

The trigger reads catalogs through the DDL transaction's snapshot, which can be
stale under `REPEATABLE READ` or `SERIALIZABLE`. Each column therefore marks
whether this transaction wrote its `pg_attribute` row (`written`) and its
`pg_attrdef` row (`default_written`), and messages list `dropped_attnums`.
A `sql_drop` trigger records defaults the statement removed in the
transaction-local `supabase_etl.removed_defaults` setting, which the message
trigger reports as `removed_default_columns` and clears. ETL applies only
written fields over its stored schema; payloads without markers replace it.

Copy and CDC share three catalog helpers:

- `etl.describe_table_columns` returns non-generated columns in physical
  `attnum` order, including type OIDs, modifiers, defaults, and missing values.
- `etl.describe_table_identity` separates destination primary-key metadata from
  table-local protocol identity. Included index attributes and non-immediate
  indexes are not protocol keys; PostgreSQL's version-specific partition-index
  behavior is preserved.
- `etl.describe_table_publication_columns` resolves effective publication
  membership and column filters, including declarative partition roots.

The trigger captures these fields in one statement through stable helpers.
Publication filters use attribute numbers: `null` means all supported columns,
while an explicit list preserves its policy when columns are added. Dropped
column gaps do not change tuple order. Every snapshot records its historical
filter, which current catalogs or a previous all-one mask cannot recover; ETL
does not consume it yet (see below). Table DDL captures relevant publications together;
publication DDL is scoped to the changed publication.

Table DDL refreshes effective identities in the altered table's subtree, since
recursive commands change partitions and inheritance children without reporting
them. Each table uses its own schema and filters. Ancestors and siblings are
skipped because PostgreSQL rejects column additions, drops, renames, and type
changes on partitions. `publication_table_candidates` bounds publication-wide
capture to members and declarative descendants; unpublished tables do not need
full metadata descriptions. Work still grows with tree size and publication
filters.

The payload omits submitted SQL and unused diagnostic metadata. The column
helper uses `pg_get_expr(adbin, 0)` because defaults contain no column references;
this avoids opening each table and rebuilding table-wide deparse contexts.
Generated expressions are excluded. The legacy `describe_table_schema` helper
remains available for older binaries.

The trigger runs in the session that issued the DDL. `SECURITY DEFINER`
changes privileges but inherits session settings. The column helper pins
date, interval, float, timezone, and bytea settings to match ETL connections
so that defaults and missing values render consistently.

Helpers use qualified catalog references and `search_path = pg_catalog`. They do
not list `pg_temp`, which connection poolers such as Multigres reject.

### Ownership and disabling

The role that runs the source migrations owns the `etl` schema, every helper,
and the event trigger. Run pipelines as that same role: copy, CDC, and the
trigger need no other grants, and PUBLIC execution stays revoked. A separate
pipeline role needs explicit grants, listed in the
[configuration guide](../../../site/content/docs/guides/configure-postgres.mdx).

The trigger function is `SECURITY DEFINER` so DDL issuers need no helper
grants. It also matters with the `supautils` extension, which skips non-superuser
event triggers for superusers: privileged `ALTER PUBLICATION` runs elevated, and
only a definer function is checked against the outer, real user. `supautils`
never captures DDL run directly by superusers or reserved roles, including the
ETL role itself; tables changed that way may need resynchronization.

A capture error raises a warning and lets
the DDL commit without a snapshot. ETL does not learn that a snapshot is
missing until a later relation disagrees with the stored schema: unknown
columns, a different column order, a different type, or, under default replica
identity, a different primary key stop replication before the affected rows are
written, and the table needs resynchronization.
Type changes where the stored type is a string type, which keeps any value's
text, and modifier changes are only reported by
`etl_relation_schema_mismatches_total`. Messages are emitted outside the
exception block, because a subtransaction XID would change their decoded order
relative to DML in the same transaction. To turn capture
off, the owner or a superuser runs:

```sql
alter event trigger supabase_etl_ddl_message_trigger disable;
```

Upgrades replace the trigger function in place, so a disabled trigger stays
disabled. Re-enable it with `enable`, or remove it with `drop event trigger`.
`set supabase_etl.skip_ddl_log = on` skips capture for one session. DDL without
a snapshot can require resynchronizing affected tables.

### Missing values and defaults

`missing_value_expression` preserves a supported fast-add value when it differs
from the current default. For example, `ADD COLUMN score integer DEFAULT 1,
ALTER COLUMN score SET DEFAULT 2` leaves existing source rows at `1` and future
inserts at `2`. An absent hint falls back to the current default, preserving
legacy behavior. Columns without a
stored missing value report no hint: a heap rewrite clears it after storing the
value in every row, so its absence does not prove existing rows are NULL.
Partitioned tables store no rows, so they report no hint and use the current
default.

Conversion is restricted to supported built-in scalar types so generic JSON
conversion cannot invoke custom casts as the trigger owner. Float literals
preserve negative zero. Custom types, arrays, and composites retain the existing
portability fallback; captured metadata cannot recover values already
materialized by rewrites or volatile defaults. Destinations retain their own
backfill policies, described in the
[schema-change documentation](../../../site/content/docs/explanation/schema-changes.mdx).

### Relations and decoding

The payload's `publication_column_attnums` is not consumed yet. Replication and
identity masks still come from PostgreSQL's `RELATION` messages: a DDL snapshot
leaves a pending relation, and the next real relation or row materializes it.
Each real relation is compared with the installed decoder's column order, names,
normalized types, and modifiers; a mismatch is logged and counted in
`etl_relation_schema_mismatches_total`, and one that would misalign values
stops replication. Unknown type OIDs retain the existing
text fallback.

Legacy identity fields are normalized during decoding; the emitted
compatibility field for explicit-index identity remains for older binaries.

### Operating limits

Serialize source schema and publication DDL in short, fresh `READ COMMITTED`
transactions. Stable helpers share the capture statement's snapshot, but
`pg_get_expr` uses internal catalog caches, and an established `REPEATABLE READ`
or `SERIALIZABLE` snapshot can be stale. Transactional WAL orders the payload;
it cannot correct stale capture. Initial-copy locks protect copying, not later
DDL capture. Ordinary DML can continue.

Live publication membership, row-filter, and partition-topology changes require
resynchronization; emitted metadata does not move rows into or out of a
publication. See the documented
[current limitations](https://supabase.github.io/etl/explanation/schema-changes/#current-limitations).
PostgreSQL 15-only catalogs remain in separately planned branches so PostgreSQL
14 never references unavailable catalogs.

## Database history and compatibility

Both sets create objects in `etl` and record applied versions in
`etl._sqlx_migrations`. Each SQLx migrator uses `ignore_missing` so versions belonging
to another set can coexist in the history table. It still checks the checksums of
its own applied migrations. Keep migration version numbers unique across sets that
can share a database.

The directory split describes ownership, not separate database histories. Do not
flatten the directories, reset the history table, renumber applied versions, or
modify existing SQL to reorganize the repository. Add a new migration for a schema
change. Preserve matching `.up.sql`/`.down.sql` pairs and verify rollback compatibility
where a down migration is supported.

## Applying and testing

`cargo --locked x migrate` creates the configured local database if necessary, applies the
Postgres store set, then the source set. `cargo --locked x init` includes this step. The
command reads `POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`,
and `POSTGRES_DB`; see the [development guide](../../../DEVELOPMENT.md).

When source migrations are disabled, apply the latest source set before
starting replication. The [replicator migration command](../../../DEVELOPMENT.md#source-migrations-without-replication)
applies both sets without starting workers. Initial copy requires the column
and publication helpers. The
upgrade grants the new helpers only to the trigger function's owner, which may
differ from the upgrading role, so capture keeps working. A pipeline
role that does not own the helpers needs the grants in the
[configuration guide](../../../site/content/docs/guides/configure-postgres.mdx).

Queued legacy payloads remain readable without reconstructing missing history
from current catalogs. Older binaries ignore the added fields and retain their
relation-driven behavior; external consumers of removed diagnostic fields need
updating. Downgrade binaries before reverting the source migration, because the
new binary requires helpers removed by its down migration.

The store migration adds nullable `etl.table_columns.missing_value_expression`
without backfilling old snapshots. Older binaries tolerate this column, while
new binaries require it; downgrade binaries before reverting the store
migration. Rust callers using `ColumnSchema` struct literals must initialize the
new field; constructors retain the legacy `None` default.

Runtime source setup skips migration execution on physical standbys. Apply the
source migrations on the primary and allow them to replay before starting a
pipeline against a standby.

The integration tests in [`tests/postgres/migrations.rs`](../tests/postgres/migrations.rs) cover
upgrade/rollback compatibility, queued legacy messages, trigger state across
upgrades, and shared history. With the local Postgres services running:

```bash
cargo nextest run --locked -p etl --all-features --test postgres -E 'test(migrations::)'
```

## Pipeline identity backfill

Deploy the dual-writing release to all writers sharing a source database
before deploying the backfill migration. Store initialization applies it to all
four state tables, including historical rows and other pipelines in that database.
It fills only missing string IDs and requires them to match the existing numeric
IDs. Negative stored IDs or conflicting string IDs abort the entire transaction;
existing identities are not replaced.

The migration adds non-null checks and matching string-key indexes while retaining
numeric-key reads and indexes. The transaction locks metadata tables before
updating rows; active pipelines wait for commit before their metadata operations
continue. If that wait exceeds a writer's query timeout, the writer may need to
restart after the migration commits.
Rollback removes the new constraints and indexes but preserves populated strings.

## String-key cutover

After backfill, deploy API readers using `pipeline_id_v2` first. Its reset operation
must still populate the legacy integer for older replicators. Updating the API's
ETL dependency does not run state-store migrations. Keep creating numeric string
IDs until the string-key ETL image is the default for new pipelines.

Then deploy the string-key ETL release across the fleet. It makes the old column
nullable and reads and writes only V2. Once every replicator is upgraded, remove
the API's temporary legacy reset write. Drop the old column in a later release,
after all writers have stopped referencing it.

After V2-only writes begin, an older ETL image needs its legacy keys restored
before it can resume that pipeline. Use the new image for rollout retries.
