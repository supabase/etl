use std::{
    collections::{BTreeMap, HashSet},
    fmt,
    num::NonZeroI32,
};

use etl_postgres::{below_version, version::POSTGRES_15};
use pg_escape::{quote_identifier, quote_literal};
use tokio::sync::watch;
use tokio_postgres::{CopyOutStream, SimpleQueryMessage, Transaction};
use tracing::warn;

use crate::{
    bail,
    error::{ErrorKind, EtlResult},
    etl_error,
    postgres::{
        client::{
            child::ChildPgReplicationClient,
            query::{PgReplicationQueryTarget, classify_table_copy_error},
            raw::{PgReplicationClient, PgReplicationConnectionConfig},
            types::{CtidPartition, PostgresConnectionUpdate},
            utils::get_row_value,
        },
        codec::{ColumnSchemaMessage, IdentityMessage, build_table_schema},
    },
    schema::{ColumnSchema, SnapshotId, TableId, TableName, TableSchema},
};

/// Enumerates a table's inheritance tree using the transaction's MVCC snapshot.
///
/// `pg_partition_tree` uses current catalog metadata, which can include a
/// partition attached after the copy snapshot. Detach-pending entries visible
/// in the copy snapshot are excluded.
fn table_copy_relations_cte(table_id: TableId) -> String {
    format!(
        "with recursive copy_relations(oid) as (
             select {table_id}::oid
             union
             select i.inhrelid
             from pg_catalog.pg_inherits i
             join copy_relations r on r.oid = i.inhparent
             where not i.inhdetachpending
         )"
    )
}

/// Keeps the leaf names whose identity snapshot can identify an old row.
///
/// Rows arrive in leaf oid order and the result preserves that order.
fn leaf_names_with_identity(rows: Vec<(TableName, IdentityMessage)>) -> Vec<TableName> {
    rows.into_iter()
        .filter(|(_, identity)| identity.has_row_identity())
        .map(|(table_name, _)| table_name)
        .collect()
}

/// Builds a `COPY ... TO STDOUT` query for a physical table's ctid range.
///
/// The query excludes inherited descendants because each ctid range belongs to
/// one physical table. It also applies an optional publication row filter.
fn build_ctid_copy_query(
    table_name: &TableName,
    column_list: &str,
    row_filter: Option<&str>,
    partition: &CtidPartition,
) -> String {
    let quoted_table_name = table_name.as_quoted_identifier();
    let ctid_predicate = match partition {
        CtidPartition::OpenStart { end_tid } => {
            format!("ctid < {}::tid", quote_literal(end_tid))
        }
        CtidPartition::Closed { start_tid, end_tid } => {
            format!(
                "ctid >= {}::tid and ctid < {}::tid",
                quote_literal(start_tid),
                quote_literal(end_tid),
            )
        }
        CtidPartition::OpenEnd { start_tid } => {
            format!("ctid >= {}::tid", quote_literal(start_tid))
        }
    };

    if let Some(row_filter) = row_filter {
        format!(
            "copy (select {column_list} from only {quoted_table_name} where {ctid_predicate} and \
             ({row_filter})) to stdout with (format text);",
        )
    } else {
        format!(
            "copy (select {column_list} from only {quoted_table_name} where {ctid_predicate}) to \
             stdout with (format text);",
        )
    }
}

/// Returns the half-open heap block range assigned to one ctid partition.
fn ctid_partition_block_range(
    partition_index: u64,
    table_blocks: u64,
    effective_partitions: u64,
) -> (u64, u64) {
    let start_block = partition_index * table_blocks / effective_partitions;
    let end_block_exclusive = (partition_index + 1) * table_blocks / effective_partitions;

    (start_block, end_block_exclusive)
}

/// Builds ctid partition plans from a known physical table block count.
fn plan_ctid_partitions_for_table_blocks(
    table_blocks: u64,
    num_partitions: u16,
) -> EtlResult<Vec<PlannedCtidPartition>> {
    if num_partitions == 0 {
        return Err(etl_error!(
            ErrorKind::ConfigError,
            "Number of ctid partitions must be greater than zero"
        ));
    }

    if table_blocks == 0 {
        return Ok(vec![]);
    }

    let requested_partitions = u64::from(num_partitions);
    let effective_partitions = requested_partitions.min(table_blocks);

    let mut partitions = Vec::with_capacity(usize::from(num_partitions));
    for i in 0..effective_partitions {
        // Proportional block boundaries cover [0, table_blocks) exactly and
        // avoid producing empty trailing ranges when table_blocks is not
        // divisible by the number of partitions.
        let (start_block, end_block_exclusive) =
            ctid_partition_block_range(i, table_blocks, effective_partitions);
        let planned_blocks = end_block_exclusive - start_block;

        let ctid_partition = if effective_partitions == 1 {
            CtidPartition::OpenEnd { start_tid: "(0,1)".to_owned() }
        } else if i == 0 {
            CtidPartition::OpenStart { end_tid: format!("({end_block_exclusive},1)") }
        } else if i == effective_partitions - 1 {
            CtidPartition::OpenEnd { start_tid: format!("({start_block},1)") }
        } else {
            CtidPartition::Closed {
                start_tid: format!("({start_block},1)"),
                end_tid: format!("({end_block_exclusive},1)"),
            }
        };

        partitions.push(PlannedCtidPartition { ctid_partition, planned_blocks });
    }

    Ok(partitions)
}

/// Planning statistics used to split table copy work.
///
/// These values are cheap physical/catalog estimates observed at planning time,
/// not MVCC snapshot-visible row counts. They are used only to size CTID work
/// ranges; the actual copied rows are selected later by COPY queries that run
/// inside the exported snapshot. CTID planning therefore keeps the first and
/// last ranges open-ended so a stale physical-size estimate cannot exclude
/// visible tuples at the relation edges.
#[derive(Debug)]
pub struct TableCopyPlanningEstimate {
    /// Current physical relation size in Postgres blocks.
    ///
    /// This comes from `pg_relation_size`, so it reflects relation storage at
    /// planning time rather than MVCC-visible tuples.
    table_blocks: u64,
    /// Estimated row count from Postgres statistics.
    ///
    /// This comes from `pg_class.reltuples`, so it can be stale and is used
    /// only as a planning weight when all copied physical tables have a
    /// positive estimate.
    estimated_rows: u64,
}

impl TableCopyPlanningEstimate {
    /// Creates planning statistics from Postgres relation metadata.
    fn new(table_blocks: u64, estimated_rows: u64) -> Self {
        Self { table_blocks, estimated_rows }
    }

    /// Returns the current physical relation size in Postgres blocks.
    pub(crate) fn table_blocks(&self) -> u64 {
        self.table_blocks
    }

    /// Returns the estimated row count from Postgres statistics.
    pub(crate) fn estimated_rows(&self) -> u64 {
        self.estimated_rows
    }

    /// Returns true if the table has no heap blocks to copy.
    pub(crate) fn is_empty(&self) -> bool {
        self.table_blocks == 0
    }

    /// Returns the weight to use when allocating copy partitions.
    pub(crate) fn partition_weight(&self, use_estimated_rows: bool) -> u64 {
        if use_estimated_rows { self.estimated_rows } else { self.table_blocks }
    }

    /// Computes balanced ctid partition ranges for this estimate.
    ///
    /// The first and last planned ranges are open-ended because
    /// [`TableCopyPlanningEstimate::table_blocks`] is a physical estimate, not
    /// an MVCC snapshot boundary.
    pub fn plan_ctid_partitions(
        &self,
        num_partitions: u16,
    ) -> EtlResult<Vec<PlannedCtidPartition>> {
        plan_ctid_partitions_for_table_blocks(self.table_blocks, num_partitions)
    }
}

/// One planned ctid partition and the heap blocks assigned to it.
#[derive(Debug)]
pub struct PlannedCtidPartition {
    /// The physical ctid range to query.
    ctid_partition: CtidPartition,
    /// Number of estimated heap blocks assigned to this partition.
    planned_blocks: u64,
}

impl PlannedCtidPartition {
    /// Returns the partition range and assigned heap blocks.
    pub fn into_parts(self) -> (CtidPartition, u64) {
        (self.ctid_partition, self.planned_blocks)
    }
}

/// Common state for an open replication transaction.
///
/// This stays private so parent and child transaction wrappers can expose
/// different capabilities while reusing the same transaction plumbing.
struct PgReplicationTransactionCore<'a> {
    /// The underlying PostgreSQL transaction.
    transaction: Transaction<'a>,
    /// The server version observed on the owning connection.
    server_version: Option<NonZeroI32>,
    /// Updates emitted by the owning connection task.
    connection_updates_rx: watch::Receiver<PostgresConnectionUpdate>,
}

impl<'a> PgReplicationTransactionCore<'a> {
    /// Wraps a transaction and its connection metadata.
    fn new(
        transaction: Transaction<'a>,
        server_version: Option<NonZeroI32>,
        connection_updates_rx: watch::Receiver<PostgresConnectionUpdate>,
    ) -> Self {
        Self { transaction, server_version, connection_updates_rx }
    }

    /// Returns this transaction as a query target.
    fn target(&self) -> PgReplicationQueryTarget<'_, 'a> {
        PgReplicationQueryTarget::new(&self.transaction)
    }

    /// Retrieves the schema and identity information for the supplied table.
    async fn get_table_schema_with_identity(
        &self,
        table_id: TableId,
    ) -> EtlResult<(TableSchema, IdentityMessage)> {
        let (table_name, columns, identity) = self.get_table_schema_snapshot(table_id).await?;
        let table_schema = build_table_schema(
            table_id,
            table_name,
            columns,
            identity.primary_key_attnums.clone(),
            identity.primary_key_condeferrable,
            SnapshotId::initial(),
        );

        Ok((table_schema, identity))
    }

    /// Retrieves the names of columns being replicated for a table in a
    /// publication.
    async fn get_replicated_column_names(
        &self,
        table_id: TableId,
        table_schema: &TableSchema,
        publication_name: &str,
    ) -> EtlResult<HashSet<String>> {
        // Copy and DDL capture use the same MVCC catalog rules. The copy's
        // imported snapshot and retained relation lock preserve its boundary.
        let column_query = format!(
            "select p.column_attnums is null as all_columns, published.attnum from \
             etl.describe_table_publication_columns({table_id}, {}) p left join lateral \
             pg_catalog.unnest(p.column_attnums) as published(attnum) on true",
            quote_literal(publication_name),
        );

        let rows = self.transaction.simple_query(&column_query).await?;
        let mut column_attnums = HashSet::<i32>::new();
        let mut table_in_publication = false;
        let mut all_columns = false;

        for row in rows {
            if let SimpleQueryMessage::Row(row) = row {
                table_in_publication = true;
                all_columns |= row.try_get::<&str>("all_columns")? == Some("t");

                if row.try_get::<&str>("attnum")?.is_some() {
                    column_attnums.insert(get_row_value(&row, "attnum", "publication columns")?);
                }
            }
        }

        if !table_in_publication {
            bail!(
                ErrorKind::ConfigError,
                "Table not in publication",
                format!(
                    "Table '{}' is not included in publication '{}'. The table must be added to \
                     the publication to receive events.",
                    table_schema.name, publication_name
                )
            );
        }

        // Resolve names against the same immutable schema used by copy,
        // including attnum gaps and excluded generated columns.
        Ok(table_schema
            .column_schemas
            .iter()
            .filter(|column| all_columns || column_attnums.contains(&column.ordinal_position))
            .map(|column| column.name.clone())
            .collect())
    }

    /// Exports the current transaction snapshot.
    async fn export_snapshot(&self) -> EtlResult<String> {
        let results = self.transaction.simple_query("select pg_export_snapshot();").await?;

        for msg in results {
            if let SimpleQueryMessage::Row(row) = msg {
                let snapshot_id = row
                    .try_get(0)?
                    .ok_or_else(|| {
                        etl_error!(
                            ErrorKind::InvalidState,
                            "PostgreSQL pg_export_snapshot returned NULL"
                        )
                    })?
                    .to_owned();
                return Ok(snapshot_id);
            }
        }

        Err(etl_error!(ErrorKind::InvalidState, "PostgreSQL pg_export_snapshot returned no rows"))
    }

    /// Returns quick planner statistics for the requested physical tables in
    /// one query. Empty input requires no database work.
    async fn get_table_copy_planning_estimates(
        &self,
        table_ids: &[TableId],
    ) -> EtlResult<BTreeMap<TableId, TableCopyPlanningEstimate>> {
        if table_ids.is_empty() {
            return Ok(BTreeMap::new());
        }

        // Relation sizes reflect planning time rather than the MVCC snapshot.
        // Planner row estimates keep this cheap without scanning source rows.
        let table_ids_sql = table_ids.iter().map(ToString::to_string).collect::<Vec<_>>().join(",");
        let estimate_query = format!(
            "select c.oid as table_id,
             pg_catalog.pg_relation_size(c.oid)::bigint / \
             pg_catalog.current_setting('block_size')::bigint as table_blocks,
             greatest(c.reltuples, 0)::bigint as estimated_rows
             from pg_catalog.pg_class c
             where c.oid = any(array[{table_ids_sql}]::oid[]);"
        );

        let mut estimates = BTreeMap::new();
        for message in self.transaction.simple_query(&estimate_query).await? {
            if let SimpleQueryMessage::Row(row) = message {
                let table_id = get_row_value(&row, "table_id", "pg_class")?;
                let table_blocks = get_row_value(&row, "table_blocks", "pg_class")?;
                let estimated_rows = get_row_value(&row, "estimated_rows", "pg_class")?;
                estimates
                    .insert(table_id, TableCopyPlanningEstimate::new(table_blocks, estimated_rows));
            }
        }

        if table_ids.iter().any(|table_id| !estimates.contains_key(table_id)) {
            return Err(etl_error!(
                ErrorKind::SourceSchemaError,
                "Could not retrieve table copy planning estimates",
                "One or more source tables were not found"
            ));
        }

        Ok(estimates)
    }

    /// Checks whether the given table is a partitioned parent (`relkind =
    /// 'p'`).
    async fn is_partitioned_table(&self, table_id: TableId) -> EtlResult<bool> {
        self.target().has_partitioned_tables(&[table_id]).await
    }

    /// Returns heap leaf partitions, rejecting sources that CTID copying cannot
    /// read.
    async fn get_leaf_partitions(&self, table_id: TableId) -> EtlResult<Vec<TableId>> {
        let query = format!(
            "{}
             select c.oid, c.relkind
             from copy_relations r
             join pg_catalog.pg_class c on c.oid = r.oid
             where c.relkind != 'p' and c.oid != {table_id}
             order by c.oid",
            table_copy_relations_cte(table_id),
        );

        let mut leaves = Vec::new();
        for msg in self.transaction.simple_query(&query).await? {
            if let SimpleQueryMessage::Row(row) = msg {
                let leaf_id = get_row_value::<TableId>(&row, "oid", "pg_class")?;
                // Foreign partitions have no local heap to scan. Skipping one
                // would make an incomplete root copy appear successful.
                if row.try_get("relkind")? != Some("r") {
                    bail!(
                        ErrorKind::SourceSchemaError,
                        "Unsupported partition in table copy",
                        format!("Table {table_id} contains non-heap partition {leaf_id}")
                    );
                }
                leaves.push(leaf_id);
            }
        }

        Ok(leaves)
    }

    /// Returns whether the publication publishes updates or deletes.
    ///
    /// Insert-only publications never use identity data, so a missing
    /// replica identity cannot affect them. An unknown publication returns
    /// `false`.
    async fn publication_publishes_row_changes(&self, publication_name: &str) -> EtlResult<bool> {
        let query = format!(
            "select pubupdate or pubdelete as publishes_row_changes
             from pg_catalog.pg_publication
             where pubname = {}",
            quote_literal(publication_name),
        );

        for msg in self.transaction.simple_query(&query).await? {
            if let SimpleQueryMessage::Row(row) = msg {
                // The simple protocol returns booleans as `t` or `f` text.
                return Ok(row.try_get("publishes_row_changes")? == Some("t"));
            }
        }

        Ok(false)
    }

    /// Returns the names of heap leaf partitions that have a row identity.
    ///
    /// Names are in ascending leaf oid order. Partitioned levels, foreign
    /// tables and detach-pending leaves are ignored, so this never raises the
    /// non-heap error of [`Self::get_leaf_partitions`].
    async fn get_leaf_partitions_with_row_identity(
        &self,
        table_id: TableId,
    ) -> EtlResult<Vec<TableName>> {
        let query = format!(
            "{}
             select
                 n.nspname as schema_name,
                 c.relname as table_name,
                 etl.describe_table_identity(c.oid)::pg_catalog.text as identity
             from copy_relations r
             join pg_catalog.pg_class c on c.oid = r.oid
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace
             where c.relkind = 'r' and c.oid != {table_id}
             order by c.oid",
            table_copy_relations_cte(table_id),
        );

        let mut leaves = Vec::new();
        for msg in self.transaction.simple_query(&query).await? {
            if let SimpleQueryMessage::Row(row) = msg {
                let schema_name = get_row_value::<String>(&row, "schema_name", "pg_namespace")?;
                let table_name = get_row_value::<String>(&row, "table_name", "pg_class")?;
                let identity_json = get_row_value::<String>(&row, "identity", "etl")?;
                let identity: IdentityMessage =
                    serde_json::from_str(&identity_json).map_err(|err| {
                        etl_error!(
                            ErrorKind::DeserializationError,
                            "Invalid table identity snapshot",
                            format!("Failed to parse describe_table_identity payload for leaf partition {schema_name}.{table_name} of table {table_id}"),
                            source: err
                        )
                    })?;

                leaves.push((TableName::new(schema_name, table_name), identity));
            }
        }

        Ok(leaf_names_with_identity(leaves))
    }

    /// Creates a COPY stream for a ctid range from `table_id`.
    ///
    /// `table_id` is the physical table to copy from. `filter_table_id` is the
    /// table used to resolve publication row filters, which can differ when
    /// copying a leaf partition for a partitioned table.
    async fn get_table_copy_stream_with_ctid_partition(
        &self,
        table_id: TableId,
        filter_table_id: TableId,
        column_schemas: &[ColumnSchema],
        publication_name: Option<&str>,
        partition: &CtidPartition,
    ) -> EtlResult<CopyOutStream> {
        let (table_name, row_filter) =
            self.get_table_copy_metadata(table_id, filter_table_id, publication_name).await?;

        let column_list = column_schemas
            .iter()
            .map(|col| quote_identifier(&col.name))
            .collect::<Vec<_>>()
            .join(", ");

        let query =
            build_ctid_copy_query(&table_name, &column_list, row_filter.as_deref(), partition);

        let stream = self.transaction.client().copy_out_simple(&query).await?;

        Ok(stream)
    }

    /// Locks a copy source or filter relation without queuing behind DDL.
    ///
    /// The parent waits for this worker before releasing its own lock. Waiting
    /// behind an exclusive locker here would create an application-level
    /// deadlock that PostgreSQL cannot detect. Locks remain held by the worker
    /// transaction across all of its CTID ranges.
    /// Already-locked relations are reused by the caller, so this check does
    /// not detect DDL queued after the worker acquired its lock.
    ///
    /// Conflicts return [`ErrorKind::SourceTableCopyLockConflict`], requiring
    /// the entire copy attempt to restart.
    async fn lock_copy_relation(&self, table_id: TableId) -> EtlResult<()> {
        let (table_name, _) = self.get_table_copy_metadata(table_id, table_id, None).await?;
        let quoted_name = table_name.as_quoted_identifier();

        // Name resolution uses current catalogs, whereas the name above came
        // from the imported snapshot. Never copy a replacement relation.
        let query = format!(
            "lock table only {quoted_name} in access share mode nowait;
             select {}::regclass::oid = {table_id} as matches",
            quote_literal(&quoted_name),
        );
        for message in
            self.transaction.simple_query(&query).await.map_err(classify_table_copy_error)?
        {
            if let SimpleQueryMessage::Row(row) = message
                && row.try_get("matches")? == Some("t")
            {
                return Ok(());
            }
        }
        bail!(
            ErrorKind::SourceSchemaError,
            "Copy source changed during name resolution",
            format!("Table ID: {table_id}")
        );
    }

    /// Loads the physical table name and publication row filter in one query.
    ///
    /// Read filters directly from MVCC catalogs. Publication-expansion helpers
    /// use current catalog caches and could otherwise change filters between
    /// workers even when they import the same snapshot.
    async fn get_table_copy_metadata(
        &self,
        table_id: TableId,
        filter_table_id: TableId,
        publication_name: Option<&str>,
    ) -> EtlResult<(TableName, Option<String>)> {
        let row_filter = match publication_name {
            Some(publication_name) if !below_version!(self.server_version, POSTGRES_15) => {
                format!(
                    "(select pg_catalog.pg_get_expr(pr.prqual, pr.prrelid)
                      from pg_catalog.pg_publication p
                      join pg_catalog.pg_publication_rel pr on pr.prpubid = p.oid
                      join pg_catalog.pg_class fc on fc.oid = pr.prrelid
                      where p.pubname = {} and pr.prrelid = {filter_table_id}
                        and not p.puballtables
                        and not exists (
                            select 1 from pg_catalog.pg_publication_namespace pn
                            where pn.pnpubid = p.oid and pn.pnnspid = fc.relnamespace
                        ))",
                    quote_literal(publication_name),
                )
            }
            // PostgreSQL 14 has no publication row filters or rowfilter column.
            _ => "null::text".to_owned(),
        };
        let query = format!(
            "select n.nspname as schema_name, c.relname as table_name,
                    {row_filter} as row_filter
             from pg_catalog.pg_class c
             join pg_catalog.pg_namespace n on c.relnamespace = n.oid
             where c.oid = {table_id}",
        );

        for message in self.transaction.simple_query(&query).await? {
            if let SimpleQueryMessage::Row(row) = message {
                let schema_name = get_row_value::<String>(&row, "schema_name", "pg_namespace")?;
                let table_name = get_row_value::<String>(&row, "table_name", "pg_class")?;
                let row_filter = row.try_get("row_filter")?.map(str::to_owned);

                return Ok((TableName { schema: schema_name, name: table_name }, row_filter));
            }
        }

        bail!(
            ErrorKind::SourceSchemaError,
            "Table not found in source database",
            format!("Table with ID {} not found in database", table_id)
        );
    }

    /// Warns when the source table contains generated columns.
    async fn warn_if_generated_columns_exist(&self, table_id: TableId) -> EtlResult<()> {
        let generated_columns_check_query = format!(
            r#"select exists (
                select 1
                from pg_catalog.pg_attribute
                where attrelid = {table_id}
                    and attnum > 0
                    and not attisdropped
                    and attgenerated != ''
            ) as has_generated;"#
        );

        for message in self.transaction.simple_query(&generated_columns_check_query).await? {
            if let SimpleQueryMessage::Row(row) = message {
                let has_generated_columns =
                    get_row_value::<String>(&row, "has_generated", "pg_attribute")? == "t";
                if has_generated_columns {
                    warn!(
                        "table {} contains generated columns that will not be replicated. \
                         generated columns are not supported in postgres logical replication and \
                         will be excluded from the etl schema. these columns will not appear in \
                         the destination.",
                        table_id
                    );
                }

                // Explicity break for clarity; this query returns a single
                // SimpleQueryMessage::Row.
                break;
            }
        }

        Ok(())
    }

    /// Retrieves the raw schema snapshot.
    async fn get_table_schema_snapshot(
        &self,
        table_id: TableId,
    ) -> EtlResult<(TableName, Vec<ColumnSchemaMessage>, IdentityMessage)> {
        self.warn_if_generated_columns_exist(table_id).await?;

        let schema_snapshot_query = format!(
            r#"
            with table_info as (
                select
                    n.nspname as schema_name,
                    c.relname as table_name
                from pg_catalog.pg_class c
                join pg_catalog.pg_namespace n on c.relnamespace = n.oid
                where c.oid = {table_id}
            ),
            schema_snapshot as (
                select coalesce(
                    pg_catalog.jsonb_agg(
                        pg_catalog.jsonb_build_object(
                            'attname', s.attname,
                            'attnum', s.attnum,
                            'atttypid', s.atttypid::pg_catalog.int8,
                            'atttypmod', s.atttypmod,
                            'formatted_type', s.formatted_type,
                            'base_type_oid', s.base_type_oid::pg_catalog.int8,
                            'base_typmod', s.base_typmod,
                            'base_formatted_type', s.base_formatted_type,
                            'attnotnull', s.attnotnull,
                            'default_expression', s.default_expression,
                            'missing_value_expression', s.missing_value_expression
                        )
                        order by s.attnum
                    ),
                    '[]'::pg_catalog.jsonb
                ) as columns
                from etl.describe_table_columns({table_id}) s
            )
            select
                ti.schema_name,
                ti.table_name,
                ss.columns::pg_catalog.text as columns,
                etl.describe_table_identity({table_id})::pg_catalog.text as identity
            from table_info ti
            cross join schema_snapshot ss
            "#,
        );

        for message in self.transaction.simple_query(&schema_snapshot_query).await? {
            if let SimpleQueryMessage::Row(row) = message {
                let schema_name = get_row_value::<String>(&row, "schema_name", "pg_namespace")?;
                let table_name = get_row_value::<String>(&row, "table_name", "pg_class")?;
                let columns_json = get_row_value::<String>(&row, "columns", "etl")?;
                let identity_json = get_row_value::<String>(&row, "identity", "etl")?;
                let columns: Vec<ColumnSchemaMessage> = serde_json::from_str(&columns_json)
                    .map_err(|err| {
                        etl_error!(
                            ErrorKind::DeserializationError,
                            "Invalid table schema snapshot",
                            format!("Failed to parse describe_table_columns payload for table {table_id}"),
                            source: err
                        )
                    })?;
                let identity: IdentityMessage =
                    serde_json::from_str(&identity_json).map_err(|err| {
                        etl_error!(
                            ErrorKind::DeserializationError,
                            "Invalid table identity snapshot",
                            format!("Failed to parse describe_table_identity payload for table {table_id}"),
                            source: err
                        )
                    })?;

                return Ok((TableName::new(schema_name, table_name), columns, identity));
            }
        }

        bail!(
            ErrorKind::SourceSchemaError,
            "Table schema snapshot not found in source database",
            format!("Table with ID {} not found in database", table_id)
        )
    }

    /// Returns a receiver for background connection task updates.
    fn connection_updates_rx(&self) -> watch::Receiver<PostgresConnectionUpdate> {
        self.connection_updates_rx.clone()
    }

    /// Commits the current transaction.
    async fn commit(self) -> EtlResult<()> {
        self.transaction.commit().await?;

        Ok(())
    }
}

impl fmt::Debug for PgReplicationTransactionCore<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PgReplicationTransactionCore")
            .field("server_version", &self.server_version)
            .finish_non_exhaustive()
    }
}

/// A transaction that operates within the context of a replication slot.
///
/// The transaction borrows the client that created the slot. As long as this
/// value is alive, the parent connection cannot be used for other commands.
/// Child connections forked from this transaction rely on snapshots exported by
/// it and must finish their snapshot-dependent work before this transaction is
/// committed.
#[derive(Debug)]
pub struct PgReplicationTransaction<'a> {
    /// Common transaction state and query helpers.
    core: PgReplicationTransactionCore<'a>,
    /// Shared settings used to fork child connections that import this
    /// transaction's snapshot.
    connection_config: PgReplicationConnectionConfig,
}

impl<'a> PgReplicationTransaction<'a> {
    /// Wraps a transaction created from a replication client.
    pub(super) fn new(
        transaction: Transaction<'a>,
        connection_config: PgReplicationConnectionConfig,
        server_version: Option<NonZeroI32>,
        connection_updates_rx: watch::Receiver<PostgresConnectionUpdate>,
    ) -> Self {
        let core =
            PgReplicationTransactionCore::new(transaction, server_version, connection_updates_rx);

        Self { core, connection_config }
    }

    /// Retrieves the schema and identity information for the supplied table.
    pub async fn get_table_schema_with_identity(
        &self,
        table_id: TableId,
    ) -> EtlResult<(TableSchema, IdentityMessage)> {
        self.core.get_table_schema_with_identity(table_id).await
    }

    /// Retrieves the names of columns being replicated for a table in a
    /// publication.
    ///
    /// Returns a [`HashSet`] containing the names of columns from the given
    /// [`TableSchema`] that are included in the specified publication for the
    /// given [`TableId`].
    pub async fn get_replicated_column_names(
        &self,
        table_id: TableId,
        table_schema: &TableSchema,
        publication_name: &str,
    ) -> EtlResult<HashSet<String>> {
        self.core.get_replicated_column_names(table_id, table_schema, publication_name).await
    }

    /// Exports the current transaction snapshot so child connections can share
    /// it.
    ///
    /// Calls `pg_export_snapshot()` within the slot's `REPEATABLE READ`
    /// transaction.
    pub async fn export_snapshot(&self) -> EtlResult<String> {
        self.core.export_snapshot().await
    }

    /// Returns quick planner statistics for the requested physical tables in
    /// one query, keyed by table ID.
    pub async fn get_table_copy_planning_estimates(
        &self,
        table_ids: &[TableId],
    ) -> EtlResult<BTreeMap<TableId, TableCopyPlanningEstimate>> {
        self.core.get_table_copy_planning_estimates(table_ids).await
    }

    /// Checks whether the given table is a partitioned parent (`relkind =
    /// 'p'`).
    pub(crate) async fn is_partitioned_table(&self, table_id: TableId) -> EtlResult<bool> {
        self.core.is_partitioned_table(table_id).await
    }

    /// Returns the OIDs of all leaf partitions for a partitioned table.
    ///
    /// Walks `pg_inherits` recursively and returns heap leaf nodes. Foreign
    /// partitions are rejected because CTID copying requires a local heap.
    /// A table without descendants returns an empty vector.
    pub async fn get_leaf_partitions(&self, table_id: TableId) -> EtlResult<Vec<TableId>> {
        self.core.get_leaf_partitions(table_id).await
    }

    /// Returns whether the publication publishes updates or deletes.
    ///
    /// Insert-only publications never use identity data. An unknown
    /// publication returns `false`.
    pub(crate) async fn publication_publishes_row_changes(
        &self,
        publication_name: &str,
    ) -> EtlResult<bool> {
        self.core.publication_publishes_row_changes(publication_name).await
    }

    /// Returns the names of heap leaf partitions under a table that have a row
    /// identity, in ascending leaf oid order.
    ///
    /// Partitioned levels, foreign tables and detach-pending leaves are
    /// ignored. A table without descendants returns an empty vector.
    pub(crate) async fn get_leaf_partitions_with_row_identity(
        &self,
        table_id: TableId,
    ) -> EtlResult<Vec<TableName>> {
        self.core.get_leaf_partitions_with_row_identity(table_id).await
    }

    /// Creates a new child connection that can import this transaction's
    /// snapshot.
    ///
    /// The returned child is not statically tied to this transaction's lifetime
    /// because child copy work is moved into spawned async tasks. Callers must
    /// keep this parent transaction open until every child transaction that
    /// imports its exported snapshot has finished.
    pub async fn fork_child(&self) -> EtlResult<ChildPgReplicationClient> {
        PgReplicationClient::connect_child_from_config(self.connection_config.clone()).await
    }

    /// Rejects a snapshot containing relations not locked before slot creation.
    ///
    /// The pre-snapshot lock command must protect the original OID and every
    /// descendant visible in the snapshot, including empty tables. A concurrent
    /// attach or name replacement must restart the copy with a fresh snapshot.
    pub(super) async fn validate_table_copy_locks(&self, table_id: TableId) -> EtlResult<()> {
        let query = format!(
            "{}
             select exists (
                 select 1 from copy_relations r
                 where not exists (
                     select 1 from pg_catalog.pg_locks l
                     where l.locktype = 'relation' and l.pid = pg_backend_pid()
                       and l.database = (select oid from pg_catalog.pg_database
                                         where datname = current_database())
                       and l.relation = r.oid and l.mode = 'AccessShareLock' and l.granted
                 )
             ) as missing_lock",
            table_copy_relations_cte(table_id),
        );
        for message in self.core.transaction.simple_query(&query).await? {
            if let SimpleQueryMessage::Row(row) = message
                && row.try_get("missing_lock")? == Some("f")
            {
                return Ok(());
            }
        }

        bail!(
            ErrorKind::SourceTableCopyLockConflict,
            "Source table changed while acquiring copy locks",
            format!("Retry the copy with a fresh snapshot for table {table_id}")
        );
    }

    /// Commits the current transaction.
    pub async fn commit(self) -> EtlResult<()> {
        self.core.commit().await
    }
}

/// A transaction on a child connection pinned to an exported snapshot.
///
/// The transaction borrows the child connection for its full lifetime, ensuring
/// no other commands can be issued on that connection until it is committed or
/// dropped. The parent must remain open for snapshot import and, under the copy
/// protocol, retain its relation locks until all workers finish. Callers
/// enforce that dependency; this type's lifetime does not.
#[derive(Debug)]
pub struct PgChildReplicationTransaction<'a> {
    /// Common transaction state and query helpers.
    core: PgReplicationTransactionCore<'a>,
    /// Copy and filter relations already locked and checked by this worker.
    locked_relations: HashSet<TableId>,
}

impl<'a> PgChildReplicationTransaction<'a> {
    /// Creates a new transaction for an already pinned child connection.
    pub(super) fn new(
        transaction: Transaction<'a>,
        server_version: Option<NonZeroI32>,
        connection_updates_rx: watch::Receiver<PostgresConnectionUpdate>,
    ) -> Self {
        let core =
            PgReplicationTransactionCore::new(transaction, server_version, connection_updates_rx);

        Self { core, locked_relations: HashSet::new() }
    }

    /// Creates a COPY stream for a ctid partition of `table_id`.
    ///
    /// `table_id` is the physical table to copy from. `filter_table_id` is the
    /// table used to resolve publication row filters, which can differ when
    /// copying a leaf partition for a partitioned table.
    pub async fn get_table_copy_stream_with_ctid_partition(
        &mut self,
        table_id: TableId,
        filter_table_id: TableId,
        column_schemas: &[ColumnSchema],
        publication_name: Option<&str>,
        partition: &CtidPartition,
    ) -> EtlResult<CopyOutStream> {
        // The parent already holds these locks from before the snapshot and
        // retains them until all workers finish. This connection needs its own
        // NOWAIT locks to avoid queuing behind DDL waiting on the parent.
        // Include the filter relation because pg_get_expr can open it before
        // COPY opens the physical leaf. Reuse worker locks across CTID ranges.
        for source_id in [filter_table_id, table_id] {
            if !self.locked_relations.contains(&source_id) {
                self.core.lock_copy_relation(source_id).await?;
                self.locked_relations.insert(source_id);
            }
        }
        self.core
            .get_table_copy_stream_with_ctid_partition(
                table_id,
                filter_table_id,
                column_schemas,
                publication_name,
                partition,
            )
            .await
    }

    /// Returns a receiver for background connection task updates.
    pub(crate) fn connection_updates_rx(&self) -> watch::Receiver<PostgresConnectionUpdate> {
        self.core.connection_updates_rx()
    }

    /// Commits the current transaction.
    pub async fn commit(self) -> EtlResult<()> {
        self.core.commit().await
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CtidPartition, TableCopyPlanningEstimate, build_ctid_copy_query,
        ctid_partition_block_range, leaf_names_with_identity,
    };
    use crate::{postgres::codec::IdentityMessage, schema::TableName};

    #[test]
    fn leaf_names_with_identity_keeps_only_leaves_with_identity() {
        let leaf = |name: &str, relreplident: &str, replica_identity_attnums: Vec<i32>| {
            (
                TableName::new("public".to_owned(), name.to_owned()),
                IdentityMessage {
                    primary_key_attnums: vec![],
                    primary_key_condeferrable: false,
                    relreplident: relreplident.to_owned(),
                    replica_identity_attnums,
                },
            )
        };

        let names = leaf_names_with_identity(vec![
            leaf("leaf_full", "f", vec![]),
            leaf("leaf_keyless", "d", vec![]),
            leaf("leaf_pk", "d", vec![1]),
        ]);

        assert_eq!(
            names,
            vec![
                TableName::new("public".to_owned(), "leaf_full".to_owned()),
                TableName::new("public".to_owned(), "leaf_pk".to_owned()),
            ]
        );
    }

    #[test]
    fn build_ctid_copy_query_quotes_mixed_case_table_names() {
        let query = build_ctid_copy_query(
            &TableName::new("public".to_owned(), "User".to_owned()),
            "\"id\", \"email\"",
            None,
            &CtidPartition::OpenEnd { start_tid: "(0,1)".to_owned() },
        );

        assert!(query.contains("from only public.\"User\""));
        assert!(!query.contains("from only public.User"));
    }

    #[test]
    fn build_ctid_copy_query_quotes_mixed_case_table_names_with_row_filter() {
        let query = build_ctid_copy_query(
            &TableName::new("public".to_owned(), "CommentReadStatus".to_owned()),
            "\"id\"",
            Some("\"tenantId\" is not null"),
            &CtidPartition::OpenStart { end_tid: "(10,1)".to_owned() },
        );

        assert!(query.contains("from only public.\"CommentReadStatus\""));
        assert!(query.contains("and (\"tenantId\" is not null)"));
        assert!(!query.contains("from only public.CommentReadStatus"));
    }

    #[test]
    fn ctid_partition_block_ranges_cover_all_blocks_once() {
        let table_blocks = 10;
        let effective_partitions = 6;

        let ranges = (0..effective_partitions)
            .map(|index| ctid_partition_block_range(index, table_blocks, effective_partitions))
            .collect::<Vec<_>>();

        assert_eq!(ranges, vec![(0, 1), (1, 3), (3, 5), (5, 6), (6, 8), (8, 10)]);
        assert_eq!(ranges.first(), Some(&(0, 1)));
        assert_eq!(ranges.last(), Some(&(8, table_blocks)));

        let mut expected_start_block = 0;
        for (start_block, end_block_exclusive) in ranges {
            assert_eq!(start_block, expected_start_block);
            assert!(end_block_exclusive > start_block);
            expected_start_block = end_block_exclusive;
        }

        assert_eq!(expected_start_block, table_blocks);
    }

    #[test]
    fn ctid_partition_block_ranges_are_single_block_when_partition_count_matches_blocks() {
        let table_blocks = 4;
        let effective_partitions = 4;

        let ranges = (0..effective_partitions)
            .map(|index| ctid_partition_block_range(index, table_blocks, effective_partitions))
            .collect::<Vec<_>>();

        assert_eq!(ranges, vec![(0, 1), (1, 2), (2, 3), (3, 4)]);
    }

    #[test]
    fn planned_ctid_partitions_include_assigned_blocks() {
        let estimate = TableCopyPlanningEstimate::new(10, 0);
        let partitions = estimate.plan_ctid_partitions(6).unwrap();
        let planned_blocks =
            partitions.into_iter().map(|partition| partition.into_parts().1).collect::<Vec<_>>();

        assert_eq!(planned_blocks, vec![1, 2, 2, 1, 2, 2]);
        assert_eq!(planned_blocks.iter().sum::<u64>(), 10);
    }

    #[test]
    fn planned_ctid_partitions_are_clamped_to_table_blocks() {
        let estimate = TableCopyPlanningEstimate::new(4, 0);
        let partitions = estimate.plan_ctid_partitions(128).unwrap();
        let planned_blocks =
            partitions.into_iter().map(|partition| partition.into_parts().1).collect::<Vec<_>>();

        assert_eq!(planned_blocks, vec![1, 1, 1, 1]);
    }
}
