use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use etl::{
    pipeline::PipelineId,
    schema::{
        ColumnAlterationKind, ColumnPresenceChangeReason, ColumnSchema, ReplicatedTableSchema,
        SchemaOperation, SchemaPlan, TableId,
    },
    store::WorkerType,
};
use metrics::{counter, gauge, histogram};
use parking_lot::Mutex as SyncMutex;
use tokio::{
    sync::{Mutex, OwnedMutexGuard, RwLock},
    time::{Instant, sleep},
};
use tracing::{debug, warn};
use uuid::Uuid;

use crate::snowflake::{
    Config, Error, Result, SNOWFLAKE_COLUMN_NAME_MAPPING, SnowpipeError,
    auth::{AuthManager, HttpExchanger, TokenProvider},
    config::{HTTP_CONNECT_TIMEOUT, HTTP_REQUEST_TIMEOUT},
    identity::{LegacyCompatiblePipelineId, legacy_compatible_pipeline_id},
    metrics::{
        ETL_SNOWFLAKE_STREAMING_DURABILITY_WAIT_FAILURES_TOTAL,
        ETL_SNOWFLAKE_STREAMING_DURABILITY_WAIT_SECONDS, ETL_SNOWFLAKE_STREAMING_PENDING_BYTES,
        ETL_SNOWFLAKE_STREAMING_PENDING_CHANNELS, ETL_SNOWFLAKE_STREAMING_PENDING_ROW_BATCHES,
    },
    private_key::KeyUse,
    schema,
    sql::{quote_identifier, quote_string_literal},
    sql_client::SqlClient,
    streaming::{
        AcceptedRowBatch, ChannelHandle, DEFAULT_COMMIT_POLL_INTERVAL, DEFAULT_COMMIT_WAIT_TIMEOUT,
        OffsetToken, PendingDurabilityTarget, RestStreamClient, RowBatch, StreamClient,
    },
    view::CompanionView,
};

/// Cached, successfully opened channels shared by client clones.
type ChannelMap<C> = Arc<RwLock<HashMap<TableId, Arc<Mutex<ChannelHandle<C>>>>>>;

/// Exclusive ownership of one table's setup or reset.
///
/// The table ID travels with the guard so preparation cannot accidentally use
/// another table's gate. Initial copy retains it through metadata completion.
pub(super) struct TableLifecycleGuard {
    /// Table whose lifecycle is locked.
    table_id: TableId,
    /// Releases the stable per-table gate when the operation finishes.
    _guard: OwnedMutexGuard<()>,
}

/// Process-local state carried between the two phases of a table-copy reset.
///
/// With event admission blocked, [`Client::detach_table_for_copy`] runs inside
/// the reset-preparation timeout: it discards the table's pending streaming
/// catchup target after protecting any apply debt, removes the cached channel,
/// and carries it together with its table name in this value.
///
/// [`Client::drop_detached_table_for_copy`] consumes the value outside that
/// timeout to drop the Snowpipe channel and Snowflake table. This split keeps
/// local draining and lock acquisition bounded without cancelling a remote drop
/// whose outcome would then be unknown. The table lifecycle guard remains held
/// through both phases, preventing setup from publishing a stale channel.
///
/// This value does not block event admission. The caller must retain its
/// [`etl::task::TaskRegistryDrainGuard`] until the remote drop returns.
pub(super) struct DetachedTableForCopy<C> {
    /// Prevents setup from publishing a replacement before remote drop
    /// finishes.
    table: TableLifecycleGuard,
    /// Previously cached channel handle, when one existed in this process.
    channel: Option<Arc<Mutex<ChannelHandle<C>>>>,
    /// Snowflake table name to drop after retiring local state.
    table_name: String,
    /// Whether durable destination metadata establishes ownership.
    owned: bool,
    /// Preserve grants only when the fresh copy will reuse the same raw name.
    preserve_view: bool,
}

/// One table's open channel, looked up once and reused for a run of events.
///
/// The table ID travels with the handle so replay checks cannot pair a channel
/// with another table's pending durability state. A cached channel is replaced
/// only by a copy reset, which first drains the event tasks that hold this.
pub(super) struct TableChannel<C> {
    /// Table that owns the channel.
    table_id: TableId,
    /// Shared channel state, locked per operation.
    channel: Arc<Mutex<ChannelHandle<C>>>,
}

/// Maximum accepted Snowflake row batches per worker before a durability wait.
const STREAMING_PENDING_MAX_ROW_BATCHES: usize = 64;

/// Maximum accepted compressed bytes per worker before a durability wait.
const STREAMING_PENDING_MAX_BYTES: usize = 256 * 1024 * 1024;

/// Namespace for deterministic Snowflake truncate-attempt request IDs.
///
/// The namespace and encoded identity are a durable protocol: changing either
/// would prevent a restarted process from recovering an outcome-unknown SQL
/// request under its original ID.
const TRUNCATE_ATTEMPT_NAMESPACE: Uuid = Uuid::from_u128(0x4b929faf_9687_4544_a34f_f934369a37f7);

/// Version tag for the truncate-attempt identity encoding.
const LEGACY_TRUNCATE_ATTEMPT_IDENTITY_VERSION: &[u8] =
    b"supabase-etl/snowflake/truncate-attempt/v1";

/// Version tag for truncate attempts owned by string pipeline identities.
const TRUNCATE_ATTEMPT_IDENTITY_VERSION: &[u8] = b"supabase-etl/snowflake/truncate-attempt/v2";

/// Stable identity for one physical Snowflake truncate attempt.
#[derive(Clone, Copy)]
struct TruncateAttemptIdentity<'a> {
    /// Pipeline owning this physical truncate attempt.
    pipeline_id: &'a PipelineId,
    /// Source Postgres table identifier.
    table_id: TableId,
    /// Exact Snowflake database identifier used by SQL.
    database: &'a str,
    /// Exact Snowflake schema identifier used by SQL.
    schema: &'a str,
    /// Exact Snowflake table identifier used by SQL.
    table: &'a str,
    /// Source truncate boundary assigned to the channel before SQL.
    truncate_offset: &'a OffsetToken,
    /// Snowflake channel creation timestamp observed before SQL.
    channel_created_on_ms: u64,
    /// Cumulative inserted rows observed before SQL.
    rows_inserted: u64,
}

impl TruncateAttemptIdentity<'_> {
    /// Derives the Snowflake SQL request ID for this physical attempt.
    fn request_id(self) -> Uuid {
        fn append_identity_component(identity: &mut Vec<u8>, component: &[u8]) {
            let component_len = u64::try_from(component.len())
                .expect("identity component length should fit into u64");
            identity.extend_from_slice(&component_len.to_be_bytes());
            identity.extend_from_slice(component);
        }

        let mut identity = Vec::new();
        match legacy_compatible_pipeline_id(self.pipeline_id.as_str()) {
            LegacyCompatiblePipelineId::Integer(id) => {
                append_identity_component(&mut identity, LEGACY_TRUNCATE_ATTEMPT_IDENTITY_VERSION);
                identity.extend_from_slice(&id.to_be_bytes());
            }
            LegacyCompatiblePipelineId::String(id) => {
                append_identity_component(&mut identity, TRUNCATE_ATTEMPT_IDENTITY_VERSION);
                append_identity_component(&mut identity, id.as_bytes());
            }
        }
        identity.extend_from_slice(&self.table_id.into_inner().to_be_bytes());
        append_identity_component(&mut identity, self.database.as_bytes());
        append_identity_component(&mut identity, self.schema.as_bytes());
        append_identity_component(&mut identity, self.table.as_bytes());
        append_identity_component(&mut identity, self.truncate_offset.as_ref().as_bytes());
        identity.extend_from_slice(&self.channel_created_on_ms.to_be_bytes());
        identity.extend_from_slice(&self.rows_inserted.to_be_bytes());

        Uuid::new_v5(&TRUNCATE_ATTEMPT_NAMESPACE, &identity)
    }
}

/// Tracks accepted writes without retaining their payloads. Each worker
/// serializes its flushes and confirms its own writes at these thresholds.
#[derive(Clone, Copy, Debug, Default)]
struct PendingWindow {
    row_batches: usize,
    bytes: usize,
}

impl PendingWindow {
    fn with_batch(self, bytes: usize) -> Result<Self> {
        Ok(Self {
            row_batches: self.row_batches.checked_add(1).ok_or_else(|| {
                Error::Channel("Snowflake pending streaming batch count overflowed.".into())
            })?,
            bytes: self.bytes.checked_add(bytes).ok_or_else(|| {
                Error::Channel("Snowflake pending streaming byte count overflowed.".into())
            })?,
        })
    }

    fn without_target(self, target: &PendingDurabilityTarget) -> Result<Self> {
        Ok(Self {
            row_batches: self.row_batches.checked_sub(target.row_batches).ok_or_else(|| {
                Error::Channel("Snowflake pending streaming batch accounting underflowed.".into())
            })?,
            bytes: self.bytes.checked_sub(target.bytes).ok_or_else(|| {
                Error::Channel("Snowflake pending streaming byte accounting underflowed.".into())
            })?,
        })
    }

    fn limits_reached(self) -> bool {
        self.row_batches >= STREAMING_PENDING_MAX_ROW_BATCHES
            || self.bytes >= STREAMING_PENDING_MAX_BYTES
    }

    fn would_exceed_limits(self, batch_bytes: usize) -> bool {
        self.row_batches > 0
            && (self.limits_reached()
                || self.bytes.saturating_add(batch_bytes) > STREAMING_PENDING_MAX_BYTES)
    }
}

/// A channel can change owner only after its previous target has been
/// confirmed.
#[derive(Debug)]
struct PendingChannel {
    worker: WorkerType,
    target: PendingDurabilityTarget,
}

#[derive(Debug, Default)]
struct PendingDurabilityState {
    targets: HashMap<TableId, PendingChannel>,
    /// Aggregate gauges and barriers for unscoped client calls.
    total: PendingWindow,
    /// Apply spans many tables. Each catchup already has its counts on its
    /// single channel, so only apply needs a separate running sum.
    apply: PendingWindow,
}

impl PendingDurabilityState {
    fn window(&self, worker: Option<WorkerType>) -> PendingWindow {
        match worker {
            None => self.total,
            Some(WorkerType::Apply) => self.apply,
            Some(owner @ WorkerType::TableSync { table_id }) => self
                .targets
                .get(&table_id)
                .filter(|entry| entry.worker == owner)
                .map(|entry| PendingWindow {
                    row_batches: entry.target.row_batches,
                    bytes: entry.target.bytes,
                })
                .unwrap_or_default(),
        }
    }

    /// Records a row batch accepted by Snowflake.
    fn record(
        &mut self,
        worker: WorkerType,
        table_id: TableId,
        batch: AcceptedRowBatch,
    ) -> Result<()> {
        let total = self.total.with_batch(batch.bytes)?;
        let apply = if worker == WorkerType::Apply {
            self.apply.with_batch(batch.bytes)?
        } else {
            self.apply
        };

        match self.targets.get_mut(&table_id) {
            Some(entry) => {
                if entry.worker != worker {
                    return Err(Error::Channel(
                        "Snowflake channel changed owners with pending writes.".into(),
                    ));
                }
                entry.target.record(batch)?;
            }
            None => {
                self.targets.insert(
                    table_id,
                    PendingChannel { worker, target: PendingDurabilityTarget::new(batch) },
                );
            }
        }

        self.total = total;
        self.apply = apply;
        Ok(())
    }

    /// Returns whether one table still has accepted-but-not-durable work.
    fn has_target(&self, table_id: TableId) -> bool {
        self.targets.contains_key(&table_id)
    }

    /// Takes a fixed snapshot for a stream barrier, optionally including the
    /// DDL channel.
    fn targets(
        &self,
        worker: Option<WorkerType>,
        table: Option<TableId>,
    ) -> Vec<(TableId, PendingDurabilityTarget)> {
        self.targets
            .iter()
            .filter(|(id, entry)| {
                worker.is_none_or(|worker| entry.worker == worker) || Some(**id) == table
            })
            .map(|(id, entry)| (*id, entry.target.clone()))
            .collect()
    }

    /// Only confirmation or a copy reset retires a target. A failed
    /// status request leaves it charged to its original owner.
    fn discard(&mut self, table_id: TableId) -> Result<()> {
        let Some(entry) = self.targets.get(&table_id) else {
            return Ok(());
        };

        let total = self.total.without_target(&entry.target)?;
        if entry.worker == WorkerType::Apply {
            self.apply = self.apply.without_target(&entry.target)?;
        }
        self.total = total;
        self.targets.remove(&table_id);
        Ok(())
    }

    /// The caller holds the channel lock while checking and retiring the proven
    /// range.
    fn clear_committed(
        &mut self,
        table_id: TableId,
        confirmed: &PendingDurabilityTarget,
    ) -> Result<()> {
        if self.targets.get(&table_id).is_some_and(|entry| entry.target == *confirmed) {
            self.discard(table_id)?;
        }
        Ok(())
    }

    /// Records pending-window gauges.
    fn observe_metrics(&self) {
        gauge!(ETL_SNOWFLAKE_STREAMING_PENDING_BYTES).set(self.total.bytes as f64);
        gauge!(ETL_SNOWFLAKE_STREAMING_PENDING_ROW_BATCHES).set(self.total.row_batches as f64);
        gauge!(ETL_SNOWFLAKE_STREAMING_PENDING_CHANNELS).set(self.targets.len() as f64);
    }
}

/// Snowflake API client.
///
/// Unifies the SQL REST API (DDL) and the Snowpipe Streaming API (channel
/// lifecycle and row ingestion).
pub struct Client<T, C = RestStreamClient<T>> {
    sql_client: Arc<SqlClient<T>>,
    stream_client: Arc<C>,
    database: String,
    schema: String,
    /// Pipeline owning Snowflake channels, views, and truncate attempts.
    pipeline_id: PipelineId,
    channels: ChannelMap<C>,
    /// Tables whose companion view has been reconciled in this process.
    prepared_views: Arc<RwLock<HashSet<TableId>>>,
    /// Stable lifecycle gates retained across channel removal and recreation.
    table_gates: Arc<Mutex<HashMap<TableId, Arc<Mutex<()>>>>>,
    /// Record the target in the same poll that observes a remote append.
    /// Never hold this mutex across an await.
    pending_durability: Arc<SyncMutex<PendingDurabilityState>>,
    worker: Option<WorkerType>,
}

impl<T: TokenProvider, C: StreamClient> Clone for Client<T, C> {
    fn clone(&self) -> Self {
        Self {
            sql_client: Arc::clone(&self.sql_client),
            stream_client: Arc::clone(&self.stream_client),
            database: self.database.clone(),
            schema: self.schema.clone(),
            pipeline_id: self.pipeline_id.clone(),
            channels: Arc::clone(&self.channels),
            prepared_views: Arc::clone(&self.prepared_views),
            table_gates: Arc::clone(&self.table_gates),
            pending_durability: Arc::clone(&self.pending_durability),
            worker: self.worker,
        }
    }
}

/// Convenience constructor for the default client stack.
impl Client<AuthManager<HttpExchanger>> {
    pub fn new(auth: Arc<AuthManager<HttpExchanger>>, pipeline_id: PipelineId) -> Self {
        let http = reqwest::Client::builder()
            .https_only(true)
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .timeout(HTTP_REQUEST_TIMEOUT)
            .build()
            .expect("failed to build HTTP client");
        let config = auth.config().clone_without_credentials();
        let database = config.database.clone();
        let schema = config.schema.clone();
        let stream_client = Arc::new(RestStreamClient::new(
            config.account_url().to_owned(),
            Arc::clone(&auth),
            http.clone(),
        ));
        let sql_client = SqlClient::new(config, auth, http);
        Self::with_clients(sql_client, stream_client, database, schema, pipeline_id)
    }

    /// Verify Snowflake connectivity.
    ///
    /// Check that credentials are valid and the target database and schema
    /// exist.
    pub async fn validate_connectivity(config: Config) -> Result<()> {
        let auth = Arc::new(AuthManager::with_key_use(config, KeyUse::Validation)?);

        let http = reqwest::Client::builder()
            .https_only(true)
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .timeout(HTTP_REQUEST_TIMEOUT)
            .build()
            .map_err(Error::HttpTransport)?;

        let config = auth.config().clone_without_credentials();
        let database = config.database.clone();
        let schema = config.schema.clone();
        let sql = SqlClient::new(config, auth, http);

        // `SHOW DATABASES` runs on Cloud Services (no warehouse needed).
        let db_pattern = quote_string_literal(&database);
        let resp = sql.execute_statement(&format!("SHOW DATABASES LIKE {db_pattern}")).await?;
        let db_exists = resp.data.is_some_and(|rows| {
            rows.iter().any(|row| row.get(1).and_then(serde_json::Value::as_str) == Some(&database))
        });
        if !db_exists {
            return Err(Error::DatabaseNotFound(database));
        }

        // `SHOW SCHEMAS` also runs on Cloud Services.
        let db_ident = quote_identifier(&database);
        let schema_pattern = quote_string_literal(&schema);
        let resp = sql
            .execute_statement(&format!(
                "SHOW SCHEMAS LIKE {schema_pattern} IN DATABASE {db_ident}"
            ))
            .await?;
        let schema_exists = resp.data.is_some_and(|rows| {
            rows.iter().any(|row| row.get(1).and_then(serde_json::Value::as_str) == Some(&schema))
        });
        if !schema_exists {
            return Err(Error::SchemaNotFound { database, schema });
        }

        let resp = sql
            .execute_statement("SHOW PARAMETERS LIKE 'QUOTED_IDENTIFIERS_IGNORE_CASE' IN SESSION")
            .await?;
        let ignore_quoted_identifier_case = resp.data.as_deref().and_then(|rows| {
            rows.iter().find_map(|row| {
                let name = row.first()?.as_str()?;
                name.eq_ignore_ascii_case("QUOTED_IDENTIFIERS_IGNORE_CASE")
                    .then(|| row.get(1)?.as_str())
                    .flatten()
            })
        });
        match ignore_quoted_identifier_case {
            Some(value) if value.eq_ignore_ascii_case("false") => {}
            Some(_) => {
                return Err(Error::Config(
                    "QUOTED_IDENTIFIERS_IGNORE_CASE must be FALSE so quoted source column names \
                     retain their exact case"
                        .to_owned(),
                ));
            }
            None => {
                return Err(Error::Config(
                    "Could not determine the effective QUOTED_IDENTIFIERS_IGNORE_CASE setting"
                        .to_owned(),
                ));
            }
        }

        Ok(())
    }
}

impl<T: TokenProvider, C: StreamClient> Client<T, C> {
    /// Build a client from pre-constructed SQL and streaming clients.
    pub fn with_clients(
        sql_client: SqlClient<T>,
        stream_client: Arc<C>,
        database: String,
        schema: String,
        pipeline_id: PipelineId,
    ) -> Self {
        Self {
            sql_client: Arc::new(sql_client),
            stream_client,
            database,
            schema,
            pipeline_id,
            channels: Arc::new(RwLock::new(HashMap::new())),
            prepared_views: Arc::new(RwLock::new(HashSet::new())),
            table_gates: Arc::new(Mutex::new(HashMap::new())),
            pending_durability: Arc::new(SyncMutex::new(PendingDurabilityState::default())),
            worker: None,
        }
    }

    /// Returns whether this process already has an open channel for `table_id`.
    pub(super) async fn has_channel(&self, table_id: TableId) -> bool {
        self.channels.read().await.contains_key(&table_id)
    }

    /// Returns whether channel and view setup both completed in this process.
    pub(super) async fn is_table_ready(&self, table_id: TableId) -> bool {
        self.has_channel(table_id).await && self.prepared_views.read().await.contains(&table_id)
    }

    /// Reconciles the companion view while the caller owns the table lifecycle.
    pub(super) async fn prepare_view(
        &self,
        table: &TableLifecycleGuard,
        name: &str,
        schema: &ReplicatedTableSchema,
    ) -> Result<()> {
        if self.prepared_views.read().await.contains(&table.table_id) {
            return Ok(());
        }
        CompanionView::new(&self.pipeline_id, table.table_id, name)
            .prepare(&self.sql_client, schema)
            .await?;
        self.prepared_views.write().await.insert(table.table_id);
        Ok(())
    }

    /// Forces reconciliation after an applied schema change without hiding a
    /// compatible view.
    pub(super) async fn invalidate_view(&self, table: &TableLifecycleGuard) {
        self.prepared_views.write().await.remove(&table.table_id);
    }

    /// Invalidates cached readiness before making the public view unavailable.
    pub(super) async fn park_view(&self, table: &TableLifecycleGuard, name: &str) -> Result<()> {
        self.prepared_views.write().await.remove(&table.table_id);
        CompanionView::new(&self.pipeline_id, table.table_id, name).park(&self.sql_client).await
    }

    /// Checks whether a table exists in the configured Snowflake namespace.
    pub(super) async fn table_exists(&self, table_name: &str) -> Result<bool> {
        self.sql_client.table_exists(table_name).await
    }

    /// Locks one table's setup/reset lifecycle without retaining the registry.
    pub(super) async fn lock_table(&self, table_id: TableId) -> TableLifecycleGuard {
        let gate = {
            let mut gates = self.table_gates.lock().await;
            Arc::clone(gates.entry(table_id).or_insert_with(|| Arc::new(Mutex::new(()))))
        };
        TableLifecycleGuard { table_id, _guard: gate.lock_owned().await }
    }

    /// Opens and validates an existing table for streaming writes.
    pub(super) async fn prepare_existing_table(
        &self,
        table_id: TableId,
        table_name: &str,
        columns: &[ColumnSchema],
    ) -> Result<()> {
        if self.has_channel(table_id).await {
            return Ok(());
        }

        let table = self.lock_table(table_id).await;
        self.prepare_table(&table, table_name, columns, false).await
    }

    /// Prepares a table under its lifecycle guard, optionally creating it.
    ///
    /// The caller retains the guard through any associated metadata transition.
    pub(super) async fn prepare_table(
        &self,
        table: &TableLifecycleGuard,
        table_name: &str,
        columns: &[ColumnSchema],
        create_if_missing: bool,
    ) -> Result<()> {
        // Another caller may have completed setup while this one waited.
        if self.has_channel(table.table_id).await {
            return Ok(());
        }

        schema::validate_no_cdc_collisions(columns)?;
        if create_if_missing {
            let column_defs = schema::build_column_defs(columns);
            self.sql_client.create_table_if_not_exists(table_name, &column_defs).await?;
        }
        self.prepare_existing_schema(table_name, columns).await?;

        let mut handle = ChannelHandle::new(
            Arc::clone(&self.stream_client),
            self.pipeline_id.clone(),
            self.database.clone(),
            self.schema.clone(),
            table_name.to_owned(),
        );
        handle.open().await?;

        self.channels.write().await.insert(table.table_id, Arc::new(Mutex::new(handle)));
        Ok(())
    }

    /// Validates an owned raw table without opening a streaming channel,
    /// including during idle-table view recovery.
    pub(super) async fn prepare_existing_schema(
        &self,
        table_name: &str,
        columns: &[ColumnSchema],
    ) -> Result<()> {
        schema::validate_no_cdc_collisions(columns)?;

        self.validate_table(table_name, columns).await
    }

    /// Validates a table and removes conflicting JSON defaults before opening
    /// or reopening its streaming channel.
    ///
    /// Physical validation runs during setup and recovery, not during ordinary
    /// writes.
    async fn validate_table(&self, table_name: &str, columns: &[ColumnSchema]) -> Result<()> {
        let expected_column_names = columns
            .iter()
            .map(|column| column.name.as_str())
            .chain([
                schema::CDC_OPERATION_COLUMN,
                schema::CDC_SEQUENCE_COLUMN,
                schema::CDC_MISSING_COLUMNS_COLUMN,
            ])
            .collect::<Vec<_>>();
        let json_column_names = columns
            .iter()
            .filter(|column| schema::is_json_type(&column.typ))
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>();
        self.sql_client
            .prepare_table_schema(table_name, &expected_column_names, &json_column_names)
            .await
    }

    /// Validates the plan before table setup, view changes, or DDL.
    pub(super) async fn validate_type_changes(
        &self,
        table_name: &str,
        plan: &SchemaPlan,
    ) -> Result<()> {
        schema::validate_type_changes(table_name, plan)?;

        // Streaming requires VARIANT for scalar JSON columns.
        // The endpoint diff retains pre-DDL names, unlike ordered alterations
        // whose names already reflect earlier renames in the same plan.
        let column_names: Vec<_> = plan
            .diff()
            .altered_columns
            .iter()
            .filter(|change| {
                change.data_type_changed()
                    && schema::is_json_type(&change.after_column_schema().typ)
            })
            .map(|change| {
                SNOWFLAKE_COLUMN_NAME_MAPPING.map_name(&change.before_column_schema().name)
            })
            .collect();
        if column_names.is_empty() {
            return Ok(());
        }
        let column_names: Vec<_> = column_names.iter().map(String::as_str).collect();
        self.sql_client.validate_json_columns(table_name, &column_names).await
    }

    /// Validates type changes before executing the plan in the supplied order.
    pub async fn apply_schema_plan(&self, table_name: &str, plan: &SchemaPlan) -> Result<()> {
        self.validate_type_changes(table_name, plan).await?;

        self.apply_validated_schema_plan(table_name, plan).await
    }

    /// Executes a plan whose type changes were validated before schema effects.
    pub(super) async fn apply_validated_schema_plan(
        &self,
        table_name: &str,
        plan: &SchemaPlan,
    ) -> Result<()> {
        if plan.is_empty() {
            return Ok(());
        }

        // Translate the shared plan without revalidating names or regrouping
        // operations.
        for operation in plan.ordered_operations() {
            match operation {
                SchemaOperation::DropColumn { before_column_schema, reason: _ } => {
                    self.sql_client.drop_column(table_name, &before_column_schema.name).await?;
                }
                SchemaOperation::AddColumn { after_column_schema, reason } => {
                    if !after_column_schema.nullable {
                        warn!(
                            table_name,
                            column_name = %after_column_schema.name,
                            "adding a source not null column as nullable in snowflake; the \
                             destination schema will be more permissive"
                        );
                    }

                    let add_column_default_clause =
                        if *reason == ColumnPresenceChangeReason::ReplicationMask {
                            if after_column_schema.default_expression.is_some() {
                                warn!(
                                    table_name,
                                    column_name = %after_column_schema.name,
                                    "not applying the source default to a publication-added \
                                     snowflake column because snowflake would populate historical \
                                     destination rows; adding the column as nullable without a \
                                     default"
                                );
                            }
                            None
                        } else {
                            schema::add_column_default_clause(after_column_schema)
                        };
                    self.sql_client
                        .add_column(
                            table_name,
                            &after_column_schema.name,
                            schema::type_name(&after_column_schema.typ),
                            add_column_default_clause.as_deref(),
                        )
                        .await?;
                }
                SchemaOperation::AlterColumn { alteration } => {
                    let before = alteration.before_column_schema();
                    let after = alteration.after_column_schema();
                    match alteration.kind() {
                        ColumnAlterationKind::Rename => {
                            self.sql_client
                                .rename_column(table_name, &before.name, &after.name)
                                .await?;
                        }
                        // Compatible changes already use the target storage.
                        ColumnAlterationKind::Type => {}
                        ColumnAlterationKind::Nullability => {
                            if after.nullable {
                                debug!(
                                    table_name,
                                    column_name = %before.name,
                                    "snowflake destination column is already nullable"
                                );
                            } else {
                                warn!(
                                    table_name,
                                    column_name = %before.name,
                                    "snowflake keeps source columns nullable so key-only delete \
                                     records remain writable"
                                );
                            }
                        }
                        ColumnAlterationKind::Default => match (
                            before.default_expression.as_deref(),
                            after.default_expression.as_deref(),
                        ) {
                            (Some(_), None) => warn!(
                                table_name,
                                column_name = %before.name,
                                "skipping source column default removal for snowflake because \
                                 defaults introduced by alter table add column cannot be dropped \
                                 safely"
                            ),
                            (None, Some(_)) => warn!(
                                table_name,
                                column_name = %before.name,
                                "skipping source column default addition for snowflake because \
                                 alter column set default is only supported for existing sequence \
                                 defaults"
                            ),
                            (Some(_), Some(_)) => warn!(
                                table_name,
                                column_name = %before.name,
                                "skipping source column default replacement for snowflake because \
                                 existing defaults cannot be changed safely"
                            ),
                            (None, None) => {
                                unreachable!("default alteration should change the default");
                            }
                        },
                    }
                }
            }
        }

        Ok(())
    }
    /// Applies a source truncate to Snowflake and positions the table's
    /// Snowpipe channel at `truncate_offset`.
    ///
    /// Previously accepted rows are made durable first. The channel lock is
    /// then held while the channel is opened at the truncate boundary, the
    /// table is cleared, and the channel is reopened after DDL. This makes a
    /// failed attempt safe to replay: earlier DML is covered by the channel
    /// offset, while later DML remains eligible for replay. The first open's
    /// channel lineage and row progress identify the physical SQL attempt so a
    /// restart can reconcile an outcome-unknown request without suppressing a
    /// later required truncate.
    pub async fn truncate_table(
        &self,
        table_id: TableId,
        truncate_offset: &OffsetToken,
    ) -> Result<()> {
        let mut guard = self.lock_durable_channel(table_id).await?;
        let table_name = guard.table_name().to_owned();

        // Open at the truncate offset before clearing the table. This waits
        // for any in-flight rowset to commit and invalidates the previous
        // owner's continuation token.
        let status = guard.open_at(truncate_offset).await?;
        let channel_created_on_ms = status.created_on_ms.ok_or_else(|| {
            Error::Channel("Snowflake open response omitted the channel creation timestamp.".into())
        })?;
        let request_id = TruncateAttemptIdentity {
            pipeline_id: &self.pipeline_id,
            table_id,
            database: &self.database,
            schema: &self.schema,
            table: &table_name,
            truncate_offset,
            channel_created_on_ms,
            rows_inserted: status.rows_inserted,
        }
        .request_id();
        self.sql_client.truncate_table(&table_name, request_id).await?;

        // TRUNCATE may invalidate that token, so reopen at the same offset
        // before allowing another sender to acquire the channel lock.
        guard.open_at(truncate_offset).await?;
        Ok(())
    }

    /// Drains the issuing stream and the affected physical channel before a SQL
    /// side effect. A concurrent append records its target under the
    /// channel lock, so recheck after locking.
    pub(super) async fn lock_durable_channel(
        &self,
        table_id: TableId,
    ) -> Result<OwnedMutexGuard<ChannelHandle<C>>> {
        loop {
            self.wait_for_targets(Some(table_id)).await?;
            let guard = self.get_channel(table_id).await?.lock_owned().await;
            if !self.pending_durability.lock().has_target(table_id) {
                return Ok(guard);
            }
        }
    }

    /// Retires one table's process-local state before a fresh copy reset.
    ///
    /// Callers must first prevent new streaming tasks from being admitted and
    /// wait for previously admitted tasks to finish. The returned token can
    /// then be used to perform the potentially slow remote drop without leaving
    /// a pending target that refers to a removed channel.
    pub(super) async fn detach_table_for_copy(
        &self,
        table_id: TableId,
        table_name: &str,
        owned: bool,
        preserve_view: bool,
    ) -> Result<DetachedTableForCopy<C>> {
        // Event tasks must be drained before taking this gate, since they may
        // need it to finish opening a channel. Never wait on it under a
        // registry.
        let table = self.lock_table(table_id).await;
        // A fresh copy may abandon its own failed attempt. Apply's checkpoint
        // still depends on any work accepted after handoff, even if the
        // table is now Errored.
        let apply_target = self
            .pending_durability
            .lock()
            .targets
            .get(&table_id)
            .filter(|entry| entry.worker == WorkerType::Apply)
            .map(|entry| entry.target.clone());
        if let Some(target) = apply_target {
            self.wait_for_snapshot(vec![(table_id, target)]).await?;
        }
        // Acquire async guards before retiring anything so cancellation cannot
        // leave a detached target paired with a published channel.
        let mut channels = self.channels.write().await;
        let mut prepared_views = self.prepared_views.write().await;
        let mut pending = self.pending_durability.lock();
        pending.discard(table_id)?;
        let channel = channels.remove(&table_id);
        prepared_views.remove(&table_id);
        pending.observe_metrics();

        Ok(DetachedTableForCopy {
            table,
            channel,
            table_name: table_name.to_owned(),
            owned,
            preserve_view,
        })
    }

    /// Drops the remote channel and table for previously detached local state.
    pub(super) async fn drop_detached_table_for_copy(
        &self,
        detached: DetachedTableForCopy<C>,
    ) -> Result<()> {
        let DetachedTableForCopy { table, channel, table_name, owned, preserve_view } = detached;

        if owned {
            if preserve_view {
                self.park_view(&table, &table_name).await?;
            } else {
                self.invalidate_view(&table).await;
                CompanionView::new(&self.pipeline_id, table.table_id, &table_name)
                    .remove(&self.sql_client)
                    .await?;
            }
        }

        let drop_channel_result = if let Some(channel) = channel {
            let mut guard = channel.lock().await;
            guard.drop_channel().await
        } else {
            let mut handle = ChannelHandle::new(
                Arc::clone(&self.stream_client),
                self.pipeline_id.clone(),
                self.database.clone(),
                self.schema.clone(),
                table_name.clone(),
            );
            handle.drop_channel().await
        };
        match drop_channel_result {
            Ok(()) => {}
            Err(Error::Snowpipe(SnowpipeError::ChannelNotFound)) => {}
            Err(error) => return Err(error),
        }

        let result = self.sql_client.drop_table(&table_name).await;
        drop(table);
        result
    }

    /// Validates and refreshes the table's ingestion state after a schema
    /// change.
    ///
    /// Channels are reopened after ALTER TABLE so Snowpipe picks up the new
    /// column list.
    ///
    /// Ref: <https://docs.snowflake.com/en/user-guide/snowpipe-streaming/snowpipe-streaming-classic-recommendation>
    pub async fn refresh_table(&self, table_id: &TableId, columns: &[ColumnSchema]) -> Result<()> {
        let mut channel = self.lock_durable_channel(*table_id).await?;
        self.refresh_locked_channel(&mut channel, columns).await
    }

    /// Reopens the same channel under the guard retained through schema DDL.
    pub(super) async fn refresh_locked_channel(
        &self,
        channel: &mut ChannelHandle<C>,
        columns: &[ColumnSchema],
    ) -> Result<()> {
        let table_name = channel.table_name().to_owned();
        self.validate_table(&table_name, columns).await?;
        channel.open().await.map(|_| ())
    }

    /// Sends one table-copy request and retains its pending durability target.
    pub async fn send_table_copy_batch(&self, table_id: TableId, batch: RowBatch) -> Result<()> {
        self.get_channel(table_id).await?.lock().await.accept_table_copy_batch(batch).await
    }

    /// Wait until all accepted table-copy rows for one table are durable.
    pub async fn wait_for_table_copy_durability(&self, table_id: TableId) -> Result<()> {
        self.get_channel(table_id).await?.lock().await.wait_for_table_copy_durability().await
    }

    /// Binds a per-dispatch client clone to the checkpoint stream that owns its
    /// writes.
    pub(super) fn set_worker(&mut self, worker: WorkerType) {
        self.worker = Some(worker);
    }

    /// Sends one streaming request and records its accepted-but-not-durable
    /// target. Only the issuing worker's window can force an early wait.
    pub async fn send_streaming_batch(&self, table_id: TableId, batch: RowBatch) -> Result<()> {
        let worker = self.worker.unwrap_or(WorkerType::Apply);
        if let WorkerType::TableSync { table_id: owner } = worker
            && owner != table_id
        {
            return Err(Error::Channel(format!(
                "Snowflake catchup for table {owner} cannot write to table {table_id}."
            )));
        }

        let channel = self.get_channel(table_id).await?;
        if self.pending_durability.lock().window(self.worker).would_exceed_limits(batch.size()) {
            self.wait_for_pending_durability().await?;
        }

        // Hold the channel lock from the pending snapshot through recording
        // the acknowledgement. Replay and durability checks must see both
        // the new continuation and its target together.
        let mut channel = channel.lock().await;
        let previous = self
            .pending_durability
            .lock()
            .targets
            .get(&table_id)
            .map(|entry| (entry.worker, entry.target.clone()));
        let target = match previous {
            Some((owner, target)) if owner != worker => {
                channel.wait_for_streaming_target(&target).await?;
                let mut pending = self.pending_durability.lock();
                pending.clear_committed(table_id, &target)?;
                pending.observe_metrics();
                None
            }
            Some((_, target)) => Some(target),
            None => None,
        };

        if let Some(accepted) = channel.accept_streaming_batch(&batch, target.as_ref()).await? {
            let mut pending = self.pending_durability.lock();
            pending.record(worker, table_id, accepted)?;
            pending.observe_metrics();
        }

        Ok(())
    }

    /// Returns whether `offset` is already committed for this table's channel.
    pub async fn is_offset_committed(
        &self,
        table_id: TableId,
        offset: &OffsetToken,
    ) -> Result<bool> {
        Ok(self.get_channel(table_id).await?.lock().await.is_offset_committed(offset))
    }

    /// Looks up a table's open channel for reuse across consecutive events.
    pub(super) async fn table_channel(&self, table_id: TableId) -> Result<TableChannel<C>> {
        Ok(TableChannel { table_id, channel: self.get_channel(table_id).await? })
    }

    /// Reconciles overlapping CDC replay before checking whether to encode it.
    ///
    /// The channel lock serializes recovery with append and target recording.
    /// Other channels may continue writing; no network operation holds the
    /// shared pending-state lock. Only this channel's proven target is retired.
    pub(super) async fn reconcile_replay_offset(
        &self,
        channel: &TableChannel<C>,
        offset: &OffsetToken,
    ) -> etl::error::EtlResult<bool> {
        let TableChannel { table_id, channel } = channel;
        let mut channel = channel.lock().await;
        if channel.needs_replay_recovery(offset) {
            let target = self
                .pending_durability
                .lock()
                .targets
                .get(table_id)
                .map(|entry| entry.target.clone());
            channel.recover_streaming_replay(target.as_ref()).await?;
            let mut pending = self.pending_durability.lock();
            pending.discard(*table_id)?;
            pending.observe_metrics();
        }
        Ok(channel.is_offset_committed(offset))
    }

    /// Returns whether pending streaming work has reached the durability wait
    /// threshold.
    #[expect(clippy::unused_async, reason = "preserve the public client API")]
    pub async fn pending_durability_limits_reached(&self) -> bool {
        self.pending_durability.lock().window(self.worker).limits_reached()
    }

    /// Returns whether there is no accepted-but-not-durable streaming work.
    #[expect(clippy::unused_async, reason = "preserve the public client API")]
    pub async fn pending_durability_is_empty(&self) -> bool {
        self.pending_durability.lock().window(self.worker).row_batches == 0
    }

    /// Waits for the accepted work owned by this checkpoint stream.
    pub async fn wait_for_pending_durability(&self) -> Result<()> {
        self.wait_for_targets(None).await
    }

    async fn wait_for_targets(&self, table: Option<TableId>) -> Result<()> {
        let targets = self.pending_durability.lock().targets(self.worker, table);
        self.wait_for_snapshot(targets).await
    }

    /// Polls only the captured offsets, even if other tasks continue appending.
    async fn wait_for_snapshot(
        &self,
        mut targets: Vec<(TableId, PendingDurabilityTarget)>,
    ) -> Result<()> {
        if targets.is_empty() {
            return Ok(());
        }

        let started = Instant::now();
        let deadline = started + DEFAULT_COMMIT_WAIT_TIMEOUT;
        let result = async {
            loop {
                let mut remaining = Vec::new();
                for (id, target) in targets {
                    let channel = self.get_channel(id).await?;
                    let mut channel = channel.lock().await;
                    if channel.check_durability(&target, deadline).await? {
                        let mut pending = self.pending_durability.lock();
                        pending.clear_committed(id, &target)?;
                        pending.observe_metrics();
                    } else {
                        remaining.push((id, target));
                    }
                }
                if remaining.is_empty() {
                    return Ok(());
                }
                if Instant::now() >= deadline {
                    return Err(Error::Channel(
                        "Timed out waiting for Snowflake streaming rows to commit.".into(),
                    ));
                }
                targets = remaining;
                sleep(DEFAULT_COMMIT_POLL_INTERVAL).await;
            }
        }
        .await;
        histogram!(ETL_SNOWFLAKE_STREAMING_DURABILITY_WAIT_SECONDS)
            .record(started.elapsed().as_secs_f64());
        if result.is_err() {
            counter!(ETL_SNOWFLAKE_STREAMING_DURABILITY_WAIT_FAILURES_TOTAL).increment(1);
        }
        result
    }

    /// Fetches the latest committed offset for this table's channel.
    pub async fn fetch_committed_offset(&self, table_id: TableId) -> Result<Option<OffsetToken>> {
        self.get_channel(table_id).await?.lock().await.fetch_committed_offset().await
    }

    /// Get table-level guard.
    ///
    /// Look up a channel by `table_id`, clone the `Arc`, and release the map
    /// read-lock before returning. The caller then locks the per-channel mutex.
    async fn get_channel(&self, table_id: TableId) -> Result<Arc<Mutex<ChannelHandle<C>>>> {
        let channels = self.channels.read().await;
        channels
            .get(&table_id)
            .cloned()
            .ok_or_else(|| Error::Channel(format!("no open channel for table {table_id}")))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future::{Future, pending},
        num::NonZeroU64,
        pin::Pin,
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
        task::{Context, Poll, Waker},
        time::Duration,
    };

    use etl::{
        data::{Cell, OldTableRow, TableRow, UpdatedTableRow},
        destination::{
            Destination as _, DestinationTableMetadata, DestinationWriteStatus,
            WriteEventsDurability,
        },
        error::ErrorKind,
        event::{
            CommitEvent, DeleteEvent, Event, InsertEvent, RelationEvent, TruncateEvent, UpdateEvent,
        },
        schema::{
            IdentityMask, ReplicatedTableSchema, ReplicationMask, TableName, TableSchema, Type,
        },
        store::StateStore,
        test_utils::{
            destination::{write_events, write_events_for_worker},
            store::TestStore,
        },
    };
    use serde_json::{Value, json};
    use tokio::time::timeout;

    use super::*;
    use crate::snowflake::{
        ChannelStatusResponse, Destination, InsertRowsResponse, OpenChannelResponse,
    };

    /// Polls a future once to check a deliberately blocked operation.
    fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    /// Pauses each SQL request at authentication without making a network call.
    #[derive(Default)]
    struct PendingTokenProvider {
        calls: AtomicUsize,
    }

    impl TokenProvider for PendingTokenProvider {
        async fn get_token(&self) -> Result<String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            pending().await
        }

        async fn invalidate_token(&self) {}
    }

    struct UnusedTokenProvider;

    impl TokenProvider for UnusedTokenProvider {
        async fn get_token(&self) -> Result<String> {
            Err(Error::Auth("Unused test token provider.".to_owned()))
        }

        async fn invalidate_token(&self) {}
    }

    fn accepted_batch(lsn: u64, ordinal: u64, rows: u64, bytes: usize) -> AcceptedRowBatch {
        AcceptedRowBatch {
            target_offset: OffsetToken::new(lsn.into(), ordinal),
            rows,
            bytes,
            baseline_rows_inserted: 100,
            channel_created_on_ms: 1,
        }
    }

    fn test_client<T: TokenProvider + 'static>(auth: Arc<T>) -> Client<T> {
        let config = Config::new("example-account", "test-user", "test-db", "test-schema").unwrap();
        let http = reqwest::Client::new();
        let sql_client =
            SqlClient::new(config.clone_without_credentials(), Arc::clone(&auth), http.clone());
        let stream_client =
            Arc::new(RestStreamClient::new(config.account_url().to_owned(), auth, http));

        Client::with_clients(
            sql_client,
            stream_client,
            config.database().to_owned(),
            config.schema().to_owned(),
            "1".into(),
        )
    }

    /// One complete request observed at the transport boundary.
    struct RecordedRequest {
        /// Destination table receiving the request.
        table: String,
        /// First encoded source offset.
        start: OffsetToken,
        /// Last encoded source offset.
        end: OffsetToken,
        /// Decoded rows in wire order.
        rows: Vec<Value>,
    }

    /// In-memory Snowpipe transport that commits accepted requests immediately.
    #[derive(Default)]
    struct RecordingStreamClient {
        /// Accepted requests in transport order.
        requests: std::sync::Mutex<Vec<RecordedRequest>>,
        /// Committed progress for each destination table.
        statuses: std::sync::Mutex<HashMap<String, ChannelStatusResponse>>,
        /// Appends are accepted on this channel without changing its committed
        /// offset.
        uncommitted_table: std::sync::Mutex<Option<String>>,
        /// Signals that a durability check actually observed a rejected row.
        rejected_status: tokio::sync::Notify,
        /// Current server continuation, changed by both Open and append.
        continuations: std::sync::Mutex<HashMap<String, String>>,
        /// Holds one Open response after its remote continuation changes.
        hold_next_open_response: AtomicBool,
        /// Signals that Open applied remotely but its response is still
        /// pending.
        open_response_ready: tokio::sync::Notify,
        /// Rejects every append before recording any accepted rows.
        fail_append: bool,
        /// Counts attempted appends, including failures.
        append_attempts: AtomicUsize,
        /// Requires a reopen on the next append or status request.
        invalidate_next_request: AtomicBool,
        /// Counts durability polls independently of accepted appends.
        status_reads: AtomicUsize,
        /// Fails one status request after the rows have committed remotely.
        fail_next_status: AtomicBool,
        /// Remaining status failures after the transport's own retries.
        status_failures_remaining: AtomicUsize,
        /// Remaining Open failures after the transport's own retries.
        open_failures_remaining: AtomicUsize,
        /// Signals a returned transient error before recovery enters backoff.
        recovery_failed: tokio::sync::Notify,
        /// One-based append attempt whose response is lost after committing.
        lose_append_response_at: AtomicUsize,
        /// Counts opens, including recovery before replay encoding.
        open_reads: AtomicUsize,
        /// Table whose status is held at an observable recovery boundary.
        blocked_status_table: std::sync::Mutex<Option<String>>,
        /// Holds one status response before applying its injected outcome.
        hold_next_status: AtomicBool,
        /// Signals that the held status request started.
        status_entered: tokio::sync::Notify,
        /// Releases the held status response.
        release_status: tokio::sync::Notify,
        /// Signals that another append has committed in the transport model.
        appended: tokio::sync::Notify,
    }

    impl RecordingStreamClient {
        /// Consumes and signals one synthetic exhausted HTTP retry burst.
        fn fail_recovery_request(&self, failures: &AtomicUsize) -> bool {
            if failures
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| {
                    remaining.checked_sub(1)
                })
                .is_ok()
            {
                self.recovery_failed.notify_one();
                true
            } else {
                false
            }
        }
    }

    impl StreamClient for RecordingStreamClient {
        async fn discover_ingest_host(&self) -> Result<String> {
            unreachable!("destination tests use pre-opened channels")
        }

        async fn open_channel(
            &self,
            _database: &str,
            _schema: &str,
            table: &str,
            channel: &str,
            offset_token: Option<&OffsetToken>,
        ) -> Result<OpenChannelResponse> {
            let open_id = self.open_reads.fetch_add(1, Ordering::SeqCst);
            if self.fail_recovery_request(&self.open_failures_remaining) {
                return Err(Error::HttpStatus {
                    status: reqwest::StatusCode::SERVICE_UNAVAILABLE,
                    body: String::new(),
                });
            }
            let status = {
                let mut statuses = self.statuses.lock().unwrap();
                let status =
                    statuses.entry(table.to_owned()).or_insert_with(|| ChannelStatusResponse {
                        channel: channel.to_owned(),
                        status_code: "SUCCESS".to_owned(),
                        offset_token: None,
                        created_on_ms: Some(1),
                        rows_inserted: 0,
                        rows_parsed: 0,
                        rows_error_count: 0,
                        last_error_offset_upper_bound: None,
                        last_error_message: None,
                    });
                if let Some(offset) = offset_token {
                    status.offset_token = Some(offset.clone());
                }
                status.clone()
            };
            let continuation_token = format!("open-{open_id}");
            self.continuations.lock().unwrap().insert(table.to_owned(), continuation_token.clone());
            if self.hold_next_open_response.swap(false, Ordering::SeqCst) {
                self.open_response_ready.notify_one();
                pending::<()>().await;
            }
            Ok(OpenChannelResponse {
                continuation_token,
                offset_token: status.offset_token.clone(),
                status,
            })
        }

        async fn drop_channel(
            &self,
            _database: &str,
            _schema: &str,
            _table: &str,
            _channel: &str,
        ) -> Result<()> {
            unreachable!("destination tests do not drop channels")
        }

        async fn insert_rows(
            &self,
            _database: &str,
            _schema: &str,
            table: &str,
            _channel: &str,
            batch: &RowBatch,
            continuation_token: &str,
        ) -> Result<InsertRowsResponse> {
            let append_id = self.append_attempts.fetch_add(1, Ordering::SeqCst);
            if self.invalidate_next_request.swap(false, Ordering::SeqCst) {
                return Err(SnowpipeError::StaleContinuation.into());
            }
            if self.fail_append {
                return Err(Error::Channel("Synthetic append failure.".to_owned()));
            }
            let decoded = zstd::stream::decode_all(batch.bytes().as_ref()).unwrap();
            let rows: Vec<Value> = serde_json::Deserializer::from_slice(&decoded)
                .into_iter::<Value>()
                .map(|row| row.unwrap())
                .collect();
            assert_eq!(rows.len(), batch.row_count());
            self.requests.lock().unwrap().push(RecordedRequest {
                table: table.to_owned(),
                start: batch.start_offset().clone(),
                end: batch.end_offset().clone(),
                rows,
            });
            let mut statuses = self.statuses.lock().unwrap();
            let status = statuses.get_mut(table).unwrap();
            let mut continuations = self.continuations.lock().unwrap();
            assert_eq!(Some(continuation_token), continuations.get(table).map(String::as_str));
            let continuation_token = format!("append-{append_id}");
            continuations.insert(table.to_owned(), continuation_token.clone());
            if self.uncommitted_table.lock().unwrap().as_deref() != Some(table) {
                status.rows_inserted += u64::try_from(batch.row_count()).unwrap();
                status.rows_parsed = status.rows_inserted;
                status.offset_token = Some(batch.end_offset().clone());
            }
            self.appended.notify_one();
            if self.lose_append_response_at.load(Ordering::SeqCst) == append_id + 1 {
                return Err(Error::HttpStatus {
                    status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                    body: String::new(),
                });
            }
            Ok(InsertRowsResponse { continuation_token })
        }

        async fn channel_status(
            &self,
            _database: &str,
            _schema: &str,
            table: &str,
            _channel: &str,
        ) -> Result<ChannelStatusResponse> {
            self.status_reads.fetch_add(1, Ordering::SeqCst);
            if self.invalidate_next_request.swap(false, Ordering::SeqCst) {
                return Err(SnowpipeError::ChannelInvalidated.into());
            }
            let blocked = self.blocked_status_table.lock().unwrap().as_deref() == Some(table);
            if self.hold_next_status.swap(false, Ordering::SeqCst) || blocked {
                self.status_entered.notify_one();
                self.release_status.notified().await;
            }
            if self.fail_next_status.swap(false, Ordering::SeqCst)
                || self.fail_recovery_request(&self.status_failures_remaining)
            {
                return Err(Error::HttpStatus {
                    status: reqwest::StatusCode::INTERNAL_SERVER_ERROR,
                    body: String::new(),
                });
            }
            let status = self.statuses.lock().unwrap().get(table).unwrap().clone();
            if status.rows_error_count > 0 {
                self.rejected_status.notify_one();
            }
            Ok(status)
        }
    }

    /// Creates a destination client whose streaming operations use the model.
    fn recording_client(
        stream: Arc<RecordingStreamClient>,
    ) -> Client<UnusedTokenProvider, RecordingStreamClient> {
        let config = Config::new("example-account", "test-user", "test-db", "test-schema").unwrap();
        let sql = SqlClient::new(config, Arc::new(UnusedTokenProvider), reqwest::Client::new());
        Client::with_clients(
            sql,
            stream,
            "test-db".to_owned(),
            "test-schema".to_owned(),
            "1".into(),
        )
    }

    /// Replaces only SQL setup with applied metadata and an empty open channel.
    async fn prepare_recording_table(
        client: &Client<UnusedTokenProvider, RecordingStreamClient>,
        store: &TestStore,
        schema: &ReplicatedTableSchema,
        name: String,
    ) {
        let metadata = DestinationTableMetadata::new_applied(
            name.clone(),
            schema.inner().snapshot_id,
            schema.replication_mask().clone(),
        );
        store.store_destination_table_metadata(schema.id(), metadata).await.unwrap();
        let mut channel = ChannelHandle::new(
            Arc::clone(&client.stream_client),
            client.pipeline_id.clone(),
            client.database.clone(),
            client.schema.clone(),
            name,
        );
        channel.open().await.unwrap();
        client.channels.write().await.insert(schema.id(), Arc::new(Mutex::new(channel)));
        client.prepared_views.write().await.insert(schema.id());
    }

    /// Builds applied table metadata and warmed channels without SQL or
    /// credentials.
    async fn recording_destination(
        tables: u32,
        fail_append: bool,
    ) -> (
        Destination<TestStore, UnusedTokenProvider, RecordingStreamClient>,
        Arc<RecordingStreamClient>,
        Vec<ReplicatedTableSchema>,
        Client<UnusedTokenProvider, RecordingStreamClient>,
    ) {
        let stream = Arc::new(RecordingStreamClient { fail_append, ..Default::default() });
        let client = recording_client(Arc::clone(&stream));
        let store = TestStore::new();
        let mut schemas = Vec::new();
        for id in 1..=tables {
            let name = format!("table_{id}");
            let table = Arc::new(TableSchema::new(
                TableId::new(id),
                TableName::new("public".to_owned(), name.clone()),
                vec![
                    ColumnSchema::new("id".to_owned(), Type::INT4, -1, 1, false)
                        .with_primary_key(1),
                    ColumnSchema::new("name".to_owned(), Type::TEXT, -1, 2, true),
                ],
            ));
            let schema = ReplicatedTableSchema::from_masks(
                Arc::clone(&table),
                ReplicationMask::all(&table),
                IdentityMask::from_bytes(vec![1, 0]),
            );
            prepare_recording_table(&client, &store, &schema, name).await;
            schemas.push(schema);
        }
        (Destination::new(client.clone(), store), stream, schemas, client)
    }

    /// Creates a small row that leaves its table's compressor open until
    /// finished.
    fn insert_event(schema: &ReplicatedTableSchema, ordinal: u64) -> Event {
        Event::Insert(InsertEvent {
            commit_lsn: 10.into(),
            tx_ordinal: ordinal,
            replicated_table_schema: schema.clone(),
            table_row: TableRow::new(vec![Cell::I32(1), Cell::String("initial".to_owned())]),
        })
    }

    /// Reopening behind an acknowledged batch must not let this or a later
    /// call advance the offset past the gap, even after a failed barrier.
    /// A fresh destination must replay every row after the durable prefix.
    #[tokio::test(start_paused = true)]
    async fn reopened_channel_cannot_skip_pending_cdc_rows() {
        for during_status in [false, true] {
            let (destination, stream, schemas, client) = recording_destination(1, false).await;
            let schema = &schemas[0];
            let write = |ordinal| {
                write_events(
                    &destination,
                    WriteEventsDurability::MayDefer,
                    vec![insert_event(schema, ordinal)],
                )
            };
            assert_eq!(write(1).await.unwrap(), DestinationWriteStatus::Accepted);
            client.wait_for_pending_durability().await.unwrap();

            // Snowflake acknowledges the second request but still reports
            // only the first request committed when the channel reopens.
            let baseline = stream.statuses.lock().unwrap().clone();
            assert_eq!(write(2).await.unwrap(), DestinationWriteStatus::Accepted);
            *stream.statuses.lock().unwrap() = baseline;
            stream.invalidate_next_request.store(true, Ordering::SeqCst);

            if !during_status {
                let error = write(3).await.unwrap_err();
                assert!(error.to_string().contains("restart the same pipeline"));
            }
            let error = write_events(&destination, WriteEventsDurability::RequireDurable, vec![])
                .await
                .unwrap_err();
            assert!(error.to_string().contains("restart the same pipeline"));
            assert_eq!(stream.open_reads.load(Ordering::SeqCst), 2);

            write(4).await.unwrap_err();
            assert_eq!(
                stream.append_attempts.load(Ordering::SeqCst),
                if during_status { 2 } else { 3 }
            );
            {
                let pending = client.pending_durability.lock();
                assert_eq!(pending.total.row_batches, 1);
                let entry = &pending.targets[&schema.id()];
                assert_eq!(entry.worker, WorkerType::Apply);
                assert_eq!(entry.target.target_offset, OffsetToken::new(10.into(), 2));
            }

            destination.shutdown().await.unwrap();

            // The request log includes the acknowledged but lost second row.
            // Keep only remote state and inspect the new requests separately.
            let before_restart = stream.requests.lock().unwrap().len();
            let restarted_client = recording_client(Arc::clone(&stream));
            let store = TestStore::new();
            prepare_recording_table(&restarted_client, &store, schema, "table_1".to_owned()).await;
            let restarted = Destination::new(restarted_client.clone(), store);
            assert_eq!(
                write_events(
                    &restarted,
                    WriteEventsDurability::RequireDurable,
                    (1..=4).map(|ordinal| insert_event(schema, ordinal)).collect(),
                )
                .await
                .unwrap(),
                DestinationWriteStatus::Durable,
            );
            restarted.shutdown().await.unwrap();

            assert!(restarted_client.pending_durability_is_empty().await);
            assert_eq!(stream.statuses.lock().unwrap()["table_1"].rows_inserted, 4);
            let requests = stream.requests.lock().unwrap();
            let offsets: Vec<_> = requests[before_restart..]
                .iter()
                .flat_map(|request| &request.rows)
                .map(|row| row["_cdc_sequence_number"].as_str().unwrap())
                .collect();
            assert_eq!(
                offsets,
                (2..=4)
                    .map(|ordinal| OffsetToken::new(10.into(), ordinal).to_string())
                    .collect::<Vec<_>>()
            );
        }
    }

    /// Every uncertain append must keep its count through replay, including
    /// a lost response on the retry itself. An uncovered attempt can be resent.
    #[tokio::test(start_paused = true)]
    async fn reopened_append_replay_preserves_proof_across_recovery_errors() {
        #[derive(Clone, Copy)]
        enum Failure {
            Append,
            Open,
            Poll,
            RetriedAppend,
        }

        for (failure, covered) in
            [Failure::Append, Failure::Open, Failure::Poll, Failure::RetriedAppend]
                .into_iter()
                .flat_map(|failure| [(failure, true), (failure, false)])
        {
            let (destination, stream, schemas, client) = recording_destination(1, false).await;
            let schema = &schemas[0];
            let write = |ordinal, durability| {
                write_events(&destination, durability, vec![insert_event(schema, ordinal)])
            };
            let observe = |ordinal, rows| {
                let mut statuses = stream.statuses.lock().unwrap();
                let status = statuses.get_mut("table_1").unwrap();
                status.offset_token = Some(OffsetToken::new(10.into(), ordinal));
                status.rows_inserted = rows;
                status.rows_parsed = rows;
            };

            write(1, WriteEventsDurability::RequireDurable).await.unwrap();
            write(2, WriteEventsDurability::MayDefer).await.unwrap();

            if !matches!(failure, Failure::Append) {
                stream.invalidate_next_request.store(true, Ordering::SeqCst);
            }
            match failure {
                Failure::Append => stream.lose_append_response_at.store(3, Ordering::SeqCst),
                Failure::RetriedAppend => stream.lose_append_response_at.store(4, Ordering::SeqCst),
                Failure::Open => stream.open_failures_remaining.store(1, Ordering::SeqCst),
                Failure::Poll => {
                    observe(2, 1);
                    stream.fail_next_status.store(true, Ordering::SeqCst);
                }
            }

            let attempts = if matches!(failure, Failure::RetriedAppend) { 4 } else { 3 };
            let error = write(3, WriteEventsDurability::MayDefer).await.unwrap_err();
            assert_eq!(error.retryability(), etl::error::Retryability::Retryable);

            let replay = || {
                write_events(
                    &destination,
                    WriteEventsDurability::RequireDurable,
                    (1..=3).map(|ordinal| insert_event(schema, ordinal)).collect(),
                )
            };
            if covered {
                observe(3, 2);
                let error = replay().await.unwrap_err();
                assert_eq!(error.retryability(), etl::error::Retryability::Retryable);
                assert!(!client.pending_durability_is_empty().await);
                assert_eq!(stream.append_attempts.load(Ordering::SeqCst), attempts);
                observe(3, 3);
            } else {
                observe(2, 2);
            }

            assert_eq!(replay().await.unwrap(), DestinationWriteStatus::Durable);
            assert!(client.pending_durability_is_empty().await);
            assert_eq!(
                stream.append_attempts.load(Ordering::SeqCst),
                attempts + usize::from(!covered)
            );
            assert_eq!(stream.statuses.lock().unwrap()["table_1"].rows_inserted, 3);
            destination.shutdown().await.unwrap();
        }
    }

    /// Replaying accepted rows must refresh remote progress before building a
    /// differently sized batch, for every CDC encoder and every retry cause.
    #[tokio::test]
    async fn cdc_replay_reconciles_before_encoding() {
        for fail_status in [false, true] {
            for operation in ["insert", "update", "delete"] {
                let (destination, stream, schemas, _) = recording_destination(1, false).await;
                let schema = &schemas[0];
                let events: Vec<_> = (1..=3)
                    .map(|ordinal| match operation {
                        "insert" => insert_event(schema, ordinal),
                        "update" => Event::Update(UpdateEvent {
                            commit_lsn: 10.into(),
                            tx_ordinal: ordinal,
                            replicated_table_schema: schema.clone(),
                            old_table_row: None,
                            updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                                Cell::I32(1),
                                Cell::String("updated".to_owned()),
                            ])),
                        }),
                        _ => Event::Delete(DeleteEvent {
                            commit_lsn: 10.into(),
                            tx_ordinal: ordinal,
                            replicated_table_schema: schema.clone(),
                            old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(
                                1,
                            )]))),
                        }),
                    })
                    .collect();
                for event in &events[..2] {
                    assert_eq!(
                        write_events(
                            &destination,
                            WriteEventsDurability::MayDefer,
                            vec![event.clone()]
                        )
                        .await
                        .unwrap(),
                        DestinationWriteStatus::Accepted,
                    );
                }
                assert_eq!(stream.open_reads.load(Ordering::SeqCst), 1);
                if fail_status {
                    stream.fail_next_status.store(true, Ordering::SeqCst);
                    write_events(&destination, WriteEventsDurability::RequireDurable, vec![])
                        .await
                        .unwrap_err();
                }

                let status =
                    write_events(&destination, WriteEventsDurability::RequireDurable, events)
                        .await
                        .unwrap();
                assert_eq!(status, DestinationWriteStatus::Durable);
                destination.shutdown().await.unwrap();

                let requests = stream.requests.lock().unwrap();
                let offsets: Vec<_> = requests
                    .iter()
                    .flat_map(|request| &request.rows)
                    .map(|row| row["_cdc_sequence_number"].as_str().unwrap().to_owned())
                    .collect();
                let expected: Vec<_> = (1..=3)
                    .map(|ordinal| OffsetToken::new(10.into(), ordinal).to_string())
                    .collect();
                assert_eq!(offsets, expected);
                assert_eq!(stream.open_reads.load(Ordering::SeqCst), 1);
            }
        }
    }

    /// Recovery clears only its proven channel and does not lock unrelated
    /// writers while another channel's status request is blocked or fails.
    #[tokio::test]
    async fn replay_recovery_is_per_channel() {
        let (destination, stream, schemas, client) = recording_destination(2, false).await;
        for schema in &schemas {
            write_events(
                &destination,
                WriteEventsDurability::MayDefer,
                vec![insert_event(schema, 1)],
            )
            .await
            .unwrap();
        }
        assert_eq!(client.pending_durability.lock().total.row_batches, 2);
        assert!(
            client
                .reconcile_replay_offset(
                    &client.table_channel(schemas[0].id()).await.unwrap(),
                    &OffsetToken::new(10.into(), 1)
                )
                .await
                .unwrap()
        );
        assert_eq!(client.pending_durability.lock().total.row_batches, 1);

        *stream.blocked_status_table.lock().unwrap() = Some("table_2".to_owned());
        let entered = stream.status_entered.notified();
        let mut replay = std::pin::pin!(write_events(
            &destination,
            WriteEventsDurability::MayDefer,
            vec![insert_event(&schemas[1], 1)]
        ));

        assert!(poll_once(replay.as_mut()).is_pending());
        entered.await;

        let status = write_events(
            &destination,
            WriteEventsDurability::MayDefer,
            vec![insert_event(&schemas[0], 2)],
        )
        .await
        .unwrap();
        assert_eq!(status, DestinationWriteStatus::Accepted);
        assert_eq!(client.pending_durability.lock().total.row_batches, 2);
        stream.fail_next_status.store(true, Ordering::SeqCst);
        let retry_entered = stream.status_entered.notified();

        stream.release_status.notify_one();

        retry_entered.await;
        assert_eq!(client.pending_durability.lock().total.row_batches, 2);
        assert!(poll_once(replay.as_mut()).is_pending());
        *stream.blocked_status_table.lock().unwrap() = None;

        stream.release_status.notify_one();

        assert_eq!(replay.await.unwrap(), DestinationWriteStatus::Accepted);
        {
            let pending = client.pending_durability.lock();
            assert_eq!(pending.total.row_batches, 1);
            assert!(pending.has_target(schemas[0].id()));
            assert!(!pending.has_target(schemas[1].id()));
        }

        assert_eq!(
            write_events(&destination, WriteEventsDurability::RequireDurable, vec![])
                .await
                .unwrap(),
            DestinationWriteStatus::Durable
        );
        destination.shutdown().await.unwrap();
        assert_eq!(stream.requests.lock().unwrap().len(), 3);
    }

    /// Shutdown joins a blocked status or an Open whose remote side effect
    /// already happened. A fresh client then replays without duplicates.
    #[tokio::test]
    async fn shutdown_joins_replay_recovery() {
        for opening in [false, true] {
            let (destination, stream, schemas, client) = recording_destination(1, false).await;
            let schema = &schemas[0];
            write_events(
                &destination,
                WriteEventsDurability::MayDefer,
                vec![insert_event(schema, 1)],
            )
            .await
            .unwrap();
            if opening {
                stream.lose_append_response_at.store(2, Ordering::SeqCst);
                write_events(
                    &destination,
                    WriteEventsDurability::MayDefer,
                    vec![insert_event(schema, 2)],
                )
                .await
                .unwrap_err();
                stream.hold_next_open_response.store(true, Ordering::SeqCst);
            } else {
                *stream.blocked_status_table.lock().unwrap() = Some("table_1".to_owned());
            }
            let continuation = stream.continuations.lock().unwrap()["table_1"].clone();
            let entered = if opening {
                stream.open_response_ready.notified()
            } else {
                stream.status_entered.notified()
            };
            let mut replay = std::pin::pin!(write_events(
                &destination,
                WriteEventsDurability::RequireDurable,
                vec![insert_event(schema, 1)],
            ));

            assert!(poll_once(replay.as_mut()).is_pending());
            entered.await;

            assert_eq!(stream.continuations.lock().unwrap()["table_1"] != continuation, opening);
            tokio::time::timeout(std::time::Duration::from_secs(5), destination.shutdown())
                .await
                .unwrap()
                .unwrap();
            replay.await.unwrap_err();
            assert_eq!(client.pending_durability.lock().total.row_batches, 1);
            assert!(client.get_channel(schema.id()).await.unwrap().try_lock().is_ok());
            assert_eq!(stream.requests.lock().unwrap().len(), if opening { 2 } else { 1 });

            // Keep only remote state. No cached channel or pending target is
            // copied into the restarted destination.
            *stream.blocked_status_table.lock().unwrap() = None;
            let restarted_client = recording_client(Arc::clone(&stream));
            let store = TestStore::new();
            prepare_recording_table(&restarted_client, &store, schema, "table_1".to_owned()).await;
            let restarted = Destination::new(restarted_client.clone(), store);
            assert_eq!(
                write_events(
                    &restarted,
                    WriteEventsDurability::RequireDurable,
                    (1..=3).map(|ordinal| insert_event(schema, ordinal)).collect(),
                )
                .await
                .unwrap(),
                DestinationWriteStatus::Durable,
            );
            restarted.shutdown().await.unwrap();
            assert!(restarted_client.pending_durability_is_empty().await);
            assert_eq!(stream.open_reads.load(Ordering::SeqCst), if opening { 3 } else { 2 });
            let requests = stream.requests.lock().unwrap();
            let offsets: Vec<_> = requests
                .iter()
                .flat_map(|request| &request.rows)
                .map(|row| row["_cdc_sequence_number"].as_str().unwrap().to_owned())
                .collect();
            assert_eq!(
                offsets,
                (1..=3)
                    .map(|ordinal| OffsetToken::new(10.into(), ordinal).to_string())
                    .collect::<Vec<_>>()
            );
        }
    }

    /// Shutdown aborts and joins recovery during status or Open backoff,
    /// preserving accepted debt and admitting no replayed append.
    #[tokio::test(start_paused = true)]
    async fn shutdown_joins_replay_backoff() {
        for opening in [false, true] {
            let (destination, stream, schemas, client) = recording_destination(1, false).await;
            let schema = &schemas[0];
            write_events(
                &destination,
                WriteEventsDurability::MayDefer,
                vec![insert_event(schema, 1)],
            )
            .await
            .unwrap();
            if opening {
                stream.lose_append_response_at.store(2, Ordering::SeqCst);
                write_events(
                    &destination,
                    WriteEventsDurability::MayDefer,
                    vec![insert_event(schema, 2)],
                )
                .await
                .unwrap_err();
                stream.open_failures_remaining.store(10, Ordering::SeqCst);
            } else {
                stream.status_failures_remaining.store(10, Ordering::SeqCst);
            }
            let failed = stream.recovery_failed.notified();
            let mut replay = std::pin::pin!(write_events(
                &destination,
                WriteEventsDurability::RequireDurable,
                vec![insert_event(schema, 1)]
            ));

            assert!(poll_once(replay.as_mut()).is_pending());

            failed.await;
            assert!(poll_once(replay.as_mut()).is_pending());
            let failures = if opening {
                &stream.open_failures_remaining
            } else {
                &stream.status_failures_remaining
            };
            assert_eq!(failures.load(Ordering::SeqCst), 9);

            tokio::time::timeout(std::time::Duration::from_secs(1), destination.shutdown())
                .await
                .unwrap()
                .unwrap();

            replay.await.unwrap_err();
            assert_eq!(failures.load(Ordering::SeqCst), 9);
            assert_eq!(client.pending_durability.lock().total.row_batches, 1);
            assert!(client.get_channel(schema.id()).await.unwrap().try_lock().is_ok());
            assert_eq!(stream.requests.lock().unwrap().len(), if opening { 2 } else { 1 });
        }
    }

    /// Holds the first matching write until the test releases it.
    struct WriteGate {
        /// Table whose first copy write is held.
        table_id: TableId,
        /// Whether the next matching write should wait.
        armed: AtomicBool,
        /// Signals that the held copy write started.
        entered: tokio::sync::Notify,
        /// Releases the held copy write.
        release: tokio::sync::Notify,
    }

    impl WriteGate {
        /// Creates a one-shot gate for writes to `table_id`.
        fn new(table_id: TableId) -> Self {
            Self {
                table_id,
                armed: AtomicBool::new(true),
                entered: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
            }
        }

        async fn wait_once(&self) {
            if self.armed.swap(false, Ordering::SeqCst) {
                self.entered.notify_one();
                self.release.notified().await;
            }
        }
    }

    /// Real workers use this adapter only to bypass empty-copy SQL setup and,
    /// optionally, to hold one table's copy. All CDC dispatch, encoding,
    /// channel recovery, and shutdown remain real.
    #[derive(Clone)]
    struct RecordingPipelineDestination {
        /// Production Snowflake destination using the controlled transport.
        destination: Destination<TestStore, UnusedTokenProvider, RecordingStreamClient>,
        /// Shared channel state for empty-copy setup.
        client: Client<UnusedTokenProvider, RecordingStreamClient>,
        /// Pipeline metadata store.
        store: TestStore,
        /// Holds one table's copy after its channel opens, when set.
        copy_gate: Option<Arc<WriteGate>>,
        handoff_accepted: Option<Arc<tokio::sync::Notify>>,
    }

    impl etl::destination::Destination for RecordingPipelineDestination {
        fn name() -> &'static str {
            "snowflake-recording-test"
        }

        async fn shutdown(&self) -> etl::error::EtlResult<()> {
            self.destination.shutdown().await
        }

        async fn drop_table_for_copy(
            &self,
            _: &ReplicatedTableSchema,
            result: etl::destination::DropTableForCopyResult,
        ) -> etl::error::EtlResult<()> {
            result.send(Ok(()));
            Ok(())
        }

        async fn write_table_rows(
            &self,
            schema: &ReplicatedTableSchema,
            _: Option<etl::destination::TableCopyBatchId>,
            rows: Vec<TableRow>,
            result: etl::destination::WriteTableRowsResult,
        ) -> etl::error::EtlResult<()> {
            assert!(rows.is_empty());
            prepare_recording_table(
                &self.client,
                &self.store,
                schema,
                format!("table_{}", schema.id()),
            )
            .await;
            if let Some(gate) = &self.copy_gate
                && gate.table_id == schema.id()
            {
                gate.wait_once().await;
            }
            result.send(Ok(DestinationWriteStatus::Durable));
            Ok(())
        }

        async fn write_events(
            &self,
            events: Vec<Event>,
            durability: WriteEventsDurability,
            result: etl::destination::WriteEventsResult,
        ) -> etl::error::EtlResult<()> {
            // Observe apply accepting a write on the newly handed-off table
            // before the transport reports a rejection.
            if let (Some(notify), Some(copy)) = (&self.handoff_accepted, &self.copy_gate)
                && result.worker_type() == WorkerType::Apply
                && events.iter().any(|e| matches!(e, Event::Insert(row) if row.replicated_table_schema.id() == copy.table_id))
            {
                let completed = write_events(&self.destination, durability, events).await;
                let accepted = matches!(completed, Ok(DestinationWriteStatus::Accepted));
                result.send(completed);
                if accepted {
                    notify.notify_one();
                }
                return Ok(());
            }
            self.destination.write_events(events, durability, result).await
        }
    }

    /// Waits until `table` has received at least `rows` streamed rows.
    ///
    /// # Panics
    ///
    /// Panics if the rows do not arrive within 30 seconds.
    async fn wait_for_streamed_rows(stream: &RecordingStreamClient, table: &str, rows: usize) {
        timeout(Duration::from_secs(30), async {
            loop {
                let appended = stream.appended.notified();
                let streamed: usize = stream
                    .requests
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|request| request.table == table)
                    .map(|request| request.rows.len())
                    .sum();
                if streamed >= rows {
                    return;
                }
                appended.await;
            }
        })
        .await
        .unwrap();
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum ReplayFailure {
        Source,
        Status,
        LostAppend,
    }

    /// Runs real apply-worker replay or shutdown just below the pending limit.
    async fn assert_postgres_replay(
        failure: ReplayFailure,
        shutdown_drain: Option<bool>,
        recovery_failures: usize,
    ) {
        use std::time::Duration;

        use etl::{
            config::BatchConfig,
            store::WorkerType,
            test_utils::{
                database::{
                    replication_slot_state, spawn_source_database, terminate_walsender,
                    test_table_name, wait_for_new_walsender, wait_for_replication_slot_flush_lsn,
                },
                pipeline::{PipelineBuilder, random_pipeline_id},
            },
        };
        use etl_postgres::slots::EtlReplicationSlot;

        let database = spawn_source_database().await;
        let source_failure = failure == ReplayFailure::Source;
        let table_name = test_table_name("replay_recovery");
        let table_id = database
            .create_table(table_name.clone(), true, &[("value", "int4 not null")])
            .await
            .unwrap();
        let publication = "replay_recovery_publication";
        database.create_publication(publication, std::slice::from_ref(&table_name)).await.unwrap();
        let store = TestStore::new();
        let stream = Arc::new(RecordingStreamClient::default());
        let client = recording_client(Arc::clone(&stream));
        let raw = Destination::new(client.clone(), store.clone());
        let destination = RecordingPipelineDestination {
            destination: raw,
            copy_gate: None,
            handoff_accepted: None,
            client: client.clone(),
            store: store.clone(),
        };
        let pipeline_id = random_pipeline_id();
        let slot: String = EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
        let mut pipeline = PipelineBuilder::new(
            database.config.clone(),
            pipeline_id,
            publication.to_owned(),
            store.clone(),
            destination.clone(),
        )
        .with_batch_config(BatchConfig {
            max_bytes: NonZeroU64::MIN,
            max_fill_ms: 100,
            memory_budget_ratio: 0.2,
        })
        .with_settle_durable_interval_ms(Some(if source_failure { 600_000 } else { 1 }))
        .with_drain_on_shutdown(shutdown_drain.unwrap_or(true))
        .with_shutdown_drain_timeout_ms(if shutdown_drain.is_some() { 100 } else { 5_000 })
        .build();
        let synced = store.notify_on_table_sync_complete(table_id).await;

        pipeline.start().await.unwrap();

        synced.notified().await;
        database.run_sql("analyze").await.unwrap();
        let (_, old_pid) = replication_slot_state(database.client.as_ref().unwrap(), &slot).await;
        let old_pid = old_pid.unwrap();

        if !source_failure {
            stream.hold_next_status.store(true, Ordering::SeqCst);
            if failure == ReplayFailure::LostAppend {
                stream.lose_append_response_at.store(63, Ordering::SeqCst);
            } else {
                stream.fail_next_status.store(true, Ordering::SeqCst);
            }
        }
        let outcome = tokio::time::timeout(Duration::from_secs(45), async {
            database
                .run_sql(&format!(
                    "insert into {} (value) select generate_series(1, 63)",
                    table_name.as_quoted_identifier()
                ))
                .await
                .unwrap();
            loop {
                let appended = stream.appended.notified();
                if stream.requests.lock().unwrap().len() == 63 {
                    break;
                }
                appended.await;
            }
            let first_lsn = stream.requests.lock().unwrap()[0].start.decode().unwrap().0;
            let checkpoint = store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
            assert!(checkpoint.is_none_or(|lsn| lsn < first_lsn));
            assert!(
                replication_slot_state(database.client.as_ref().unwrap(), &slot).await.0
                    < first_lsn
            );
            stream.status_failures_remaining.store(
                if shutdown_drain.is_some() { usize::MAX } else { recovery_failures },
                Ordering::SeqCst,
            );
            let recovery_failed = stream.recovery_failed.notified();

            if source_failure {
                assert!(
                    terminate_walsender(database.client.as_ref().unwrap(), old_pid).await.unwrap()
                );
            } else {
                stream.status_entered.notified().await;
                if failure == ReplayFailure::LostAppend {
                    // Replay sees the final offset, but only the first 62 rows
                    // are accounted for. Stop it at the next durability poll.
                    let report_count = |rows| {
                        let mut statuses = stream.statuses.lock().unwrap();
                        let status = statuses.values_mut().next().unwrap();
                        status.rows_inserted = rows;
                        status.rows_parsed = rows;
                    };
                    report_count(62);
                    stream.hold_next_status.store(true, Ordering::SeqCst);
                    stream.release_status.notify_one();

                    tokio::select! {
                        _ = stream.status_entered.notified() => {}
                        _ = wait_for_replication_slot_flush_lsn(database.client.as_ref().unwrap(), &slot, first_lsn) => {
                            panic!("slot advanced before the lost append was confirmed")
                        }
                    }

                    assert!(
                        store
                            .get_replication_checkpoint(WorkerType::Apply)
                            .await
                            .unwrap()
                            .is_none_or(|lsn| lsn < first_lsn)
                    );
                    assert!(
                        replication_slot_state(database.client.as_ref().unwrap(), &slot).await.0
                            < first_lsn
                    );

                    report_count(63);
                }
                stream.release_status.notify_one();
            }
            let retry_pid = wait_for_new_walsender(
                database.client.as_ref().unwrap(),
                &slot,
                old_pid,
                Duration::from_secs(15),
            )
            .await
            .unwrap()
            .unwrap();
            if shutdown_drain.is_some() {
                recovery_failed.await;
                assert!(
                    store
                        .get_replication_checkpoint(WorkerType::Apply)
                        .await
                        .unwrap()
                        .is_none_or(|lsn| lsn < first_lsn)
                );
                return first_lsn;
            }
            // Recovery must skip the accepted prefix before the existing
            // 64-request window could admit a duplicate and poll it.
            loop {
                if store
                    .get_replication_checkpoint(WorkerType::Apply)
                    .await
                    .unwrap()
                    .is_some_and(|lsn| lsn >= first_lsn)
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            wait_for_replication_slot_flush_lsn(
                database.client.as_ref().unwrap(),
                &slot,
                first_lsn,
            )
            .await;
            assert_eq!(stream.status_failures_remaining.load(Ordering::SeqCst), 0);
            assert_eq!(
                replication_slot_state(database.client.as_ref().unwrap(), &slot).await.1,
                Some(retry_pid),
            );
            first_lsn
        })
        .await;
        // Allow scheduler and PostgreSQL teardown overhead, but fail well
        // before recovery's 180-second budget if shutdown stops cancelling it.
        let shutdown =
            tokio::time::timeout(Duration::from_secs(5), pipeline.shutdown_and_wait()).await;
        let first_lsn = outcome.unwrap();
        shutdown.unwrap().unwrap();
        let checkpoint = store.get_replication_checkpoint(WorkerType::Apply).await.unwrap();
        if shutdown_drain.is_some() {
            assert!(checkpoint.is_none_or(|lsn| lsn < first_lsn));
            assert!(!client.pending_durability_is_empty().await);
            assert!(
                replication_slot_state(database.client.as_ref().unwrap(), &slot).await.0
                    < first_lsn
            );
        } else {
            assert!(checkpoint.unwrap() >= first_lsn);
            assert!(client.pending_durability_is_empty().await);
        }
        let requests = stream.requests.lock().unwrap();
        assert_eq!(requests.len(), 63);
        assert_eq!(requests.iter().map(|request| request.rows.len()).sum::<usize>(), 63);
        let offsets: HashSet<_> = requests.iter().map(|request| request.end.to_string()).collect();
        assert_eq!(offsets.len(), 63);
        assert_eq!(
            stream.open_reads.load(Ordering::SeqCst),
            if failure == ReplayFailure::LostAppend { 2 } else { 1 }
        );
    }

    /// A lost append response must hold both durable positions until its
    /// count catches up, even if replay already sees its offset.
    #[tokio::test(flavor = "multi_thread")]
    async fn exclusive_postgres_lost_append_waits_for_row_count() {
        assert_postgres_replay(ReplayFailure::LostAppend, None, 0).await;
    }

    /// A status failure must recover without resending committed rows.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires local PostgreSQL"]
    async fn postgres_status_retry_reconciles_snowflake_replay() {
        assert_postgres_replay(ReplayFailure::Status, None, 0).await;
    }

    /// A source disconnect after Accepted must take the same recovery path.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires local PostgreSQL"]
    async fn postgres_source_retry_reconciles_snowflake_replay() {
        assert_postgres_replay(ReplayFailure::Source, None, 0).await;
    }

    /// Several exhausted status retry bursts recover in the same apply
    /// attempt, without reconnecting to PostgreSQL or duplicating CDC rows.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires local PostgreSQL"]
    async fn postgres_transient_recovery_keeps_apply_worker() {
        assert_postgres_replay(ReplayFailure::Source, None, 3).await;
    }

    /// Expiring apply drain cancels recovery without acknowledging its rows.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires local PostgreSQL"]
    async fn postgres_shutdown_during_replay_drain_deadline() {
        assert_postgres_replay(ReplayFailure::Source, Some(true), 0).await;
    }

    /// Disabling apply drain still joins the destination's recovery task.
    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "requires local PostgreSQL"]
    async fn postgres_shutdown_during_replay_without_drain() {
        assert_postgres_replay(ReplayFailure::Source, Some(false), 0).await;
    }

    /// Rows Snowflake rejects during one table's catchup error that table
    /// alone; the apply worker keeps confirming another table's changes.
    #[tokio::test(flavor = "multi_thread")]
    async fn exclusive_postgres_rejected_catchup_rows_do_not_stop_apply_worker() {
        assert_postgres_catchup_failure(false).await;
    }

    /// After handoff, a rejected apply write must hold back both the stored
    /// checkpoint and the PostgreSQL replication slot.
    #[tokio::test(flavor = "multi_thread")]
    async fn exclusive_postgres_rejected_apply_after_handoff_holds_back_checkpoint() {
        assert_postgres_catchup_failure(true).await;
    }

    async fn assert_postgres_catchup_failure(after_handoff: bool) {
        use etl::{
            config::BatchConfig,
            store::TableStateType,
            test_utils::{
                database::{
                    replication_slot_state, spawn_source_database, test_table_name,
                    wait_for_replication_slot_flush_lsn,
                },
                pipeline::{PipelineBuilder, random_pipeline_id},
            },
        };
        use etl_postgres::slots::EtlReplicationSlot;

        // GIVEN: an apply table and a catchup table in one publication, with
        // the catchup table's copy held after its snapshot.
        let database = spawn_source_database().await;
        let apply_table = test_table_name("catchup_isolation_apply");
        let catchup_table = test_table_name("catchup_isolation_catchup");
        let apply_table_id = database
            .create_table(apply_table.clone(), true, &[("value", "int4 not null")])
            .await
            .unwrap();
        let catchup_table_id = database
            .create_table(catchup_table.clone(), true, &[("value", "int4 not null")])
            .await
            .unwrap();
        let publication = "catchup_isolation_publication";
        database
            .create_publication(publication, &[apply_table.clone(), catchup_table.clone()])
            .await
            .unwrap();
        let store = TestStore::new();
        let stream = Arc::new(RecordingStreamClient::default());
        let client = recording_client(Arc::clone(&stream));
        let copy_gate = Arc::new(WriteGate::new(catchup_table_id));
        let handoff_accepted = Arc::new(tokio::sync::Notify::new());
        let destination = RecordingPipelineDestination {
            destination: Destination::new(client.clone(), store.clone()),
            client: client.clone(),
            store: store.clone(),
            copy_gate: Some(Arc::clone(&copy_gate)),
            handoff_accepted: after_handoff.then(|| Arc::clone(&handoff_accepted)),
        };
        let pipeline_id = random_pipeline_id();
        let slot: String = EtlReplicationSlot::for_apply_worker(&pipeline_id).try_into().unwrap();
        let mut pipeline = PipelineBuilder::new(
            database.config.clone(),
            pipeline_id,
            publication.to_owned(),
            store.clone(),
            destination,
        )
        .with_batch_config(BatchConfig {
            max_bytes: NonZeroU64::MIN,
            max_fill_ms: 100,
            memory_budget_ratio: 0.2,
        })
        .with_max_table_sync_workers(2)
        .with_settle_durable_interval_ms(Some(if after_handoff { 5000 } else { 1 }))
        .with_retry_config(600_000, 1)
        .build();
        let apply_channel = format!("table_{apply_table_id}");
        let catchup_channel = format!("table_{catchup_table_id}");
        let apply_table_synced = store.notify_on_table_sync_complete(apply_table_id).await;
        let expected_state =
            if after_handoff { TableStateType::SyncDone } else { TableStateType::Errored };
        let catchup_finished =
            store.notify_on_table_state_type(catchup_table_id, expected_state).await;
        let catchup_copy_held = copy_gate.entered.notified();

        pipeline.start().await.unwrap();

        apply_table_synced.wait_for(Duration::from_secs(30)).notified().await;
        timeout(Duration::from_secs(30), catchup_copy_held).await.unwrap();

        // One transaction gives catchup a row to replay. Its apply-table row
        // shows the apply worker has received the transaction, so catchup
        // must cover it.
        database
            .run_sql(&format!(
                "with apply_row as (insert into {} (value) values (1)) insert into {} (value) \
                 values (1)",
                apply_table.as_quoted_identifier(),
                catchup_table.as_quoted_identifier(),
            ))
            .await
            .unwrap();
        wait_for_streamed_rows(&stream, &apply_channel, 1).await;

        if after_handoff {
            // Establish a real apply checkpoint before releasing the copy.
            let baseline = stream.requests.lock().unwrap()[0].end.decode().unwrap().0;
            timeout(
                Duration::from_secs(30),
                wait_for_replication_slot_flush_lsn(
                    database.client.as_ref().unwrap(),
                    &slot,
                    baseline,
                ),
            )
            .await
            .unwrap();

            copy_gate.release.notify_one();
            catchup_finished.wait_for(Duration::from_secs(30)).notified().await;

            // SyncDone covers the catchup row. Apply owns the next insert.
            *stream.uncommitted_table.lock().unwrap() = Some(catchup_channel.clone());
            database
                .run_sql(&format!(
                    "insert into {} (value) values (2)",
                    catchup_table.as_quoted_identifier()
                ))
                .await
                .unwrap();
            wait_for_streamed_rows(&stream, &catchup_channel, 2).await;
            timeout(Duration::from_secs(10), handoff_accepted.notified())
                .await
                .expect("apply never received Accepted");
            let target = stream
                .requests
                .lock()
                .unwrap()
                .iter()
                .rfind(|r| r.table == catchup_channel)
                .unwrap()
                .end
                .clone();

            stream.statuses.lock().unwrap().get_mut(&catchup_channel).unwrap().rows_error_count = 1;
            database
                .run_sql(&format!(
                    "insert into {} (value) values (2)",
                    apply_table.as_quoted_identifier()
                ))
                .await
                .unwrap();
            let rejected_lsn = target.decode().unwrap().0;
            timeout(Duration::from_secs(30), async {
                tokio::select! {
                    _ = stream.rejected_status.notified() => {}

                    flushed = wait_for_replication_slot_flush_lsn(
                        database.client.as_ref().unwrap(),
                        &slot,
                        rejected_lsn,
                    ) => panic!(
                        "apply acknowledged {flushed} past the rejected write at {rejected_lsn}"
                    ),
                }
            })
            .await
            .expect("apply never checked the rejected target");
            let error = etl::test_utils::pipeline::wait_for_pipeline_error(&pipeline).await;
            assert!(format!("{error:?}").contains("rejected rows"), "{error:?}");

            let confirmed =
                stream.statuses.lock().unwrap()[&catchup_channel].offset_token.clone().unwrap();
            assert!(confirmed < target);
            assert!(
                store.get_replication_checkpoint(WorkerType::Apply).await.unwrap().unwrap()
                    < rejected_lsn
            );
            assert!(
                replication_slot_state(database.client.as_ref().unwrap(), &slot).await.0
                    < rejected_lsn
            );
            return;
        }

        // WHEN: Snowflake rejects the catchup table's rows and catchup starts.
        stream.statuses.lock().unwrap().get_mut(&catchup_channel).unwrap().rows_error_count = 1;
        copy_gate.release.notify_one();

        catchup_finished.wait_for(Duration::from_secs(30)).notified().await;

        let state = store.get_table_state(catchup_table_id).await.unwrap();
        assert!(
            matches!(&state, Some(etl::store::TableState::Errored { source_err, .. })
            if format!("{source_err:?}").contains("rejected rows")),
            "{state:?}"
        );

        // THEN: the apply worker streams and confirms the next apply-table
        // change.
        database
            .run_sql(&format!(
                "insert into {} (value) values (2)",
                apply_table.as_quoted_identifier()
            ))
            .await
            .unwrap();
        wait_for_streamed_rows(&stream, &apply_channel, 2).await;
        let last_apply_commit_lsn = stream
            .requests
            .lock()
            .unwrap()
            .iter()
            .rfind(|request| request.table == apply_channel)
            .unwrap()
            .start
            .decode()
            .unwrap()
            .0;
        // A stalled apply worker never confirms, so fail well before the
        // helper's 10-minute bound.
        timeout(
            Duration::from_secs(60),
            wait_for_replication_slot_flush_lsn(
                database.client.as_ref().unwrap(),
                &slot,
                last_apply_commit_lsn,
            ),
        )
        .await
        .unwrap();
        assert!(
            stream.requests.lock().unwrap().iter().any(|request| request.table == catchup_channel)
        );
        timeout(Duration::from_secs(5), pipeline.shutdown_and_wait()).await.unwrap().unwrap();
    }

    /// Reproduce the old shared window with 62 of 64 slots held by one
    /// catchup. A failed status request leaves every append unconfirmed.
    async fn leave_catchup_unconfirmed(
        destination: &Destination<TestStore, UnusedTokenProvider, RecordingStreamClient>,
        stream: &RecordingStreamClient,
        schema: &ReplicatedTableSchema,
    ) {
        let owner = WorkerType::TableSync { table_id: schema.id() };
        for ordinal in 1..=62 {
            let status = write_events_for_worker(
                destination,
                owner,
                WriteEventsDurability::MayDefer,
                vec![insert_event(schema, ordinal)],
            )
            .await
            .unwrap();
            assert_eq!(status, DestinationWriteStatus::Accepted);
        }

        stream.fail_next_status.store(true, Ordering::SeqCst);
        write_events_for_worker(destination, owner, WriteEventsDurability::RequireDurable, vec![])
            .await
            .unwrap_err();
    }

    #[tokio::test]
    async fn unconfirmed_catchup_preserves_the_full_apply_window() {
        let (destination, stream, schemas, _) = recording_destination(2, false).await;
        leave_catchup_unconfirmed(&destination, &stream, &schemas[0]).await;

        let before = stream.status_reads.load(Ordering::SeqCst);
        for ordinal in 1..=70 {
            let status = write_events(
                &destination,
                WriteEventsDurability::MayDefer,
                vec![insert_event(&schemas[1], ordinal)],
            )
            .await
            .unwrap();
            let expected = if ordinal == 64 {
                DestinationWriteStatus::Durable
            } else {
                DestinationWriteStatus::Accepted
            };
            assert_eq!(status, expected, "apply write {ordinal}");
        }

        let status = write_events(&destination, WriteEventsDurability::RequireDurable, vec![])
            .await
            .unwrap();
        assert_eq!(status, DestinationWriteStatus::Durable);
        // One poll for the full window and one for the remaining six writes.
        assert_eq!(stream.status_reads.load(Ordering::SeqCst) - before, 2);
        destination.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn rejected_apply_rows_do_not_fail_empty_or_commit_only_catchup_barriers() {
        let commit = Event::Commit(CommitEvent {
            commit_lsn: 10.into(),
            tx_ordinal: 3,
            flags: 0,
            end_lsn: 16.into(),
            timestamp: 0,
        });
        for events in [vec![], vec![commit]] {
            let (destination, stream, schemas, client) = recording_destination(2, false).await;
            let catchup = WorkerType::TableSync { table_id: schemas[1].id() };
            *stream.uncommitted_table.lock().unwrap() = Some("table_1".to_owned());

            for (worker, event) in [
                (WorkerType::Apply, insert_event(&schemas[0], 1)),
                (catchup, insert_event(&schemas[1], 2)),
            ] {
                let status = write_events_for_worker(
                    &destination,
                    worker,
                    WriteEventsDurability::MayDefer,
                    vec![event],
                )
                .await
                .unwrap();
                assert_eq!(status, DestinationWriteStatus::Accepted);
            }
            stream.statuses.lock().unwrap().get_mut("table_1").unwrap().rows_error_count = 1;

            // Neither barrier carries a table ID. Only the caller distinguishes
            // them.
            let status = write_events_for_worker(
                &destination,
                catchup,
                WriteEventsDurability::RequireDurable,
                events.clone(),
            )
            .await
            .unwrap();
            assert_eq!(status, DestinationWriteStatus::Durable);
            assert!(!client.pending_durability.lock().has_target(schemas[1].id()));

            let error = write_events(&destination, WriteEventsDurability::RequireDurable, events)
                .await
                .unwrap_err();
            assert!(format!("{error:?}").contains("rejected rows"), "{error:?}");
            assert!(client.pending_durability.lock().has_target(schemas[0].id()));
            destination.shutdown().await.unwrap();
        }
    }

    #[tokio::test(start_paused = true)]
    async fn two_unconfirmed_catchups_do_not_block_a_third() {
        let (destination, stream, schemas, client) = recording_destination(3, false).await;
        leave_catchup_unconfirmed(&destination, &stream, &schemas[0]).await;

        let second = WorkerType::TableSync { table_id: schemas[1].id() };
        stream.fail_next_status.store(true, Ordering::SeqCst);
        write_events_for_worker(
            &destination,
            second,
            WriteEventsDurability::RequireDurable,
            vec![insert_event(&schemas[1], 1)],
        )
        .await
        .unwrap_err();
        assert_eq!(client.pending_durability.lock().targets.len(), 2);

        let status = write_events_for_worker(
            &destination,
            WorkerType::TableSync { table_id: schemas[2].id() },
            WriteEventsDurability::RequireDurable,
            vec![insert_event(&schemas[2], 1)],
        )
        .await
        .unwrap();
        assert_eq!(status, DestinationWriteStatus::Durable);
        assert_eq!(stream.requests.lock().unwrap().last().unwrap().table, "table_3");

        // A later rejection survives a clean status and a reset of another
        // table.
        stream.statuses.lock().unwrap().get_mut("table_2").unwrap().rows_error_count = 1;
        write_events_for_worker(
            &destination,
            second,
            WriteEventsDurability::RequireDurable,
            vec![],
        )
        .await
        .unwrap_err();
        client.detach_table_for_copy(schemas[0].id(), "table_1", false, false).await.unwrap();
        stream.statuses.lock().unwrap().get_mut("table_2").unwrap().rows_error_count = 0;
        write_events_for_worker(
            &destination,
            second,
            WriteEventsDurability::RequireDurable,
            vec![],
        )
        .await
        .unwrap_err();
        assert!(!client.pending_durability.lock().has_target(schemas[0].id()));
        assert!(client.pending_durability.lock().has_target(schemas[1].id()));
        destination.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn reset_cannot_detach_a_channel_with_rejected_apply_work() {
        let (destination, stream, schemas, client) = recording_destination(1, false).await;
        let table = schemas[0].id();
        let channel = client.get_channel(table).await.unwrap();
        write_events(
            &destination,
            WriteEventsDurability::MayDefer,
            vec![insert_event(&schemas[0], 1)],
        )
        .await
        .unwrap();
        stream.statuses.lock().unwrap().get_mut("table_1").unwrap().rows_error_count = 1;

        // Pausing the status response makes the cancellation boundary
        // observable: the poll that receives the rejection must also
        // publish it for the barrier.
        stream.hold_next_status.store(true, Ordering::SeqCst);
        let mut status = Box::pin(client.fetch_committed_offset(table));
        assert!(poll_once(status.as_mut()).is_pending());
        stream.status_entered.notified().await;
        stream.release_status.notify_one();
        assert!(matches!(poll_once(status.as_mut()), Poll::Ready(Err(_))));
        drop(status);

        stream.statuses.lock().unwrap().get_mut("table_1").unwrap().rows_error_count = 0;
        assert!(client.detach_table_for_copy(table, "table_1", false, false).await.is_err());
        assert!(Arc::ptr_eq(&channel, &client.get_channel(table).await.unwrap()));
        assert!(
            write_events(&destination, WriteEventsDurability::RequireDurable, vec![])
                .await
                .is_err()
        );
        destination.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn ddl_waits_for_the_issuing_stream_and_affected_channel() {
        let (destination, stream, schemas, mut apply) = recording_destination(3, false).await;
        apply.set_worker(WorkerType::Apply);
        let table = schemas[0].id();
        let mut sync = apply.clone();
        sync.set_worker(WorkerType::TableSync { table_id: table });
        write_events_for_worker(
            &destination,
            WorkerType::TableSync { table_id: table },
            WriteEventsDurability::MayDefer,
            vec![insert_event(&schemas[0], 1)],
        )
        .await
        .unwrap();
        stream.statuses.lock().unwrap().get_mut("table_1").unwrap().rows_error_count = 1;

        // Unrelated catchup cannot prevent apply from reaching the SQL
        // boundary.
        let guard = apply.lock_durable_channel(schemas[1].id()).await.unwrap();
        assert!(apply.get_channel(schemas[1].id()).await.unwrap().try_lock().is_err());
        drop(guard);

        // Physical channel ordering and earlier issuing-stream work both
        // survive narrowing.
        assert!(apply.lock_durable_channel(table).await.is_err());
        assert!(sync.lock_durable_channel(schemas[2].id()).await.is_err());
        destination.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn a_barrier_does_not_consume_a_later_target() {
        let (destination, stream, schemas, mut client) = recording_destination(2, false).await;
        client.set_worker(WorkerType::Apply);
        write_events(
            &destination,
            WriteEventsDurability::MayDefer,
            vec![insert_event(&schemas[0], 1)],
        )
        .await
        .unwrap();
        stream.hold_next_status.store(true, Ordering::SeqCst);
        let first = tokio::spawn(async move { client.wait_for_pending_durability().await });
        stream.status_entered.notified().await;

        write_events(
            &destination,
            WriteEventsDurability::MayDefer,
            vec![insert_event(&schemas[1], 2)],
        )
        .await
        .unwrap();
        stream.statuses.lock().unwrap().get_mut("table_2").unwrap().rows_error_count = 1;
        stream.release_status.notify_one();

        first.await.unwrap().unwrap();
        assert!(
            write_events(&destination, WriteEventsDurability::RequireDurable, vec![])
                .await
                .is_err()
        );
        destination.shutdown().await.unwrap();
    }

    /// Internal window drains can repeatedly leave an accepted tail even
    /// though the transport has committed every request. The apply loop needs
    /// a later cumulative confirmation to checkpoint these calls.
    #[tokio::test]
    async fn cdc_window_drains_can_keep_returning_accepted() {
        let (destination, stream, schemas, _) = recording_destination(65, false).await;
        let mut ordinal = 0;
        for (iteration, count) in [65, 64, 64].into_iter().enumerate() {
            let events = schemas[..count]
                .iter()
                .map(|schema| {
                    let event = insert_event(schema, ordinal);
                    ordinal += 1;
                    event
                })
                .collect();
            let status =
                write_events(&destination, WriteEventsDurability::MayDefer, events).await.unwrap();
            assert_eq!(status, DestinationWriteStatus::Accepted);
            // Each call confirmed a full window internally, then accepted a
            // new tail without returning a cumulative Durable result to ETL.
            assert_eq!(stream.status_reads.load(Ordering::SeqCst), (iteration + 1) * 64);
            let requests = stream.requests.lock().unwrap();
            let statuses = stream.statuses.lock().unwrap();
            assert_eq!(requests.len(), 65 + iteration * 64);
            for request in requests.iter() {
                assert!(statuses[&request.table].offset_token.as_ref().unwrap() >= &request.end);
            }
        }
        let status = write_events(&destination, WriteEventsDurability::RequireDurable, vec![])
            .await
            .unwrap();
        assert_eq!(status, DestinationWriteStatus::Durable);
        assert_eq!(stream.status_reads.load(Ordering::SeqCst), 193);
        destination.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn cdc_many_interleaved_tables_preserve_packing_order_and_replay() {
        let (destination, stream, schemas, _) = recording_destination(512, false).await;
        let mut events = Vec::new();
        for phase in 0..3 {
            for (index, schema) in schemas.iter().enumerate() {
                let ordinal = u64::try_from(phase * schemas.len() + index).unwrap();
                events.push(match phase {
                    0 => insert_event(schema, ordinal),
                    1 => Event::Update(UpdateEvent {
                        commit_lsn: 10.into(),
                        tx_ordinal: ordinal,
                        replicated_table_schema: schema.clone(),
                        old_table_row: None,
                        updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                            Cell::I32(1),
                            Cell::String("updated".to_owned()),
                        ])),
                    }),
                    _ => Event::Delete(DeleteEvent {
                        commit_lsn: 10.into(),
                        tx_ordinal: ordinal,
                        replicated_table_schema: schema.clone(),
                        old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(1)]))),
                    }),
                });
            }
        }
        let replay = events.clone();
        let status = write_events(&destination, WriteEventsDurability::RequireDurable, events)
            .await
            .unwrap();
        assert_eq!(status, DestinationWriteStatus::Durable);
        let status = write_events(&destination, WriteEventsDurability::RequireDurable, replay)
            .await
            .unwrap();
        assert_eq!(status, DestinationWriteStatus::Durable);
        destination.shutdown().await.unwrap();

        let mut requests = stream.requests.lock().unwrap();
        requests.sort_by(|left, right| left.start.cmp(&right.start));
        assert_eq!(requests.len(), schemas.len());
        for (index, request) in requests.iter().enumerate() {
            assert_eq!(request.table, format!("table_{}", index + 1));
            assert_eq!(request.start, OffsetToken::new(10.into(), u64::try_from(index).unwrap()));
            assert_eq!(
                request.end,
                OffsetToken::new(10.into(), u64::try_from(2 * schemas.len() + index).unwrap())
            );
            let expected: Vec<_> = ["insert", "update", "delete"]
                .into_iter()
                .enumerate()
                .map(|(phase, operation)| {
                    let ordinal = u64::try_from(phase * schemas.len() + index).unwrap();
                    let mut row = json!({
                        "id": 1, "_cdc_operation": operation,
                        "_cdc_sequence_number": OffsetToken::new(10.into(), ordinal).to_string(),
                        "_cdc_missing_columns": [],
                    });
                    if phase != 2 {
                        row["name"] = json!(if phase == 0 { "initial" } else { "updated" });
                    } else {
                        row["name"] = json!(null);
                        row["_cdc_missing_columns"] = json!([2]);
                    }
                    row
                })
                .collect();
            assert_eq!(request.rows, expected);
        }
    }

    #[tokio::test]
    async fn cdc_finishes_first_table_before_encoding_later_tables() {
        for fail_append in [false, true] {
            let (destination, stream, schemas, _) = recording_destination(2, fail_append).await;
            // The later table must not be encoded until the first request was
            // sent.
            let invalid_delete = Event::Delete(DeleteEvent {
                commit_lsn: 10.into(),
                tx_ordinal: 1,
                replicated_table_schema: schemas[1].clone(),
                old_table_row: None,
            });
            let error = write_events(
                &destination,
                WriteEventsDurability::RequireDurable,
                vec![insert_event(&schemas[0], 0), invalid_delete],
            )
            .await
            .unwrap_err();
            assert_eq!(
                error.kind(),
                if fail_append {
                    ErrorKind::DestinationError
                } else {
                    ErrorKind::SourceReplicaIdentityError
                }
            );
            destination.shutdown().await.unwrap();
            assert_eq!(stream.append_attempts.load(Ordering::SeqCst), 1);
            assert_eq!(stream.requests.lock().unwrap().len(), usize::from(!fail_append));
        }
    }

    #[tokio::test]
    async fn cdc_relation_and_truncate_remain_write_barriers() {
        for truncate in [false, true] {
            let (destination, stream, schemas, _) = recording_destination(1, false).await;
            let schema = &schemas[0];
            let barrier = if truncate {
                Event::Truncate(TruncateEvent {
                    commit_lsn: 10.into(),
                    tx_ordinal: 1,
                    options: 0,
                    truncated_tables: vec![schema.clone()],
                })
            } else {
                Event::Relation(RelationEvent { replicated_table_schema: schema.clone() })
            };
            let result = write_events(
                &destination,
                WriteEventsDurability::MayDefer,
                vec![insert_event(schema, 0), barrier, insert_event(schema, 2)],
            )
            .await;
            if truncate {
                // SQL deliberately fails; the post-truncate row must never be
                // sent.
                assert_eq!(result.unwrap_err().kind(), ErrorKind::DestinationAuthenticationError);
            } else {
                assert_eq!(result.unwrap(), DestinationWriteStatus::Accepted);
                let status =
                    write_events(&destination, WriteEventsDurability::RequireDurable, vec![])
                        .await
                        .unwrap();
                assert_eq!(status, DestinationWriteStatus::Durable);
            }
            destination.shutdown().await.unwrap();
            let requests = stream.requests.lock().unwrap();
            assert_eq!(requests.len(), if truncate { 1 } else { 2 });
            assert_eq!(requests[0].rows.len(), 1);
            assert_eq!(requests[0].end, OffsetToken::new(10.into(), 0));
            if !truncate {
                assert_eq!(requests[1].rows.len(), 1);
                assert_eq!(requests[1].start, OffsetToken::new(10.into(), 2));
            }
        }
    }

    #[test]
    fn pending_state_collapses_targets_per_channel() {
        let table_id = TableId::new(1);
        let mut state = PendingDurabilityState::default();

        state.record(WorkerType::Apply, table_id, accepted_batch(10, 1, 2, 20)).unwrap();
        state.record(WorkerType::Apply, table_id, accepted_batch(10, 2, 3, 30)).unwrap();

        let target = &state.targets.get(&table_id).unwrap().target;
        assert_eq!(state.targets.len(), 1);
        assert_eq!(state.total.row_batches, 2);
        assert_eq!(state.total.bytes, 50);
        assert_eq!(target.target_offset, OffsetToken::new(10_u64.into(), 2));
        assert_eq!(target.rows, 5);
        assert_eq!(target.bytes, 50);
        assert_eq!(target.baseline_rows_inserted, 100);
    }

    #[test]
    fn pending_state_clears_committed_channels_from_global_totals() {
        let first_table_id = TableId::new(1);
        let second_table_id = TableId::new(2);
        let mut state = PendingDurabilityState::default();

        state.record(WorkerType::Apply, first_table_id, accepted_batch(10, 1, 2, 20)).unwrap();
        state.record(WorkerType::Apply, second_table_id, accepted_batch(11, 1, 3, 30)).unwrap();
        let target = state.targets[&first_table_id].target.clone();
        state.clear_committed(first_table_id, &target).unwrap();

        assert_eq!(state.targets.len(), 1);
        assert!(state.targets.contains_key(&second_table_id));
        assert_eq!(state.total.row_batches, 1);
        assert_eq!(state.total.bytes, 30);
    }

    #[test]
    fn pending_state_keeps_target_that_advanced_after_wait_snapshot() {
        let table_id = TableId::new(1);
        let mut state = PendingDurabilityState::default();

        state.record(WorkerType::Apply, table_id, accepted_batch(10, 1, 2, 20)).unwrap();
        let stale_committed_target = state.targets[&table_id].target.clone();
        state.record(WorkerType::Apply, table_id, accepted_batch(10, 2, 3, 30)).unwrap();
        state.clear_committed(table_id, &stale_committed_target).unwrap();

        let target = &state.targets.get(&table_id).unwrap().target;
        assert_eq!(target.target_offset, OffsetToken::new(10_u64.into(), 2));
        assert_eq!(target.rows, 5);
        assert_eq!(target.bytes, 50);
        assert_eq!(state.total.row_batches, 2);
        assert_eq!(state.total.bytes, 50);
    }

    #[test]
    fn pending_window_allows_single_oversized_batch_when_empty() {
        let table_id = TableId::new(1);
        let mut state = PendingDurabilityState::default();
        let owner = WorkerType::TableSync { table_id };

        assert!(!state.window(Some(owner)).would_exceed_limits(STREAMING_PENDING_MAX_BYTES + 1));
        state
            .record(owner, table_id, accepted_batch(10, 1, 1, STREAMING_PENDING_MAX_BYTES + 1))
            .unwrap();

        assert!(state.window(Some(owner)).limits_reached());
        assert!(state.window(Some(owner)).would_exceed_limits(1));
        assert!(state.window(None).limits_reached());
        assert!(!state.window(Some(WorkerType::Apply)).would_exceed_limits(1));
    }

    #[test]
    fn truncate_attempt_request_id_has_stable_encoding() {
        let truncate_offset = OffsetToken::new(0x1234_5678_9abc_def0_u64.into(), 42);
        let identity = TruncateAttemptIdentity {
            pipeline_id: &"17".into(),
            table_id: TableId::new(23),
            database: "TEST_DB",
            schema: "PUBLIC",
            table: "USERS",
            truncate_offset: &truncate_offset,
            channel_created_on_ms: 1_754_321_098_765,
            rows_inserted: 987_654,
        };

        assert_eq!(identity.request_id().to_string(), "f57cbf52-002a-5509-a5e7-670dd1ec603b");
    }

    #[test]
    fn truncate_attempt_request_id_changes_with_each_identity_component() {
        let truncate_offset = OffsetToken::new(100_u64.into(), 3);
        let other_truncate_offset = OffsetToken::new(100_u64.into(), 4);
        let identity = TruncateAttemptIdentity {
            pipeline_id: &"17".into(),
            table_id: TableId::new(23),
            database: "TEST_DB",
            schema: "PUBLIC",
            table: "USERS",
            truncate_offset: &truncate_offset,
            channel_created_on_ms: 1_754_321_098_765,
            rows_inserted: 987_654,
        };
        let expected = identity.request_id();
        let variants = [
            TruncateAttemptIdentity { pipeline_id: &"18".into(), ..identity },
            TruncateAttemptIdentity { table_id: TableId::new(24), ..identity },
            TruncateAttemptIdentity { database: "OTHER_DB", ..identity },
            TruncateAttemptIdentity { schema: "PRIVATE", ..identity },
            TruncateAttemptIdentity { table: "users", ..identity },
            TruncateAttemptIdentity { truncate_offset: &other_truncate_offset, ..identity },
            TruncateAttemptIdentity { channel_created_on_ms: 1_754_321_098_766, ..identity },
            TruncateAttemptIdentity { rows_inserted: 987_655, ..identity },
        ];

        for variant in variants {
            assert_ne!(variant.request_id(), expected);
        }
    }

    #[test]
    fn truncate_attempt_target_components_are_length_delimited() {
        let truncate_offset = OffsetToken::new(100_u64.into(), 3);
        let first = TruncateAttemptIdentity {
            pipeline_id: &"17".into(),
            table_id: TableId::new(23),
            database: "AB",
            schema: "C",
            table: "USERS",
            truncate_offset: &truncate_offset,
            channel_created_on_ms: 1_754_321_098_765,
            rows_inserted: 987_654,
        };
        let second = TruncateAttemptIdentity { database: "A", schema: "BC", ..first };

        assert_ne!(first.request_id(), second.request_id());
    }

    #[tokio::test]
    async fn blocked_setup_does_not_block_other_table_setup() {
        let auth = Arc::new(PendingTokenProvider::default());
        let client = test_client(Arc::clone(&auth));
        let mut first = Box::pin(client.prepare_existing_table(TableId::new(1), "FIRST", &[]));
        assert!(poll_once(first.as_mut()).is_pending());
        assert_eq!(auth.calls.load(Ordering::SeqCst), 1);

        let mut second = Box::pin(client.prepare_existing_table(TableId::new(2), "SECOND", &[]));
        assert!(poll_once(second.as_mut()).is_pending());
        assert_eq!(auth.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn blocked_setup_does_not_block_ready_channel() {
        let client = test_client(Arc::new(PendingTokenProvider::default()));
        let ready_id = TableId::new(2);
        let channel = Arc::new(Mutex::new(ChannelHandle::new(
            Arc::clone(&client.stream_client),
            client.pipeline_id.clone(),
            client.database.clone(),
            client.schema.clone(),
            "READY".to_owned(),
        )));
        client.channels.write().await.insert(ready_id, channel);

        let mut setup = Box::pin(client.prepare_existing_table(TableId::new(1), "FIRST", &[]));
        assert!(poll_once(setup.as_mut()).is_pending());

        let offset = OffsetToken::new(10.into(), 1);
        let mut lookup = Box::pin(client.is_offset_committed(ready_id, &offset));
        assert!(matches!(poll_once(lookup.as_mut()), Poll::Ready(Ok(false))));
    }

    #[tokio::test]
    async fn same_table_setup_waits_and_cancellation_releases_gate() {
        let auth = Arc::new(PendingTokenProvider::default());
        let client = test_client(Arc::clone(&auth));
        let table_id = TableId::new(1);
        let other = client.clone();
        let mut first = Box::pin(client.prepare_existing_table(table_id, "TABLE", &[]));
        let mut second = Box::pin(other.prepare_existing_table(table_id, "TABLE", &[]));
        assert!(poll_once(first.as_mut()).is_pending());
        assert!(poll_once(second.as_mut()).is_pending());
        assert_eq!(auth.calls.load(Ordering::SeqCst), 1);

        drop(first);
        assert!(poll_once(second.as_mut()).is_pending());
        assert_eq!(auth.calls.load(Ordering::SeqCst), 2);
        assert!(!client.has_channel(table_id).await);
    }

    #[tokio::test]
    async fn failed_setup_remains_retryable() {
        let client = test_client(Arc::new(UnusedTokenProvider));
        let table_id = TableId::new(1);
        for _ in 0..2 {
            let error = client.prepare_existing_table(table_id, "TABLE", &[]).await.unwrap_err();
            assert!(matches!(error, Error::Auth(_)));
            assert!(!client.has_channel(table_id).await);
        }
    }

    #[tokio::test]
    async fn waiting_setup_reuses_published_channel() {
        let client = test_client(Arc::new(UnusedTokenProvider));
        let table_id = TableId::new(1);
        let table = client.lock_table(table_id).await;
        let mut setup = Box::pin(client.prepare_existing_table(table_id, "TABLE", &[]));
        assert!(poll_once(setup.as_mut()).is_pending());

        // Model the first caller publishing while the second waits for its
        // gate.
        let channel = Arc::new(Mutex::new(ChannelHandle::new(
            Arc::clone(&client.stream_client),
            client.pipeline_id.clone(),
            client.database.clone(),
            client.schema.clone(),
            "TABLE".to_owned(),
        )));
        client.channels.write().await.insert(table_id, Arc::clone(&channel));
        drop(table);

        setup.await.unwrap();
        assert!(Arc::ptr_eq(&client.get_channel(table_id).await.unwrap(), &channel));
    }

    #[tokio::test]
    async fn reset_waits_for_setup_and_blocks_reopening_during_remote_drop() {
        let auth = Arc::new(PendingTokenProvider::default());
        let client = test_client(Arc::clone(&auth));
        let table_id = TableId::new(1);
        let mut setup = Box::pin(client.prepare_existing_table(table_id, "TABLE", &[]));
        assert!(poll_once(setup.as_mut()).is_pending());
        let mut reset = Box::pin(client.detach_table_for_copy(table_id, "TABLE", false, false));
        assert!(poll_once(reset.as_mut()).is_pending());

        drop(setup);
        let detached = reset.await.unwrap();
        assert!(!client.has_channel(table_id).await);
        let mut reopen = Box::pin(client.prepare_existing_table(table_id, "TABLE", &[]));
        assert!(poll_once(reopen.as_mut()).is_pending());
        assert_eq!(auth.calls.load(Ordering::SeqCst), 1);

        let mut remote_drop = Box::pin(client.drop_detached_table_for_copy(detached));
        assert!(poll_once(remote_drop.as_mut()).is_pending());
        assert_eq!(auth.calls.load(Ordering::SeqCst), 2);
        assert!(poll_once(reopen.as_mut()).is_pending());
        assert_eq!(auth.calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn detach_table_for_copy_retires_channel_and_pending_target() {
        let table_id = TableId::new(1);
        let table_name = "TEST_TABLE";
        let client = test_client(Arc::new(UnusedTokenProvider));
        let channel = Arc::new(Mutex::new(ChannelHandle::new(
            Arc::clone(&client.stream_client),
            client.pipeline_id.clone(),
            client.database.clone(),
            client.schema.clone(),
            table_name.to_owned(),
        )));
        client.channels.write().await.insert(table_id, channel);
        client.prepared_views.write().await.insert(table_id);
        client
            .pending_durability
            .lock()
            .record(WorkerType::TableSync { table_id }, table_id, accepted_batch(10, 1, 2, 20))
            .unwrap();

        let detached =
            client.detach_table_for_copy(table_id, table_name, false, false).await.unwrap();

        assert!(detached.channel.is_some());
        assert_eq!(detached.table_name, table_name);
        assert!(!client.channels.read().await.contains_key(&table_id));
        assert!(!client.prepared_views.read().await.contains(&table_id));
        {
            let pending = client.pending_durability.lock();
            assert!(pending.targets.is_empty());
            assert_eq!(pending.total.row_batches, 0);
            assert_eq!(pending.total.bytes, 0);
        }

        let error = client.drop_detached_table_for_copy(detached).await.unwrap_err();
        assert!(matches!(error, Error::Auth(_)));
        let mut next_setup = Box::pin(client.lock_table(table_id));
        assert!(poll_once(next_setup.as_mut()).is_ready());
    }

    /// A full update that changes a materializable primary key fails closed
    /// before any stream request is sent.
    #[tokio::test]
    async fn full_update_primary_key_change_fails_closed_before_append() {
        let (destination, stream, schemas, _) = recording_destination(1, false).await;
        let schema = &schemas[0];
        let error = write_events(
            &destination,
            WriteEventsDurability::RequireDurable,
            vec![
                insert_event(schema, 0),
                Event::Update(UpdateEvent {
                    commit_lsn: 10.into(),
                    tx_ordinal: 1,
                    replicated_table_schema: schema.clone(),
                    old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(1)]))),
                    updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                        Cell::I32(2),
                        Cell::String("updated".to_owned()),
                    ])),
                }),
            ],
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind(), etl::error::ErrorKind::SourceReplicaIdentityError);
        assert!(stream.requests.lock().unwrap().is_empty());
        destination.shutdown().await.unwrap();
    }

    /// Replaying an already-committed key-changing update must skip it during
    /// offset reconciliation before normalization runs, while still appending
    /// subsequent new events.
    #[tokio::test]
    async fn replaying_committed_key_changing_update_skips_before_normalization() {
        let (destination, stream, schemas, _) = recording_destination(1, false).await;
        let schema = &schemas[0];
        let committed_offset = OffsetToken::new(10.into(), 1);
        destination.shutdown().await.unwrap();

        // Simulate an upgraded ETL restart where an earlier version already
        // committed the key-changing update at `10/1` to Snowflake.
        stream.statuses.lock().unwrap().get_mut("table_1").unwrap().offset_token =
            Some(committed_offset);
        let restarted_client = recording_client(Arc::clone(&stream));
        let store = TestStore::new();
        prepare_recording_table(&restarted_client, &store, schema, "table_1".to_owned()).await;
        let restarted = Destination::new(restarted_client, store);

        let status = write_events(
            &restarted,
            WriteEventsDurability::RequireDurable,
            vec![
                Event::Update(UpdateEvent {
                    commit_lsn: 10.into(),
                    tx_ordinal: 1,
                    replicated_table_schema: schema.clone(),
                    old_table_row: Some(OldTableRow::Key(TableRow::new(vec![Cell::I32(1)]))),
                    updated_table_row: UpdatedTableRow::Full(TableRow::new(vec![
                        Cell::I32(2),
                        Cell::String("updated".to_owned()),
                    ])),
                }),
                insert_event(schema, 2),
            ],
        )
        .await
        .unwrap();
        assert_eq!(status, DestinationWriteStatus::Durable);
        restarted.shutdown().await.unwrap();

        let requests = stream.requests.lock().unwrap();
        let rows: Vec<_> = requests.iter().flat_map(|request| &request.rows).collect();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["_cdc_operation"], "insert");
        assert_eq!(rows[0]["_cdc_sequence_number"], OffsetToken::new(10.into(), 2).to_string());
    }
}
