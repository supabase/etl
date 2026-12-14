//! Core pipeline orchestration and execution.
//!
//! Contains the main [`Pipeline`] struct that coordinates Postgres logical
//! replication with destination systems. Manages worker lifecycles, shutdown
//! coordination, and error handling.

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, OnceLock},
    time::Duration,
};

use etl_config::shared::{
    Validate, validate_copy_concurrency, validate_source_tls_config,
    validate_table_error_retry_delay_ms,
};
use etl_postgres::slots::EtlReplicationSlot;
use tokio::{
    sync::{Mutex, Semaphore, watch},
    time::Instant,
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tracing::{debug, info, warn};

use crate::{
    bail,
    config::PipelineConfig,
    destination::PipelineDestination,
    error::{ErrorKind, EtlResult},
    etl_error,
    observability::register_metrics,
    postgres::{
        client::{PgReplicationClient, SlotCreationMonitor},
        migrations,
    },
    replication::{DurabilityMonitor, ReplicationLagMonitor, state::TableState},
    runtime::{ApplyWorker, ApplyWorkerHandle, MemoryMonitor, TableSyncWorkerPool},
    store::{DetachedTableOutcome, PipelineStore},
    task::abort_and_join,
};

mod identity;

pub use etl_postgres::slots::{PipelineIdError, validate_pipeline_id};
pub use identity::PipelineId;

/// Task ownership transferred together so a failed or cancelled wait drops
/// every remaining pipeline-owned handle.
#[derive(Debug)]
struct PipelineTasks {
    /// Handle for the running apply worker.
    apply_worker: ApplyWorkerHandle,
    /// Pool that owns all table sync worker tasks.
    pool: Arc<TableSyncWorkerPool>,
    /// Sampler owned independently of the readings shared with workers.
    memory_monitor_task: AbortOnDropHandle<()>,
    /// Single source sampler shared by copy and CDC worker registrations.
    replication_lag_sampler_task: AbortOnDropHandle<()>,
    /// Independent observer of pending main apply-worker destination work.
    durability_metrics_task: AbortOnDropHandle<()>,
    /// Independent observer of pending main and table-sync slot creation.
    slot_creation_metrics_task: AbortOnDropHandle<()>,
}

/// Internal state tracking for pipeline lifecycle.
///
/// Tracks whether the pipeline has been started and maintains handles to
/// running workers. The pipeline can only be in one of these states at a time.
#[derive(Debug)]
enum PipelineState {
    /// Pipeline has been created but not yet started.
    NotStarted,
    /// Pipeline has started; its tasks may have moved to the completion waiter.
    Started {
        /// Resources transferred to the first completion waiter.
        tasks: Mutex<Option<PipelineTasks>>,
    },
}

/// Core ETL pipeline that orchestrates Postgres logical replication.
///
/// A [`Pipeline`] represents a complete ETL workflow connecting a Postgres
/// publication to a destination. It manages source preparation, initial table
/// copies, streaming replication, worker coordination, and graceful shutdown.
///
/// The pipeline operates in two main phases:
/// 1. **Initial table synchronization** - Copies existing data from source
///    tables
/// 2. **Continuous replication** - Streams ongoing changes from the replication
///    log
///
/// Multiple table sync workers run in parallel during the initial stage, while
/// a single apply worker processes replication streams for tables that were
/// already copied.
///
/// Dropping the pipeline aborts its workers and background monitors.
/// Use [`Pipeline::shutdown_and_wait`] to drain writes and finish destination
/// cleanup before returning.
#[derive(Debug)]
pub struct Pipeline<S, D> {
    pipeline_id: PipelineId,
    config: Arc<PipelineConfig>,
    store: S,
    destination: D,
    state: PipelineState,
    source_network_failures: watch::Sender<()>,
    shutdown_token: CancellationToken,
    /// Time of the first shutdown request; repeated requests cannot extend it.
    shutdown_started: OnceLock<Instant>,
}

impl<S, D> Pipeline<S, D>
where
    S: PipelineStore,
    D: PipelineDestination,
{
    /// Creates a new pipeline with the given configuration.
    ///
    /// The pipeline is initially in the not-started state and must be
    /// explicitly started using [`Pipeline::start`]. The store tracks persisted
    /// replication checkpoints, table schemas, destination table metadata, and
    /// table lifecycle state, while the destination receives replicated data.
    /// The pipeline ID is extracted from the configuration, ensuring
    /// consistency between pipeline identity and configuration settings.
    pub fn new(config: PipelineConfig, store: S, destination: D) -> Self {
        // Register metrics here during pipeline creation to avoid burdening the
        // users of etl crate to explicitly calling it. Since this method is
        // safe to call multiple times, it is ok even if there are multiple
        // pipelines created.
        register_metrics();

        Self {
            pipeline_id: PipelineId::from(&config.id),
            config: Arc::new(config),
            store,
            destination,
            state: PipelineState::NotStarted,
            source_network_failures: watch::Sender::new(()),
            shutdown_token: CancellationToken::new(),
            shutdown_started: OnceLock::new(),
        }
    }

    /// Returns the unique identifier for this pipeline.
    pub fn id(&self) -> PipelineId {
        self.pipeline_id.clone()
    }

    /// Subscribes to failed source TCP connection attempts in running workers.
    ///
    /// Notifications coalesce. Use the receiver's `changed()` method to wait
    /// without holding a watch borrow. For startup errors from
    /// [`Self::start`], inspect
    /// [`crate::error::EtlError::is_postgres_dial_failure`].
    pub fn subscribe_source_network_failures(&self) -> watch::Receiver<()> {
        self.source_network_failures.subscribe()
    }

    /// Starts the pipeline and begins replication processing.
    ///
    /// This method initializes the connection to Postgres, prepares every
    /// store cache, creates the table synchronization worker pool, and starts
    /// the apply worker for processing replication stream events.
    ///
    /// An invalid pipeline ID, invalid copy concurrency, an unsupported retry
    /// delay, invalid slot options, or a blank trust
    /// bundle with source TLS enabled returns [`ErrorKind::ConfigError`]
    /// before any startup work.
    /// After this method succeeds, subsequent calls return
    /// [`ErrorKind::InvalidState`] without performing any startup work.
    pub async fn start(&mut self) -> EtlResult<()> {
        if !matches!(&self.state, PipelineState::NotStarted) {
            bail!(ErrorKind::InvalidState, "Pipeline has already been started");
        }

        validate_pipeline_id(self.pipeline_id.as_str()).map_err(
            |err| etl_error!(ErrorKind::ConfigError, "Invalid pipeline ID", source: err),
        )?;

        validate_copy_concurrency(
            self.config.max_table_sync_workers,
            self.config.max_copy_connections_per_table,
        )
        .map_err(
            |err| etl_error!(ErrorKind::ConfigError, "Invalid copy concurrency", source: err),
        )?;
        validate_source_tls_config(&self.config.pg_connection.tls).map_err(|err| {
            etl_error!(ErrorKind::ConfigError, "Invalid source TLS configuration", source: err)
        })?;
        validate_table_error_retry_delay_ms(self.config.table_error_retry_delay_ms).map_err(
            |err| etl_error!(ErrorKind::ConfigError, "Invalid table error retry delay", source: err),
        )?;
        self.config.replication_slot.validate().map_err(|err| {
            etl_error!(ErrorKind::ConfigError, "Invalid replication slot configuration", source: err)
        })?;

        info!(
            publication_name = %self.config.publication_name,
            pipeline_id = %self.pipeline_id,
            "starting pipeline"
        );

        // Source migrations install schema helper functions and DDL event
        // triggers used by all stores. Creating the `ddl_command_end` event
        // trigger requires superuser, so this is gated: a de-elevated role can
        // disable it and have an admin install the source objects out-of-band.
        if self.config.run_source_migrations {
            migrations::run_source_migrations(&self.config.pg_connection).await?;
        } else {
            warn!(
                "skipping source migrations (run_source_migrations = false); the source schema \
                 helpers and ddl event trigger must be installed out-of-band"
            );
        }

        // We create the first connection to Postgres.
        let replication_client =
            PgReplicationClient::connect(self.config.pg_connection.clone()).await?;

        // Load every store cache before reconciling table states or starting
        // destinations and workers.
        self.store.load_cache().await?;

        // Reconcile the cached table states with current publication
        // membership.
        self.initialize_table_states(&replication_client).await?;

        // We then let destinations perform their startup sequence if any.
        self.destination.startup().await?;

        // We create the table sync workers pool to manage all table sync
        // workers in a central place.
        let pool = Arc::new(TableSyncWorkerPool::new());

        // We create the permits semaphore which is used to control how many
        // table sync workers can be running at the same time.
        let table_sync_worker_permits =
            Arc::new(Semaphore::new(usize::from(self.config.max_table_sync_workers.get())));

        // Share one lazy source SQL pool and one sampler across all copy and
        // CDC workers without using their replication connections.
        let replication_lag_monitor = ReplicationLagMonitor::new(
            self.pipeline_id.clone(),
            &self.config.pg_connection,
            Duration::from_millis(self.config.replication_lag_refresh_interval_ms.get()),
        );

        let replication_lag_sampler_task =
            replication_lag_monitor.spawn_replication_lag_metrics_task();

        // Start memory monitoring only after fallible startup work completes.
        // From this point onward, the monitor is owned by the started pipeline
        // and Pipeline::wait joins its refresh task after shutdown.
        let (memory_monitor, memory_monitor_task) = MemoryMonitor::spawn(
            self.config.memory_backpressure.clone(),
            self.config.memory_refresh_interval_ms,
        );

        let durability_monitor = DurabilityMonitor::new(self.pipeline_id.clone());
        let durability_metrics_task = durability_monitor.spawn_durability_metrics_task();
        let slot_creation_monitor = SlotCreationMonitor::new(self.pipeline_id.clone());
        let slot_creation_metrics_task = slot_creation_monitor.spawn_slot_creation_metrics_task();

        // We create and start the apply worker.
        let apply_worker = ApplyWorker::new(
            self.pipeline_id.clone(),
            Arc::clone(&self.config),
            Arc::clone(&pool),
            self.source_network_failures.clone(),
            self.store.clone(),
            self.destination.clone(),
            replication_lag_monitor,
            durability_monitor,
            slot_creation_monitor,
            self.shutdown_token.clone(),
            table_sync_worker_permits,
            memory_monitor,
        )
        .spawn();

        self.state = PipelineState::Started {
            tasks: Mutex::new(Some(PipelineTasks {
                apply_worker,
                pool,
                memory_monitor_task,
                replication_lag_sampler_task,
                durability_metrics_task,
                slot_creation_metrics_task,
            })),
        };

        Ok(())
    }

    /// Waits for the pipeline to complete all processing and terminate.
    ///
    /// If the pipeline was never started, this returns immediately. After
    /// startup, only one waiter can take ownership of its tasks. This method
    /// borrows the pipeline so its owner can request shutdown while waiting.
    ///
    /// Joins apply and table sync workers and shuts down the destination while
    /// samplers remain alive, then stops and joins the samplers. Optional
    /// sampler failures are logged without stopping replication. Worker and
    /// destination failures propagate without further cleanup. On
    /// failure or cancellation of this future, remaining owned handles
    /// request abort on drop without awaiting further cleanup.
    /// Destination-owned resources, including ownership cycles, may still
    /// require explicit teardown.
    ///
    /// Once shutdown is requested, workers get at most
    /// [`PipelineConfig::shutdown_drain_timeout_ms`] to drain. At the deadline
    /// they are cancelled and joined, then destination teardown runs with the
    /// last durable checkpoint intact. Destination implementations must stop
    /// abandoned writes and join their native work in that hook.
    pub async fn wait(&self) -> EtlResult<()> {
        let PipelineState::Started { tasks } = &self.state else {
            warn!("pipeline was not started, skipping wait");

            return Ok(());
        };

        // We get all pipeline tasks that we will wait on.
        let Some(PipelineTasks {
            apply_worker,
            pool,
            memory_monitor_task,
            replication_lag_sampler_task,
            durability_metrics_task,
            slot_creation_metrics_task,
        }) = tasks.lock().await.take()
        else {
            bail!(ErrorKind::InvalidState, "Pipeline wait has already been called");
        };

        // Cancellation must reach workers even when an error or a dropped
        // waiter skips the successful teardown sequence.
        let _shutdown_guard = self.shutdown_token.clone().drop_guard();

        let force_stop = CancellationToken::new();
        let workers = async {
            debug!("waiting for apply worker to complete");
            apply_worker.wait(&force_stop).await?;
            self.shutdown();

            debug!("waiting for table sync workers to complete");
            pool.wait_all(&force_stop).await
        };
        tokio::pin!(workers);

        // Keep ownership of the completion future through escalation. Dropping
        // it would request abort without joining the workers, and could skip
        // destination cleanup while native writes are still running.
        let forced = tokio::select! {
            biased;

            result = &mut workers => {
                result?;
                false
            }

            () = self.wait_for_drain_deadline() => {
                warn!(
                    drain_timeout_ms = self.config.shutdown_drain_timeout_ms,
                    "pipeline shutdown drain deadline reached, cancelling workers for replay"
                );
                force_stop.cancel();
                workers.await?;
                true
            }
        };
        info!(forced, "pipeline workers stopped, starting destination teardown");
        let cleanup_started = Instant::now();
        self.destination.shutdown().await?;
        info!(
            cleanup_elapsed_ms = cleanup_started.elapsed().as_millis() as u64,
            "pipeline destination teardown completed"
        );

        // Optional monitors must not turn successful replication into failure.
        for (task_name, task) in [
            ("replication lag sampler", replication_lag_sampler_task),
            ("durability monitor", durability_metrics_task),
            ("slot creation monitor", slot_creation_metrics_task),
            ("memory monitor", memory_monitor_task),
        ] {
            debug!(task_name, "stopping optional background task");

            if let Err(error) = abort_and_join(task).await {
                warn!(task_name, error = %error, "failed to join optional background task");
            }
        }

        info!(
            forced,
            shutdown_elapsed_ms =
                self.shutdown_started.get().map(|start| start.elapsed().as_millis() as u64),
            "pipeline shutdown completed"
        );
        Ok(())
    }

    /// Initiates graceful shutdown of the pipeline.
    ///
    /// Cancels the shared shutdown token. Apply loops stop new intake and
    /// drain pending destination writes within
    /// [`PipelineConfig::shutdown_drain_timeout_ms`], or abandon them for
    /// replay when [`PipelineConfig::drain_on_shutdown`] is disabled;
    /// initial sync workers interrupt their copy waits and stop. The
    /// request is retained even if no workers have started yet. Repeated
    /// requests are harmless.
    ///
    /// This method returns immediately without waiting for workers to stop.
    ///
    /// Use [`Pipeline::wait`] after calling this method to wait for complete
    /// shutdown.
    pub fn shutdown(&self) {
        info!("initiating pipeline shutdown");

        self.shutdown_started.get_or_init(Instant::now);
        self.shutdown_token.cancel();

        info!("shutdown signal sent to all workers");
    }

    /// Waits for the drain budget measured from the first shutdown request,
    /// even when the completion waiter starts later.
    async fn wait_for_drain_deadline(&self) {
        self.shutdown_token.cancelled().await;
        // An internal drop guard may cancel the token without a public
        // shutdown request. It still must not leave a live waiter unbounded.
        let started = *self.shutdown_started.get_or_init(Instant::now);
        tokio::time::sleep_until(
            started + Duration::from_millis(self.config.shutdown_drain_timeout_ms),
        )
        .await;
    }

    /// Initiates shutdown and waits for complete pipeline termination.
    ///
    /// This convenience method combines [`Pipeline::shutdown`] and
    /// [`Pipeline::wait`] to provide a single call that both initiates
    /// shutdown and waits for completion. Returns any errors encountered
    /// during the shutdown process. If startup failed or was cancelled before
    /// workers were spawned, still shuts down the constructed destination.
    pub async fn shutdown_and_wait(self) -> EtlResult<()> {
        self.shutdown();

        // If the pipeline was not started, we invoke the destination shutdown
        // directly here, otherwise it's done inside the `wait` method.
        if matches!(self.state, PipelineState::NotStarted) {
            return self.destination.shutdown().await;
        }

        self.wait().await
    }

    /// Initializes table states for tables in the publication and purges state
    /// for tables removed from it.
    ///
    /// Ensures each table currently in the Postgres publication has a
    /// corresponding table state; tables without existing states are
    /// initialized to [`TableState::Init`].
    ///
    /// Also detects tables for which we have stored state but are no longer
    /// part of the publication, deletes their stored state (replication state,
    /// destination table metadata, table schemas, and durable table-sync
    /// progress), and performs best-effort cleanup of their table sync
    /// replication slots. An explicit cleanup request also drops the matching
    /// destination generation before its mapping is forgotten.
    async fn initialize_table_states(
        &self,
        replication_client: &PgReplicationClient,
    ) -> EtlResult<()> {
        // We need to make sure that the publication exists.
        if !replication_client.publication_exists(&self.config.publication_name).await? {
            bail!(
                ErrorKind::ConfigError,
                "Missing publication",
                format!(
                    "The publication '{}' does not exist in the database",
                    self.config.publication_name
                )
            );
        }

        let mut publication_table_ids =
            replication_client.get_publication_table_ids(&self.config.publication_name).await?;
        let mut pending: HashMap<_, _> = self
            .store
            .pending_detached_tables()
            .await?
            .into_iter()
            .map(|request| (request.table_id, request))
            .collect();
        // Detach and enqueue commit together. Refresh a stale membership sample
        // before treating a still-published request as an external
        // reattachment.
        if publication_table_ids.iter().any(|id| pending.contains_key(id)) {
            publication_table_ids =
                replication_client.get_publication_table_ids(&self.config.publication_name).await?;
        }

        info!(
            publication_name = %self.config.publication_name,
            table_count = publication_table_ids.len(),
            "publication tables loaded"
        );

        let table_states = self.store.get_table_states().await?;

        // Initialize states for newly added tables in the publication.
        for table_id in &publication_table_ids {
            if !table_states.contains_key(table_id) {
                self.store.update_table_state(*table_id, TableState::Init).await?;
            }
        }

        let publication_set: HashSet<_> = publication_table_ids.into_iter().collect();
        let candidates: HashSet<_> = table_states.keys().chain(pending.keys()).copied().collect();
        for table_id in candidates {
            let request = pending.remove(&table_id);
            if publication_set.contains(&table_id) {
                if let Some(request) = request {
                    self.store
                        .finish_detached_table(&request, DetachedTableOutcome::Superseded)
                        .await?;
                    info!(table_id = table_id.0, operation_id = %request.operation_id, "preserved reattached table");
                }
                continue;
            }

            // Keep the mapping until the scoped drop succeeds. A retry can
            // finish the receipt even if the table state was already cleared.
            let outcome = match request.as_ref() {
                Some(request) => Some(self.destination.drop_detached_table(request).await?),
                None => None,
            };
            self.store.delete_table_state(table_id).await?;
            let slot_name: String =
                EtlReplicationSlot::for_table_sync_worker(&self.pipeline_id, table_id)
                    .try_into()?;
            replication_client.delete_slot_if_exists(&slot_name).await?;
            if let (Some(request), Some(outcome)) = (request, outcome) {
                self.store.finish_detached_table(&request, outcome).await?;
                info!(table_id = table_id.0, operation_id = %request.operation_id, ?outcome, "completed detached table cleanup");
            }
            info!(
                table_id = table_id.0,
                slot_name,
                "purged stored state and table sync slot for table removed from publication"
            );
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{net::TcpListener, num::NonZeroUsize};

    use tokio::time::timeout;

    use super::*;
    use crate::{
        runtime::{BatchMemoryGovernor, TableSyncWorker},
        schema::TableId,
        store::{PostgresStore, StateStore},
        test_utils::{
            memory_destination::MemoryDestination, pipeline::PipelineBuilder, store::TestStore,
        },
    };

    /// Release an ephemeral loopback port so the kernel refuses the source
    /// connection.
    fn unreachable_source() -> Pipeline<TestStore, MemoryDestination<TestStore>> {
        let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
        let config = serde_json::from_value(serde_json::json!({
            "host": "localhost", "port": port, "name": "test",
            "username": "test", "tls": {"enabled": false, "trusted_root_certs": ""}
        }))
        .unwrap();
        let store = TestStore::new();
        PipelineBuilder::new(
            config,
            "1",
            "test".to_owned(),
            store.clone(),
            MemoryDestination::new(store),
        )
        .build()
    }

    #[tokio::test]
    async fn source_network_failure_reaches_store_and_both_pipeline_startup_dials() {
        let mut pipeline = unreachable_source();
        for pin in [None, Some("127.0.0.1".parse().unwrap())] {
            Arc::make_mut(&mut pipeline.config).pg_connection.hostaddr = pin;
            let store =
                PostgresStore::new("1", pipeline.config.pg_connection.clone()).await.unwrap_err();
            assert_eq!(store.kind(), ErrorKind::SourceError);
            assert!(store.is_postgres_dial_failure());
            for migrate in [true, false] {
                Arc::make_mut(&mut pipeline.config).run_source_migrations = migrate;
                let error = pipeline.start().await.unwrap_err();
                assert_eq!(error.kind(), ErrorKind::SourceConnectionFailed);
                assert!(error.is_postgres_dial_failure());
            }
        }
    }

    #[tokio::test]
    async fn source_network_failure_is_reported_from_each_worker_retry() {
        let pipeline = unreachable_source();
        let mut failures = pipeline.subscribe_source_network_failures();
        let id = pipeline.id();
        let lag = ReplicationLagMonitor::new(
            id.clone(),
            &pipeline.config.pg_connection,
            Duration::from_secs(1),
        );
        let slots = SlotCreationMonitor::new(id.clone());
        let memory = MemoryMonitor::new_for_test();
        let permits = Arc::new(Semaphore::new(1));
        let pool = Arc::new(TableSyncWorkerPool::new());
        let shutdown = CancellationToken::new();
        let apply = ApplyWorker::new(
            id.clone(),
            Arc::clone(&pipeline.config),
            Arc::clone(&pool),
            pipeline.source_network_failures.clone(),
            pipeline.store.clone(),
            pipeline.destination.clone(),
            lag.clone(),
            DurabilityMonitor::new(id.clone()),
            slots.clone(),
            shutdown.clone(),
            Arc::clone(&permits),
            memory.clone(),
        )
        .spawn();

        for _ in 0..2 {
            timeout(Duration::from_secs(5), failures.changed()).await.unwrap().unwrap();
        }
        shutdown.cancel();
        apply.wait(&CancellationToken::new()).await.unwrap();

        let table_id = TableId::new(42);
        pipeline.store.update_table_state(table_id, TableState::Init).await.unwrap();
        let shutdown = CancellationToken::new();
        let governor = BatchMemoryGovernor::new(id.clone(), memory.clone(), 0.2, NonZeroUsize::MIN);
        let worker = TableSyncWorker::new(
            id,
            pipeline.config,
            pipeline.source_network_failures,
            table_id,
            pipeline.store,
            pipeline.destination,
            lag,
            slots,
            shutdown.clone(),
            permits,
            memory,
            governor,
        );
        Box::pin(worker.spawn_into_pool(&pool)).await.unwrap();
        for _ in 0..2 {
            timeout(Duration::from_secs(5), failures.changed()).await.unwrap().unwrap();
        }
        shutdown.cancel();
        pool.wait_all(&CancellationToken::new()).await.unwrap();
    }

    /// A late waiter and repeated stop requests share the original deadline.
    #[tokio::test(start_paused = true)]
    async fn shutdown_deadline_starts_at_first_request() {
        let config = serde_json::from_value(serde_json::json!({
            "host": "localhost", "port": 5430, "name": "test", "username": "postgres",
            "password": null, "tls": { "enabled": false, "trusted_root_certs": "" }
        }))
        .unwrap();
        let store = TestStore::new();
        let pipeline = PipelineBuilder::new(
            config,
            "1",
            "test".to_owned(),
            store.clone(),
            MemoryDestination::new(store),
        )
        .with_shutdown_drain_timeout_ms(30_000)
        .build();
        let started = Instant::now();
        pipeline.shutdown();
        tokio::time::advance(Duration::from_secs(20)).await;
        pipeline.shutdown();
        pipeline.wait_for_drain_deadline().await;
        assert_eq!(started.elapsed(), Duration::from_secs(30));
        // A waiter started after expiry must not receive another budget.
        tokio::time::advance(Duration::from_secs(5)).await;
        pipeline.wait_for_drain_deadline().await;
        assert_eq!(started.elapsed(), Duration::from_secs(35));
    }
}
