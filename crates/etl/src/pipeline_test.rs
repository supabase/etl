use std::{net::TcpListener, num::NonZeroUsize};

use tokio::time::timeout;

use super::*;
use crate::{
    runtime::{BatchMemoryGovernor, TableSyncWorker},
    store::{PostgresStore, StateStore},
    test_utils::{
        memory_destination::MemoryDestination, notifying_store::NotifyingStore,
        pipeline::PipelineBuilder,
    },
};

/// Release an ephemeral loopback port so the kernel refuses the source
/// connection.
fn unreachable_source() -> Pipeline<NotifyingStore, MemoryDestination<NotifyingStore>> {
    let port = TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port();
    let config = serde_json::from_value(serde_json::json!({
        "host": "localhost", "port": port, "name": "test",
        "username": "test", "tls": {"enabled": false, "trusted_root_certs": ""}
    }))
    .unwrap();
    let store = NotifyingStore::new();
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
    let store = NotifyingStore::new();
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
