use std::time::Duration;

use etl_config::shared::{PgConnectionConfig, TcpKeepaliveConfig, TlsConfig};
use tokio::sync::oneshot;
use tokio_util::task::AbortOnDropHandle;

use crate::{
    error::ErrorKind,
    replication::{ReplicationLagMonitor, table_sync::monitor::TableSyncMonitor},
    schema::TableId,
};

/// A failed monitor wakes its copy owner instead of leaving it waiting on
/// an invalidation notification that can no longer arrive.
#[tokio::test]
async fn monitor_panic_interrupts_invalidation_wait() {
    let (sender, receiver) = oneshot::channel();
    let handle = tokio::spawn(async move {
        let _sender = sender;
        panic!("Test table copy monitor panic");
    });
    let mut monitor =
        TableSyncMonitor { handle: AbortOnDropHandle::new(handle), slot_invalidated_rx: receiver };

    let error = tokio::time::timeout(Duration::from_secs(1), monitor.wait_for_slot_invalidated())
        .await
        .unwrap()
        .unwrap_err();

    assert_eq!(error.kind(), ErrorKind::TaskPanic);
}

/// Owner shutdown interrupts sampling blocked on a database handshake.
#[tokio::test]
async fn stop_interrupts_pending_sample() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let connection = PgConnectionConfig {
        host: "127.0.0.1".into(),
        hostaddr: None,
        port: listener.local_addr().unwrap().port(),
        name: "unused".into(),
        username: "unused".into(),
        password: None,
        tls: TlsConfig::disabled(),
        keepalive: TcpKeepaliveConfig::default(),
    };
    let interval = Duration::from_secs(60);
    let pool = ReplicationLagMonitor::new("1".into(), &connection, interval);
    let monitor = TableSyncMonitor::spawn(TableId::new(1), "unused".into(), pool, interval);

    // Accept the sampler's connection without answering its handshake.
    let (_connection, _) =
        tokio::time::timeout(Duration::from_secs(1), listener.accept()).await.unwrap().unwrap();
    tokio::time::timeout(Duration::from_secs(1), monitor.stop()).await.unwrap().unwrap();
}
