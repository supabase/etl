use std::error::Error;

use etl_config::shared::{TcpKeepaliveConfig, TlsConfig};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    spawn,
    sync::oneshot,
    time::{Instant, pause, resume, timeout, timeout_at},
};
use tokio_util::task::AbortOnDropHandle;

use super::*;
use crate::error::Retryability;

/// An accepted socket with no authentication response must respect the
/// whole-connection deadline and close for both replication and copy
/// clients.
#[tokio::test]
async fn stalled_startup_times_out_and_closes_socket() {
    for kind in [ConnectionKind::Replication, ConnectionKind::Child] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let config = PgConnectionConfig {
            host: "127.0.0.1".to_owned(),
            hostaddr: None,
            port: listener.local_addr().unwrap().port(),
            name: "unused".to_owned(),
            username: "unused".to_owned(),
            password: None,
            tls: TlsConfig { enabled: false, trusted_root_certs: String::new() },
            keepalive: TcpKeepaliveConfig::default(),
        };
        let config = PgReplicationConnectionConfig::new(
            config,
            replication_options(APP_NAME_REPLICATOR_REPLICATION.to_owned()),
        )
        .unwrap();

        // Keep the observer independent, with one second of scheduling
        // tolerance.
        let deadline = Instant::now() + Duration::from_secs(31);
        let connection =
            AbortOnDropHandle::new(spawn(PgReplicationClient::connect_with_kind(config, kind)));

        let (mut socket, _) =
            timeout(Duration::from_secs(5), listener.accept()).await.unwrap().unwrap();
        let startup_len = socket.read_u32().await.unwrap();
        let mut startup = vec![0; usize::try_from(startup_len - 4).unwrap()];
        socket.read_exact(&mut startup).await.unwrap();

        // Pause only after the server has observed startup, so the test
        // exercises authentication waiting rather than a TCP race.
        pause();
        let result = timeout_at(deadline, connection).await;
        resume();

        let error = result.unwrap().unwrap().err().unwrap();
        assert_eq!(error.kind(), ErrorKind::SourceConnectionFailed);
        assert_eq!(error.retryability(), Retryability::Retryable);
        assert!(error.source().is_some());
        assert!(!error.is_postgres_dial_failure());
        assert_eq!(error.description(), Some("Postgres connection timed out"));

        let mut remaining = Vec::new();
        assert_eq!(
            timeout(Duration::from_secs(5), socket.read_to_end(&mut remaining))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }
}

/// Certificate-less bundles fail before a crypto provider or connection
/// is needed, including nonblank input silently skipped by the PEM parser.
#[test]
fn tls_client_config_rejects_bundles_without_certificates() {
    // These PEM payloads contain a dummy byte; their labels are filtered
    // out before certificate DER parsing.
    for (case, trusted_root_certs) in [
        ("empty", ""),
        ("whitespace", " \t\r\n"),
        ("plain_text", "placeholder-certificate"),
        (
            "trusted_certificate",
            "-----BEGIN TRUSTED CERTIFICATE-----\nAA==\n-----END TRUSTED CERTIFICATE-----\n",
        ),
        ("private_key", "-----BEGIN PRIVATE KEY-----\nAA==\n-----END PRIVATE KEY-----\n"),
    ] {
        let err = tls_client_config_from_root_certs(trusted_root_certs).unwrap_err();

        assert_eq!(err.kind(), ErrorKind::ConfigError, "{case}");
        assert_eq!(
            err.description(),
            Some("Source TLS trust bundle contains no certificates"),
            "{case}"
        );
    }
}

/// Closing the owner channel must release a socket even when the server
/// never responds to an already-dispatched query.
#[tokio::test]
async fn dropping_client_and_observers_stops_stalled_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (query_tx, query_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let startup_len = socket.read_u32().await.unwrap();
        let mut startup = vec![0; usize::try_from(startup_len - 4).unwrap()];
        socket.read_exact(&mut startup).await.unwrap();
        // AuthenticationOk followed by ReadyForQuery completes startup.
        socket.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I").await.unwrap();
        assert_eq!(socket.read_u8().await.unwrap(), b'Q');
        let query_len = socket.read_u32().await.unwrap();
        let mut query = vec![0; usize::try_from(query_len - 4).unwrap()];
        socket.read_exact(&mut query).await.unwrap();
        query_tx.send(()).unwrap();
        // Deliberately omit a response. Only owner cancellation can close
        // this connection while its query remains outstanding.
        let mut remainder = Vec::new();
        socket.read_to_end(&mut remainder).await.unwrap();
    });
    let (client, connection) = Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("unused")
        .dbname("unused")
        .ssl_mode(tokio_postgres::config::SslMode::Disable)
        .connect(NoTls)
        .await
        .unwrap();
    let observer = spawn_postgres_connection::<NoTls>(connection);
    let mut query = Box::pin(client.simple_query("select 1"));
    tokio::select! {
        result = &mut query => panic!("Query completed without a server response: {result:?}"),

        _ = query_rx => {}
    }
    drop(query);
    drop(client);
    drop(observer);

    tokio::time::timeout(Duration::from_secs(5), server).await.unwrap().unwrap();
}

/// Replication bounds lock waits without limiting copy duration or idle
/// snapshots.
#[test]
fn replication_timeout_defaults() {
    let options = replication_options(APP_NAME_REPLICATOR_REPLICATION.to_owned());
    assert_eq!(options.lock_timeout, 30_000);
    assert_eq!(options.statement_timeout, 0);
    assert_eq!(options.idle_in_transaction_session_timeout, 0);
}

#[test]
fn replication_base_name_fits_worker_suffix_without_clamping() {
    // --- GIVEN: a worker suffix with pipeline id and table oid summing to
    // 15 digits, the documented no-clamp bound for the replication
    // base name ---
    let name = table_sync_worker_application_name(
        APP_NAME_REPLICATOR_REPLICATION,
        99_999,
        TableId::new(u32::MAX),
    );

    // --- THEN: the name fits Postgres's 63-byte limit with the base intact
    // ---
    assert!(name.len() <= 63, "worker application_name '{name}' exceeds Postgres limit");
    assert!(name.starts_with(APP_NAME_REPLICATOR_REPLICATION));
}
