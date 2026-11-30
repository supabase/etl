//! TCP relay that stands in for a slow or unresponsive source database.

use std::{
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpListener, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::watch,
    task::JoinSet,
};
use tokio_util::task::AbortOnDropHandle;

use crate::config::PgConnectionConfig;

/// Copies bytes in one direction until either side closes.
///
/// A stalled connection holds what it read, like a peer that stopped
/// responding without closing its socket.
async fn forward(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    mut stalled: watch::Receiver<bool>,
) {
    let mut buffer = vec![0; 8192];
    loop {
        let read = match from.read(&mut buffer).await {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        if stalled.wait_for(|stalled| !stalled).await.is_err()
            || to.write_all(&buffer[..read]).await.is_err()
        {
            return;
        }
    }
}

/// TCP relay to a test database that can delay new connections and stall
/// established ones.
pub struct SourceRelay {
    /// Port that clients connect to.
    port: u16,
    /// Stall switches of the connections relayed so far.
    stalls: Arc<Mutex<Vec<watch::Sender<bool>>>>,
    /// Accept loop; dropping it also drops every relayed connection.
    _task: AbortOnDropHandle<()>,
}

impl SourceRelay {
    /// Relays to `upstream`, holding each new connection for `connect_delay`
    /// before it reaches the database.
    ///
    /// # Panics
    ///
    /// Panics if the relay cannot bind a local port.
    pub async fn start(upstream: &PgConnectionConfig, connect_delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let upstream = (upstream.host.clone(), upstream.port);
        let stalls = Arc::new(Mutex::new(Vec::new()));
        let accept_stalls = Arc::clone(&stalls);
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                let Ok((client, _)) = listener.accept().await else { return };
                let (stall, stalled) = watch::channel(false);
                accept_stalls.lock().unwrap_or_else(PoisonError::into_inner).push(stall);
                let (host, port) = upstream.clone();
                connections.spawn(async move {
                    tokio::time::sleep(connect_delay).await;
                    let Ok(server) = TcpStream::connect((host.as_str(), port)).await else {
                        return;
                    };
                    let (client_read, client_write) = client.into_split();
                    let (server_read, server_write) = server.into_split();
                    tokio::join!(
                        forward(client_read, server_write, stalled.clone()),
                        forward(server_read, client_write, stalled),
                    );
                });
            }
        });

        Self { port, stalls, _task: AbortOnDropHandle::new(task) }
    }

    /// Returns `upstream` settings that reach the database through this relay.
    pub fn config(&self, upstream: &PgConnectionConfig) -> PgConnectionConfig {
        PgConnectionConfig {
            host: "127.0.0.1".into(),
            hostaddr: None,
            port: self.port,
            ..upstream.clone()
        }
    }

    /// Stops relaying on every connection made so far, as an unresponsive
    /// server would. Later connections are unaffected.
    pub fn stall_existing_connections(&self) {
        for stall in self.stalls.lock().unwrap_or_else(PoisonError::into_inner).iter() {
            stall.send_replace(true);
        }
    }
}
