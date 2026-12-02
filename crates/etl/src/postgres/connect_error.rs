//! Classification at source connection establishment, before issuing queries.

use std::{error::Error as _, io, time::Duration};

use sqlx::{error::TcpConnectTimeout, postgres::PgConnectOptions};
use tokio::time::timeout;
use tokio_postgres::{Client, Config, Connection, Socket, config::Host, tls::MakeTlsConnect};

use crate::{
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
};

/// Bounds DNS, socket establishment, TLS negotiation, and authentication
/// together.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// Checks the socket errors that can indicate a stale or missing TCP address.
fn unreachable(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::AddrNotAvailable
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
            | io::ErrorKind::TimedOut
    ) || (error.raw_os_error().is_none()
        // std::net's getaddrinfo error has no portable ErrorKind or errno.
        && error.to_string().starts_with("failed to lookup address information:"))
        || (error.kind() == io::ErrorKind::InvalidInput
            && error.to_string() == "could not resolve any addresses")
}

/// Observes when the driver starts PostgreSQL or TLS negotiation on any
/// candidate socket.
struct ObserveConnectedSocket<'a, T> {
    connected: &'a mut bool,
    tls: T,
}

impl<T: MakeTlsConnect<Socket>> MakeTlsConnect<Socket> for ObserveConnectedSocket<'_, T> {
    type Stream = T::Stream;
    type TlsConnect = T::TlsConnect;
    type Error = T::Error;

    fn make_tls_connect(&mut self, domain: &str) -> Result<Self::TlsConnect, Self::Error> {
        // tokio-postgres invokes the factory after TCP connects, even for
        // NoTls.
        *self.connected = true;
        self.tls.make_tls_connect(domain)
    }
}

/// Connects a replication or snapshot client, preserving the driver's address
/// fallback.
pub(super) async fn connect_replication<T: MakeTlsConnect<Socket>>(
    config: &Config,
    tls: T,
) -> EtlResult<(Client, Connection<Socket, T::Stream>)> {
    let mut connected = false;
    let result = timeout(
        CONNECT_TIMEOUT,
        config.connect(ObserveConnectedSocket { connected: &mut connected, tls }),
    )
    .await;

    let hosts = config.get_hosts();
    let tcp_dial = !connected
        && (!config.get_hostaddrs().is_empty()
            || (!hosts.is_empty()
                && hosts.iter().all(|h| matches!(h, Host::Tcp(host) if !host.is_empty()))));

    match result {
        Ok(Ok(connection)) => Ok(connection),
        Ok(Err(error)) => {
            // A later failed dial can mask an earlier authentication or TLS
            // rejection.
            let failed = tcp_dial
                && error
                    .source()
                    .and_then(|e| e.downcast_ref::<io::Error>())
                    .is_some_and(unreachable);
            Err(EtlError::from(error).with_postgres_dial_failure(failed))
        }
        Err(elapsed) => {
            Err(etl_error!(ErrorKind::SourceConnectionFailed, "Postgres connection timed out")
                .with_source(elapsed)
                .with_postgres_dial_failure(tcp_dial))
        }
    }
}

/// Preserves the migration's normal error handling for all other causes.
pub(super) fn migration_connect_error(
    options: &PgConnectOptions,
    error: sqlx::Error,
    fallback: ErrorKind,
    description: &'static str,
) -> EtlError {
    let dial_error = match &error {
        sqlx::Error::Io(io) if io.kind() == io::ErrorKind::TimedOut => {
            matches!(io.get_ref(), Some(cause) if cause.is::<TcpConnectTimeout>())
        }
        sqlx::Error::Io(io) => unreachable(io),
        _ => false,
    };
    let failed = options.get_socket().is_none()
        && !options.get_host().is_empty()
        && !options.get_host().starts_with('/')
        && dial_error;
    EtlError::from((fallback, description)).with_source(error).with_postgres_dial_failure(failed)
}

#[cfg(test)]
#[path = "connect_error_test.rs"]
mod tests;
