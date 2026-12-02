use std::{
    future::Future,
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use clickhouse::Client;
use etl::{
    error::{ErrorKind, EtlResult, Retryability},
    etl_error,
};
use hyper_rustls::HttpsConnectorBuilder;
use hyper_util::{
    client::legacy::{
        Client as HyperClient,
        connect::{
            HttpConnector,
            dns::{GaiFuture, GaiResolver, InvalidNameError, Name},
        },
    },
    rt::TokioExecutor,
};
use tower_service::Service;
use url::{Host, Url};

use crate::retry::{ClassifiedError, classified_error};

/// TCP keepalive interval used by the ClickHouse HTTP connector.
const TCP_KEEPALIVE: Duration = Duration::from_secs(60);

/// Maximum time an idle ClickHouse connection remains pooled.
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(2);

/// Lowest `keep_alive_timeout` default among supported ClickHouse servers.
///
/// Pooled connections must expire first, or a request can reuse a socket the
/// server is already closing.
const MIN_SERVER_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(3);
const _: () = assert!(POOL_IDLE_TIMEOUT.as_millis() < MIN_SERVER_KEEP_ALIVE_TIMEOUT.as_millis());

/// TLS configuration fails the same way until the configuration changes.
impl ClassifiedError for rustls::Error {
    fn retryability(&self) -> Retryability {
        Retryability::Permanent
    }
}

/// An invalid host name fails the same way until the URL changes.
impl ClassifiedError for InvalidNameError {
    fn retryability(&self) -> Retryability {
        Retryability::Permanent
    }
}

/// DNS resolver that returns only fully validated public address sets.
#[derive(Clone, Debug)]
struct PublicDnsResolver {
    /// Hyper's default system resolver, backed by blocking `getaddrinfo` calls.
    inner: GaiResolver,
}

impl PublicDnsResolver {
    /// Creates a public-address DNS resolver.
    fn new() -> Self {
        Self { inner: GaiResolver::new() }
    }
}

impl Service<Name> for PublicDnsResolver {
    type Response = std::vec::IntoIter<SocketAddr>;
    type Error = io::Error;
    type Future = PublicDnsFuture;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, name: Name) -> Self::Future {
        PublicDnsFuture { inner: self.inner.call(name) }
    }
}

/// Pending system DNS lookup whose complete result must pass the public-address
/// policy.
struct PublicDnsFuture {
    /// Pending system resolver lookup.
    inner: GaiFuture,
}

impl Future for PublicDnsFuture {
    type Output = io::Result<std::vec::IntoIter<SocketAddr>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.inner).poll(cx).map(|result| {
            result.and_then(|addresses| {
                let addresses = addresses.collect::<Vec<_>>();
                ensure_public_socket_addresses(&addresses)?;
                Ok(addresses.into_iter())
            })
        })
    }
}

/// Builds a ClickHouse client whose HTTPS connector can reach only public
/// addresses.
pub(super) async fn new_public_client(
    url: &Url,
    resolution_timeout: Duration,
) -> EtlResult<Client> {
    ensure_public_https_url(url, resolution_timeout).await?;

    let mut connector = HttpConnector::new_with_resolver(PublicDnsResolver::new());
    connector.set_keepalive(Some(TCP_KEEPALIVE));

    // The outer connector enforces HTTPS and passes its URI through this
    // connector.
    connector.enforce_http(false);

    let connector = HttpsConnectorBuilder::new()
        .with_provider_and_webpki_roots(rustls::crypto::aws_lc_rs::default_provider())
        .map_err(|error| {
            classified_error(
                ErrorKind::ConfigError,
                "ClickHouse TLS client configuration failed",
                error,
            )
        })?
        .https_only()
        .enable_http1()
        .wrap_connector(connector);
    let http_client = HyperClient::builder(TokioExecutor::new())
        .pool_idle_timeout(POOL_IDLE_TIMEOUT)
        .build(connector);

    Ok(Client::with_http_client(http_client))
}

/// Verifies that a URL uses HTTPS and resolves only to public addresses.
async fn ensure_public_https_url(url: &Url, resolution_timeout: Duration) -> EtlResult<()> {
    if url.scheme() != "https" {
        return Err(etl_error!(ErrorKind::ConfigError, "ClickHouse URL must use HTTPS"));
    }

    let Some(host) = url.host() else {
        return Err(etl_error!(ErrorKind::ConfigError, "ClickHouse URL must include a host"));
    };

    match host {
        Host::Ipv4(address) => ensure_public_ip(IpAddr::V4(address)).map_err(|error| {
            classified_error(
                ErrorKind::ConfigError,
                "ClickHouse URL host is not publicly routable",
                error,
            )
        }),
        Host::Ipv6(address) => ensure_public_ip(IpAddr::V6(address)).map_err(|error| {
            classified_error(
                ErrorKind::ConfigError,
                "ClickHouse URL host is not publicly routable",
                error,
            )
        }),
        Host::Domain(domain) => {
            let name = domain.parse::<Name>().map_err(|error| {
                classified_error(ErrorKind::ConfigError, "ClickHouse URL host is invalid", error)
            })?;
            let mut resolver = PublicDnsResolver::new();
            match tokio::time::timeout(resolution_timeout, resolver.call(name)).await {
                Ok(Ok(_)) => Ok(()),
                Ok(Err(error)) => Err(classified_error(
                    ErrorKind::ConfigError,
                    "ClickHouse URL host could not be resolved safely",
                    error,
                )),
                Err(_) => Err(etl_error!(
                    ErrorKind::ConfigError,
                    "ClickHouse URL host resolution timed out",
                    format!("resolution did not finish within {resolution_timeout:?}")
                )),
            }
        }
    }
}

/// Rejects an empty DNS response or any response containing a non-public
/// address.
fn ensure_public_socket_addresses(addresses: &[SocketAddr]) -> io::Result<()> {
    if addresses.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "ClickHouse URL host did not resolve to an IP address",
        ));
    }

    if addresses.iter().all(|address| is_public_ip(address.ip())) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "ClickHouse URL host resolved to a non-public IP address",
        ))
    }
}

/// Rejects one non-public IP address.
fn ensure_public_ip(address: IpAddr) -> io::Result<()> {
    if is_public_ip(address) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "ClickHouse URL host is not a public IP address",
        ))
    }
}

/// Returns whether an IPv4 or IPv6 address is publicly routable.
fn is_public_ip(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(address) => is_public_ipv4(address),
        IpAddr::V6(address) => is_public_ipv6(address),
    }
}

/// Returns whether an IPv4 address is publicly routable.
///
/// The exclusions follow the IANA IPv4 Special-Purpose Address Registry.
fn is_public_ipv4(address: Ipv4Addr) -> bool {
    let [a, b, c, d] = address.octets();
    let is_shared = a == 100 && (64..=127).contains(&b);
    let is_protocol_assignment = a == 192 && b == 0 && c == 0 && !matches!(d, 9 | 10);
    let is_deprecated_6to4 = (a, b, c) == (192, 88, 99);
    let is_benchmarking = a == 198 && matches!(b, 18 | 19);

    !(a == 0
        || address.is_private()
        || is_shared
        || address.is_loopback()
        || address.is_link_local()
        || is_protocol_assignment
        || address.is_documentation()
        || is_deprecated_6to4
        || is_benchmarking
        || address.is_multicast()
        || a >= 240)
}

/// Returns whether an IPv6 address is publicly routable.
fn is_public_ipv6(address: Ipv6Addr) -> bool {
    let octets = address.octets();
    let segments = address.segments();
    if matches!(segments, [0x64, 0xff9b, 0, 0, 0, 0, _, _]) {
        let embedded = Ipv4Addr::new(octets[12], octets[13], octets[14], octets[15]);
        return is_public_ipv4(embedded);
    }

    let value = u128::from_be_bytes(octets);
    let is_global_unicast = segments[0] & 0xe000 == 0x2000;
    let is_ietf_assignment = segments[0] == 0x2001 && segments[1] < 0x0200;
    let is_ietf_global_exception =
        matches!(
            value,
            0x2001_0001_0000_0000_0000_0000_0000_0001..=0x2001_0001_0000_0000_0000_0000_0000_0003
        ) || matches!(segments, [0x2001, 3 | 0x20..=0x3f, ..] | [0x2001, 4, 0x0112, ..]);
    let is_documentation =
        matches!(segments, [0x2001, 0x0db8, ..]) || (segments[0] == 0x3fff && segments[1] < 0x1000);
    let is_6to4 = segments[0] == 0x2002;
    let is_reserved_6bone = segments[0] == 0x3ffe;
    let is_ipv4_mapped = matches!(segments, [0, 0, 0, 0, 0, 0xffff, _, _]);

    is_global_unicast
        && !(is_ipv4_mapped
            || (is_ietf_assignment && !is_ietf_global_exception)
            || is_documentation
            || is_6to4
            || is_reserved_6bone)
}

#[cfg(test)]
#[path = "network_test.rs"]
mod tests;
