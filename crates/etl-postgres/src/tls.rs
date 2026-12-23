//! PostgreSQL TLS policy and handshake observations shared by both drivers.

use std::{
    env,
    ffi::OsStr,
    sync::{Once, OnceLock},
};

use metrics::{counter, describe_counter};
use sqlx::{
    PgConnection, PgPool, Postgres,
    pool::PoolConnection,
    postgres::{
        PgConnectOptions, PgPoolOptions, PgTlsKeyExchangeMismatch, TlsNamedGroup, TlsNegotiation,
        TlsProtocolVersion,
    },
};
use thiserror::Error;
use tracing::info;

const POLICY_ENV: &str = "ETL_POSTGRES_TLS_POLICY";
const TLS_1_3: TlsProtocolVersion = TlsProtocolVersion(0x0304);
const X25519_MLKEM_768: TlsNamedGroup = TlsNamedGroup(0x11ec);
const CONNECTIONS: &str = "etl_postgres_tls_connections_total";
const PATH: &str = "path";
const VERSION: &str = "version";
const GROUP: &str = "group";
const OUTCOME: &str = "outcome";
static POLICY: OnceLock<Policy> = OnceLock::new();

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Policy {
    Compatibility,
    Strict,
}

/// Invalid process-level PostgreSQL TLS configuration.
#[derive(Debug, Error)]
pub enum PolicyError {
    /// Unknown values must never silently turn off enforcement.
    #[error("ETL_POSTGRES_TLS_POLICY must be compatibility or strict")]
    Invalid,
    /// Existing pools cannot retroactively enforce a different policy.
    #[error("Restart the process to change ETL_POSTGRES_TLS_POLICY")]
    AlreadyConfigured,
}

impl Policy {
    fn parse(value: Option<&OsStr>) -> Result<Self, PolicyError> {
        match value {
            None => Ok(Self::Compatibility),
            Some(value) if value == "compatibility" => Ok(Self::Compatibility),
            Some(value) if value == "strict" => Ok(Self::Strict),
            Some(_) => Err(PolicyError::Invalid),
        }
    }

    fn configure(self, options: PgConnectOptions) -> PgConnectOptions {
        match self {
            Self::Compatibility => options,
            Self::Strict => options.require_tls_key_exchange(TLS_1_3, X25519_MLKEM_768),
        }
    }

    #[cfg(feature = "tokio")]
    fn check(self, negotiated: Option<TlsNegotiation>) -> Result<(), HybridTlsRequired> {
        let required =
            TlsNegotiation { protocol_version: TLS_1_3, named_group: Some(X25519_MLKEM_768) };
        if self == Self::Strict && negotiated != Some(required) {
            return Err(HybridTlsRequired);
        }
        Ok(())
    }
}

/// Read `ETL_POSTGRES_TLS_POLICY` at process startup, before constructing any
/// pools.
///
/// Unset and `compatibility` preserve the caller's TLS settings. Libraries that
/// do not opt into process configuration also retain this default.
pub fn init_from_env() -> Result<(), PolicyError> {
    let policy = Policy::parse(env::var_os(POLICY_ENV).as_deref())?;
    if *POLICY.get_or_init(|| policy) != policy {
        return Err(PolicyError::AlreadyConfigured);
    }
    Ok(())
}

fn policy() -> Policy {
    *POLICY.get_or_init(|| Policy::Compatibility)
}

/// A replication connection failed the pre-login TLS requirement.
#[cfg(feature = "tokio")]
#[derive(Debug, Error)]
#[error("PostgreSQL requires hostname-verified TLS 1.3 with X25519MLKEM768")]
pub struct HybridTlsRequired;

/// Reject plaintext before dialing. Only [`observe_plaintext`] records success.
#[cfg(feature = "tokio")]
pub fn check_plaintext(path: &'static str) -> Result<(), HybridTlsRequired> {
    policy().check(None).inspect_err(|_| record(path, None, "rejected"))
}

/// Record a plaintext connection after PostgreSQL startup succeeds.
#[cfg(feature = "tokio")]
pub fn observe_plaintext(path: &'static str) {
    record(path, None, "accepted");
}

/// Check the result before tokio-postgres can send a startup packet.
#[cfg(feature = "tokio")]
pub(crate) fn check_replication(
    path: &'static str,
    negotiated: Option<TlsNegotiation>,
) -> Result<(), HybridTlsRequired> {
    let result = policy().check(negotiated);
    record(path, negotiated, if result.is_ok() { "accepted" } else { "rejected" });
    result
}

/// Apply the policy to the final options before connecting. A URL round trip
/// would discard SQLx's pre-login requirement.
pub fn sqlx_options(options: PgConnectOptions) -> PgConnectOptions {
    policy().configure(options)
}

pub(crate) fn record(
    path: &'static str,
    negotiated: Option<TlsNegotiation>,
    outcome: &'static str,
) {
    static REGISTER: Once = Once::new();
    REGISTER.call_once(|| {
        describe_counter!(CONNECTIONS, "PostgreSQL connection outcomes by TLS negotiation");
    });

    let version = match negotiated.map(|tls| tls.protocol_version) {
        Some(TLS_1_3) => "TLS1.3",
        Some(TlsProtocolVersion(0x0303)) => "TLS1.2",
        Some(_) => "other",
        None => "unknown",
    };
    let group = match negotiated.and_then(|tls| tls.named_group) {
        Some(X25519_MLKEM_768) => "X25519MLKEM768",
        Some(TlsNamedGroup(29)) => "X25519",
        Some(TlsNamedGroup(23)) => "P-256",
        Some(TlsNamedGroup(24)) => "P-384",
        Some(_) => "other",
        None => "unknown",
    };
    counter!(CONNECTIONS, PATH => path, VERSION => version, GROUP => group, OUTCOME => outcome)
        .increment(1);
    info!(path, version, group, outcome, "postgres tls negotiation");
}

/// Observe a successful physical connection, including when a pool replaces
/// one.
pub fn observe_sqlx(path: &'static str, connection: &PgConnection) {
    record(path, connection.tls_negotiation(), "accepted");
}

/// Install observation on a pool without an existing `after_connect` callback.
/// Enforcement belongs on the connect options because callbacks run after
/// login.
pub(crate) fn observe_pool(pool: PgPoolOptions, path: &'static str) -> PgPoolOptions {
    pool.after_connect(move |connection, _| {
        observe_sqlx(path, connection);
        Box::pin(async { Ok(()) })
    })
}

/// Configure pre-login enforcement and report each new connection in a lazy
/// pool.
pub fn connect_lazy(pool: PgPoolOptions, options: PgConnectOptions, path: &'static str) -> PgPool {
    observe_pool(pool, path).connect_lazy_with(sqlx_options(options))
}

/// Observe errors only during checkout, before any query I/O. The pool's
/// after-connect callback already records each successful handshake.
pub async fn acquire(
    pool: &PgPool,
    path: &'static str,
) -> Result<PoolConnection<Postgres>, sqlx::Error> {
    pool.acquire().await.inspect_err(|error| sqlx_connect_error(path, error))
}

/// Record connection errors without exposing database or certificate details.
pub fn sqlx_connect_error(path: &'static str, error: &sqlx::Error) {
    match error {
        sqlx::Error::Tls(source) => match source.downcast_ref::<PgTlsKeyExchangeMismatch>() {
            Some(mismatch) => record(path, mismatch.negotiated, "rejected"),
            None => record(path, None, "failed"),
        },
        sqlx::Error::Io(_) | sqlx::Error::Configuration(_) => record(path, None, "failed"),
        // A pool timeout or authentication failure tells us nothing about TLS.
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_explicit_strict_enables_enforcement() {
        assert_eq!(Policy::parse(None).unwrap(), Policy::Compatibility);
        assert_eq!(
            Policy::parse(Some(OsStr::new("compatibility"))).unwrap(),
            Policy::Compatibility
        );
        assert_eq!(Policy::parse(Some(OsStr::new("strict"))).unwrap(), Policy::Strict);
        for invalid in ["", "Strict", "strict ", "false"] {
            assert!(Policy::parse(Some(OsStr::new(invalid))).is_err());
        }
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn replication_requires_both_version_and_group_only_in_strict_mode() {
        let hybrid =
            TlsNegotiation { protocol_version: TLS_1_3, named_group: Some(X25519_MLKEM_768) };
        assert!(Policy::Strict.check(Some(hybrid)).is_ok());
        for negotiated in [
            None,
            Some(TlsNegotiation { named_group: None, ..hybrid }),
            Some(TlsNegotiation { named_group: Some(TlsNamedGroup(29)), ..hybrid }),
            Some(TlsNegotiation { protocol_version: TlsProtocolVersion(0x0303), ..hybrid }),
        ] {
            assert!(Policy::Compatibility.check(negotiated).is_ok());
            assert!(Policy::Strict.check(negotiated).is_err());
        }
    }
}
