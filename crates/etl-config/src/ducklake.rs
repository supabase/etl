//! DuckLake-specific configuration helpers.

use std::{io, path::PathBuf, str::FromStr, time::Duration};

use sqlx::{
    ConnectOptions,
    postgres::{PgConnectOptions, PgSslMode},
};
use thiserror::Error;
use tokio_postgres::{
    Config as PgConfig,
    config::{Host, SslMode},
};
use url::Url;

/// Longest wait for a pooled DuckLake catalog connection.
///
/// SQLx counts connect retries, TLS, startup, and its liveness ping against
/// this bound. Cold connections to remote Postgres take several seconds in
/// production, which leaves little margin under a 5 s bound. This stays below
/// SQLx's 30 s default because an unreachable pooler holds the first metadata
/// read for this long before it falls back to the direct catalog connection.
pub const DUCKLAKE_CATALOG_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(15);

/// Errors returned by [`parse_ducklake_url`].
#[derive(Debug, Error)]
pub enum ParseDucklakeUrlError {
    /// Resolving the current working directory failed.
    #[error("{0}")]
    CurrentDir(#[source] io::Error),

    /// Parsing the provided URL failed.
    #[error("{0}")]
    Parse(#[source] url::ParseError),

    /// Converting a filesystem path into a `file://` URL failed.
    #[error("Failed to convert path `{}` to a file url", .0.display())]
    FilePath(PathBuf),

    /// DuckLake data path did not use S3 storage.
    #[error("DuckLake data path must use the s3:// scheme, got {0}://")]
    UnsupportedDataPathScheme(String),
}

/// Errors returned by [`ducklake_catalog_metadata_connect_options`].
#[derive(Debug, Error)]
pub enum DuckLakeCatalogConnectOptionsError {
    /// The catalog URL could not be parsed as a tokio-postgres connection.
    #[error("Invalid DuckLake PostgreSQL catalog URL")]
    TokioPostgres(#[source] tokio_postgres::Error),

    /// The catalog URL could not be parsed as a sqlx Postgres connection.
    #[error("Invalid DuckLake PostgreSQL catalog URL")]
    Sqlx(#[source] sqlx::Error),

    /// The catalog socket path cannot be represented in a URL query value.
    #[error("DuckLake PostgreSQL catalog socket path is not valid UTF-8")]
    InvalidSocketPath,

    /// The catalog URL uses an SSL mode that cannot be represented for sqlx.
    #[error("DuckLake PostgreSQL catalog URL uses an unsupported sslmode")]
    UnsupportedSslMode,
}

/// Parses a DuckLake URL or local path into a normalized [`Url`].
///
/// Values containing `://` are parsed as URLs directly. Plain local paths are
/// resolved against the current working directory and converted into absolute
/// `file://` URLs.
pub fn parse_ducklake_url(value: &str) -> Result<Url, ParseDucklakeUrlError> {
    if value.contains("://") {
        return Url::parse(value).map_err(ParseDucklakeUrlError::Parse);
    }

    if let Ok(url) = Url::parse(value) {
        return Ok(url);
    }

    let path = PathBuf::from(value);
    let path = if path.is_absolute() {
        path
    } else {
        std::env::current_dir().map_err(ParseDucklakeUrlError::CurrentDir)?.join(path)
    };

    Url::from_file_path(&path).map_err(|_| ParseDucklakeUrlError::FilePath(path))
}

/// Returns a TCP host in the form expected by libpq connection strings.
///
/// IPv6 hosts are commonly wrapped in brackets in URLs. Libpq expects the bare
/// address in the `host` parameter, so bracketed IPv6 values are unwrapped.
pub fn libpq_tcp_host(host: &str) -> &str {
    match host.strip_prefix('[').and_then(|host| host.strip_suffix(']')) {
        Some(unbracketed) if unbracketed.contains(':') => unbracketed,
        _ => host,
    }
}

/// Builds sqlx connection options for DuckLake metadata catalog queries.
///
/// Uses the first host, address and port in DuckDB's libpq order. The TCP host
/// remains the TLS identity and password-file lookup key.
pub fn ducklake_catalog_metadata_connect_options(
    catalog_url: &Url,
) -> Result<PgConnectOptions, DuckLakeCatalogConnectOptionsError> {
    let config = PgConfig::from_str(catalog_url.as_str())
        .map_err(DuckLakeCatalogConnectOptionsError::TokioPostgres)?;

    let host = match config.get_hosts().first() {
        Some(Host::Tcp(host)) => host.as_str(),
        #[cfg(unix)]
        Some(Host::Unix(path)) => {
            path.to_str().ok_or(DuckLakeCatalogConnectOptionsError::InvalidSocketPath)?
        }
        None => "",
    };

    let ports = config.get_ports();
    let has_query_host = catalog_url.query_pairs().any(|(key, _)| key == "host");
    // PgConfig contributes one port per authority host, even when implicit.
    // If all hosts are in the authority, query ports replace those ports.
    let preferred_port = if catalog_url.has_host() && !has_query_host {
        ports.get(config.get_hosts().len())
    } else {
        ports.first()
    };

    let first_port = if config.get_hosts().len() > 1 || host.contains(',') {
        preferred_port.or_else(|| ports.first())
    } else if config.get_hostaddrs().len() > 1 {
        preferred_port
    } else {
        None
    };

    // Select the first endpoint before SQLx reads the password file.
    let mut url = catalog_url.clone();
    url.query_pairs_mut().clear().extend_pairs(catalog_url.query_pairs().filter(|(key, _)| {
        match key.as_ref() {
            "host" | "hostaddr" => false,
            "port" => first_port.is_none(),
            _ => true,
        }
    }));

    let host = host.split(',').next().unwrap_or_default();
    let hostaddr = config.get_hostaddrs().first();
    if host.is_empty()
        && let Some(addr) = hostaddr
    {
        url.query_pairs_mut().append_pair("host", &addr.to_string());
    } else if !config.get_hosts().is_empty() {
        url.query_pairs_mut().append_pair("host", libpq_tcp_host(host));
    }

    if let Some(port) = first_port {
        url.query_pairs_mut().append_pair("port", &port.to_string());
    }

    let mut options = PgConnectOptions::from_url(&url)
        .map_err(DuckLakeCatalogConnectOptionsError::Sqlx)?
        .clear_hostaddr();

    if let Some(hostaddr) = hostaddr {
        options = options.hostaddr(*hostaddr);
    }

    options = options.ssl_mode(sqlx_ssl_mode(config.get_ssl_mode())?);

    Ok(options)
}

/// Maps libpq-style SSL modes onto sqlx's Postgres SSL modes.
fn sqlx_ssl_mode(ssl_mode: SslMode) -> Result<PgSslMode, DuckLakeCatalogConnectOptionsError> {
    match ssl_mode {
        SslMode::Disable => Ok(PgSslMode::Disable),
        SslMode::Prefer => Ok(PgSslMode::Prefer),
        SslMode::Require => Ok(PgSslMode::Require),
        SslMode::VerifyCa => Ok(PgSslMode::VerifyCa),
        SslMode::VerifyFull => Ok(PgSslMode::VerifyFull),
        _ => Err(DuckLakeCatalogConnectOptionsError::UnsupportedSslMode),
    }
}

/// Parses a DuckLake data path and requires an `s3://` URL.
pub fn parse_ducklake_s3_data_path(value: &str) -> Result<Url, ParseDucklakeUrlError> {
    let url = parse_ducklake_url(value)?;

    if url.scheme() != "s3" {
        return Err(ParseDucklakeUrlError::UnsupportedDataPathScheme(url.scheme().to_owned()));
    }

    Ok(url)
}

/// Returns the default DuckDB S3 URL style for DuckLake object storage.
pub fn default_ducklake_s3_url_style(endpoint: Option<&str>) -> &'static str {
    if endpoint.is_some() { "path" } else { "vhost" }
}

/// Returns the default DuckDB S3 SSL setting for DuckLake object storage.
pub const fn default_ducklake_s3_use_ssl() -> bool {
    true
}

#[cfg(test)]
#[path = "ducklake_test.rs"]
mod tests;
