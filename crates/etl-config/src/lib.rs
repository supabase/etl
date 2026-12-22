//! Shared configuration types, validation, defaults, and secret handling.

mod clickhouse;
mod ducklake;
mod environment;
#[cfg(feature = "loader")]
mod load;
mod secret;
pub mod shared;

pub use clickhouse::{ClickHouseUrl, ParseClickHouseUrlError};
pub use ducklake::{
    DUCKLAKE_CATALOG_ACQUIRE_TIMEOUT, DuckLakeCatalogConnectOptionsError, ParseDucklakeUrlError,
    default_ducklake_s3_url_style, default_ducklake_s3_use_ssl,
    ducklake_catalog_metadata_connect_options, libpq_ssl_cert_path, libpq_ssl_key_path,
    libpq_ssl_root_cert_path, libpq_tcp_host, parse_ducklake_s3_data_path, parse_ducklake_url,
    validate_libpq_ssl_key_permissions,
};
pub use environment::{Environment, EnvironmentError};
#[cfg(feature = "loader")]
pub use load::{ConfigLoader, LoadConfigError};
pub use secret::SerializableSecretString;
