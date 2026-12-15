//! Configuration management for ETL applications.
//!
//! Provides environment detection, configuration loading from YAML files,
//! secret handling, and shared configuration types for various ETL services and
//! components.

mod clickhouse;
mod ducklake;
mod environment;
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
pub use load::{Config, LoadConfigError, load_config};
pub use secret::SerializableSecretString;
