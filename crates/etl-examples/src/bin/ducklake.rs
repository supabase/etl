/*

DuckLake Example

This example demonstrates how to use the pipeline to stream
data from Postgres to DuckLake using change data capture (CDC).

DuckLake separates storage into two components:
- Catalog: metadata stored in a PostgreSQL database
- Data: row data written as Parquet files in S3 / S3-compatible object storage

Prerequisites:
1. Postgres server with logical replication enabled (wal_level = logical)
2. A publication created in Postgres (CREATE PUBLICATION my_pub FOR ALL TABLES;)
3. A PostgreSQL database for the DuckLake catalog
4. An S3 / S3-compatible bucket for Parquet files

Usage:
    cargo run --bin ducklake -p etl-examples -- \
        --db-host localhost \
        --db-port 5432 \
        --db-name mydb \
        --db-username postgres \
        --db-password mypassword \
        --catalog-url postgres://user:pass@localhost:5432/ducklake_catalog \
        --data-path s3://bucket/lake_data \
        --publication my_pub

*/

use std::{error::Error, ffi::OsStr, num::NonZeroU16, sync::Once};

use clap::{
    Args, Parser,
    builder::TypedValueParser,
    error::{ContextKind, ContextValue},
};
use etl::{
    config::{
        BatchConfig, InvalidatedSlotBehavior, ParseDucklakeUrlError, PgConnectionConfig,
        PipelineConfig, TableSyncCopyConfig, TcpKeepaliveConfig, TlsConfig,
        parse_ducklake_s3_data_path, parse_ducklake_url,
    },
    pipeline::Pipeline,
    store::PostgresStore,
};
use etl_destinations::ducklake::{DuckLakeDestination, S3Config};
use tokio::signal;
use tracing::{error, info};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};
use url::Url;

/// Ensures crypto provider is only initialized once.
static INIT_CRYPTO: Once = Once::new();

/// Installs the default cryptographic provider for rustls.
fn install_crypto_provider() {
    INIT_CRYPTO.call_once(|| {
        rustls::crypto::aws_lc_rs::default_provider()
            .install_default()
            .expect("failed to install default crypto provider");
    });
}

/// Keeps credential-bearing URLs out of Clap's rejected-value diagnostics.
#[derive(Clone)]
struct RedactedUrlParser(
    /// The existing catalog or storage URL parser.
    fn(&str) -> Result<Url, ParseDucklakeUrlError>,
);

impl TypedValueParser for RedactedUrlParser {
    type Value = Url;

    fn parse_ref(
        &self,
        command: &clap::Command,
        argument: Option<&clap::Arg>,
        value: &OsStr,
    ) -> Result<Self::Value, clap::Error> {
        self.0.parse_ref(command, argument, value).map_err(|mut error| {
            if error.get(ContextKind::InvalidValue).is_some() {
                error.insert(
                    ContextKind::InvalidValue,
                    ContextValue::String("[redacted]".to_owned()),
                );
            }
            error
        })
    }
}

#[derive(Parser)]
#[command(name = "ducklake", version, about, arg_required_else_help = true)]
struct AppArgs {
    #[clap(flatten)]
    db_args: DbArgs,
    #[clap(flatten)]
    ducklake_args: DuckLakeArgs,
    /// Postgres publication name (must be created beforehand with CREATE
    /// PUBLICATION)
    #[arg(long)]
    publication: String,
}

#[derive(Args)]
struct DbArgs {
    /// Host on which Postgres is running (e.g., localhost or IP address)
    #[arg(long)]
    db_host: String,
    /// Port on which Postgres is running (default: 5432)
    #[arg(long, default_value = "5432")]
    db_port: u16,
    /// Postgres database name to connect to
    #[arg(long)]
    db_name: String,
    /// Postgres database user name (must have REPLICATION privileges)
    #[arg(long)]
    db_username: String,
    /// Postgres database user password (optional with trust authentication).
    #[arg(long, env = "TESTS_DATABASE_PASSWORD", hide_env_values = true)]
    db_password: Option<String>,
}

#[derive(Args)]
struct DuckLakeArgs {
    /// DuckLake catalog URL (e.g., postgres://user:pass@host/db)
    #[arg(long, value_parser = RedactedUrlParser(parse_ducklake_url))]
    catalog_url: Url,
    /// S3 / S3-compatible URI for Parquet files (e.g., s3://bucket/)
    #[arg(long, value_parser = RedactedUrlParser(parse_ducklake_s3_data_path))]
    data_path: Url,
    /// DuckDB connection pool size
    #[arg(long, default_value = "4")]
    pool_size: NonZeroU16,
    /// Maximum time to wait for a batch to fill in milliseconds
    #[arg(long, default_value = "5000")]
    max_batch_fill_duration_ms: u64,
    /// Maximum number of concurrent table sync workers during initial copy
    #[arg(long, default_value = "4")]
    max_table_sync_workers: NonZeroU16,
    /// Maximum number of parallel copy connections per table during initial
    /// copy
    #[arg(long, default_value = "2")]
    max_copy_connections_per_table: NonZeroU16,

    // S3 / S3-compatible storage credentials.
    /// S3 access key ID
    #[arg(long)]
    s3_access_key_id: String,
    /// S3 secret access key
    #[arg(long)]
    s3_secret_access_key: String,
    /// S3 region (default: us-east-1)
    #[arg(long, default_value = "us-east-1")]
    s3_region: String,
    /// S3-compatible endpoint, e.g. `127.0.0.1:5000/s3` for Supabase Storage
    #[arg(long)]
    s3_endpoint: Option<String>,
    /// S3 URL style: `path` (for MinIO / Supabase Storage) or `vhost` (AWS
    /// default)
    #[arg(long, default_value = "path")]
    s3_url_style: String,
    /// Use SSL/TLS for the S3 connection (disable for local S3-compatible
    /// services)
    #[arg(long, default_value = "false")]
    s3_use_ssl: bool,

    /// Postgres schema used for DuckLake metadata tables (e.g. `ducklake`)
    #[arg(long)]
    metadata_schema: Option<String>,

    /// Shared DuckDB log storage path used by `CALL enable_logging(storage_path
    /// = ...)`.
    #[arg(long, requires = "duckdb_log_dump_path")]
    duckdb_log_storage_path: Option<String>,
    /// CSV file written from `duckdb_logs` during graceful shutdown.
    #[arg(long, requires = "duckdb_log_storage_path")]
    duckdb_log_dump_path: Option<String>,
}

/// Entry point — handles error reporting and process exit.
#[tokio::main]
async fn main() {
    if let Err(e) = main_impl().await {
        error!("{e}");
        std::process::exit(1);
    }
}

fn init_tracing() {
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "ducklake=info".into()),
        )
        .with(tracing_subscriber::fmt::layer().with_line_number(true).with_file(true))
        .init();
}

fn set_log_level() {
    if std::env::var("RUST_LOG").is_err() {
        unsafe {
            std::env::set_var("RUST_LOG", "info");
        }
    }
}

async fn main_impl() -> Result<(), Box<dyn Error>> {
    set_log_level();
    init_tracing();
    install_crypto_provider();

    let args = AppArgs::parse();
    let pipeline_id = "03dg2o5teb2eucxr9ggh3uie6";

    let pg_connection_config = PgConnectionConfig {
        host: args.db_args.db_host,
        hostaddr: None,
        port: args.db_args.db_port,
        name: args.db_args.db_name,
        username: args.db_args.db_username,
        password: args.db_args.db_password.map(Into::into),
        tls: TlsConfig { trusted_root_certs: String::new(), enabled: false },
        keepalive: TcpKeepaliveConfig::default(),
    };

    let store = PostgresStore::new(pipeline_id, pg_connection_config.clone()).await?;

    let pipeline_config = PipelineConfig {
        id: pipeline_id.into(),
        publication_name: args.publication,
        run_source_migrations: true,
        drain_on_shutdown: true,
        shutdown_drain_timeout_ms: PipelineConfig::DEFAULT_SHUTDOWN_DRAIN_TIMEOUT_MS,
        emit_egress_metrics: PipelineConfig::DEFAULT_EMIT_EGRESS_METRICS,
        replication_slot: Default::default(),
        pg_connection: pg_connection_config,
        store_pg_connection: None,
        batch: BatchConfig {
            max_fill_ms: args.ducklake_args.max_batch_fill_duration_ms,
            memory_budget_ratio: 0.2,
            max_bytes: BatchConfig::DEFAULT_MAX_BYTES,
        },
        table_error_retry_delay_ms: 10_000,
        table_error_retry_max_attempts: PipelineConfig::DEFAULT_TABLE_ERROR_RETRY_MAX_ATTEMPTS,
        max_table_sync_workers: args.ducklake_args.max_table_sync_workers,
        memory_refresh_interval_ms: PipelineConfig::DEFAULT_MEMORY_REFRESH_INTERVAL_MS,
        table_sync_monitor_refresh_interval_ms:
            PipelineConfig::DEFAULT_TABLE_SYNC_MONITOR_REFRESH_INTERVAL_MS,
        replication_lag_refresh_interval_ms:
            PipelineConfig::DEFAULT_REPLICATION_LAG_REFRESH_INTERVAL_MS,
        settle_durable_interval_ms: None,
        memory_backpressure: None,
        table_sync_copy: TableSyncCopyConfig::default(),
        invalidated_slot_behavior: InvalidatedSlotBehavior::default(),
        max_copy_connections_per_table: args.ducklake_args.max_copy_connections_per_table,
    };

    let s3_config = Some(S3Config {
        access_key_id: args.ducklake_args.s3_access_key_id,
        secret_access_key: args.ducklake_args.s3_secret_access_key,
        region: args.ducklake_args.s3_region,
        endpoint: args.ducklake_args.s3_endpoint,
        url_style: args.ducklake_args.s3_url_style,
        use_ssl: args.ducklake_args.s3_use_ssl,
    });

    let ducklake_destination = DuckLakeDestination::new(
        args.ducklake_args.catalog_url,
        args.ducklake_args.data_path,
        args.ducklake_args.pool_size,
        s3_config,
        args.ducklake_args.metadata_schema,
        None,
        None,
        store.clone(),
    )
    .await?;

    let mut pipeline = Pipeline::new(pipeline_config, store, ducklake_destination);

    info!(
        "starting ducklake cdc pipeline - connecting to postgres and initializing replication..."
    );

    pipeline.start().await?;

    info!("pipeline started, data replication is now active, press ctrl+c to stop");

    let shutdown_signal = async {
        signal::ctrl_c().await.expect("Failed to install Ctrl+C handler");
        info!("received ctrl+c signal, initiating graceful shutdown");
    };

    // Keep the same completion future alive through shutdown. Dropping it
    // would abort apply work and skip asynchronous destination cleanup.
    let pipeline_wait = pipeline.wait();
    tokio::pin!(pipeline_wait);

    tokio::select! {
        result = &mut pipeline_wait => {
            result?;

            info!("pipeline completed");
        }

        _ = shutdown_signal => {
            info!("gracefully shutting down pipeline and cleaning up resources");

            pipeline.shutdown();
            pipeline_wait.await?;
        }
    }

    info!("pipeline stopped, all resources cleaned up");

    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::{Parser, error::ErrorKind};

    use crate::AppArgs;

    /// URL validation retains the flag and reason without echoing credentials.
    #[test]
    fn rejected_urls_do_not_print_credentials() {
        for (flag, value, reason) in [
            (
                "--catalog-url",
                "postgres://example:placeholder-password@[invalid/db",
                "invalid IPv6 address",
            ),
            (
                "--data-path",
                "postgres://example:placeholder-password@127.0.0.1/db",
                "DuckLake data path must use the s3:// scheme",
            ),
        ] {
            let error = AppArgs::try_parse_from(["ducklake", flag, value]).err().unwrap();
            assert_eq!(error.kind(), ErrorKind::ValueValidation);
            let message = error.to_string();
            assert!(!message.contains("placeholder-password"));
            assert!(message.contains("[redacted]"));
            assert!(message.contains(flag));
            assert!(message.contains(reason));
        }
    }

    /// Redaction does not change accepted catalog or storage URLs.
    #[test]
    fn accepted_urls_preserve_credentials() {
        let args = AppArgs::try_parse_from([
            "ducklake",
            "--db-host",
            "127.0.0.1",
            "--db-name",
            "example",
            "--db-username",
            "postgres",
            "--publication",
            "example_publication",
            "--catalog-url",
            "postgres://example:placeholder-password@127.0.0.1/db",
            "--data-path",
            "s3://example-bucket/data",
            "--s3-access-key-id",
            "placeholder-key-id",
            "--s3-secret-access-key",
            "placeholder-secret-key",
        ])
        .unwrap();

        assert!(args.ducklake_args.catalog_url.password() == Some("placeholder-password"));
        assert_eq!(args.ducklake_args.data_path.as_str(), "s3://example-bucket/data");
    }
}
