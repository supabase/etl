//! Shared setup for the local Postgres publication and graceful shutdown.

use std::{error::Error, num::NonZeroU16};

use clap::Args;
use etl::{
    config::{PgConnectionConfig, PipelineConfig, TcpKeepaliveConfig, TlsConfig},
    destination::PipelineDestination,
    pipeline::Pipeline,
    store::PipelineStore,
};
use tracing::info;
use tracing_subscriber::EnvFilter;

// Match the local replicator so both can resume the same demo.
const PIPELINE_ID: &str = "03dg2o5teb2eucxr9ggh3uie6";

#[derive(Args)]
pub(super) struct SourceArgs {
    /// Local Postgres host. These examples disable source TLS.
    #[arg(long, env = "TESTS_DATABASE_HOST", default_value = "localhost", hide_env_values = true)]
    db_host: String,
    #[arg(long, env = "TESTS_DATABASE_PORT", default_value = "5430")]
    db_port: u16,
    #[arg(long, default_value = "etl_testdata")]
    db_name: String,
    #[arg(
        long,
        env = "TESTS_DATABASE_USERNAME",
        default_value = "postgres",
        hide_env_values = true
    )]
    db_username: String,
    /// Defaults to the demo password only for the local stack.
    #[arg(long, env = "TESTS_DATABASE_PASSWORD", hide_env_values = true)]
    db_password: Option<String>,
    /// Existing publication to replicate.
    #[arg(long, default_value = "seed_pub")]
    publication: String,
    /// Maximum time to wait for a batch to fill, in milliseconds.
    #[arg(long, default_value = "1000")]
    max_batch_fill_duration_ms: u64,
    /// Tables to copy concurrently.
    #[arg(long, default_value = "4")]
    max_table_sync_workers: NonZeroU16,
    /// Parallel Postgres connections per table during the copy.
    #[arg(long, default_value = "2")]
    max_copy_connections_per_table: NonZeroU16,
}

impl SourceArgs {
    pub(super) fn into_config(self) -> PipelineConfig {
        let local = matches!(self.db_host.as_str(), "localhost" | "127.0.0.1")
            && self.db_username == "postgres";
        let password = self.db_password.or_else(|| local.then(|| "postgres".to_owned()));
        let connection = PgConnectionConfig {
            host: self.db_host,
            hostaddr: None,
            port: self.db_port,
            name: self.db_name,
            username: self.db_username,
            password: password.map(Into::into),
            tls: TlsConfig::disabled(),
            keepalive: TcpKeepaliveConfig::default(),
        };

        let mut config = PipelineConfig::new(PIPELINE_ID, self.publication, connection);
        config.batch.max_fill_ms = self.max_batch_fill_duration_ms;
        config.max_table_sync_workers = self.max_table_sync_workers;
        config.max_copy_connections_per_table = self.max_copy_connections_per_table;
        config
    }
}

pub(super) fn init() {
    tracing_subscriber::fmt()
        .without_time()
        .with_target(false)
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| concat!("error,", module_path!(), "=info").into()),
        )
        .init();
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .expect("failed to install default crypto provider");
}

pub(super) async fn run<S: PipelineStore, D: PipelineDestination>(
    mut pipeline: Pipeline<S, D>,
) -> Result<(), Box<dyn Error>> {
    pipeline.start().await?;
    info!("pipeline started, press Ctrl+C to stop");

    // Dropping the completion future would abort workers and skip cleanup.
    let completion = pipeline.wait();
    tokio::pin!(completion);
    tokio::select! {
        result = &mut completion => result?,

        signal = tokio::signal::ctrl_c() => {
            pipeline.shutdown();
            completion.await?;
            signal?;
        }
    }

    info!("pipeline stopped");
    Ok(())
}
