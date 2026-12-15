//! Replicates a Postgres publication to ClickHouse over HTTP or HTTPS.
//!
//! See the [example setup](https://github.com/supabase/etl/tree/main/crates/etl-examples#clickhouse)
//! for prerequisites and a seeded publication. Run with `--help` for flags.

mod support;

use std::error::Error;

use clap::{Parser, ValueEnum};
use etl::{pipeline::Pipeline, store::PostgresStore};
use etl_destinations::clickhouse::{
    ClickHouseClientConfig, ClickHouseDestination, ClickHouseEngine, ClickHouseInserterConfig,
};
use url::Url;

use crate::support::SourceArgs;

#[derive(Parser)]
#[command(version, about = "Replicate Postgres to ClickHouse. Run cargo --locked x seed first.")]
struct AppArgs {
    #[command(flatten)]
    source: SourceArgs,
    /// ClickHouse HTTP(S) endpoint.
    #[arg(
        long,
        env = "TESTS_CLICKHOUSE_URL",
        default_value = "http://localhost:8123",
        hide_env_values = true
    )]
    clickhouse_url: String,
    #[arg(long, env = "TESTS_CLICKHOUSE_USER", default_value = "etl", hide_env_values = true)]
    clickhouse_user: String,
    /// Defaults to the demo password only for the local stack.
    #[arg(long, env = "TESTS_CLICKHOUSE_PASSWORD", hide_env_values = true)]
    clickhouse_password: Option<String>,
    #[arg(long, env = "TESTS_CLICKHOUSE_DATABASE", default_value = "default")]
    clickhouse_database: String,
    /// Use merge_tree for an append-only event log.
    #[arg(long, value_enum, default_value_t = Engine::ReplacingMergeTree)]
    clickhouse_engine: Engine,
}

#[derive(Clone, ValueEnum)]
#[value(rename_all = "snake_case")]
enum Engine {
    MergeTree,
    ReplacingMergeTree,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = AppArgs::parse();
    support::init();

    let url = Url::parse(&args.clickhouse_url)?;
    let local =
        matches!(url.host_str(), Some("localhost" | "127.0.0.1")) && args.clickhouse_user == "etl";
    let password = args.clickhouse_password.or_else(|| local.then(|| "etl".to_owned()));
    let engine = match args.clickhouse_engine {
        Engine::MergeTree => ClickHouseEngine::MergeTree,
        Engine::ReplacingMergeTree => ClickHouseEngine::ReplacingMergeTree,
    };

    let config = args.source.into_config();
    let store = PostgresStore::new(&config.id, config.store_pg_connection().clone()).await?;
    let destination = ClickHouseDestination::new(
        url,
        args.clickhouse_user,
        password,
        args.clickhouse_database,
        ClickHouseInserterConfig { engine, ..Default::default() },
        ClickHouseClientConfig::default(),
        store.clone(),
    )?;
    destination.validate_engine_support().await?;

    support::run(Pipeline::new(config, store, destination)).await
}
