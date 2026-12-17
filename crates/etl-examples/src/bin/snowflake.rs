//! Streams a Postgres publication to Snowflake using Snowpipe Streaming.
//!
//! See the [example setup](https://github.com/supabase/etl/tree/main/crates/etl-examples#snowflake)
//! for prerequisites and a seeded publication. Run with `--help` for flags.

mod support;

use std::{error::Error, sync::Arc};

use clap::Parser;
use etl::{
    pipeline::{Pipeline, PipelineId},
    store::PostgresStore,
};
use etl_destinations::snowflake::{AuthManager, Client, Config, Destination};

use crate::support::SourceArgs;

#[derive(Parser)]
#[command(version, about = "Stream Postgres tables to Snowflake using TESTS_SNOWFLAKE_CONNECTION.")]
struct AppArgs {
    #[command(flatten)]
    source: SourceArgs,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = AppArgs::parse();
    support::init();

    let config = args.source.into_config();
    let store = PostgresStore::new(&config.id, config.store_pg_connection().clone()).await?;

    let auth = Arc::new(AuthManager::new(Config::require_tests_env()?)?);
    let client = Client::new(auth, PipelineId::from(&config.id));
    let destination = Destination::new(client, store.clone());

    support::run(Pipeline::new(config, store, destination)).await
}
