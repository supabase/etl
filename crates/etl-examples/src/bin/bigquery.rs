//! Replicates a Postgres publication to a BigQuery dataset.
//!
//! See the [example setup](https://github.com/supabase/etl/tree/main/crates/etl-examples#bigquery)
//! for prerequisites and a seeded publication. Run with `--help` for flags.

mod support;

use std::{error::Error, num::NonZeroU16};

use clap::Parser;
use etl::{
    pipeline::{Pipeline, PipelineId},
    store::PostgresStore,
};
use etl_destinations::bigquery::BigQueryDestination;

use crate::support::SourceArgs;

#[derive(Parser)]
#[command(version, about = "Replicate Postgres tables to an existing BigQuery dataset.")]
struct AppArgs {
    #[command(flatten)]
    source: SourceArgs,
    /// Path to a service account JSON key file.
    #[arg(long, env = "TESTS_BIGQUERY_SA_KEY_PATH", hide_env_values = true)]
    bq_sa_key_file: String,
    #[arg(long, env = "TESTS_BIGQUERY_PROJECT_ID", hide_env_values = true)]
    bq_project_id: String,
    /// Existing dataset in the selected project.
    #[arg(long)]
    bq_dataset_id: String,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = AppArgs::parse();
    support::init();

    let config = args.source.into_config();
    let store = PostgresStore::new(&config.id, config.store_pg_connection().clone()).await?;

    let destination = BigQueryDestination::new_with_key_path(
        args.bq_project_id,
        args.bq_dataset_id,
        &args.bq_sa_key_file,
        None,
        NonZeroU16::MIN,
        PipelineId::from(&config.id),
        store.clone(),
    )
    .await?;

    support::run(Pipeline::new(config, store, destination)).await
}
