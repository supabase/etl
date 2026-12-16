//! Snowflake integration tests for SQL, Snowpipe Streaming, and ETL pipelines.

use std::sync::Arc;

use etl::{pipeline::PipelineId, test_utils::store::TestStore};
use etl_destinations::snowflake::{
    AuthManager, Client, Config, Destination, HttpExchanger, SqlClient,
    test_utils::load_test_config,
};
use reqwest::Client as HttpClient;

use self::common::build_auth;

mod auth;
mod common;
mod crash_replay;
mod destination;
mod large_rows;
mod partial_updates;
mod pipeline;
mod sql_client;
mod stream_client;
mod views;

type SnowflakeTestDestination = Destination<TestStore>;

/// Shared Snowflake clients and store for direct writes and pipeline tests.
struct TestHarness {
    destination: SnowflakeTestDestination,
    sql: SqlClient<AuthManager<HttpExchanger>>,
    config: Config,
    store: TestStore,
}

impl TestHarness {
    fn new() -> Self {
        Self::with_pipeline_id("1".into())
    }

    fn with_pipeline_id(pipeline_id: PipelineId) -> Self {
        let config = load_test_config().clone_without_credentials();
        let auth = build_auth();
        let sql = SqlClient::new(
            config.clone_without_credentials(),
            Arc::clone(&auth),
            HttpClient::new(),
        );
        let store = TestStore::new();

        let client = Client::new(auth, pipeline_id);
        let destination = Destination::new(client, store.clone());

        Self { destination, sql, config, store }
    }
}
