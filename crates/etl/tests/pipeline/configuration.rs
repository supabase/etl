//! Pipeline configuration is rejected before startup can connect to the source.
//! These cases run without a PostgreSQL service.

use std::error::Error;

use etl::{
    error::ErrorKind,
    pipeline::Pipeline,
    test_utils::{memory_destination::MemoryDestination, store::TestStore},
};
use etl_config::shared::PipelineConfig;
use etl_postgres::slots::PipelineIdError;

/// Unsupported IDs fail before migrations, connections, or destination startup.
#[tokio::test]
async fn pipeline_id_is_validated_before_startup() {
    for id in ["".to_owned(), "A".to_owned(), "pipeline-example".to_owned(), "a".repeat(29)] {
        let config: PipelineConfig = serde_json::from_value(serde_json::json!({
            "id": id,
            "publication_name": "publication",
            "pg_connection": {
                "host": "127.0.0.1", "port": 0, "name": "postgres", "username": "postgres",
                "tls": { "enabled": false, "trusted_root_certs": "" }
            }
        }))
        .unwrap();
        let store = TestStore::new();
        let destination = MemoryDestination::new(store.clone());
        let mut pipeline = Pipeline::new(config, store, destination);

        let error = pipeline.start().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConfigError);
        assert!(error.source().unwrap().is::<PipelineIdError>());
    }
}

/// Direct library callers receive a config error before any source startup
/// work.
#[tokio::test]
async fn pipeline_retry_delay_is_validated_before_startup() {
    for delay_ms in [0, 999, 86_400_001, u64::MAX] {
        let config: PipelineConfig = serde_json::from_value(serde_json::json!({
            "id": "1",
            "publication_name": "publication",
            "table_error_retry_delay_ms": delay_ms,
            "pg_connection": {
                "host": "127.0.0.1", "port": 0, "name": "postgres", "username": "postgres",
                "tls": { "enabled": false, "trusted_root_certs": "" }
            }
        }))
        .unwrap();
        let store = TestStore::new();
        let destination = MemoryDestination::new(store.clone());
        let mut pipeline = Pipeline::new(config, store, destination);

        let err = pipeline.start().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigError);
    }
}

/// Direct library callers receive a typed source TLS error before migrations
/// or connections can start.
#[tokio::test]
async fn pipeline_source_tls_is_validated_before_startup() {
    for trusted_root_certs in ["", " \t\r\n"] {
        let config: PipelineConfig = serde_json::from_value(serde_json::json!({
            "id": "1",
            "publication_name": "publication",
            "pg_connection": {
                "host": "127.0.0.1", "port": 0, "name": "postgres", "username": "postgres",
                "tls": { "enabled": true, "trusted_root_certs": trusted_root_certs }
            }
        }))
        .unwrap();
        let store = TestStore::new();
        let destination = MemoryDestination::new(store.clone());
        let mut pipeline = Pipeline::new(config, store, destination);

        let err = pipeline.start().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigError);
        assert_eq!(
            err.source().unwrap().to_string(),
            "Field `pg_connection.tls.trusted_root_certs` must not be blank when source TLS is \
             enabled"
        );
    }
}

/// Direct library callers receive a typed concurrency error before migrations
/// or source connections can start.
#[tokio::test]
async fn pipeline_copy_concurrency_is_validated_before_startup() {
    for (workers, connections) in [(1, 257), (257, 1), (17, 16), (u16::MAX, u16::MAX)] {
        let config: PipelineConfig = serde_json::from_value(serde_json::json!({
            "id": "1",
            "publication_name": "publication",
            "max_table_sync_workers": workers,
            "max_copy_connections_per_table": connections,
            "pg_connection": {
                "host": "127.0.0.1", "port": 0, "name": "postgres", "username": "postgres",
                "tls": { "enabled": false, "trusted_root_certs": "" }
            }
        }))
        .unwrap();
        let store = TestStore::new();
        let destination = MemoryDestination::new(store.clone());
        let mut pipeline = Pipeline::new(config, store, destination);

        let err = pipeline.start().await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::ConfigError);
        assert_eq!(
            err.source().unwrap().to_string(),
            "Field `max_copy_connections_per_table` multiplied by `max_table_sync_workers` must \
             not exceed 256"
        );
    }
}
