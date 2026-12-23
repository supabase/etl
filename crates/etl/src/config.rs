//! Configuration objects for ETL pipelines.
//!
//! Re-exports configuration types and utilities required for pipeline setup and
//! operation.

pub use etl_config::{
    Environment, ParseDucklakeUrlError, SerializableSecretString, libpq_tcp_host,
    parse_ducklake_s3_data_path, parse_ducklake_url,
    shared::{
        BatchConfig, DestinationConfig, DestinationConfigWithoutSecrets, IntoConnectOptions,
        InvalidatedSlotBehavior, MemoryBackpressureConfig, PgConnectionConfig,
        PgConnectionConfigWithoutSecrets, PgConnectionOptions, PgConnectionOptionsBuilder,
        PipelineConfig, PipelineConfigWithoutSecrets, ReplicationSlotConfig,
        ReplicationSlotPersistence, ReplicatorConfig, ReplicatorConfigWithoutSecrets, SentryConfig,
        SupabaseConfig, SupabaseConfigWithoutSecrets, TableSyncCopyConfig, TcpKeepaliveConfig,
        TlsConfig, UnsupportedSourceValueBehavior, ValidationError,
    },
};
