# `etl-config`

Shared connection, pipeline, and destination settings for
[Supabase ETL](https://supabase.github.io/etl/). Embedded applications can
import pipeline types from `etl::config`. Standalone ETL tools use
[`etl-loader`](../etl-loader/src/lib.rs) for YAML, JSON, and environment overrides.

- [Pipeline defaults and validation](src/shared/pipeline.rs)
- [Destination settings](src/shared/destination.rs)
- [Standalone configuration example](https://supabase.github.io/etl/guides/standalone-replicator/#create-the-configuration)

Keep credentials in secret fields. Use the corresponding `WithoutSecrets`
types when exposing configuration to callers that do not need credentials.
