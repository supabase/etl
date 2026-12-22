# `etl-config`

Shared connection, pipeline, and destination settings for
[Supabase ETL](https://supabase.github.io/etl/). Embedded applications can
import pipeline types from `etl::config`. Enable `loader` for [YAML files and
environment overrides](src/load.rs), or `loader-json` for JSON support too.

- [Pipeline defaults and validation](src/shared/pipeline.rs)
- [Destination settings](src/shared/destination.rs)
- [Standalone configuration example](https://supabase.github.io/etl/guides/standalone-replicator/#create-the-configuration)

Keep credentials in secret fields. Use the corresponding `WithoutSecrets`
types when exposing configuration to callers that do not need credentials.
