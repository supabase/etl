# Scripts

Run `cargo --locked x --help` for [development commands](../DEVELOPMENT.md).
These scripts also run outside Cargo.

- [Docker Compose](docker/) starts local databases.
- [Network tests](network-tests/) exercise DNS changes, address fallback, and TLS.
- [Lock contention profiling](../crates/etl-benchmarks/README.md#lock-contention-profile)
  uses [lock-contention.sh](lock-contention.sh).
- [vendor-duckdb-extensions.sh](bin/vendor-duckdb-extensions.sh) fetches
  DuckDB extensions in container builds. Locally, use `cargo --locked x vendor-duckdb`.
