//! Scratch DuckDB connections for checking DuckLake test catalogs.

use duckdb::{Config, Connection};

/// Opens a scratch connection for attaching the DuckLake catalog in tests.
pub(crate) fn open(vendored_extensions: bool) -> Connection {
    let mut config = Config::default();
    if vendored_extensions {
        config = config
            .enable_autoload_extension(false)
            .expect("failed to disable DuckDB extension autoload");
    }

    let connection =
        Connection::open_in_memory_with_flags(config).expect("failed to open verification DuckDB");
    connection
        .execute_batch("SET preserve_insertion_order = false;")
        .expect("failed to configure verification DuckDB session");

    connection
}
