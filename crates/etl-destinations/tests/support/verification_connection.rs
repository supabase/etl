use std::ops::Deref;

use duckdb::{Config, Connection};
use tempfile::TempDir;

/// Owns one file-backed verification database and removes it when closed.
pub(crate) struct VerificationConnection {
    connection: Connection,
    // The connection must close before its directory is removed.
    _directory: TempDir,
}

impl VerificationConnection {
    pub(crate) fn open(vendored_extensions: bool) -> Self {
        let directory = tempfile::Builder::new()
            .prefix("etl_ducklake_verify_")
            .tempdir()
            .expect("failed to create verification duckdb dir");
        let mut config = Config::default();
        if vendored_extensions {
            config = config
                .enable_autoload_extension(false)
                .expect("failed to disable DuckDB extension autoload");
        }

        let connection =
            Connection::open_with_flags(directory.path().join("verify.duckdb"), config)
                .expect("failed to open verification DuckDB");
        connection
            .execute_batch("SET preserve_insertion_order = false;")
            .expect("failed to configure verification DuckDB session");

        Self { connection, _directory: directory }
    }
}

impl Deref for VerificationConnection {
    type Target = Connection;

    fn deref(&self) -> &Self::Target {
        &self.connection
    }
}
