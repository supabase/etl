//! Isolated ClickHouse databases for tests and benchmarks.

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use clickhouse::{Client, error::Error};
use url::Url;

use crate::{
    clickhouse::{
        client::{redact_clickhouse_error, with_lz4_responses},
        sql::quote_identifier,
    },
    retry::{RetryPolicy, retry_with_backoff},
};

const DATABASE_RETRY_POLICY: RetryPolicy = RetryPolicy {
    max_retries: 4,
    initial_delay: Duration::from_millis(200),
    max_delay: Duration::from_millis(800),
};

/// An unscoped client and the database this run created. The caller owns
/// teardown.
pub struct TemporaryDatabase {
    root: Client,
    name: String,
    created: AtomicBool,
}

impl TemporaryDatabase {
    /// Configures the client without issuing any requests.
    pub fn new(url: &Url, user: &str, password: Option<&str>, name: String) -> Self {
        let mut root = with_lz4_responses(Client::default()).with_url(url.as_str()).with_user(user);
        if let Some(password) = password {
            root = root.with_password(password);
        }

        Self { root, name, created: AtomicBool::new(false) }
    }

    /// The exact database name used by the destination.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Never adopt a pre-existing database. A collision must fail setup before
    /// any writes, and must leave the other owner's database untouched.
    pub async fn create(&self) -> Result<(), Error> {
        let sql = format!("create database {}", quote_identifier(&self.name));
        self.execute(&sql).await?;
        self.created.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// Drops only a database successfully created by this handle.
    pub async fn cleanup(&self) -> Result<(), Error> {
        if self.created.load(Ordering::Relaxed) {
            let sql = format!("drop database if exists {} sync", quote_identifier(&self.name));
            self.execute(&sql).await?;
            self.created.store(false, Ordering::Relaxed);
        }
        Ok(())
    }

    async fn execute(&self, sql: &str) -> Result<(), Error> {
        retry_with_backoff(
            DATABASE_RETRY_POLICY,
            |_| false,
            |delay| delay,
            |_| {},
            || self.root.query(sql).execute(),
        )
        .await
        .map_err(redact_clickhouse_error)
    }

    #[cfg(feature = "test-utils")]
    pub(super) fn root(&self) -> &Client {
        &self.root
    }
}

#[cfg(test)]
mod tests {
    use tokio::time::timeout;

    use super::*;
    use crate::test_server::serve_requests;

    /// A collision must never grant permission to drop someone else's database.
    #[tokio::test]
    async fn cleanup_only_drops_a_database_we_created() {
        let (url, server) = serve_requests(
            vec![
                (400, "Code: 82. DATABASE_ALREADY_EXISTS".to_owned()),
                (200, String::new()),
                (200, String::new()),
            ],
            |request, head_end| Some(String::from_utf8(request[head_end..].to_vec()).unwrap()),
        )
        .await;
        let url = Url::parse(&url).unwrap();
        let existing = TemporaryDatabase::new(&url, "test", None, "existing".to_owned());
        let fresh = TemporaryDatabase::new(&url, "test", None, "fresh".to_owned());

        assert!(existing.create().await.is_err());
        existing.cleanup().await.unwrap();

        fresh.create().await.unwrap();
        fresh.cleanup().await.unwrap();
        fresh.cleanup().await.unwrap();

        let statements = timeout(Duration::from_secs(5), server).await.unwrap().unwrap();
        assert_eq!(
            statements,
            [
                r#"create database "existing""#,
                r#"create database "fresh""#,
                r#"drop database if exists "fresh" sync"#,
            ]
        );
    }
}
