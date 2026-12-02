//! Catalog metadata reads with a direct fallback when the pooler fails.

use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use etl_config::{DuckLakeCatalogConnectOptionsError, ducklake_catalog_metadata_connect_options};
use metrics::Counter;
use sqlx::{
    AssertSqlSafe, Connection, Error, PgConnection, PgPool, Postgres, error::DatabaseError,
    pool::PoolConnection,
};
use tokio::time::timeout;
use tracing::warn;
use url::Url;

use crate::ducklake::metrics::record_metadata_read_error;

/// Caps the time a metadata attempt can occupy a checked-out connection.
const METADATA_READ_TIMEOUT: Duration = Duration::from_secs(7);
/// Stops server work after client cancellation; keep below the read deadline
/// to leave time for the response and connection cleanup.
const METADATA_STATEMENT_TIMEOUT: Duration = Duration::from_secs(6);

/// A metadata query future borrowing the connection and its inputs.
type MetadataQueryFuture<'a, T> = Pin<Box<dyn Future<Output = Result<T, Error>> + Send + 'a>>;

/// Drops an interrupted connection without flushing SQLx's queued rollback.
struct MetadataConnection(Option<PoolConnection<Postgres>>);

impl Drop for MetadataConnection {
    fn drop(&mut self) {
        if let Some(connection) = self.0.take() {
            drop(connection.detach());
        }
    }
}

/// Executes one metadata attempt with separate checkout and read deadlines.
async fn read_metadata<T, Args>(
    pool: &PgPool,
    read_timeout: Duration,
    args: &Args,
    query: impl for<'a> FnOnce(&'a mut PgConnection, &'a Args) -> MetadataQueryFuture<'a, T>,
) -> Result<T, Error> {
    let mut checked_out = MetadataConnection(Some(pool.acquire().await?));
    timeout(read_timeout, async {
        let connection = checked_out.0.as_mut().expect("Metadata connection was just acquired");
        let mut transaction = connection.begin().await?;

        let statement_timeout_sql =
            format!("set local statement_timeout = '{}ms'", METADATA_STATEMENT_TIMEOUT.as_millis());
        sqlx::raw_sql(AssertSqlSafe(statement_timeout_sql)).execute(&mut *transaction).await?;

        let result = query(&mut transaction, args).await?;
        transaction.commit().await?;

        // SQLx's default Drop spawns an unbounded pool-return ping. Its hidden
        // return future keeps the connection and slot under our deadline.
        let return_to_pool = connection.return_to_pool();
        checked_out.0 = None;
        return_to_pool.await;

        Ok(result)
    })
    .await
    .map_err(|_| {
        Error::Io(io::Error::new(
            io::ErrorKind::TimedOut,
            "DuckLake catalog metadata read timed out",
        ))
    })?
}

/// Describes a SQLx failure without exposing provider-controlled text.
fn metadata_error_category(error: &Error) -> &'static str {
    match error {
        Error::Configuration(_) => "Connection configuration error",
        Error::Database(_) => "Database error",
        Error::Io(error) if error.kind() == io::ErrorKind::TimedOut => "Metadata read timed out",
        Error::Io(_) => "Connection I/O error",
        Error::Tls(_) => "TLS connection error",
        Error::Protocol(_) => "Protocol error",
        Error::PoolTimedOut => "Connection pool timeout",
        Error::PoolClosed => "Connection pool closed",
        Error::WorkerCrashed => "Connection worker crashed",
        _ => "Metadata query error",
    }
}

/// Shared routing for read-only DuckLake catalog queries.
///
/// Except for server query cancellations, the first failed pooled read is
/// retried through the direct pool. All clones then use the direct pool until
/// this reader is recreated, avoiding repeated pooler delays and warnings.
/// The direct pool retains its connection limit.
#[derive(Clone)]
pub struct DuckLakeMetadataPool {
    /// Existing direct pool, also shared with foreground catalog operations.
    direct: PgPool,
    /// Independently bounded pool used until fallback is required.
    pooler: Option<PgPool>,
    /// Whether any clone has switched to direct reads.
    fallback: Arc<AtomicBool>,
    /// Optional caller-owned metric for the first transition to direct reads.
    fallback_counter: Counter,
}

impl DuckLakeMetadataPool {
    /// Builds a lazy pooler connection while preserving direct connection
    /// options.
    pub fn new(
        direct: PgPool,
        pooler_url: Option<&Url>,
    ) -> Result<Self, DuckLakeCatalogConnectOptionsError> {
        let pooler = pooler_url
            .map(|url| {
                let options = ducklake_catalog_metadata_connect_options(url)?;
                // PgBouncer rejects untracked startup parameters by default.
                Ok(direct.options().clone().connect_lazy_with(options.extra_float_digits(None)))
            })
            .transpose()?;
        Ok(Self {
            direct,
            pooler,
            fallback: Arc::new(AtomicBool::new(false)),
            fallback_counter: Counter::noop(),
        })
    }

    /// Attaches a counter before cloning the reader and publishes its initial
    /// value without resetting an existing count. Any clone switching to
    /// direct reads increments it once.
    pub fn with_fallback_counter(mut self, counter: Counter) -> Self {
        counter.increment(0);
        self.fallback_counter = counter;
        self
    }

    /// Runs a read-only query in a pinned transaction, retrying once on the
    /// direct pool after a pooled failure other than query cancellation.
    ///
    /// Each attempt has seven seconds after checkout to run the transaction and
    /// release the connection. A transaction-local six-second statement
    /// timeout also stops server work after a client disconnect. The query
    /// must be read-only and disable statement persistence for transaction
    /// poolers. Keep borrowed query inputs in `args` so the callback can borrow
    /// them alongside the connection.
    pub async fn read<T, Args>(
        &self,
        operation: &'static str,
        args: Args,
        query: impl for<'a> Fn(&'a mut PgConnection, &'a Args) -> MetadataQueryFuture<'a, T>,
    ) -> Result<T, Error> {
        self.read_with_timeout(operation, METADATA_READ_TIMEOUT, args, query).await
    }

    /// Routes an operation through the preferred endpoint with the given read
    /// deadline.
    async fn read_with_timeout<T, Args>(
        &self,
        operation: &'static str,
        read_timeout: Duration,
        args: Args,
        query: impl for<'a> Fn(&'a mut PgConnection, &'a Args) -> MetadataQueryFuture<'a, T>,
    ) -> Result<T, Error> {
        if let Some(pooler) = &self.pooler
            && !self.fallback.load(Ordering::Relaxed)
        {
            match read_metadata(pooler, read_timeout, &args, &query).await {
                Ok(result) => return Ok(result),
                Err(error) => {
                    record_metadata_read_error("pooler", &error);

                    // A canceled query does not indicate an unhealthy pooler.
                    if error.as_database_error().and_then(DatabaseError::code).as_deref()
                        == Some("57014")
                    {
                        return Err(error);
                    }

                    if !self.fallback.swap(true, Ordering::Relaxed) {
                        self.fallback_counter.increment(1);
                        // Provider messages can echo credentials or row values.
                        // Keep the category and code without their raw text.
                        warn!(
                            operation,
                            error = %metadata_error_category(&error),
                            sqlstate = error.as_database_error().and_then(DatabaseError::code).as_deref(),
                            "ducklake catalog pooler read failed; falling back to the direct catalog connection"
                        );
                    }
                }
            }
        }
        read_metadata(&self.direct, read_timeout, &args, &query)
            .await
            .inspect_err(|error| record_metadata_read_error("direct", error))
    }
}

#[cfg(test)]
#[path = "metadata_test.rs"]
mod tests;
