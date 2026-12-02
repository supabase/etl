//! Named SQLx pools with query duration and count metrics.
//!
//! Each polled request records one sample on completion or cancellation,
//! including result consumption. BEGIN also includes the wait for its
//! connection; waiting in [`InstrumentedPgPool::acquire`] is not recorded.
//! Explicit BEGIN and COMMIT requests count separately; closing an uncommitted
//! transaction's connection does not. Raw SQL batches count once, and unpolled
//! requests do not count. Labels contain only the fixed pool name.

use std::{task::Poll, time::Instant};

use futures::{FutureExt, StreamExt, future::BoxFuture, stream::BoxStream};
use metrics::{Histogram, histogram};
use sqlx::{
    Describe, Either, Execute, Executor, PgConnection, PgPool, Postgres, SqlStr,
    pool::PoolConnection,
    postgres::{PgQueryResult, PgRow, PgStatement, PgTypeInfo},
};

use crate::observability::{ETL_POSTGRES_QUERY_DURATION_SECONDS, POOL_LABEL, register_metrics};

/// Records one sample when a request finishes or is cancelled.
#[derive(Debug)]
struct QueryTimer {
    /// Registered histogram for the originating pool.
    duration: Histogram,
    /// Request start, before pool acquisition or execution.
    started_at: Instant,
}

impl QueryTimer {
    /// Starts timing one request.
    fn new(duration: Histogram) -> Self {
        Self { duration, started_at: Instant::now() }
    }
}

impl Drop for QueryTimer {
    fn drop(&mut self) {
        self.duration.record(self.started_at.elapsed().as_secs_f64());
    }
}

/// Instruments SQLx requests on a pooled connection or transaction.
#[derive(Debug)]
pub(crate) struct InstrumentedPgExecutor<E> {
    /// Wrapped executor.
    inner: E,
    /// Registered histogram reused without a per-query metric lookup.
    duration: Histogram,
}

impl<'c, E: Executor<'c, Database = Postgres> + 'c> Executor<'c> for InstrumentedPgExecutor<E> {
    type Database = Postgres;

    fn fetch_many<'e, 'q: 'e, Q>(
        self,
        query: Q,
    ) -> BoxStream<'e, Result<Either<PgQueryResult, PgRow>, sqlx::Error>>
    where
        'c: 'e,
        Q: 'q + Execute<'q, Postgres>,
    {
        // Start on first poll, then keep one timer for the whole result stream.
        futures::stream::once(async move {
            let mut timer = Some(QueryTimer::new(self.duration));
            let mut stream = self.inner.fetch_many(query);
            futures::stream::poll_fn(move |cx| {
                let result = stream.as_mut().poll_next(cx);
                if matches!(result, Poll::Ready(None | Some(Err(_)))) {
                    timer.take();
                }

                result
            })
        })
        .flatten()
        .boxed()
    }

    fn fetch_optional<'e, 'q: 'e, Q>(
        self,
        query: Q,
    ) -> BoxFuture<'e, Result<Option<PgRow>, sqlx::Error>>
    where
        'c: 'e,
        Q: 'q + Execute<'q, Postgres>,
    {
        async move {
            let _timer = QueryTimer::new(self.duration);

            self.inner.fetch_optional(query).await
        }
        .boxed()
    }

    fn prepare_with<'e>(
        self,
        sql: SqlStr,
        parameters: &'e [PgTypeInfo],
    ) -> BoxFuture<'e, Result<PgStatement, sqlx::Error>>
    where
        'c: 'e,
    {
        async move {
            let _timer = QueryTimer::new(self.duration);

            self.inner.prepare_with(sql, parameters).await
        }
        .boxed()
    }

    fn describe<'e>(self, sql: SqlStr) -> BoxFuture<'e, Result<Describe<Postgres>, sqlx::Error>>
    where
        'c: 'e,
    {
        async move {
            let _timer = QueryTimer::new(self.duration);

            self.inner.describe(sql).await
        }
        .boxed()
    }
}

/// A SQLx pool with request durations labeled by pool name.
#[derive(Debug, Clone)]
pub(crate) struct InstrumentedPgPool {
    /// Pool kept private to prevent accidentally bypassing instrumentation.
    inner: PgPool,
    /// Registered histogram reused by this pool and its transactions.
    duration: Histogram,
}

impl InstrumentedPgPool {
    /// Wraps an existing pool without changing its connection settings.
    ///
    /// Initialize the metrics recorder first; the histogram handle is cached.
    pub(crate) fn new(inner: PgPool, name: &'static str) -> Self {
        register_metrics();

        Self {
            inner,
            duration: histogram!(ETL_POSTGRES_QUERY_DURATION_SECONDS, POOL_LABEL => name),
        }
    }

    /// Acquires one connection whose requests retain this pool's metric name.
    ///
    /// Waiting for the connection is not recorded as a request, so callers can
    /// bound acquisition and queries separately.
    pub(crate) async fn acquire(&self) -> Result<InstrumentedPgConnection, sqlx::Error> {
        let connection = self.inner.acquire().await?;

        Ok(InstrumentedPgConnection {
            connection,
            released: false,
            duration: self.duration.clone(),
        })
    }

    /// Begins a transaction whose statements retain this pool's metric name.
    pub(crate) async fn begin(&self) -> Result<InstrumentedPgTransaction, sqlx::Error> {
        let _timer = QueryTimer::new(self.duration.clone());
        let connection = self.inner.acquire().await?;
        // Own the connection before BEGIN, so a cancelled BEGIN also closes it.
        let mut transaction = InstrumentedPgTransaction {
            connection,
            committed: false,
            duration: self.duration.clone(),
        };
        // Uppercase matches SQLx's own statement text, which tests observe.
        sqlx::raw_sql("BEGIN").execute(&mut *transaction.connection).await?;

        Ok(transaction)
    }
}

/// A transaction that retains its originating pool's query instrumentation.
///
/// Dropping it before [`Self::commit`] succeeds closes the connection instead
/// of returning it to the pool, which rolls the transaction back server-side.
/// SQLx pings a returned connection before reuse without a deadline, so a
/// connection abandoned mid-request on an unresponsive server would otherwise
/// hold its pool slot indefinitely; SQLx bounds the close instead.
#[derive(Debug)]
pub(crate) struct InstrumentedPgTransaction {
    /// Pooled connection with this transaction open.
    connection: PoolConnection<Postgres>,
    /// Whether COMMIT succeeded, so the connection can return to the pool.
    committed: bool,
    /// Registered histogram inherited from the pool.
    duration: Histogram,
}

impl InstrumentedPgTransaction {
    /// Returns an instrumented executor borrowing this transaction.
    pub(crate) fn executor(&mut self) -> InstrumentedPgExecutor<&mut PgConnection> {
        InstrumentedPgExecutor { inner: &mut *self.connection, duration: self.duration.clone() }
    }

    /// Commits the transaction and records its duration.
    pub(crate) async fn commit(mut self) -> Result<(), sqlx::Error> {
        let _timer = QueryTimer::new(self.duration.clone());
        sqlx::raw_sql("COMMIT").execute(&mut *self.connection).await?;
        self.committed = true;

        Ok(())
    }
}

impl Drop for InstrumentedPgTransaction {
    fn drop(&mut self) {
        if !self.committed {
            self.connection.close_on_drop();
        }
    }
}

/// A pooled connection that retains its originating pool's query
/// instrumentation.
///
/// Dropping it before [`Self::release`] closes the connection instead of
/// returning it to the pool. A request abandoned by a timeout or by
/// cancellation leaves the connection mid-request, and SQLx pings a returned
/// connection without a deadline, so an unresponsive server would otherwise
/// hold its pool slot.
#[derive(Debug)]
pub(crate) struct InstrumentedPgConnection {
    /// Pooled connection, closed on drop unless released.
    connection: PoolConnection<Postgres>,
    /// Whether its last request completed, so it can return to the pool.
    released: bool,
    /// Registered histogram inherited from the pool.
    duration: Histogram,
}

impl InstrumentedPgConnection {
    /// Returns an instrumented executor borrowing this connection.
    pub(crate) fn executor(&mut self) -> InstrumentedPgExecutor<&mut PgConnection> {
        InstrumentedPgExecutor { inner: &mut *self.connection, duration: self.duration.clone() }
    }

    /// Returns the connection to the pool once its last request completed.
    pub(crate) fn release(mut self) {
        self.released = true;
    }
}

impl Drop for InstrumentedPgConnection {
    fn drop(&mut self) {
        if !self.released {
            self.connection.close_on_drop();
        }
    }
}

#[cfg(all(test, feature = "test-utils"))]
#[path = "pool_test.rs"]
mod tests;
