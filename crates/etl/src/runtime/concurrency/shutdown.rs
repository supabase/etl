//! Cooperative cancellation of individual waits.

/// Polls a future until completion or cancellation, with shutdown taking
/// priority when both are ready. Expands to an expression in an async context;
/// the future's output is preserved inside [`ShutdownResult::Ok`], including
/// any error it returns.
///
/// Both arguments are evaluated once. Cancellation drops the supplied future,
/// so use this only where dropping that future is safe. It does not abort or
/// join spawned work, undo remote effects, or perform graceful cleanup.
macro_rules! with_shutdown {
    ($future:expr, $shutdown_token:expr $(,)?) => {{
        let shutdown_token = &$shutdown_token;
        ::tokio::select! {
            biased;

            _ = shutdown_token.cancelled() => {
                $crate::runtime::concurrency::ShutdownResult::Shutdown(())
            }

            output = $future => $crate::runtime::concurrency::ShutdownResult::Ok(output),
        }
    }};
}

pub(crate) use with_shutdown;

/// Result type that distinguishes between normal operation and shutdown
/// scenarios.
///
/// [`ShutdownResult`] is used by operations that can be interrupted by shutdown
/// signals. It preserves both successful results and any partial data that was
/// being processed when shutdown was requested.
pub(crate) enum ShutdownResult<T, I> {
    /// Normal completion with the future's output, which may itself be an
    /// error.
    Ok(T),
    /// Operation was interrupted by shutdown, with any partial data preserved.
    Shutdown(I),
}

impl<T, I> ShutdownResult<T, I> {
    /// Returns true if this result represents a shutdown scenario.
    pub(crate) fn should_shutdown(&self) -> bool {
        matches!(self, ShutdownResult::Shutdown(_))
    }
}

#[cfg(test)]
#[path = "shutdown_test.rs"]
mod tests;
