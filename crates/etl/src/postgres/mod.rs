//! Postgres source, protocol, and migration support.

mod connect_error;
pub(crate) mod pool;
mod source_pool;
mod stream;

#[cfg(any(test, feature = "test-utils"))]
pub mod client;
#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) mod client;
pub(crate) mod codec;
pub mod migrations;

pub(crate) use source_pool::OutOfBandSourcePool;
#[cfg(test)]
pub(crate) use source_pool::QUERY_TIMEOUT as OUT_OF_BAND_QUERY_TIMEOUT;
#[cfg(any(test, feature = "test-utils"))]
pub use stream::{FeedbackHandle, ReplicationMessageStream};
#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) use stream::{FeedbackHandle, ReplicationMessageStream};
pub(crate) use stream::{TableCopyRow, TableCopyStream};
