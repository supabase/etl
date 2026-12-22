//! Scripted HTTP server and token provider shared by Snowflake client unit
//! tests.

use std::sync::atomic::{AtomicUsize, Ordering};

use tokio_util::task::AbortOnDropHandle;

use crate::{
    snowflake::{Result, auth::TokenProvider},
    test_server::serve_requests,
};

/// Token provider that names each token after how often it was invalidated.
#[derive(Default)]
pub(super) struct CountingTokenProvider {
    /// Number of invalidations so far.
    invalidations: AtomicUsize,
}

impl CountingTokenProvider {
    /// Returns how often the token was invalidated.
    pub(super) fn invalidations(&self) -> usize {
        self.invalidations.load(Ordering::SeqCst)
    }
}

impl TokenProvider for CountingTokenProvider {
    async fn get_token(&self) -> Result<String> {
        Ok(format!("token-{}", self.invalidations()))
    }

    async fn invalidate_token(&self) {
        self.invalidations.fetch_add(1, Ordering::SeqCst);
    }
}

/// Answers one connection per scripted `(status, body)` response.
///
/// Returns the server URL and a handle that yields the bearer token of each
/// answered request.
pub(super) async fn serve_responses(
    responses: Vec<(u16, &'static str)>,
) -> (String, AbortOnDropHandle<Vec<String>>) {
    serve_requests(
        responses.into_iter().map(|(status, body)| (status, body.to_owned())).collect(),
        |request, head_end| {
            std::str::from_utf8(&request[..head_end]).unwrap().lines().find_map(|line| {
                line.to_ascii_lowercase().strip_prefix("authorization: bearer ").map(str::to_owned)
            })
        },
    )
    .await
}

/// Answers SQL requests and records the statements, including unexpected DDL.
pub(super) async fn serve_sql_responses(
    responses: Vec<String>,
) -> (String, AbortOnDropHandle<Vec<String>>) {
    serve_requests(responses.into_iter().map(|body| (200, body)).collect(), |request, head_end| {
        let body: serde_json::Value = serde_json::from_slice(&request[head_end..]).unwrap();
        Some(body["statement"].as_str().unwrap().to_owned())
    })
    .await
}
