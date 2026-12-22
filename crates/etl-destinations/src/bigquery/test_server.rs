//! Scripted local HTTP responses for BigQuery SDK tests.

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use gcp_bigquery_client::{
    Client, auth::Authenticator, client_builder::ClientBuilder, error::BQError,
};
use serde_json::{Value, json};
use tokio_util::task::AbortOnDropHandle;

use crate::test_server::serve_requests;

/// Counts request authentication and supplies an inert fixture token.
#[derive(Clone, Default)]
pub(super) struct TestAuthenticator(Arc<AtomicUsize>);

impl TestAuthenticator {
    pub(super) fn requests(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

#[async_trait::async_trait]
impl Authenticator for TestAuthenticator {
    async fn access_token(&self) -> Result<String, BQError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok("placeholder-token".to_owned())
    }
}

/// Serves a finite response script and captures requests through the real
/// BigQuery SDK, including JSON bodies and result-page parameters.
pub(super) async fn http_fixture(
    responses: Vec<(u16, Value)>,
) -> (Client, AbortOnDropHandle<Vec<(String, Value)>>) {
    let responses =
        responses.into_iter().map(|(status, body)| (status, body.to_string())).collect();
    let (base_url, server) = serve_requests(responses, |request, head_end| {
        let line = std::str::from_utf8(&request[..head_end]).unwrap().lines().next().unwrap();
        let body = &request[head_end..];
        let body =
            if body.is_empty() { Value::Null } else { serde_json::from_slice(body).unwrap() };
        Some((line.to_owned(), body))
    })
    .await;

    let client = ClientBuilder::new()
        .with_v2_base_url(base_url)
        .build_from_authenticator(Arc::new(TestAuthenticator::default()))
        .await
        .unwrap();

    (client, server)
}

/// Returns a structured BigQuery failure for the HTTP fixture.
pub(super) fn http_error(code: u16, reason: &str) -> (u16, Value) {
    let body = json!({
        "error": {"code": code, "message": "untrusted", "errors": [{"reason": reason}]}
    });
    (code, body)
}
