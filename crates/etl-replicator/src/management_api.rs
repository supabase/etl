use std::{
    error::Error,
    net::{IpAddr, Ipv6Addr},
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use etl::error::EtlError;
use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize, Serializer};
use sha2::{Digest, Sha256};
use tracing::{info, warn};

use crate::error::ReplicatorError;

/// Postmark template alias used for pipeline notifications.
const PIPELINE_NOTIFICATION_TEMPLATE_ALIAS: &str = "etl-pipeline-notification";
/// Prefix that distinguishes pipeline error deduplication keys.
const PIPELINE_ERROR_DEDUP_KEY_PREFIX: &str = "pipeline-error";
/// Customer-facing title for pipeline error emails.
const PIPELINE_ERROR_NOTIFICATION_TITLE: &str = "Replication pipeline error";
/// Customer-facing explanation for pipeline error emails.
const PIPELINE_ERROR_NOTIFICATION_MESSAGE: &str = "Your replication pipeline encountered an error \
                                                   during execution. Review the details below and \
                                                   check the logs for more information.";
/// Customer-facing label displayed above pipeline error details.
const PIPELINE_ERROR_NOTIFICATION_DETAILS_LABEL: &str = "Error details";

/// Request payload for an ETL email.
#[derive(Debug, Serialize)]
struct EtlEmailRequest<'a> {
    /// Postmark template alias to use for the email.
    template_alias: &'a str,
    /// Caller-provided key used to deduplicate the email.
    dedup_key: &'a str,
    /// Fields passed to the selected Postmark template.
    fields: PipelineErrorEmailFields<'a>,
}

/// Template fields for a pipeline error email.
#[derive(Debug, Serialize)]
struct PipelineErrorEmailFields<'a> {
    /// Unique identifier for the pipeline that encountered the error.
    pipeline_id: &'a str,
    /// Customer-facing email title.
    notification_title: &'a str,
    /// Customer-facing explanation of the notification.
    notification_message: &'a str,
    /// Label displayed above the error details.
    notification_details_label: &'a str,
    /// Human-readable error message describing the failure.
    notification_details: &'a str,
}

/// Response from the ETL email API.
///
/// Contains information about whether the email was successfully processed and
/// whether it was deduplicated.
#[derive(Debug, Deserialize)]
struct EtlEmailResponse {
    /// Whether the email was deduplicated.
    deduplicated: bool,
}

/// Identifies ETL failures by kind and description, preserving aggregate
/// order and nesting without including per-attempt details or causes.
struct EtlErrorIdentity<'a>(&'a EtlError);

impl Serialize for EtlErrorIdentity<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let error = self.0;
        match error.errors() {
            Some(children) => serializer.collect_seq(children.iter().map(EtlErrorIdentity)),
            None => (error.kind(), error.description()).serialize(serializer),
        }
    }
}

/// The API may compare keys from different replicator builds, so the digest
/// and its encoding must stay stable across releases.
fn fingerprint(bytes: &[u8]) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(bytes))
}

/// Builds the caller-owned deduplication key for a pipeline error.
fn pipeline_error_dedup_key(pipeline_id: &str, error_hash: &str) -> String {
    format!("{PIPELINE_ERROR_DEDUP_KEY_PREFIX}:{pipeline_id}:{error_hash}")
}

/// Authenticated client for the managed project's replication endpoints.
#[derive(Debug, Clone)]
pub(crate) struct ManagementApiClient {
    /// HTTP client for making requests.
    client: reqwest::Client,
    /// Base URL for the managed system routes.
    api_url: String,
    /// Supabase API key for authentication.
    api_key: SecretString,
    /// Supabase project reference.
    project_ref: String,
    /// Pipeline identifier.
    pipeline_id: String,
}

impl ManagementApiClient {
    /// Creates the authenticated client shared by managed system requests.
    pub(crate) fn new(
        api_url: String,
        api_key: SecretString,
        project_ref: String,
        pipeline_id: String,
    ) -> Result<Self, reqwest::Error> {
        // Require direct IPv6 connections to the Supabase API, without IPv4
        // fallback.
        let client = reqwest::Client::builder()
            .local_address(IpAddr::V6(Ipv6Addr::UNSPECIFIED))
            .no_proxy()
            .connect_timeout(Duration::from_secs(2))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;

        Ok(Self {
            client,
            api_url: api_url.trim_end_matches('/').to_owned(),
            api_key,
            project_ref,
            pipeline_id,
        })
    }

    /// Identifies the project used in the system route.
    pub(crate) fn project_ref(&self) -> &str {
        &self.project_ref
    }

    /// Sends an error notification to the Supabase API.
    ///
    /// Waits for the request to complete or time out. Failures are logged
    /// without propagating them to the pipeline.
    pub(crate) async fn notify_error(&self, error: &ReplicatorError) {
        let error_message = error.to_string();
        let identity = match error {
            ReplicatorError::Etl(error) => serde_json::to_vec(&EtlErrorIdentity(error)),
            _ => serde_json::to_vec(&error_message),
        };
        let error_hash = match identity {
            Ok(bytes) => fingerprint(&bytes),
            Err(err) => {
                warn!(error = %err, "failed to encode error notification identity");
                return;
            }
        };

        let dedup_key = pipeline_error_dedup_key(&self.pipeline_id, &error_hash);
        let email = self.pipeline_error_email_request(&dedup_key, &error_message);

        info!(
            error_hash = %error_hash,
            "sending error notification to supabase api"
        );

        match self.send_email(&email).await {
            Ok(response) => {
                info!(
                    deduplicated = %response.deduplicated,
                    "error notification sent successfully"
                );
            }
            Err(err) => {
                warn!(
                    error = %err,
                    "failed to send error notification, continuing without notification"
                );
            }
        }
    }

    /// Builds a request under the configured project's system route.
    fn post(&self, path: &str) -> reqwest::RequestBuilder {
        self.client.post(format!("{}/system/replication/{}/{path}", self.api_url, self.project_ref))
    }

    /// Sends a bodyless source repair request with the managed system key.
    pub(crate) async fn request_source_repair(
        &self,
        source_id: &str,
        cluster_id: &str,
        phase: &str,
    ) -> Result<reqwest::Response, reqwest::Error> {
        let request = self
            .post(&format!("sources/{source_id}"))
            .query(&[("cluster_id", cluster_id), ("repair_phase", phase)]);
        self.client.execute(self.authenticated_request(request)?).await
    }

    /// Builds a pipeline error email request.
    fn pipeline_error_email_request<'a>(
        &'a self,
        dedup_key: &'a str,
        error_message: &'a str,
    ) -> EtlEmailRequest<'a> {
        EtlEmailRequest {
            template_alias: PIPELINE_NOTIFICATION_TEMPLATE_ALIAS,
            dedup_key,
            fields: PipelineErrorEmailFields {
                pipeline_id: &self.pipeline_id,
                notification_title: PIPELINE_ERROR_NOTIFICATION_TITLE,
                notification_message: PIPELINE_ERROR_NOTIFICATION_MESSAGE,
                notification_details_label: PIPELINE_ERROR_NOTIFICATION_DETAILS_LABEL,
                notification_details: error_message,
            },
        }
    }

    /// Builds an HTTP request for an ETL email.
    fn build_email_request(
        &self,
        email: &EtlEmailRequest<'_>,
    ) -> Result<reqwest::Request, reqwest::Error> {
        self.authenticated_request(self.post("emails").timeout(Duration::from_secs(10)).json(email))
    }

    fn authenticated_request(
        &self,
        request: reqwest::RequestBuilder,
    ) -> Result<reqwest::Request, reqwest::Error> {
        let mut request = request.header("apikey", self.api_key.expose_secret()).build()?;

        if let Some(api_key) = request.headers_mut().get_mut("apikey") {
            api_key.set_sensitive(true);
        }

        Ok(request)
    }

    /// Sends an ETL email request to the API endpoint.
    async fn send_email(
        &self,
        email: &EtlEmailRequest<'_>,
    ) -> Result<EtlEmailResponse, Box<dyn Error>> {
        let request = self.build_email_request(email)?;
        let response = self.client.execute(request).await.map_err(reqwest::Error::without_url)?;

        if !response.status().is_success() {
            let status = response.status();

            return Err(std::io::Error::other(format!("API returned status {status}")).into());
        }

        response.json().await.map_err(|error| error.without_url().into())
    }
}

#[cfg(test)]
mod tests {
    use axum::{Router, body::Bytes, http::StatusCode, response::IntoResponse, routing::post};
    use etl::{
        error::ErrorKind,
        schema::TableId,
        store::{StateStore, TableRetryPolicy, TableState},
        test_utils::store::TestStore,
    };
    use serde_json::{Value, json};
    use tokio::{net::TcpListener, sync::mpsc, time::timeout};
    use tokio_util::task::AbortOnDropHandle;

    use super::*;
    use crate::error_reporting::ErrorReportingStateStore;

    fn error_notification_client(api_url: &str) -> ManagementApiClient {
        ManagementApiClient::new(
            api_url.to_owned(),
            "fake-api-key".into(),
            "abcdefghijklmnopqrst".to_owned(),
            "42".to_owned(),
        )
        .unwrap()
    }

    /// Serves one notification endpoint without involving external services.
    async fn notification_server(
        status: StatusCode,
        body: &'static str,
    ) -> (String, AbortOnDropHandle<()>, mpsc::UnboundedReceiver<Bytes>) {
        let listener = TcpListener::bind("[::1]:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (sender, requests) = mpsc::unbounded_channel();
        let app = Router::new().route(
            "/system/replication/abcdefghijklmnopqrst/emails",
            post(move |request: Bytes| async move {
                let _ = sender.send(request);
                let mut response = (status, body).into_response();
                response.headers_mut().insert(
                    axum::http::header::LOCATION,
                    "http://127.0.0.1:1/placeholder-redirect".parse().unwrap(),
                );

                response
            }),
        );
        let server = AbortOnDropHandle::new(tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        }));

        (url, server, requests)
    }

    /// Failed response bodies are omitted and redirects are not followed.
    #[tokio::test]
    async fn notification_errors_omit_response_bodies_and_reject_redirects() {
        for (status, body) in [
            (StatusCode::BAD_REQUEST, "placeholder-response-secret"),
            (StatusCode::TEMPORARY_REDIRECT, "placeholder-response-secret"),
        ] {
            let (url, server, _) = notification_server(status, body).await;
            let client = error_notification_client(&url);
            let email = client.pipeline_error_email_request("test-key", "test-error");

            let error = client.send_email(&email).await.unwrap_err();

            assert!(error.to_string().contains(status.as_str()));
            assert!(!format!("{error:?}").contains("placeholder-response-secret"));

            etl::task::abort_and_join(server).await.unwrap();
        }

        let (url, server, _) =
            notification_server(StatusCode::OK, r#"{"deduplicated":true}"#).await;
        let client = error_notification_client(&url);
        let email = client.pipeline_error_email_request("test-key", "test-error");

        let response = client.send_email(&email).await.unwrap();

        assert!(response.deduplicated);

        etl::task::abort_and_join(server).await.unwrap();
    }

    #[test]
    fn builds_pipeline_error_email_request() {
        let client = error_notification_client("https://api.supabase.com/");
        let dedup_key = pipeline_error_dedup_key("42", "abc123");
        let email = client
            .pipeline_error_email_request(&dedup_key, "Connection timeout to source database");
        let request = client.build_email_request(&email).expect("request should build");

        assert_eq!(request.method(), reqwest::Method::POST);
        assert_eq!(request.timeout(), Some(&Duration::from_secs(10)));
        assert!(request.headers()["apikey"].is_sensitive());
        assert_eq!(
            request.url().as_str(),
            "https://api.supabase.com/system/replication/abcdefghijklmnopqrst/emails"
        );
        assert_eq!(
            request.headers().get("apikey").expect("apikey header should be present"),
            "fake-api-key"
        );
        assert_eq!(
            request
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .expect("content-type header should be present"),
            "application/json"
        );

        assert_eq!(
            serde_json::from_slice::<Value>(
                request
                    .body()
                    .and_then(reqwest::Body::as_bytes)
                    .expect("request body should be buffered"),
            )
            .expect("request body should contain valid JSON"),
            json!({
                "template_alias": "etl-pipeline-notification",
                "dedup_key": "pipeline-error:42:abc123",
                "fields": {
                    "pipeline_id": "42",
                    "notification_title": "Replication pipeline error",
                    "notification_message": PIPELINE_ERROR_NOTIFICATION_MESSAGE,
                    "notification_details_label": "Error details",
                    "notification_details": "Connection timeout to source database",
                },
            })
        );
    }

    /// Pipeline and table failures share a key even when their diagnostics
    /// differ.
    #[tokio::test]
    async fn pipeline_and_table_notifications_keep_the_same_key() {
        let (url, server, mut requests) =
            notification_server(StatusCode::OK, r#"{"deduplicated":false}"#).await;
        let client = error_notification_client(&url);
        let invalidated = |detail: &'static str| {
            EtlError::from((
                ErrorKind::ReplicationSlotInvalidated,
                "Replication slot has been invalidated",
                detail,
            ))
        };
        let pipeline_error = ReplicatorError::Etl(invalidated("Pipeline slot"));
        let table_error = invalidated("Table slot").with_source(std::io::Error::other("Slot lost"));
        let table_message = table_error.to_string();

        client.notify_error(&pipeline_error).await;
        let pipeline_email: Value = serde_json::from_slice(&requests.try_recv().unwrap()).unwrap();

        let store = ErrorReportingStateStore::new(TestStore::new(), Some(client));
        let state = TableState::Errored {
            reason: "Slot invalidated".to_owned(),
            solution: None,
            retry_policy: TableRetryPolicy::ManualRetry,
            source_err: table_error,
        };
        store.update_table_state(TableId(1), state).await.unwrap();
        let body = timeout(Duration::from_secs(5), requests.recv()).await.unwrap().unwrap();
        let table_email: Value = serde_json::from_slice(&body).unwrap();
        store.shutdown().await.unwrap();
        etl::task::abort_and_join(server).await.unwrap();

        assert_eq!(
            pipeline_email["dedup_key"],
            "pipeline-error:42:Y9RVAbrEFcvYN2Y4OMj89MAfELmOgw1Za7W3jbZ6D5o"
        );
        assert_eq!(table_email["dedup_key"], pipeline_email["dedup_key"]);
        assert_eq!(pipeline_email["fields"]["notification_details"], pipeline_error.to_string());
        assert_eq!(table_email["fields"]["notification_details"], table_message);
    }

    /// Infrastructure failures use their full displayed message as the
    /// identity.
    #[tokio::test]
    async fn non_etl_notification_uses_the_rendered_message() {
        let (url, server, mut requests) =
            notification_server(StatusCode::OK, r#"{"deduplicated":false}"#).await;
        let client = error_notification_client(&url);
        let error = ReplicatorError::from(std::io::Error::other("Connection refused"));

        client.notify_error(&error).await;
        let email: Value = serde_json::from_slice(&requests.try_recv().unwrap()).unwrap();
        etl::task::abort_and_join(server).await.unwrap();

        assert_eq!(
            email["dedup_key"],
            "pipeline-error:42:tHqd2YFTw8uukl5eqJU9Zz-Gp1O9sJbSBLTbSGOIBbA"
        );
        assert_eq!(email["fields"]["notification_details"], "I/O error: Connection refused");
    }

    /// A group retains the ordered tree of kinds and descriptions.
    #[test]
    fn notification_identity_preserves_nested_errors() {
        let group = EtlError::from(vec![
            EtlError::from((ErrorKind::SourceQueryFailed, "Query failed", "Dynamic detail")),
            EtlError::from(vec![
                (ErrorKind::DestinationQueryFailed, "Query failed"),
                (ErrorKind::SourceQueryFailed, "Lookup failed"),
            ]),
        ]);

        assert_eq!(
            serde_json::to_value(EtlErrorIdentity(&group)).unwrap(),
            json!([
                ["SourceQueryFailed", "Query failed"],
                [
                    ["DestinationQueryFailed", "Query failed"],
                    ["SourceQueryFailed", "Lookup failed"]
                ]
            ])
        );
    }

    /// An IPv4-only endpoint must fail instead of bypassing IPv6 enforcement.
    #[tokio::test]
    async fn rejects_ipv4_connections() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let client = error_notification_client(&url);
        let error = client.client.get(&url).send().await.unwrap_err();
        assert!(error.is_connect());
        assert_eq!(listener.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
    }

    /// A stalled TLS handshake hits the connection timeout, not the request
    /// timeout.
    #[tokio::test]
    async fn notification_connection_timeout_bounds_tls_handshake() {
        let listener = TcpListener::bind("[::1]:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let server = AbortOnDropHandle::new(tokio::spawn(async move {
            // Keep TCP open without completing TLS to exercise the connection
            // deadline.
            let (_connection, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        }));
        let client = error_notification_client(&url);
        let email = client.pipeline_error_email_request("test-key", "test-error");

        let error = client.send_email(&email).await.unwrap_err();

        let error = error.downcast_ref::<reqwest::Error>().unwrap();
        assert!(error.is_connect());
        assert!(error.is_timeout());

        etl::task::abort_and_join(server).await.unwrap();
    }
}
