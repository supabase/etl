use axum::{Router, http::StatusCode, response::IntoResponse, routing::post};
use etl::error::{ErrorKind, EtlError};
use tokio::net::TcpListener;
use tokio_util::task::AbortOnDropHandle;

use super::*;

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
) -> (String, AbortOnDropHandle<()>) {
    let listener = TcpListener::bind("[::1]:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let app = Router::new().route(
        "/system/replication/abcdefghijklmnopqrst/emails",
        post(move || async move {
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

    (url, server)
}

/// Failed response bodies are omitted and redirects are not followed.
#[tokio::test]
async fn notification_errors_omit_response_bodies_and_reject_redirects() {
    for (status, body) in [
        (StatusCode::BAD_REQUEST, "placeholder-response-secret"),
        (StatusCode::TEMPORARY_REDIRECT, "placeholder-response-secret"),
    ] {
        let (url, server) = notification_server(status, body).await;
        let client = error_notification_client(&url);
        let email = client.pipeline_error_email_request("test-key", "test-error");

        let error = client.send_email(&email).await.unwrap_err();

        assert!(error.to_string().contains(status.as_str()));
        assert!(!format!("{error:?}").contains("placeholder-response-secret"));

        etl::task::abort_and_join(server).await.unwrap();
    }

    let (url, server) = notification_server(StatusCode::OK, r#"{"deduplicated":true}"#).await;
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
    let email =
        client.pipeline_error_email_request(&dedup_key, "Connection timeout to source database");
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
        serde_json::from_slice::<serde_json::Value>(
            request
                .body()
                .and_then(reqwest::Body::as_bytes)
                .expect("request body should be buffered"),
        )
        .expect("request body should contain valid JSON"),
        serde_json::json!({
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

/// Dynamic table details do not create separate notification groups.
#[test]
fn compute_error_hash_ignores_detail() {
    let err1 = EtlError::from((
        ErrorKind::SourceQueryFailed,
        "Query execution failed",
        "Table 'users' not found".to_owned(),
    ));
    let err2 = EtlError::from((
        ErrorKind::SourceQueryFailed,
        "Query execution failed",
        "Table 'orders' not found".to_owned(),
    ));

    let hash1 = compute_error_hash(&err1);
    let hash2 = compute_error_hash(&err2);

    assert_eq!(hash1, hash2);
}

#[test]
fn compute_error_hash_different_errors() {
    let err1 = EtlError::from((ErrorKind::SourceConnectionFailed, "Database connection failed"));
    let err2 = EtlError::from((ErrorKind::SourceQueryFailed, "Query execution failed"));

    let hash1 = compute_error_hash(&err1);
    let hash2 = compute_error_hash(&err2);

    // Different errors should produce different hashes.
    assert_ne!(hash1, hash2);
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
