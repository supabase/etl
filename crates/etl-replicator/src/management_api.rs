use std::{
    collections::hash_map::DefaultHasher,
    error::Error,
    hash::{Hash, Hasher},
    net::{IpAddr, Ipv6Addr},
    time::Duration,
};

use secrecy::{ExposeSecret, SecretString};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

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
    pub(crate) async fn notify_error<H: Hash>(&self, error_message: String, error_hash: H) {
        let error_hash = compute_error_hash(error_hash);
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

/// Builds the caller-owned deduplication key for a pipeline error.
fn pipeline_error_dedup_key(pipeline_id: &str, error_hash: &str) -> String {
    format!("{PIPELINE_ERROR_DEDUP_KEY_PREFIX}:{pipeline_id}:{error_hash}")
}

/// Computes a stable hash for an error.
///
/// This provides a consistent identifier across multiple occurrences of the
/// same error type, enabling grouping and deduplication in monitoring systems.
fn compute_error_hash<H: Hash>(error_hash: H) -> String {
    let mut hasher = DefaultHasher::new();
    error_hash.hash(&mut hasher);
    let hash_value = hasher.finish();

    format!("{hash_value:016x}")
}

#[cfg(test)]
#[path = "management_api_test.rs"]
mod tests;
