//! Query submission, completion, and retries for BigQuery DDL and metadata.
//!
//! Request retries preserve identity; only confirmed failed jobs get a new
//! request ID. Submission, polling, pagination, and job retries share one
//! deadline. The SQL callers must never interpret HTTP acceptance as
//! completion.

use std::{error::Error as _, future::Future};

use etl::{
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
};
use gcp_bigquery_client::{
    Client,
    error::BQError,
    model::{
        get_query_results_parameters::GetQueryResultsParameters, job_reference::JobReference,
        query_request::QueryRequest, query_response::QueryResponse,
    },
};
use rand::random_range;
use tokio::time::{Duration, Instant, sleep, timeout_at};
use tracing::warn;
use uuid::Uuid;

use crate::{
    bigquery::client::{REST_REQUEST_TIMEOUT, bq_error_to_etl_error},
    retry::{RetryPolicy, retry_with_backoff},
};

/// Total budget for query submission, transient retries, and completion.
///
/// ETL uses queries for DDL and metadata. Ten minutes tolerates temporary
/// service delays while keeping submission retries inside BigQuery's
/// 15-minute request-ID deduplication window. This is an operational budget,
/// not a Google service guarantee.
/// See <https://cloud.google.com/bigquery/docs/reference/rest/v2/jobs/query>.
const QUERY_TIMEOUT: Duration = Duration::from_secs(600);

/// BigQuery's request-ID deduplication window for `jobs.query`.
const QUERY_REQUEST_ID_DEDUP_WINDOW: Duration = Duration::from_secs(15 * 60);
const _: () = assert!(QUERY_TIMEOUT.as_secs() < QUERY_REQUEST_ID_DEDUP_WINDOW.as_secs());

/// Requested server-side wait, matching BigQuery's default.
///
/// HTTP latency can exceed this hint. [`QUERY_TIMEOUT`] bounds local waiting
/// without cancelling the remote job.
const QUERY_WAIT_TIMEOUT_MS: i32 = 10_000;
// The cast widens a positive constant; `From` is not usable in const context.
const _: () = assert!(REST_REQUEST_TIMEOUT.as_millis() > QUERY_WAIT_TIMEOUT_MS as u128);

/// Avoids rapid polling when BigQuery returns early with an incomplete job.
const QUERY_POLL_INTERVAL: Duration = Duration::from_secs(1);

/// Maximum backoff, using one of BigQuery's typical values of 32 or 64 seconds.
/// See <https://cloud.google.com/bigquery/docs/reliability-intro#retry_failed_api_requests>.
const QUERY_MAX_RETRY_DELAY: Duration = Duration::from_secs(32);

/// Request retries absorb brief outages without starting another query job.
///
/// Twenty retries allow about eight and a half minutes of backoff for an
/// immediately failing request. The shared ten-minute deadline also includes
/// network time, polling, and any job retries. The attempt count is an ETL
/// bound, not a BigQuery requirement.
const QUERY_REQUEST_RETRY_POLICY: RetryPolicy = RetryPolicy {
    max_retries: 20,
    initial_delay: Duration::from_secs(1),
    max_delay: QUERY_MAX_RETRY_DELAY,
};

/// Confirmed failed jobs get at most four replacements to bound repeated work.
///
/// This is independent of the per-request retry limit and cannot renew the
/// overall deadline. Google documents which failures permit a new job, but
/// does not prescribe an attempt count.
const QUERY_JOB_RETRY_POLICY: RetryPolicy = RetryPolicy {
    max_retries: 4,
    initial_delay: Duration::from_secs(1),
    max_delay: QUERY_MAX_RETRY_DELAY,
};

/// BigQuery response reasons documented as identifying a created, failed query
/// job that should be retried as a new job.
/// See <https://cloud.google.com/bigquery/docs/error-messages#jobBackendError>.
const FAILED_BIGQUERY_QUERY_JOB_REASONS: &[&str] =
    &["jobBackendError", "jobInternalError", "jobRateLimitExceeded"];

/// Adds up to one second of jitter without shortening Google's base delay.
fn query_retry_delay(delay: Duration) -> Duration {
    let jitter = Duration::from_millis(random_range(0..=1000));
    delay.saturating_add(jitter).min(QUERY_MAX_RETRY_DELAY)
}

/// Returns whether retrying a query error requires creating a new query job.
fn query_retry_requires_new_request_id(error: &BQError) -> bool {
    let BQError::ResponseError { error } = error else {
        return false;
    };

    error.error.errors.iter().any(|nested_error| {
        nested_error
            .get("reason")
            .is_some_and(|reason| FAILED_BIGQUERY_QUERY_JOB_REASONS.contains(&reason.as_str()))
    })
}

/// Generates an idempotency key accepted by BigQuery request-ID fields.
fn generate_bigquery_request_id() -> String {
    Uuid::new_v4().simple().to_string()
}

/// Logs a transient BigQuery query retry.
fn log_query_retry(attempt: crate::retry::RetryAttempt<'_, BQError>) {
    warn!(
        retry_index = attempt.retry_index,
        max_retries = attempt.max_retries,
        sleep_ms = attempt.sleep_delay.as_millis(),
        error = %attempt.error,
        "retrying transient bigquery query error"
    );
}

/// Reports an ambiguous query outcome without authorizing automatic replay.
///
/// A local deadline does not cancel remote DDL. `DestinationTimeout` would
/// trigger a worker retry that could race a still-running view replacement.
fn query_timeout_error(request_id: &str, reference: Option<&JobReference>) -> EtlError {
    let job_id = reference.and_then(|reference| reference.job_id.as_deref()).unwrap_or("unknown");
    let location =
        reference.and_then(|reference| reference.location.as_deref()).unwrap_or("unknown");
    etl_error!(
        ErrorKind::DestinationQueryFailed,
        "BigQuery query completion timed out",
        format!(
            "Completion was not confirmed within {} seconds; request_id={request_id}, \
             job_id={job_id}, location={location}. The remote job may still be running. Verify \
             its outcome before manually retrying.",
            QUERY_TIMEOUT.as_secs()
        )
    )
}

/// Completes one submitted job and collects its result pages within the
/// deadline.
///
/// The original job identity and location survive responses that omit them.
/// Successful pending responses and transport retries do not renew the budget.
async fn complete_query<F, Fut>(
    mut response: QueryResponse,
    deadline: Instant,
    request_id: &str,
    mut poll: F,
) -> EtlResult<QueryResponse>
where
    F: FnMut(JobReference, Option<String>) -> Fut,
    Fut: Future<Output = EtlResult<QueryResponse>>,
{
    if response.job_complete == Some(true)
        && response.page_token.as_ref().is_none_or(String::is_empty)
    {
        return Ok(response);
    }

    let reference = response
        .job_reference
        .take()
        .filter(|reference| reference.job_id.as_ref().is_some_and(|id| !id.is_empty()))
        .ok_or_else(|| {
            etl_error!(
                ErrorKind::DestinationQueryFailed,
                "BigQuery query response has no job identity",
                "Cannot complete the query or retrieve the remaining result pages"
            )
        })?;

    let mut response = timeout_at(deadline, async {
        while response.job_complete != Some(true) {
            response = poll(reference.clone(), None).await?;
            if response.job_complete != Some(true) {
                sleep(QUERY_POLL_INTERVAL).await;
            }
        }

        // INFORMATION_SCHEMA listings must include every obsolete version,
        // even when BigQuery splits the result across multiple pages.
        while let Some(page_token) = response.page_token.take().filter(|token| !token.is_empty()) {
            let page = poll(reference.clone(), Some(page_token)).await?;
            if page.job_complete != Some(true) {
                return Err(etl_error!(
                    ErrorKind::DestinationQueryFailed,
                    "BigQuery returned an incomplete result page for a completed job"
                ));
            }

            response.rows.get_or_insert_with(Vec::new).extend(page.rows.unwrap_or_default());
            response.page_token = page.page_token;
        }

        Ok(response)
    })
    .await
    .map_err(|_| query_timeout_error(request_id, Some(&reference)))??;

    response.job_reference = Some(reference);
    Ok(response)
}

/// Submits and completes one job, retrying requests with stable identities.
async fn execute_query_attempt(
    client: &Client,
    project_id: &str,
    request: QueryRequest,
    deadline: Instant,
) -> EtlResult<QueryResponse> {
    let request_id = request.request_id.as_deref().unwrap_or("unknown");
    // Tokio can poll an immediately-ready future before observing expiry.
    // Never start another remote job after the shared budget has elapsed.
    if Instant::now() >= deadline {
        return Err(query_timeout_error(request_id, None));
    }

    let response = timeout_at(
        deadline,
        retry_with_backoff(
            QUERY_REQUEST_RETRY_POLICY,
            query_retry_requires_new_request_id,
            query_retry_delay,
            log_query_retry,
            || client.job().query(project_id, request.clone()),
        ),
    )
    .await
    .map_err(|_| query_timeout_error(request_id, None))?
    .map_err(bq_error_to_etl_error)?;

    // Dry runs validate without creating an executable job to poll.
    if request.dry_run == Some(true) {
        return Ok(response);
    }

    let max_results = request.max_results;
    complete_query(response, deadline, request_id, |reference, page_token| async move {
        let job_id = reference.job_id.as_deref().ok_or_else(|| {
            etl_error!(
                ErrorKind::DestinationQueryFailed,
                "Incomplete BigQuery query has no job identity"
            )
        })?;

        retry_with_backoff(
            QUERY_REQUEST_RETRY_POLICY,
            query_retry_requires_new_request_id,
            query_retry_delay,
            log_query_retry,
            || {
                client.job().get_query_results(
                    project_id,
                    job_id,
                    GetQueryResultsParameters {
                        location: reference.location.clone(),
                        max_results,
                        page_token: page_token.clone(),
                        timeout_ms: Some(QUERY_WAIT_TIMEOUT_MS),
                        ..Default::default()
                    },
                )
            },
        )
        .await
        .map(QueryResponse::from)
        .map_err(bq_error_to_etl_error)
    })
    .await
}

/// Retries confirmed failed jobs while retaining one overall deadline.
///
/// Only documented terminal job failures permit a fresh request ID, whether
/// reported by submission or polling. Request-level retries stay inside `run`.
async fn retry_query_jobs<F, Fut>(mut request: QueryRequest, mut run: F) -> EtlResult<QueryResponse>
where
    F: FnMut(QueryRequest, Instant) -> Fut,
    Fut: Future<Output = EtlResult<QueryResponse>>,
{
    let deadline = Instant::now() + QUERY_TIMEOUT;
    request.timeout_ms.get_or_insert(QUERY_WAIT_TIMEOUT_MS);
    let mut initial_request_id = request.request_id.take();

    retry_with_backoff(
        QUERY_JOB_RETRY_POLICY,
        |error: &EtlError| {
            !error
                .source()
                .and_then(|source| source.downcast_ref::<BQError>())
                .is_some_and(query_retry_requires_new_request_id)
        },
        |delay| query_retry_delay(delay).min(deadline.saturating_duration_since(Instant::now())),
        |attempt| {
            warn!(
                retry_index = attempt.retry_index,
                max_retries = attempt.max_retries,
                sleep_ms = attempt.sleep_delay.as_millis(),
                error = %attempt.error,
                "retrying failed bigquery job with a new request id"
            );
        },
        || {
            // Only confirmed job failures reach another attempt. Preserve the
            // caller's first ID, then allocate a fresh ID for each replacement.
            request.request_id =
                Some(initial_request_id.take().unwrap_or_else(generate_bigquery_request_id));

            run(request.clone(), deadline)
        },
    )
    .await
}

/// Submits a query, waits for completion, and collects every result page.
///
/// Production and test queries share request retries, job retries, and a single
/// deadline. A pending SELECT must never be mistaken for an empty result set.
pub(super) async fn execute_query(
    client: &Client,
    project_id: &str,
    request: QueryRequest,
) -> EtlResult<QueryResponse> {
    retry_query_jobs(request, |request, deadline| {
        execute_query_attempt(client, project_id, request, deadline)
    })
    .await
}

#[cfg(test)]
#[path = "query_test.rs"]
mod tests;
