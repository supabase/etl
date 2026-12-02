//! Best-effort reporting of a managed source dial failure. Kubernetes owns
//! replacement.

use std::{env, time::Duration};

use etl::error::EtlError;
use etl_config::shared::validate_supabase_project_ref;
use reqwest::StatusCode;
use serde::Deserialize;
#[cfg(feature = "any-destination")]
use tokio::sync::watch;
use tokio::time::{Instant, sleep, sleep_until, timeout_at};
use tracing::{info, warn};

use crate::management_api::ManagementApiClient;

const SOURCE_ID_ENV: &str = "ETL_SOURCE_REPAIR_SOURCE_ID";
const CLUSTER_ID_ENV: &str = "ETL_SOURCE_REPAIR_CLUSTER_ID";
const ATTEMPT_WINDOW: Duration = Duration::from_secs(60);
const MAX_ACK_BYTES: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Save,
    Rollout,
}

impl Phase {
    fn query(self) -> &'static str {
        match self {
            Self::Save => "save",
            Self::Rollout => "rollout",
        }
    }

    fn acknowledgement(self) -> &'static str {
        match self {
            Self::Save => "source_saved",
            Self::Rollout => "rollout_requested",
        }
    }
}

enum Reply {
    Acknowledged,
    Retry,
    Stop,
}

#[derive(Deserialize)]
struct Acknowledgement<'a> {
    status: &'a str,
}

/// One owner polls the reporter alongside startup or replication. Dropping its
/// future cancels the current request or timer without detaching work.
pub(crate) struct SourceRepair<'a> {
    api: &'a ManagementApiClient,
    source_id: String,
    cluster_id: String,
}

impl<'a> SourceRepair<'a> {
    /// The managed pod opts in by supplying both routing IDs at startup.
    pub(crate) fn from_env(api: &'a ManagementApiClient) -> Option<Self> {
        Self::new(api, env::var(SOURCE_ID_ENV).ok(), env::var(CLUSTER_ID_ENV).ok())
    }

    fn new(
        api: &'a ManagementApiClient,
        source_id: Option<String>,
        cluster_id: Option<String>,
    ) -> Option<Self> {
        let source_id = source_id?;
        let cluster_id = cluster_id?;
        validate_supabase_project_ref(api.project_ref()).ok()?;
        if source_id.is_empty()
            || !source_id.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            || cluster_id.trim().is_empty()
        {
            return None;
        }
        Some(Self { api, source_id, cluster_id })
    }

    /// Gives an eligible startup error one bounded opportunity for repair and
    /// replacement before returning the original error to the supervisor.
    pub(crate) async fn startup(&self, error: &EtlError) {
        if error.is_postgres_dial_failure() {
            let deadline = Instant::now() + ATTEMPT_WINDOW;
            if matches!(timeout_at(deadline, self.report()).await, Ok(true)) {
                sleep_until(deadline).await;
            }
        }
    }

    /// Coalesces worker failures and requires a fresh observation after
    /// cooldown before starting another save/rollout sequence.
    #[cfg(feature = "any-destination")]
    pub(crate) async fn run(&self, mut failures: watch::Receiver<()>) {
        while failures.changed().await.is_ok() {
            let _ = timeout_at(Instant::now() + ATTEMPT_WINDOW, self.report()).await;
            sleep(Duration::from_secs(rand::random_range(60..=90))).await;
            failures.borrow_and_update();
        }
    }

    async fn report(&self) -> bool {
        for phase in [Phase::Save, Phase::Rollout] {
            let mut backoff_seconds = 2;
            loop {
                match self.request(phase).await {
                    Reply::Acknowledged => break,
                    Reply::Stop => return false,
                    Reply::Retry => {
                        warn!(phase = phase.query(), "retrying unconfirmed managed source repair");
                        let delay = rand::random_range(backoff_seconds..=2 * backoff_seconds);
                        sleep(Duration::from_secs(delay)).await;
                        backoff_seconds = (2 * backoff_seconds).min(8);
                    }
                }
            }
        }
        info!("managed source rollout requested");
        true
    }

    async fn request(&self, phase: Phase) -> Reply {
        let Ok(mut response) =
            self.api.request_source_repair(&self.source_id, &self.cluster_id, phase.query()).await
        else {
            return Reply::Retry;
        };
        let status = response.status();
        if status != StatusCode::OK {
            warn!(phase = phase.query(), %status, "managed source repair request declined");
            return if status.is_server_error()
                || matches!(
                    status,
                    StatusCode::REQUEST_TIMEOUT
                        | StatusCode::LOCKED
                        | StatusCode::TOO_MANY_REQUESTS
                ) {
                Reply::Retry
            } else {
                Reply::Stop
            };
        }
        let mut body = Vec::new();
        loop {
            match response.chunk().await {
                Ok(Some(chunk)) if chunk.len() <= MAX_ACK_BYTES - body.len() => {
                    body.extend_from_slice(&chunk);
                }
                Ok(None) => break,
                Ok(Some(_)) => return Reply::Stop,
                Err(_) => return Reply::Retry,
            }
        }
        match serde_json::from_slice::<Acknowledgement>(&body) {
            Ok(ack) if ack.status == phase.acknowledgement() => Reply::Acknowledged,
            Err(error) if error.is_eof() => Reply::Retry,
            _ => {
                warn!(phase = phase.query(), "unexpected managed source repair acknowledgement");
                Reply::Stop
            }
        }
    }
}

#[cfg(test)]
#[path = "source_repair_test.rs"]
mod tests;
