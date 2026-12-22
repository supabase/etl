//! Datasets owned by a single test or benchmark. A label and the generated
//! name must both match before nightly recovery can remove an abandoned run.

use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(feature = "benchmarking")]
use etl::error::EtlResult;
use gcp_bigquery_client::model::dataset::Dataset;
#[cfg(feature = "benchmarking")]
use gcp_bigquery_client::{Client, dataset::ListOptions};
#[cfg(feature = "benchmarking")]
use uuid::Uuid;

#[cfg(feature = "benchmarking")]
use super::error::{bq_error_to_etl_error, is_not_found};

fn now_seconds() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

/// Only mark datasets created by the ephemeral test and benchmark harnesses.
pub(super) fn temporary_dataset(project: &str, id: &str) -> Dataset {
    Dataset::new(project, id)
        .label("etl_ci", "temporary")
        .label("etl_created_at", &now_seconds().to_string())
}

/// One sample's dataset. No caller-supplied dataset can become a deletion
/// target.
#[cfg(feature = "benchmarking")]
#[derive(Clone)]
pub struct BenchmarkDataset {
    client: Client,
    project: String,
    id: String,
}

#[cfg(feature = "benchmarking")]
impl BenchmarkDataset {
    pub(super) async fn create(client: &Client, project: &str) -> EtlResult<Self> {
        let id = format!("etl_benchmarks_{}", Uuid::new_v4().simple());
        client
            .dataset()
            .create(temporary_dataset(project, &id))
            .await
            .map_err(bq_error_to_etl_error)?;
        Ok(Self { client: client.clone(), project: project.to_owned(), id })
    }

    /// The fresh dataset to pass to the unmodified destination.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Delete all tables and views together, after pipeline shutdown.
    pub async fn cleanup(&self) -> EtlResult<()> {
        self.delete(&self.id).await
    }

    /// Recover from killed runners. Collect all pages before mutating the list.
    /// The 24-hour grace period exceeds the longest CI timeout (three hours).
    pub async fn cleanup_stale(&self) -> EtlResult<()> {
        let now = now_seconds();
        let mut stale = Vec::new();
        let mut token = None;
        loop {
            let mut options = ListOptions::default().filter("labels.etl_ci:temporary".to_owned());
            if let Some(page) = token {
                options = options.page_token(page);
            }
            let page = self
                .client
                .dataset()
                .list(&self.project, options)
                .await
                .map_err(bq_error_to_etl_error)?;
            for dataset in page.datasets {
                if dataset.dataset_id() != &self.id && is_stale(&dataset, &self.project, now) {
                    stale.push(dataset.dataset_reference.dataset_id);
                }
            }
            token = page.next_page_token;
            if token.is_none() {
                break;
            }
        }

        let mut result = Ok(());
        for id in stale {
            result = result.and(self.delete(&id).await);
        }
        result
    }

    async fn delete(&self, id: &str) -> EtlResult<()> {
        match self
            .client
            .dataset()
            .delete(&self.project, id, true)
            .await
            .map_err(bq_error_to_etl_error)
        {
            Err(error) if is_not_found(&error) => Ok(()),
            result => result,
        }
    }
}

/// Require a canonical generated UUID, explicit opt-in and a valid creation
/// time.
#[cfg(feature = "benchmarking")]
fn is_stale(dataset: &Dataset, project: &str, now: u64) -> bool {
    let id = dataset.dataset_id();
    let Some(suffix) = id.strip_prefix("etl_tests_").or_else(|| id.strip_prefix("etl_benchmarks_"))
    else {
        return false;
    };
    let Some(labels) = &dataset.labels else {
        return false;
    };
    dataset.project_id() == project
        && Uuid::parse_str(suffix)
            .is_ok_and(|uuid| uuid.get_version_num() == 4 && uuid.simple().to_string() == suffix)
        && labels.get("etl_ci").is_some_and(|label| label == "temporary")
        && labels
            .get("etl_created_at")
            .and_then(|value| value.parse::<u64>().ok())
            .is_some_and(|created| created > 0 && now.saturating_sub(created) >= 86400)
}

#[cfg(all(test, feature = "benchmarking"))]
mod tests {
    use super::*;

    #[test]
    fn recovery_requires_the_right_project_name_labels_and_age() {
        let now = 100_000;
        for prefix in ["etl_tests_", "etl_benchmarks_"] {
            let id = format!("{prefix}{}", Uuid::new_v4().simple());
            let old = temporary_dataset("ci", &id).label("etl_created_at", "13600");
            assert!(is_stale(&old, "ci", now));
            assert!(!is_stale(&old, "other", now));
            assert!(!is_stale(&old.clone().label("etl_ci", "retained"), "ci", now));
            assert!(!is_stale(&Dataset::new("ci", &id), "ci", now));
            for invalid in ["", "0", "yesterday", "13601", "100001"] {
                assert!(!is_stale(&old.clone().label("etl_created_at", invalid), "ci", now));
            }
        }
        for id in [
            "etl_tests_",
            "etl_benchmarks_shared",
            "etl_tests_00000000000000000000000000000000",
            "archive",
        ] {
            let old = temporary_dataset("ci", id).label("etl_created_at", "1");
            assert!(!is_stale(&old, "ci", now));
        }
    }
}
