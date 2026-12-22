//! Isolated BigQuery datasets for test harnesses. The caller owns teardown.

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use etl::error::EtlResult;
use gcp_bigquery_client::{Client, dataset::ListOptions, model::dataset::Dataset};
use uuid::Uuid;

use super::retry_bigquery_test_operation;
use crate::bigquery::error::is_not_found;

pub(super) fn random_id(prefix: &str) -> String {
    format!("{prefix}{}", Uuid::new_v4().simple())
}

fn now_seconds() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

/// Only mark datasets created by the ephemeral test and benchmark harnesses.
fn temporary_dataset(project: &str, id: &str) -> Dataset {
    Dataset::new(project, id)
        .label("etl_ci", "temporary")
        .label("etl_created_at", &now_seconds().to_string())
}

/// A generated name and its client. Callers cannot select an existing dataset
/// for teardown.
pub struct TemporaryDataset {
    client: Client,
    project: String,
    id: String,
    // Test teardown can run even if creation failed or was deliberately skipped.
    created: AtomicBool,
}

impl TemporaryDataset {
    pub(in crate::bigquery) fn new(client: Client, project: String, prefix: &str) -> Self {
        Self { client, project, id: random_id(prefix), created: AtomicBool::new(false) }
    }

    /// Creates the dataset with the labels required for recovery.
    pub async fn create(&self) -> EtlResult<()> {
        retry_bigquery_test_operation("dataset creation", || async {
            self.client
                .dataset()
                .create(temporary_dataset(&self.project, &self.id))
                .await
                .map(|_| ())
        })
        .await?;

        self.created.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// The generated dataset ID.
    pub fn id(&self) -> &str {
        &self.id
    }

    pub(super) fn project_id(&self) -> &str {
        &self.project
    }

    pub(super) fn client(&self) -> &Client {
        &self.client
    }

    /// Deletes the dataset and all its contents. Missing datasets are harmless.
    pub async fn cleanup(&self) -> EtlResult<()> {
        if self.created.load(Ordering::Relaxed) {
            self.delete(&self.id).await?;
            self.created.store(false, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Recovers abandoned datasets under the selected prefixes. Collect all
    /// pages before mutating the list and always spare the caller's dataset.
    pub async fn cleanup_stale(&self, prefixes: &[&str], min_age: Duration) -> EtlResult<()> {
        let now = now_seconds();
        let mut stale = Vec::new();
        let mut token = None;
        loop {
            let page = retry_bigquery_test_operation("dataset listing", || {
                let mut options =
                    ListOptions::default().filter("labels.etl_ci:temporary".to_owned());
                if let Some(page) = token.clone() {
                    options = options.page_token(page);
                }

                self.client.dataset().list(&self.project, options)
            })
            .await?;

            for dataset in page.datasets {
                if dataset.dataset_id() != &self.id
                    && is_stale(&dataset, &self.project, prefixes, now, min_age)
                {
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
        match retry_bigquery_test_operation("dataset deletion", || {
            self.client.dataset().delete(&self.project, id, true)
        })
        .await
        {
            Err(error) if is_not_found(&error) => Ok(()),
            result => result,
        }
    }
}

/// Require a canonical generated UUID, explicit opt-in and a valid creation
/// time.
fn is_stale(
    dataset: &Dataset,
    project: &str,
    prefixes: &[&str],
    now: u64,
    min_age: Duration,
) -> bool {
    let Some(labels) = &dataset.labels else {
        return false;
    };
    let Some(created) = labels.get("etl_created_at").and_then(|value| value.parse::<u64>().ok())
    else {
        return false;
    };

    dataset.project_id() == project
        && labels.get("etl_ci").is_some_and(|label| label == "temporary")
        && created > 0
        && now.checked_sub(created).is_some_and(|age| Duration::from_secs(age) >= min_age)
        && prefixes.iter().any(|prefix| {
            dataset.dataset_id().strip_prefix(prefix).is_some_and(|suffix| {
                Uuid::parse_str(suffix).is_ok_and(|uuid| {
                    uuid.get_version_num() == 4 && uuid.simple().to_string() == suffix
                })
            })
        })
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};
    use tokio::time::timeout;

    use super::*;
    use crate::bigquery::{
        BigQueryClient,
        query::tests::{query_http_error, query_http_fixture},
        test_utils::TEST_DATASET_PREFIX,
    };

    #[test]
    fn recovery_requires_the_right_project_name_labels_and_age() {
        let eligible = |dataset: &Dataset| {
            is_stale(dataset, "ci", &[TEST_DATASET_PREFIX], 100_000, Duration::from_secs(86_400))
        };
        let id = random_id(TEST_DATASET_PREFIX);
        let old = temporary_dataset("ci", &id).label("etl_created_at", "13600");
        assert!(eligible(&old));
        assert!(!eligible(&temporary_dataset("other", &id).label("etl_created_at", "1")));
        assert!(!eligible(&old.clone().label("etl_ci", "retained")));
        assert!(!eligible(&Dataset::new("ci", &id)));
        for invalid in ["", "0", "yesterday", "13601", "100001"] {
            assert!(!eligible(&old.clone().label("etl_created_at", invalid)));
        }
        for id in [
            "etl_tests_",
            "etl_tests_shared",
            "etl_tests_00000000000000000000000000000000",
            "archive",
        ] {
            assert!(!eligible(&temporary_dataset("ci", id).label("etl_created_at", "1")));
        }
    }

    #[tokio::test]
    async fn cleanup_never_deletes_a_dataset_we_did_not_create() {
        let (client, server) = query_http_fixture(vec![query_http_error(409, "duplicate")]).await;
        let client = BigQueryClient::from_test_client(client);
        let dataset = client.temporary_dataset(TEST_DATASET_PREFIX);

        dataset.cleanup().await.unwrap();
        assert!(dataset.create().await.is_err());
        dataset.cleanup().await.unwrap();

        let requests = timeout(Duration::from_secs(5), server).await.unwrap().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].0.starts_with("POST "));
    }

    /// Two independent samples share a project. A failed stale deletion
    /// must not block recovery of the next page or cleanup of either sample.
    #[tokio::test]
    async fn temporary_datasets_are_isolated_and_recovery_is_scoped() {
        let project = "test-project";
        let active = temporary_dataset(project, &random_id(TEST_DATASET_PREFIX));
        let stale =
            |prefix| temporary_dataset(project, &random_id(prefix)).label("etl_created_at", "1");
        let test = stale(TEST_DATASET_PREFIX);
        let sample = stale("etl_samples_");
        let (client, server) = query_http_fixture(vec![
            (200, json!(active)),
            (200, json!(active)),
            (200, json!({"datasets":[active, test], "kind":"bigquery#datasetList", "etag":"one", "nextPageToken":"two"})),
            (200, json!({"datasets":[sample, stale("unrelated_")], "kind":"bigquery#datasetList", "etag":"two"})),
            query_http_error(403, "accessDenied"),
            (204, Value::Null),
            (204, Value::Null),
            query_http_error(404, "notFound"),
        ]).await;
        let client = BigQueryClient::from_test_client(client);
        let first = client.temporary_dataset("etl_samples_");
        let second = client.temporary_dataset("etl_samples_");
        first.create().await.unwrap();
        second.create().await.unwrap();
        assert!(first.id().starts_with("etl_samples_"));
        assert_ne!(first.id(), second.id());
        assert!(
            first
                .cleanup_stale(&[TEST_DATASET_PREFIX, "etl_samples_"], Duration::from_secs(86_400))
                .await
                .is_err()
        );
        first.cleanup().await.unwrap();
        first.cleanup().await.unwrap();
        second.cleanup().await.unwrap();

        let requests = timeout(Duration::from_secs(5), server).await.unwrap().unwrap();
        for (request, sample) in requests.iter().zip([&first, &second]) {
            assert_eq!(request.1["datasetReference"]["datasetId"], sample.id());
            assert_eq!(request.1["labels"]["etl_ci"], "temporary");
        }
        assert!(requests[2].0.contains("filter=labels.etl_ci%3Atemporary"));
        assert!(requests[3].0.contains("pageToken=two"));
        for ((line, _), id) in requests[4..].iter().zip([
            test.dataset_id().as_str(),
            sample.dataset_id(),
            first.id(),
            second.id(),
        ]) {
            assert!(line.starts_with("DELETE "));
            assert!(line.contains(&format!("/datasets/{id}?deleteContents=true")));
        }
    }
}
