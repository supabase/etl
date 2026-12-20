use std::time::Duration;

use tokio::time::{sleep, timeout};

use crate::{
    error::{ErrorKind, EtlError, EtlResult},
    etl_error,
    schema::TableId,
    store::{StateStore, TableStateType},
};

/// Interval between state reads for a store that needs to be polled.
const TABLE_STATE_POLL_INTERVAL: Duration = Duration::from_millis(50);

async fn wait_for_table_state(
    store: &impl StateStore,
    table_id: TableId,
    timeout_duration: Duration,
    matches_state: impl Fn(TableStateType) -> bool,
    timeout_error: impl FnOnce() -> EtlError,
) -> EtlResult<()> {
    let wait = async {
        loop {
            if store
                .get_table_state(table_id)
                .await?
                .is_some_and(|state| matches_state(state.as_type()))
            {
                return Ok(());
            }

            sleep(TABLE_STATE_POLL_INTERVAL).await;
        }
    };

    timeout(timeout_duration, wait).await.map_err(|_| timeout_error())?
}

/// Waits until a table has completed its initial synchronization.
///
/// Returns an error when the store read fails or `timeout_duration` elapses.
pub async fn wait_for_table_sync_complete<S>(
    store: &S,
    table_id: TableId,
    timeout_duration: Duration,
) -> EtlResult<()>
where
    S: StateStore,
{
    wait_for_table_state(
        store,
        table_id,
        timeout_duration,
        |state| state.has_completed_table_sync(),
        || {
            etl_error!(
                ErrorKind::Unknown,
                "Timed out waiting for table synchronization",
                format!(
                    "Table {table_id} did not complete synchronization within {timeout_duration:?}"
                )
            )
        },
    )
    .await
}

/// Waits until a table reaches the expected state type.
///
/// Returns an error when the store read fails or `timeout_duration` elapses.
pub async fn wait_for_table_state_type<S>(
    store: &S,
    table_id: TableId,
    expected_state: TableStateType,
    timeout_duration: Duration,
) -> EtlResult<()>
where
    S: StateStore,
{
    wait_for_table_state(
        store,
        table_id,
        timeout_duration,
        |state| state == expected_state,
        || {
            etl_error!(
                ErrorKind::Unknown,
                "Timed out waiting for table state",
                format!(
                    "Table {table_id} did not reach {expected_state:?} within {timeout_duration:?}"
                )
            )
        },
    )
    .await
}
