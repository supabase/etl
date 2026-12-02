use std::time::Duration;

use futures::FutureExt;

use super::*;

#[tokio::test]
async fn table_sync_completion_waits_for_resync_when_already_complete() {
    let store = NotifyingStore::new();
    let table_id = TableId::new(1);
    store.update_table_state(table_id, TableState::Ready).await.unwrap();

    let sync_complete = store.notify_on_table_sync_complete(table_id).await;

    // Repeating the completed state must not satisfy a wait for the next
    // synchronization.
    store.update_table_state(table_id, TableState::Ready).await.unwrap();
    assert!(sync_complete.inner().notified().now_or_never().is_none());

    store.reset_table_state(table_id).await.unwrap();
    store.update_table_state(table_id, TableState::Ready).await.unwrap();

    sync_complete.wait_for(Duration::from_secs(1)).notified().await;
}
