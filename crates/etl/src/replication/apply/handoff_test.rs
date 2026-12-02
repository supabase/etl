use std::{pin::pin, time::Duration};

use futures::FutureExt;
use tokio_postgres::types::PgLsn;
use tokio_util::sync::CancellationToken;

use crate::{
    activity::{ActivityKind, ActivityRegistration},
    error::ErrorKind,
    etl_error,
    replication::{
        apply::{
            ExitIntent,
            handoff::{HandoffAction, ReadinessInputs, Trigger, decide, execute_active_action},
        },
        state::{TableRetryPolicy, TableState},
    },
    runtime::TableSyncWorkerState,
    schema::TableId,
    store::{MemoryStore, StateStore},
};

/// Registers apply activity whose handle a catchup wait can suspend.
fn apply_activity() -> ActivityRegistration {
    ActivityRegistration::register(ActivityKind::WalApply {
        wal_sender_timeout: Duration::from_secs(60),
    })
}

#[test]
fn sync_wait_starts_catchup_at_max_of_snapshot_and_current_lsn() {
    let cases = [
        (PgLsn::from(10), PgLsn::from(20), PgLsn::from(20)),
        (PgLsn::from(20), PgLsn::from(20), PgLsn::from(20)),
        (PgLsn::from(30), PgLsn::from(20), PgLsn::from(30)),
    ];

    for trigger in [Trigger::AfterCommit, Trigger::Quiescent] {
        for (snapshot_lsn, current_lsn, expected_catchup_lsn) in cases {
            let state = TableState::SyncWait { lsn: snapshot_lsn };

            let action = decide(trigger, true, &state, current_lsn, None);

            assert_eq!(
                action,
                HandoffAction::StartCatchup {
                    snapshot_lsn,
                    current_lsn,
                    catchup_lsn: expected_catchup_lsn,
                }
            );
        }
    }
}

#[test]
fn catchup_waits_after_commit_and_when_quiescent() {
    let catchup_lsn = PgLsn::from(20);
    let state = TableState::Catchup { lsn: catchup_lsn };

    for trigger in [Trigger::AfterCommit, Trigger::Quiescent] {
        let action = decide(trigger, true, &state, PgLsn::from(10), None);

        assert_eq!(action, HandoffAction::AwaitCatchup { catchup_lsn });
    }
}

#[test]
fn after_flush_never_enters_or_awaits_catchup() {
    let readiness = ReadinessInputs::new(Some(PgLsn::from(30)), true);

    for state in [
        TableState::SyncWait { lsn: PgLsn::from(10) },
        TableState::Catchup { lsn: PgLsn::from(20) },
    ] {
        let action = decide(Trigger::AfterFlush, true, &state, PgLsn::from(30), Some(&readiness));

        assert_eq!(action, HandoffAction::Keep);
    }
}

#[test]
fn after_commit_never_promotes_sync_done() {
    let sync_done = TableState::SyncDone { lsn: PgLsn::from(10), table_decoding_state: None };
    let readiness = ReadinessInputs::new(Some(PgLsn::from(20)), true);

    for worker_running in [true, false] {
        let action = decide(
            Trigger::AfterCommit,
            worker_running,
            &sync_done,
            PgLsn::from(20),
            Some(&readiness),
        );

        assert_eq!(action, HandoffAction::Keep);
    }
}

#[test]
fn sync_done_promotes_only_when_all_readiness_conditions_hold() {
    let sync_done_lsn = PgLsn::from(20);
    let state = TableState::SyncDone { lsn: sync_done_lsn, table_decoding_state: None };
    let ready_cases = [
        // Exact boundary match.
        (PgLsn::from(20), Some(PgLsn::from(20)), true, true),
        // Progress strictly beyond SyncDone.
        (PgLsn::from(30), Some(PgLsn::from(25)), true, true),
        // Current LSN behind SyncDone.
        (PgLsn::from(19), Some(PgLsn::from(20)), true, false),
        // No persisted checkpoint yet.
        (PgLsn::from(20), None, true, false),
        // Persisted checkpoint behind SyncDone.
        (PgLsn::from(20), Some(PgLsn::from(19)), true, false),
        // Local decoder not yet materialized.
        (PgLsn::from(20), Some(PgLsn::from(20)), false, false),
    ];

    for trigger in [Trigger::AfterFlush, Trigger::Quiescent] {
        for worker_running in [true, false] {
            for (current_lsn, persisted_checkpoint_lsn, has_decoder, should_promote) in ready_cases
            {
                let readiness = ReadinessInputs::new(persisted_checkpoint_lsn, has_decoder);

                let action = decide(trigger, worker_running, &state, current_lsn, Some(&readiness));

                if should_promote {
                    assert_eq!(
                        action,
                        HandoffAction::PromoteToReady {
                            sync_done_lsn,
                            current_lsn,
                            persisted_checkpoint_lsn: persisted_checkpoint_lsn.unwrap(),
                        }
                    );
                } else {
                    assert_eq!(action, HandoffAction::Keep);
                }
            }
        }
    }
}

#[test]
fn running_worker_in_non_handoff_states_is_kept() {
    let readiness = ReadinessInputs::new(Some(PgLsn::from(30)), true);
    let states = [
        TableState::Init,
        TableState::DataSync,
        TableState::FinishedCopy,
        TableState::Ready,
        TableState::Errored {
            reason: "copy failed".to_owned(),
            solution: None,
            retry_policy: TableRetryPolicy::NoRetry,
            source_err: etl_error!(ErrorKind::Unknown, "Copy failed"),
        },
    ];

    for trigger in [Trigger::AfterCommit, Trigger::AfterFlush, Trigger::Quiescent] {
        for state in &states {
            let action = decide(trigger, true, state, PgLsn::from(30), Some(&readiness));

            assert_eq!(action, HandoffAction::Keep);
        }
    }
}

#[test]
fn idle_table_spawns_worker_for_all_non_sync_done_states() {
    let readiness = ReadinessInputs::new(Some(PgLsn::from(30)), true);
    let states = [
        TableState::Init,
        TableState::DataSync,
        TableState::FinishedCopy,
        TableState::SyncWait { lsn: PgLsn::from(10) },
        TableState::Catchup { lsn: PgLsn::from(20) },
    ];

    for trigger in [Trigger::AfterCommit, Trigger::AfterFlush, Trigger::Quiescent] {
        for state in &states {
            let action = decide(trigger, false, state, PgLsn::from(30), Some(&readiness));

            assert_eq!(action, HandoffAction::SpawnWorker);
        }
    }
}

#[tokio::test]
async fn catchup_blocks_until_table_sync_hands_back_without_holding_the_lock() {
    let store = MemoryStore::new();
    let shutdown_token = CancellationToken::new();
    let activity = apply_activity();
    let activity_handle = activity.handle();
    let table_id = TableId::new(1);
    let catchup_lsn = PgLsn::from(20);
    let final_states = [
        TableState::SyncDone { lsn: catchup_lsn, table_decoding_state: None },
        TableState::Errored {
            reason: "copy failed".to_owned(),
            solution: None,
            retry_policy: TableRetryPolicy::ManualRetry,
            source_err: etl_error!(ErrorKind::Unknown, "Copy failed"),
        },
    ];

    for final_state in final_states {
        let worker_state = TableSyncWorkerState::new_for_test(
            table_id,
            TableState::SyncWait { lsn: PgLsn::from(10) },
        );
        let guard = worker_state.lock().await;
        let mut handoff = pin!(execute_active_action(
            table_id,
            guard,
            HandoffAction::StartCatchup {
                snapshot_lsn: PgLsn::from(10),
                current_lsn: catchup_lsn,
                catchup_lsn,
            },
            &store,
            &shutdown_token,
            Some(&activity_handle),
        ));

        assert!(handoff.as_mut().now_or_never().is_none());

        // The table-sync worker must be able to take its state lock
        // while the apply worker waits.
        let mut worker =
            tokio::time::timeout(Duration::from_secs(5), worker_state.lock()).await.unwrap();
        assert_eq!(worker.table_state(), TableState::Catchup { lsn: catchup_lsn });
        worker.set(final_state);
        drop(worker);

        assert!(handoff.await.unwrap().is_none());
    }
}

#[tokio::test]
async fn catchup_wait_pauses_when_shutdown_interrupts_it() {
    let store = MemoryStore::new();
    let shutdown_token = CancellationToken::new();
    let activity = apply_activity();
    let activity_handle = activity.handle();
    let table_id = TableId::new(1);
    let catchup_lsn = PgLsn::from(20);
    let worker_state =
        TableSyncWorkerState::new_for_test(table_id, TableState::Catchup { lsn: catchup_lsn });
    let guard = worker_state.lock().await;
    let mut handoff = pin!(execute_active_action(
        table_id,
        guard,
        HandoffAction::AwaitCatchup { catchup_lsn },
        &store,
        &shutdown_token,
        Some(&activity_handle),
    ));

    assert!(handoff.as_mut().now_or_never().is_none());

    shutdown_token.cancel();

    assert!(matches!(handoff.await.unwrap(), Some(ExitIntent::Pause)));
}

#[tokio::test]
async fn promotion_stores_ready_durably_and_for_waiters() {
    let store = MemoryStore::new();
    let shutdown_token = CancellationToken::new();
    let activity = apply_activity();
    let table_id = TableId::new(1);
    let sync_done_lsn = PgLsn::from(10);
    let worker_state = TableSyncWorkerState::new_for_test(
        table_id,
        TableState::SyncDone { lsn: sync_done_lsn, table_decoding_state: None },
    );
    let guard = worker_state.lock().await;

    let exit_intent = execute_active_action(
        table_id,
        guard,
        HandoffAction::PromoteToReady {
            sync_done_lsn,
            current_lsn: sync_done_lsn,
            persisted_checkpoint_lsn: sync_done_lsn,
        },
        &store,
        &shutdown_token,
        Some(&activity.handle()),
    )
    .await
    .unwrap();

    assert!(exit_intent.is_none());
    assert_eq!(store.get_table_state(table_id).await.unwrap(), Some(TableState::Ready));
    assert_eq!(worker_state.lock().await.table_state(), TableState::Ready);
}
