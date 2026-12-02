use super::*;

#[tokio::test]
async fn injector_returns_none_without_scripted_faults() {
    // GIVEN: an injector with no faults
    let injector = FaultInjector::new();

    // THEN: every operation passes through
    assert!(injector.next(FaultyOp::WriteEvents).await.is_none());
    assert!(injector.next(FaultyOp::Shutdown).await.is_none());
}

#[tokio::test]
async fn injector_consumes_faults_in_fifo_order_per_operation() {
    // GIVEN: two faults on write_events and one on shutdown
    let injector = FaultInjector::new();
    injector
        .inject(
            FaultyOp::WriteEvents,
            FaultAction::reject(ErrorKind::DestinationQueryFailed, "first"),
        )
        .await;
    injector
        .inject(
            FaultyOp::WriteEvents,
            FaultAction::fail_after_write(ErrorKind::DestinationTimeout, "second"),
        )
        .await;
    injector
        .inject(
            FaultyOp::Shutdown,
            FaultAction::reject(ErrorKind::DestinationQueryFailed, "shutdown"),
        )
        .await;

    // WHEN: write_events faults are consumed
    let first = injector.next(FaultyOp::WriteEvents).await;
    let second = injector.next(FaultyOp::WriteEvents).await;
    let third = injector.next(FaultyOp::WriteEvents).await;

    // THEN: they fire in injection order, then the queue is empty
    assert!(matches!(first, Some(FaultAction::Reject(_))));
    assert!(matches!(second, Some(FaultAction::FailAfterWrite(_))));
    assert!(third.is_none());

    // THEN: the shutdown queue is independent
    assert!(injector.next(FaultyOp::Shutdown).await.is_some());
}

#[tokio::test]
async fn injected_error_carries_kind_and_message() {
    // GIVEN: an injected error
    let injected = InjectedError::new(ErrorKind::DestinationTimeout, "boom");

    // WHEN: it fires
    let err = injected.to_etl_error();

    // THEN: the error carries the injected kind and message
    assert_eq!(err.kind(), ErrorKind::DestinationTimeout);
    assert_eq!(err.detail(), Some("boom"));
}

#[tokio::test]
async fn hold_gate_passes_captured_result_through_on_release_ok() {
    // GIVEN: a held operation whose inner result is Ok(42)
    let (action, handle) = FaultAction::hold();
    let FaultAction::HoldResponse(gate) = action else {
        panic!("hold() must produce a HoldResponse action");
    };
    let held = tokio::spawn(gate.apply(Ok::<_, EtlError>(42)));

    // WHEN: the test observes the hold and releases it
    handle.wait_reached().await;
    handle.release_ok();

    // THEN: the captured inner result passes through unchanged
    assert_eq!(held.await.unwrap().unwrap(), 42);
}

#[tokio::test]
async fn hold_gate_replaces_result_on_release_err() {
    // GIVEN: a held operation whose inner result is Ok
    let (action, handle) = FaultAction::hold();
    let FaultAction::HoldResponse(gate) = action else {
        panic!("hold() must produce a HoldResponse action");
    };
    let held = tokio::spawn(gate.apply(Ok::<_, EtlError>(())));

    // WHEN: the test releases it with an injected error
    handle.wait_reached().await;
    handle.release_err(ErrorKind::DestinationConnectionFailed, "lost response");

    // THEN: the injected error replaces the inner result
    let err = held.await.unwrap().unwrap_err();
    assert_eq!(err.kind(), ErrorKind::DestinationConnectionFailed);
    assert_eq!(err.detail(), Some("lost response"));
}

#[tokio::test]
async fn apply_response_fault_passes_through_or_replaces_the_inner_result() {
    // GIVEN: an inner result of Ok(7) WHEN: no fault is scripted
    let ok = apply_response_fault(None, Ok::<_, EtlError>(7)).await;

    // THEN: the inner result passes through unchanged
    assert_eq!(ok.unwrap(), 7);

    // WHEN: a failure after write is scripted
    let failed = apply_response_fault(
        Some(FaultAction::fail_after_write(ErrorKind::DestinationTimeout, "late boom")),
        Ok::<_, EtlError>(7),
    )
    .await;

    // THEN: the injected error replaces the inner result
    let err = failed.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::DestinationTimeout);
    assert_eq!(err.detail(), Some("late boom"));
}

#[tokio::test]
async fn hold_gate_fails_loudly_when_handle_dropped_without_release() {
    // GIVEN: a hold whose handle is dropped without releasing
    let (action, handle) = FaultAction::hold();
    let FaultAction::HoldResponse(gate) = action else {
        panic!("hold() must produce a HoldResponse action");
    };
    drop(handle);

    // WHEN: the held operation applies
    let result = gate.apply(Ok::<_, EtlError>(())).await;

    // THEN: it fails instead of unblocking silently
    assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidState);
}
