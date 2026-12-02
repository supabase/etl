use super::*;

#[tokio::test]
async fn async_result_round_trips_success() {
    let metadata = ApplyLoopAsyncResultMetadata {
        commit_end_lsn: Some(PgLsn::from(42)),
        durability: WriteEventsDurability::MayDefer,
        event_count: 1,
        relation_table_ids: HashSet::from([TableId::new(7)]),
        streaming_payload_metadata: StreamingPayloadMetadata::insert(7),
        dispatched_at: Instant::now(),
    };
    let (result_tx, pending_result) = WriteEventsResult::new(metadata);

    result_tx.send(Ok(7_u64));

    let completed = pending_result.await;
    let (metadata, _, result) = completed.into_parts_with_completion();

    let metadata = metadata.expect("metadata should be present");
    assert_eq!(metadata.commit_end_lsn, Some(PgLsn::from(42)));
    assert_eq!(metadata.durability, WriteEventsDurability::MayDefer);
    assert_eq!(metadata.relation_table_ids, HashSet::from([TableId::new(7)]));
    assert_eq!(result.unwrap(), 7);
}

#[tokio::test]
async fn dropping_async_result_surfaces_error() {
    let (result_tx, pending_result) = WriteTableRowsResult::<()>::new(());
    drop(result_tx);

    let err = pending_result.await.into_result().unwrap_err();
    assert_eq!(err.kind(), ErrorKind::DestinationError);
    assert_eq!(err.description(), Some("Async result channel closed before sending"));
}

#[tokio::test]
async fn completed_async_result_can_surface_missing_metadata_without_panicking() {
    let (result_tx, rx) = oneshot::channel();
    let mut pending_result =
        PendingAsyncResult::<u64, ApplyLoopAsyncResultMetadata> { metadata: None, rx };

    result_tx.send((Instant::now(), Ok(7))).unwrap();

    let completed = std::future::poll_fn(|cx| Pin::new(&mut pending_result).poll(cx)).await;
    let (metadata, _, result) = completed.into_parts_with_completion();

    assert!(metadata.is_none());
    assert_eq!(result.unwrap(), 7);
}
