//! The `channel` escape hatch (Option A): same buffer, no managed task.

mod common;

use common::Chunk;
use futures_util::StreamExt;
use stream_runtime::{Limits, Reason, channel};

#[tokio::test]
async fn complete_delivers_buffer_then_ends() {
    let (tx, mut rx, handle) = channel::<Chunk>(Limits::new(4, 1024));
    tx.send(Chunk::new(1)).await.unwrap();
    tx.send(Chunk::new(1)).await.unwrap();
    tx.complete();

    assert!(rx.next().await.is_some());
    assert!(rx.next().await.is_some());
    assert!(rx.next().await.is_none());
    assert!(handle.terminated().await.reason.is_completed());
}

#[tokio::test]
async fn fail_records_producer_failed() {
    let (tx, mut rx, handle) = channel::<Chunk>(Limits::new(4, 1024));
    tx.fail("upstream exploded");
    assert!(rx.next().await.is_none());
    match handle.terminated().await.reason {
        Reason::ProducerFailed(e) => assert_eq!(e.to_string(), "upstream exploded"),
        other => panic!("unexpected reason: {other:?}"),
    }
}

#[tokio::test]
async fn dropping_all_senders_without_complete_is_producer_dropped() {
    let (tx, mut rx, handle) = channel::<Chunk>(Limits::new(4, 1024));
    let tx2 = tx.clone();
    drop(tx);
    drop(tx2);
    assert!(rx.next().await.is_none());
    assert!(matches!(
        handle.terminated().await.reason,
        Reason::ProducerDropped
    ));
}

#[tokio::test]
async fn dropping_consumer_cancels_a_blocked_sender() {
    let (tx, rx, handle) = channel::<Chunk>(Limits::new(1, 1024));
    tx.send(Chunk::new(1)).await.unwrap(); // fills the one slot
    drop(rx);

    let err = tx.send(Chunk::new(1)).await.unwrap_err();
    assert!(err.is_cancelled());
    assert!(matches!(
        handle.terminated().await.reason,
        Reason::ConsumerDropped { .. }
    ));
}

#[tokio::test]
async fn channel_mode_has_no_finalizer_or_grace_enforcement() {
    // No producer task exists to hard-stop, so a sender that never completes
    // or fails just leaves the stream running until dropped — documented
    // behavior, exercised here so a regression is caught.
    let (tx, mut rx, handle) = channel::<Chunk>(Limits::new(1, 1024));
    assert!(!handle.is_terminated());
    drop(tx);
    assert!(rx.next().await.is_none());
    assert!(matches!(
        handle.terminated().await.reason,
        Reason::ProducerDropped
    ));
}
