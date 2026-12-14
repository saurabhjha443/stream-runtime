//! Backpressure, fairness, FailFast and Coalesce under a slow or busy consumer.

mod common;

use std::time::Duration;

use common::{Chunk, Heartbeat, Progress};
use futures_util::StreamExt;
use stream_runtime::{Reason, SendError, StreamRuntime};

#[tokio::test]
async fn block_applies_backpressure_until_consumer_drains() {
    let rt = StreamRuntime::new();
    let (mut consumer, handle) = rt.stream::<Chunk>().max_messages(2).spawn(|tx| async move {
        for _ in 0..10 {
            tx.send(Chunk::new(1)).await?;
        }
        Ok(())
    });

    let mut received = 0;
    while consumer.next().await.is_some() {
        received += 1;
        // Buffer never grows past the configured cap while we drain slowly.
        assert!(handle.metrics().buffered_messages <= 2);
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert_eq!(received, 10);
    assert!(handle.terminated().await.reason.is_completed());
    assert!(handle.metrics().blocked_time > Duration::ZERO);
}

#[tokio::test]
async fn fail_fast_event_returns_full_without_waiting() {
    let rt = StreamRuntime::new();
    let (mut consumer, handle) = rt
        .stream::<Heartbeat>()
        .max_messages(1)
        .spawn(|tx| async move {
            tx.send(Heartbeat).await?; // fills the one slot
            let err = tx.try_send(Heartbeat).unwrap_err();
            assert!(matches!(err, SendError::Full(_)));
            Ok(())
        });
    assert!(consumer.next().await.is_some());
    assert!(consumer.next().await.is_none());
    assert!(handle.terminated().await.reason.is_completed());
}

#[tokio::test]
async fn coalesce_keeps_only_latest_progress_value() {
    let rt = StreamRuntime::new();
    let (mut consumer, handle) = rt
        .stream::<Progress>()
        .max_messages(1)
        .spawn(|tx| async move {
            tx.send(Progress(1)).await?; // fills the one slot, key 1
            for i in 2..=50 {
                // Same coalesce key: replaces in place, never blocks. Racing
                // the consumer's first poll is fine: whichever values are
                // still queued when it polls get replaced, so only the
                // latest ever-queued value survives to be delivered.
                tx.try_send(Progress(i)).ok();
            }
            Ok(())
        });

    let mut values = Vec::new();
    while let Some(Progress(v)) = consumer.next().await {
        values.push(v);
    }
    // Fewer values arrive than were sent (coalescing happened), and the
    // last one sent is always the last one delivered.
    assert!(
        values.len() < 50,
        "expected coalescing to drop values, got {values:?}"
    );
    assert_eq!(*values.last().unwrap(), 50);
    let t = handle.terminated().await;
    assert!(t.reason.is_completed());
    assert!(t.stats.coalesced >= 1);
}

#[tokio::test]
async fn blocked_senders_are_served_fifo_and_not_overtaken() {
    let rt = StreamRuntime::new();
    // Capacity for exactly one Chunk(1) at a time; three producers queue up.
    let (mut consumer, _handle) = rt.stream::<Chunk>().max_messages(1).spawn(|tx| async move {
        let a = tx.clone();
        let b = tx.clone();
        tx.send(Chunk::new(1)).await?; // id 0, occupies the slot first
        let t1 = tokio::spawn(async move { a.send(Chunk(vec![1])).await });
        tokio::time::sleep(Duration::from_millis(5)).await;
        let t2 = tokio::spawn(async move { b.send(Chunk(vec![2])).await });
        tokio::time::sleep(Duration::from_millis(5)).await;
        t1.await.unwrap().unwrap();
        t2.await.unwrap().unwrap();
        Ok(())
    });

    let mut order = Vec::new();
    while let Some(Chunk(v)) = consumer.next().await {
        order.push(v.first().copied().unwrap_or(0));
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(order, vec![0, 1, 2]);
}

#[tokio::test]
async fn oversized_event_is_refused_without_touching_the_buffer() {
    let rt = StreamRuntime::new();
    let (mut consumer, handle) = rt.stream::<Chunk>().max_bytes(8).spawn(|tx| async move {
        let err = tx.send(Chunk::new(9)).await.unwrap_err();
        assert!(err.is_too_large());
        tx.send(Chunk::new(4)).await?;
        Ok(())
    });
    assert!(consumer.next().await.is_some());
    assert!(matches!(
        handle.terminated().await.reason,
        Reason::Completed
    ));
}
