//! Consumer disconnect: drop-triggered cancellation.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::Chunk;
use stream_runtime::{Reason, StreamRuntime};

#[tokio::test(start_paused = true)]
async fn dropping_consumer_cancels_quickly_within_grace() {
    let rt = StreamRuntime::new();
    let sent_after_cancel = Arc::new(AtomicBool::new(false));
    let flag = sent_after_cancel.clone();

    let (consumer, handle) = rt
        .stream::<Chunk>()
        .max_messages(4)
        .grace(Duration::from_secs(5))
        .spawn(move |tx| async move {
            for _ in 0..4 {
                tx.send(Chunk::new(1)).await?;
            }
            // Buffer is now full; block here until the consumer drops.
            let err = tx.send(Chunk::new(1)).await;
            flag.store(matches!(&err, Err(e) if e.is_cancelled()), Ordering::SeqCst);
            Err("should have been cancelled".into())
        });

    // Wait for the producer to actually fill the buffer before dropping the
    // consumer, so the test is deterministic instead of racing the task.
    while handle.metrics().buffered_messages < 4 {
        tokio::task::yield_now().await;
    }
    drop(consumer);

    let t = handle.terminated().await;
    assert!(sent_after_cancel.load(Ordering::SeqCst));
    assert!(matches!(
        t.reason,
        Reason::ConsumerDropped { forced: false }
    ));
    assert_eq!(t.stats.undelivered, 4);
}

#[tokio::test(start_paused = true)]
async fn hard_stop_fires_after_grace_when_producer_ignores_cancellation() {
    let rt = StreamRuntime::new();
    let (consumer, handle) = rt
        .stream::<Chunk>()
        .disconnect_grace(Duration::from_millis(200))
        .spawn(move |_tx| async move {
            // Never checks cancellation or the token: must be hard-stopped.
            std::future::pending::<()>().await;
            Ok(())
        });

    drop(consumer);
    let started = tokio::time::Instant::now();
    let t = handle.terminated().await;
    assert!(started.elapsed() >= Duration::from_millis(200));
    assert!(matches!(t.reason, Reason::ConsumerDropped { forced: true }));
    assert!(t.reason.is_forced());
}

/// Sets its flag when dropped, to show when a future was really discarded.
struct SetOnDrop(Arc<AtomicBool>);
impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[tokio::test(start_paused = true)]
async fn disconnect_stops_a_stuck_producer_without_waiting_by_default() {
    let rt = StreamRuntime::new();
    let producer_dropped = Arc::new(AtomicBool::new(false));
    let child_dropped = Arc::new(AtomicBool::new(false));
    let finalized = Arc::new(AtomicBool::new(false));
    let guard = SetOnDrop(producer_dropped.clone());
    let child = SetOnDrop(child_dropped.clone());
    let flag = finalized.clone();
    let (consumer, handle) = rt
        .stream::<Chunk>()
        .finalizer(move |_t| async move { flag.store(true, Ordering::SeqCst) })
        .spawn(move |tx| async move {
            let _guard = guard;
            tx.spawn(async move {
                let _child = child;
                std::future::pending::<()>().await;
            });
            // A slow upstream that never looks at the cancel signal.
            std::future::pending::<()>().await;
            Ok(())
        });
    tokio::task::yield_now().await;

    let started = tokio::time::Instant::now();
    drop(consumer);
    let t = handle.terminated().await;
    // Time is paused, so any timer wait would show up here.
    assert!(started.elapsed() < Duration::from_millis(5));
    assert!(matches!(t.reason, Reason::ConsumerDropped { forced: true }));
    assert!(producer_dropped.load(Ordering::SeqCst));
    assert!(child_dropped.load(Ordering::SeqCst));
    assert!(finalized.load(Ordering::SeqCst));
}

#[tokio::test(start_paused = true)]
async fn explicit_cancel_keeps_the_grace_period_even_if_the_consumer_then_drops() {
    let rt = StreamRuntime::new();
    let (consumer, handle) = rt.stream::<Chunk>().spawn(|_tx| async move {
        std::future::pending::<()>().await;
        Ok(())
    });
    tokio::task::yield_now().await;

    let started = tokio::time::Instant::now();
    handle.cancel("stop");
    drop(consumer);
    let t = handle.terminated().await;
    assert!(started.elapsed() >= Duration::from_secs(2));
    assert!(matches!(t.reason, Reason::Cancelled { forced: true, .. }));
}

#[tokio::test]
async fn explicit_cancel_reason_is_recorded() {
    let rt = StreamRuntime::new();
    let (consumer, handle) = rt.stream::<Chunk>().spawn(|tx| async move {
        tx.cancelled().await;
        Ok(())
    });
    consumer.cancel("client timeout");
    let t = handle.terminated().await;
    match t.reason {
        Reason::Cancelled { reason, .. } => assert_eq!(reason.as_str(), "client timeout"),
        other => panic!("unexpected reason: {other:?}"),
    }
}

#[tokio::test]
async fn handle_cancel_without_dropping_consumer() {
    let rt = StreamRuntime::new();
    let (mut consumer, handle) = rt.stream::<Chunk>().spawn(|tx| async move {
        tx.cancelled().await;
        Ok(())
    });
    handle.cancel("server shutdown");
    let t = handle.terminated().await;
    assert!(matches!(t.reason, Reason::Cancelled { .. }));
    // The consumer itself is still usable and sees the end.
    use stream_runtime::Next;
    match consumer.recv().await {
        Next::End(end) => assert!(matches!(end.reason, Reason::Cancelled { .. })),
        Next::Item(_) => panic!("expected end"),
    }
}
