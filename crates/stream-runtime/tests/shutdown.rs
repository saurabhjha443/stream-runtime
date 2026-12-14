//! Runtime-wide shutdown: deadline, forced hard-stop, and finalizers.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::Chunk;
use stream_runtime::StreamRuntime;

#[tokio::test]
async fn shutdown_waits_for_cooperative_producers_within_deadline() {
    let rt = StreamRuntime::new();
    let finalized = Arc::new(AtomicUsize::new(0));
    let shutdown_reasons = Arc::new(AtomicUsize::new(0));

    // Keep the consumers alive: dropping one would end its stream as
    // `ConsumerDropped` before shutdown ever reached it.
    let mut consumers = Vec::new();
    for _ in 0..3 {
        let f = finalized.clone();
        let r = shutdown_reasons.clone();
        let (consumer, _handle) = rt
            .stream::<Chunk>()
            .finalizer(move |t| {
                let f = f.clone();
                async move {
                    if matches!(t.reason, stream_runtime::Reason::Shutdown { forced: false }) {
                        r.fetch_add(1, Ordering::SeqCst);
                    }
                    f.fetch_add(1, Ordering::SeqCst);
                }
            })
            .spawn(|tx| async move {
                tx.cancelled().await; // cooperative: exits as soon as cancelled
                Ok(())
            });
        consumers.push(consumer);
    }

    let report = rt.shutdown(Duration::from_secs(5)).await;
    assert_eq!(report.streams, 3);
    assert!(!report.forced);
    assert_eq!(finalized.load(Ordering::SeqCst), 3);
    assert_eq!(shutdown_reasons.load(Ordering::SeqCst), 3);
    assert_eq!(rt.active_streams(), 0);
}

#[tokio::test(start_paused = true)]
async fn shutdown_force_stops_stuck_producers_after_deadline() {
    let rt = StreamRuntime::new();
    // grace longer than the shutdown deadline, so the deadline forces it.
    let (_consumer, handle) =
        rt.stream::<Chunk>()
            .grace(Duration::from_secs(60))
            .spawn(|_tx| async move {
                std::future::pending::<()>().await;
                Ok(())
            });

    let started = tokio::time::Instant::now();
    let report = rt.shutdown(Duration::from_millis(100)).await;
    assert!(report.forced);
    assert!(started.elapsed() < Duration::from_secs(60));

    let t = handle.terminated().await;
    assert!(t.reason.is_forced());
}

#[tokio::test]
async fn new_streams_after_shutdown_are_cancelled_immediately() {
    let rt = StreamRuntime::new();
    rt.shutdown(Duration::from_secs(1)).await;

    let (_consumer, handle) = rt.stream::<Chunk>().spawn(|tx| async move {
        tx.cancelled().await;
        Ok(())
    });
    let t = handle.terminated().await;
    assert!(matches!(t.reason, stream_runtime::Reason::Shutdown { .. }));
}

#[tokio::test]
async fn shutdown_is_idempotent_and_reports_zero_streams_second_time() {
    let rt = StreamRuntime::new();
    rt.stream::<Chunk>().spawn(|tx| async move {
        tx.cancelled().await;
        Ok(())
    });
    let first = rt.shutdown(Duration::from_secs(1)).await;
    assert_eq!(first.streams, 1);
    let second = rt.shutdown(Duration::from_secs(1)).await;
    assert_eq!(second.streams, 0);
}

#[tokio::test(start_paused = true)]
async fn shutdown_deadline_also_cuts_short_waiting_for_children() {
    let rt = StreamRuntime::new();
    // The producer stops politely; its child never does.
    let (_consumer, _handle) =
        rt.stream::<Chunk>()
            .grace(Duration::from_secs(60))
            .spawn(|tx| async move {
                tx.spawn(std::future::pending::<()>());
                tx.cancelled().await;
                Ok(())
            });
    tokio::task::yield_now().await;

    let started = tokio::time::Instant::now();
    let report = rt.shutdown(Duration::from_millis(100)).await;
    assert!(report.forced);
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn dropping_the_tokio_runtime_records_runtime_dropped() {
    let tokio_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let rt = StreamRuntime::new();
    let (_consumer, handle) = tokio_rt.block_on(async {
        let pair = rt.stream::<Chunk>().spawn(|_tx| async move {
            std::future::pending::<()>().await;
            Ok(())
        });
        tokio::task::yield_now().await;
        pair
    });

    drop(tokio_rt);

    let t = handle.termination().expect("the drop guard publishes");
    assert!(matches!(t.reason, stream_runtime::Reason::RuntimeDropped));
}
