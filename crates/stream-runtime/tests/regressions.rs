//! Regression tests for bugs found by adversarial testing.

#![allow(dead_code, unused_imports)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use common::Chunk;
use stream_runtime::{Event, Limits, Reason, StreamRuntime, channel};

/// An event that claims an arbitrary size without allocating it.
struct Claims(usize);
impl Event for Claims {
    fn size(&self) -> usize {
        self.0
    }
}

#[tokio::test]
async fn huge_byte_limit_does_not_overflow() {
    let (tx, _rx, handle) = channel::<Claims>(Limits::new(4, usize::MAX));
    tx.try_send(Claims(usize::MAX - 1)).unwrap();
    assert!(tx.try_send(Claims(usize::MAX - 1)).unwrap_err().is_full());
    assert_eq!(handle.metrics().buffered_messages, 1);
}

#[tokio::test]
async fn huge_grace_period_does_not_crash_the_stream_task() {
    let rt = StreamRuntime::new();
    let finalized = Arc::new(AtomicBool::new(false));
    let flag = finalized.clone();
    let (_consumer, handle) = rt
        .stream::<Chunk>()
        .grace(Duration::MAX)
        .finalizer(move |_t| async move { flag.store(true, Ordering::SeqCst) })
        .spawn(|_tx| async move { Ok(()) });
    assert!(handle.terminated().await.reason.is_completed());
    assert!(finalized.load(Ordering::SeqCst), "finalizer was skipped");
}

/// Panics when dropped, like a buggy guard held by a producer.
struct PanicOnDrop;
impl Drop for PanicOnDrop {
    fn drop(&mut self) {
        panic!("destructor exploded");
    }
}

#[tokio::test(start_paused = true)]
async fn panicking_destructor_at_hard_stop_still_runs_the_finalizer() {
    let rt = StreamRuntime::new();
    let finalized = Arc::new(AtomicBool::new(false));
    let flag = finalized.clone();
    let (consumer, handle) = rt
        .stream::<Chunk>()
        .grace(Duration::from_millis(10))
        .finalizer(move |_t| async move { flag.store(true, Ordering::SeqCst) })
        .spawn(|_tx| async move {
            let _guard = PanicOnDrop;
            std::future::pending::<()>().await;
            Ok(())
        });
    tokio::task::yield_now().await;
    drop(consumer);
    let t = handle.terminated().await;
    assert!(matches!(t.reason, Reason::ConsumerDropped { forced: true }));
    assert!(finalized.load(Ordering::SeqCst), "finalizer was skipped");
}

/// Counts how many are alive.
struct Alive(Arc<AtomicUsize>);
impl Alive {
    fn new(count: Arc<AtomicUsize>) -> Self {
        count.fetch_add(1, Ordering::SeqCst);
        Self(count)
    }
}
impl Drop for Alive {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[test]
fn runtime_dropped_before_the_task_ever_ran_still_publishes() {
    let tokio_rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let rt = StreamRuntime::new();
    // Spawn and drop the runtime without ever yielding to the new task.
    let (_consumer, handle) =
        tokio_rt.block_on(async { rt.stream::<Chunk>().spawn(|_tx| async move { Ok(()) }) });
    drop(tokio_rt);
    let t = handle.termination().expect("no termination was recorded");
    assert!(matches!(t.reason, Reason::RuntimeDropped));
}

#[tokio::test(start_paused = true)]
async fn panicking_event_destructor_during_shutdown_still_finalizes() {
    struct Bomb;
    impl Event for Bomb {
        fn size(&self) -> usize {
            1
        }
    }
    impl Drop for Bomb {
        fn drop(&mut self) {
            panic!("event destructor exploded");
        }
    }
    let rt = StreamRuntime::new();
    let finalized = Arc::new(AtomicBool::new(false));
    let flag = finalized.clone();
    let (_consumer, handle) = rt
        .stream::<Bomb>()
        .finalizer(move |_t| async move { flag.store(true, Ordering::SeqCst) })
        .spawn(|tx| async move {
            let _ = tx.send(Bomb).await;
            tx.cancelled().await;
            Ok(())
        });
    tokio::task::yield_now().await;
    rt.shutdown(Duration::from_secs(1)).await;
    assert!(matches!(
        handle.terminated().await.reason,
        Reason::Shutdown { .. }
    ));
    assert!(finalized.load(Ordering::SeqCst), "finalizer was skipped");
}
