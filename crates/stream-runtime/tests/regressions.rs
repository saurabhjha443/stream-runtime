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
