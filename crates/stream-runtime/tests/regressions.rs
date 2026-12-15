//! Regression tests for bugs found by adversarial testing.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use common::Chunk;
use stream_runtime::{Event, Limits, Next, Reason, StreamRuntime, channel};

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

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn try_send_is_never_full_while_there_is_room() {
    let (tx, _rx, _handle) = channel::<Chunk>(Limits::new(1_000_000, 1 << 30));
    let refused = Arc::new(AtomicUsize::new(0));
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let tx = tx.clone();
            let refused = refused.clone();
            tokio::spawn(async move {
                for _ in 0..20_000 {
                    if tx.try_send(Chunk::new(1)).is_err() {
                        refused.fetch_add(1, Ordering::Relaxed);
                    }
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    assert_eq!(refused.load(Ordering::Relaxed), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_grace_still_stops_children_before_the_finalizer() {
    let rt = StreamRuntime::new();
    for round in 0..200 {
        let alive = Arc::new(AtomicUsize::new(0));
        let at_finalizer = Arc::new(AtomicUsize::new(usize::MAX));
        let (live, seen, check) = (alive.clone(), at_finalizer.clone(), alive.clone());
        let started = Arc::new(tokio::sync::Semaphore::new(0));
        let ready = started.clone();
        let (consumer, handle) = rt
            .stream::<Chunk>()
            .grace(Duration::ZERO)
            .finalizer(move |_t| async move {
                seen.store(check.load(Ordering::SeqCst), Ordering::SeqCst)
            })
            .spawn(move |tx| async move {
                for _ in 0..8 {
                    let guard = Alive::new(live.clone());
                    let ready = ready.clone();
                    tx.spawn(async move {
                        let _guard = guard;
                        ready.add_permits(1);
                        // Busy child: always scheduled, never finishes.
                        loop {
                            tokio::task::yield_now().await;
                        }
                    });
                }
                std::future::pending::<()>().await;
                Ok(())
            });
        started.acquire_many(8).await.unwrap().forget();
        drop(consumer);
        handle.terminated().await;
        let left = at_finalizer.load(Ordering::SeqCst);
        assert_eq!(
            left, 0,
            "round {round}: {left} children outlived the finalizer"
        );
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

#[tokio::test(start_paused = true)]
async fn abandoned_send_does_not_block_later_try_sends() {
    let (tx, mut rx, _handle) = channel::<Chunk>(Limits::new(1, 100));
    tx.try_send(Chunk::new(1)).unwrap();
    // Give up on a blocked send, as a `timeout` or `select!` would.
    let gave_up = tokio::time::timeout(Duration::from_millis(5), tx.send(Chunk::new(1))).await;
    assert!(gave_up.is_err());
    assert!(matches!(rx.recv().await, stream_runtime::Next::Item(_)));
    tx.try_send(Chunk::new(1)).unwrap();
}

#[tokio::test]
async fn cancel_that_discards_after_completion_is_not_reported_as_completed() {
    let rt = StreamRuntime::new();
    let (mut consumer, handle) = rt.stream::<Chunk>().spawn(|tx| async move {
        for _ in 0..3 {
            tx.send(Chunk::new(1)).await?;
        }
        Ok(())
    });
    assert!(handle.terminated().await.reason.is_completed());
    assert!(matches!(consumer.recv().await, Next::Item(_)));

    handle.cancel("too slow");

    let Next::End(seen) = consumer.recv().await else {
        panic!("expected the end");
    };
    assert!(
        matches!(&seen.reason, Reason::Cancelled { reason, .. } if reason.as_str() == "too slow"),
        "reader was told {}",
        seen.reason
    );
    assert_eq!(seen.stats.undelivered, 2);
    assert_eq!(consumer.termination().unwrap().reason.as_str(), "cancelled");
    // The stream's own record is what the producer did, and never changes.
    assert!(handle.terminated().await.reason.is_completed());
}

#[tokio::test]
async fn cancel_that_discards_nothing_leaves_the_ending_alone() {
    let (tx, mut rx, handle) = channel::<Chunk>(Limits::new(4, 100));
    tx.try_send(Chunk::new(1)).unwrap();
    tx.complete();
    assert!(matches!(rx.recv().await, Next::Item(_)));

    handle.cancel("nothing left to lose");

    let Next::End(seen) = rx.recv().await else {
        panic!("expected the end");
    };
    assert!(
        seen.reason.is_completed(),
        "reader was told {}",
        seen.reason
    );
}

#[tokio::test]
async fn channel_mode_cancel_after_complete_is_reported_to_the_reader() {
    let (tx, mut rx, handle) = channel::<Chunk>(Limits::new(4, 100));
    tx.try_send(Chunk::new(1)).unwrap();
    tx.complete();

    handle.cancel("stop");

    let Next::End(seen) = rx.recv().await else {
        panic!("expected the end");
    };
    assert_eq!(seen.reason.as_str(), "cancelled");
    assert!(handle.terminated().await.reason.is_completed());
}

/// Takes a while to drop, like a child that holds a connection.
struct SlowDrop(Arc<AtomicUsize>);
impl Drop for SlowDrop {
    fn drop(&mut self) {
        std::thread::sleep(Duration::from_millis(50));
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// With a zero grace period the children are aborted at once, but dropping
/// them takes time, and the finalizer must still wait for that. Several slow
/// children keep more than one worker busy, so the stream task itself can run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finalizer_waits_for_aborted_children_to_finish_dropping_even_with_zero_grace() {
    const CHILDREN: usize = 3;
    let rt = StreamRuntime::new();
    let dropped = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(AtomicUsize::new(usize::MAX));
    let (counter, sink) = (dropped.clone(), seen.clone());
    let started = Arc::new(tokio::sync::Semaphore::new(0));
    let ready = started.clone();
    let source = dropped.clone();
    let (consumer, handle) = rt
        .stream::<Chunk>()
        .grace(Duration::ZERO)
        .finalizer(
            move |_t| async move { sink.store(counter.load(Ordering::SeqCst), Ordering::SeqCst) },
        )
        .spawn(move |tx| async move {
            for _ in 0..CHILDREN {
                let (guard, ready) = (SlowDrop(source.clone()), ready.clone());
                tx.spawn(async move {
                    let _guard = guard;
                    ready.add_permits(1);
                    std::future::pending::<()>().await;
                });
            }
            std::future::pending::<()>().await;
            Ok(())
        });
    started
        .acquire_many(CHILDREN as u32)
        .await
        .unwrap()
        .forget();
    drop(consumer);
    handle.terminated().await;
    assert_eq!(
        seen.load(Ordering::SeqCst),
        CHILDREN,
        "the finalizer ran before the aborted children had finished dropping"
    );
}
