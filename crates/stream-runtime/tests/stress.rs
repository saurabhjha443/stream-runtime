//! Many streams and many producers at once, plus leak checks.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use stream_runtime::{Delivery, Event, Next, Reason, StreamRuntime};

/// An event that counts how many instances exist, to detect leaks.
struct Tracked {
    live: Arc<AtomicUsize>,
    producer: usize,
    seq: usize,
    delivery: Delivery,
}

impl Tracked {
    fn new(live: &Arc<AtomicUsize>, producer: usize, seq: usize, delivery: Delivery) -> Self {
        live.fetch_add(1, Ordering::SeqCst);
        Self {
            live: live.clone(),
            producer,
            seq,
            delivery,
        }
    }
}

impl Drop for Tracked {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Event for Tracked {
    fn size(&self) -> usize {
        1 + self.seq % 7
    }
    fn delivery(&self) -> Delivery {
        self.delivery
    }
}

/// Waits until Tokio has no tasks left besides the test itself.
async fn assert_no_tasks_left() {
    let metrics = tokio::runtime::Handle::current().metrics();
    for _ in 0..1000 {
        if metrics.num_alive_tasks() == 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    panic!("{} tasks leaked", metrics.num_alive_tasks());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn many_producers_lose_nothing_and_keep_their_order() {
    const PRODUCERS: usize = 32;
    const EACH: usize = 500;
    let live = Arc::new(AtomicUsize::new(0));
    let rt = StreamRuntime::new();
    let source = live.clone();
    let (mut consumer, handle) =
        rt.stream::<Tracked>()
            .max_messages(3)
            .max_bytes(16)
            .spawn(move |tx| async move {
                let children: Vec<_> = (0..PRODUCERS)
                    .map(|p| {
                        let (tx, live) = (tx.clone(), source.clone());
                        tokio::spawn(async move {
                            for seq in 0..EACH {
                                tx.send(Tracked::new(&live, p, seq, Delivery::Block))
                                    .await?;
                            }
                            Ok::<_, stream_runtime::BoxError>(())
                        })
                    })
                    .collect();
                for c in children {
                    c.await??;
                }
                Ok(())
            });

    let mut next = [0usize; PRODUCERS];
    while let Some(e) = consumer.next().await {
        assert_eq!(e.seq, next[e.producer], "out of order");
        next[e.producer] += 1;
    }
    assert_eq!(next, [EACH; PRODUCERS]);
    let m = handle.metrics();
    assert!(m.peak_messages <= 3 && m.peak_bytes <= 16, "{m:?}");
    assert!(handle.terminated().await.reason.is_completed());
    assert_eq!(live.load(Ordering::SeqCst), 0);
}

/// Thousands of streams ended at random moments in every way there is.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rapid_create_and_abandon_leaks_neither_tasks_nor_events() {
    const STREAMS: usize = 3_000;
    let live = Arc::new(AtomicUsize::new(0));
    let finalized = Arc::new(AtomicUsize::new(0));
    let rt = StreamRuntime::builder()
        .max_messages(2)
        .grace(Duration::from_millis(5))
        .build();
    let mut handles = Vec::new();
    let mut readers = Vec::new();

    for i in 0..STREAMS {
        let (source, done) = (live.clone(), finalized.clone());
        let (mut consumer, handle) = rt
            .stream::<Tracked>()
            .finalizer(move |_t| async move {
                done.fetch_add(1, Ordering::SeqCst);
            })
            .spawn(move |tx| async move {
                for seq in 0..20 {
                    let delivery = match seq % 3 {
                        0 => Delivery::Block,
                        1 => Delivery::Coalesce((seq % 2) as u64),
                        _ => Delivery::FailFast,
                    };
                    match tx.send(Tracked::new(&source, i, seq, delivery)).await {
                        Err(e) if e.is_cancelled() => break,
                        _ => {}
                    }
                }
                match i % 11 {
                    0 => panic!("producer panic {i}"),
                    1 => Err("producer error".into()),
                    2 => {
                        // Ignores cancellation: needs the hard stop.
                        std::future::pending::<()>().await;
                        Ok(())
                    }
                    _ => Ok(()),
                }
            });
        handles.push(handle.clone());
        match i % 5 {
            0 => drop(consumer),
            1 => handle.cancel("stress"),
            2 => readers.push(tokio::spawn(async move {
                let _ = consumer.recv().await;
                tokio::task::yield_now().await;
                // Dropped here, part way through.
            })),
            _ => readers.push(tokio::spawn(async move {
                // `i % 11 == 2` never completes on its own.
                if i % 11 != 2 {
                    while let Next::Item(_) = consumer.recv().await {}
                }
            })),
        }
    }

    for r in readers {
        tokio::time::timeout(Duration::from_secs(20), r)
            .await
            .expect("a consumer never saw the end")
            .unwrap();
    }
    for h in &handles {
        let t = tokio::time::timeout(Duration::from_secs(20), h.terminated())
            .await
            .expect("a stream never terminated");
        assert!(!matches!(t.reason, Reason::RuntimeDropped));
    }
    assert_eq!(finalized.load(Ordering::SeqCst), STREAMS);
    drop(handles);
    assert_no_tasks_left().await;
    // Checked after the tasks have exited: the count can trail `terminated()`.
    assert_eq!(rt.active_streams(), 0);
    assert_eq!(live.load(Ordering::SeqCst), 0, "events leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn shutdown_with_many_blocked_senders() {
    let live = Arc::new(AtomicUsize::new(0));
    let rt = StreamRuntime::builder().max_messages(1).build();
    let mut keep = Vec::new();
    for _ in 0..200 {
        let source = live.clone();
        let (consumer, handle) = rt.stream::<Tracked>().spawn(move |tx| async move {
            for p in 0..5 {
                let (tx, live) = (tx.clone(), source.clone());
                tokio::spawn(async move {
                    while tx
                        .send(Tracked::new(&live, p, 0, Delivery::Block))
                        .await
                        .is_ok()
                    {}
                });
            }
            tx.cancelled().await;
            Ok(())
        });
        keep.push((consumer, handle));
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let report = rt.shutdown(Duration::from_secs(10)).await;
    assert!(!report.forced);
    for (_, handle) in &keep {
        assert_eq!(handle.terminated().await.reason.as_str(), "shutdown");
    }
    drop(keep);
    assert_no_tasks_left().await;
    assert_eq!(live.load(Ordering::SeqCst), 0, "events leaked");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn coalescing_under_load_always_delivers_the_latest_value_per_key() {
    const KEYS: usize = 4;
    const UPDATES: usize = 5_000;
    let live = Arc::new(AtomicUsize::new(0));
    let rt = StreamRuntime::new();
    let source = live.clone();
    let (mut consumer, handle) =
        rt.stream::<Tracked>()
            .max_messages(KEYS)
            .spawn(move |tx| async move {
                for seq in 0..UPDATES {
                    for key in 0..KEYS {
                        let delivery = Delivery::Coalesce(key as u64);
                        tx.send(Tracked::new(&source, key, seq, delivery)).await?;
                    }
                }
                Ok(())
            });
    let mut last = [None::<usize>; KEYS];
    let mut delivered = 0u64;
    while let Some(e) = consumer.next().await {
        assert!(
            last[e.producer].is_none_or(|prev| e.seq > prev),
            "went backwards"
        );
        last[e.producer] = Some(e.seq);
        delivered += 1;
    }
    assert_eq!(last, [Some(UPDATES - 1); KEYS]);
    let t = handle.terminated().await;
    assert_eq!(t.stats.coalesced + delivered, (UPDATES * KEYS) as u64);
    assert_eq!(live.load(Ordering::SeqCst), 0);
}
