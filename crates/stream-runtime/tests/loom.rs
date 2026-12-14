//! Model checks of the shared buffer: loom runs each scenario in every order
//! the threads can interleave, and fails on a panic or a deadlock (which is
//! what a lost wake-up looks like).
//!
//! ```sh
//! RUSTFLAGS="--cfg stream_runtime_loom" cargo test -p stream-runtime --test loom --release
//! ```
//!
//! The scenarios use `channel()`, which shares its buffer with managed
//! streams. The per-stream task is not modelled: it needs a Tokio runtime.

#![cfg(stream_runtime_loom)]

use loom::future::block_on;
use loom::thread;
use stream_runtime::{Consumer, Event, Limits, Next, Reason, SendError, channel};

#[derive(Debug)]
struct Item(u32);
impl Event for Item {
    fn size(&self) -> usize {
        1
    }
}

/// Explores every schedule with at most three forced thread switches, which
/// finds the great majority of ordering bugs in reasonable time.
fn model(f: impl Fn() + Send + Sync + 'static) {
    let mut builder = loom::model::Builder::new();
    builder.preemption_bound = Some(3);
    builder.check(f);
}

fn drain(rx: &mut Consumer<Item>) -> (Vec<u32>, Reason) {
    let mut got = Vec::new();
    loop {
        match block_on(rx.recv()) {
            Next::Item(Item(v)) => got.push(v),
            Next::End(t) => return (got, t.reason),
        }
    }
}

#[test]
fn two_blocked_senders_both_get_through() {
    model(|| {
        let (tx, mut rx, _handle) = channel::<Item>(Limits::new(1, 16));
        let other = tx.clone();
        let a = thread::spawn(move || block_on(tx.send(Item(1))).unwrap());
        let b = thread::spawn(move || block_on(other.send(Item(2))).unwrap());
        let (mut got, reason) = drain(&mut rx);
        a.join().unwrap();
        b.join().unwrap();
        got.sort_unstable();
        assert_eq!(got, [1, 2]);
        assert!(matches!(reason, Reason::ProducerDropped));
    });
}

#[test]
fn one_sender_keeps_its_order_through_a_full_buffer() {
    model(|| {
        let (tx, mut rx, _handle) = channel::<Item>(Limits::new(1, 16));
        let a = thread::spawn(move || {
            for v in 1..=3 {
                block_on(tx.send(Item(v))).unwrap();
            }
            tx.complete();
        });
        let (got, reason) = drain(&mut rx);
        a.join().unwrap();
        assert_eq!(got, [1, 2, 3]);
        assert!(reason.is_completed());
    });
}

#[test]
fn dropping_the_consumer_releases_a_blocked_sender() {
    model(|| {
        let (tx, rx, handle) = channel::<Item>(Limits::new(1, 16));
        tx.try_send(Item(0)).unwrap();
        let a = thread::spawn(move || match block_on(tx.send(Item(1))) {
            Ok(()) => panic!("there was never room"),
            Err(e) => assert!(e.is_cancelled()),
        });
        drop(rx);
        a.join().unwrap();
        assert!(handle.is_terminated());
        assert_eq!(handle.metrics().undelivered, 1);
    });
}

#[test]
fn cancel_accounts_for_every_accepted_event() {
    model(|| {
        let (tx, mut rx, handle) = channel::<Item>(Limits::new(1, 16));
        let sender = thread::spawn(move || {
            let mut accepted = 0u64;
            for v in 1..=2 {
                match block_on(tx.send(Item(v))) {
                    Ok(()) => accepted += 1,
                    Err(SendError::Cancelled(_)) => {}
                    Err(e) => panic!("{e:?}"),
                }
            }
            accepted
        });
        let canceller = {
            let handle = handle.clone();
            thread::spawn(move || handle.cancel("stop"))
        };
        let (got, _) = drain(&mut rx);
        canceller.join().unwrap();
        let accepted = sender.join().unwrap();
        let m = handle.metrics();
        assert_eq!(got.len() as u64 + m.undelivered, accepted);
        assert_eq!(m.buffered_messages, 0);
        assert!(handle.is_terminated());
    });
}

#[test]
fn completing_while_a_clone_sends_loses_nothing() {
    model(|| {
        let (tx, mut rx, _handle) = channel::<Item>(Limits::new(1, 16));
        let clone = tx.clone();
        let a = thread::spawn(move || match block_on(clone.send(Item(1))) {
            Ok(()) => true,
            Err(e) => {
                assert!(e.is_closed(), "{e:?}");
                false
            }
        });
        let b = thread::spawn(move || tx.complete());
        let (got, reason) = drain(&mut rx);
        let accepted = a.join().unwrap();
        b.join().unwrap();
        // The end may be seen only after every accepted event.
        assert_eq!(got.len(), usize::from(accepted));
        assert!(reason.is_completed());
    });
}

#[test]
fn completing_releases_a_blocked_sender() {
    model(|| {
        let (tx, mut rx, _handle) = channel::<Item>(Limits::new(1, 16));
        let clone = tx.clone();
        tx.try_send(Item(0)).unwrap();
        // Nothing is received until the clone's send has returned, so only
        // `complete` can release it.
        let a = thread::spawn(move || match block_on(clone.send(Item(1))) {
            Ok(()) => panic!("there was never room"),
            Err(e) => assert!(e.is_closed(), "{e:?}"),
        });
        tx.complete();
        a.join().unwrap();
        let (got, reason) = drain(&mut rx);
        assert_eq!(got, [0]);
        assert!(reason.is_completed());
    });
}

#[test]
fn try_send_never_overtakes_a_waiting_sender() {
    model(|| {
        let (tx, mut rx, handle) = channel::<Item>(Limits::new(1, 16));
        tx.try_send(Item(0)).unwrap();
        let waiting = tx.clone();
        let a = thread::spawn(move || block_on(waiting.send(Item(1))).unwrap());
        let b = thread::spawn(move || tx.try_send(Item(2)).is_ok());
        let (got, _) = drain(&mut rx);
        a.join().unwrap();
        b.join().unwrap();
        assert_eq!(got[0], 0);
        assert!(got.contains(&1));
        assert!(handle.metrics().peak_messages <= 1);
    });
}
