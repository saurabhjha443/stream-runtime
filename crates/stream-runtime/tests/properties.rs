//! Random operation sequences checked against a simple model of the buffer.

use std::collections::VecDeque;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use futures_util::Stream;
use proptest::prelude::*;
use stream_runtime::{Delivery, Event, Limits, Reason, SendError, channel};

#[derive(Debug, Clone, PartialEq, Eq)]
struct Item {
    id: u32,
    size: usize,
    key: Option<u64>,
}

impl Event for Item {
    fn size(&self) -> usize {
        self.size
    }
    fn delivery(&self) -> Delivery {
        self.key.map_or(Delivery::Block, Delivery::Coalesce)
    }
}

#[derive(Debug, Clone)]
enum Op {
    Send { size: usize, key: Option<u64> },
    Receive,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        3 => (0usize..14, proptest::option::of(0u64..3))
            .prop_map(|(size, key)| Op::Send { size, key }),
        2 => Just(Op::Receive),
    ]
}

/// What the buffer should do, written as plainly as possible.
struct Model {
    queue: VecDeque<Item>,
    max_messages: usize,
    max_bytes: usize,
}

impl Model {
    fn bytes(&self) -> usize {
        self.queue.iter().map(|i| i.size).sum()
    }

    fn send(&mut self, item: Item) -> &'static str {
        if item.size > self.max_bytes {
            return "too_large";
        }
        if let Some(pos) = self
            .queue
            .iter()
            .position(|i| item.key.is_some() && i.key == item.key)
        {
            if self.bytes() - self.queue[pos].size + item.size <= self.max_bytes {
                self.queue[pos] = item;
                return "ok";
            }
            // It does not fit in place, so it cannot be appended either.
            return "full";
        }
        if self.queue.len() < self.max_messages && self.bytes() + item.size <= self.max_bytes {
            self.queue.push_back(item);
            return "ok";
        }
        "full"
    }
}

fn label(r: Result<(), SendError<Item>>) -> &'static str {
    match r {
        Ok(()) => "ok",
        Err(e) if e.is_full() => "full",
        Err(e) if e.is_too_large() => "too_large",
        Err(_) => "other",
    }
}

proptest! {
    #[test]
    fn buffer_matches_the_model(
        max_messages in 1usize..6,
        max_bytes in 1usize..24,
        ops in proptest::collection::vec(op(), 0..200),
        cancel_at_end in any::<bool>(),
    ) {
        let (tx, mut rx, handle) = channel::<Item>(Limits::new(max_messages, max_bytes));
        let mut model = Model { queue: VecDeque::new(), max_messages, max_bytes };
        let mut cx = Context::from_waker(Waker::noop());
        let mut next_id = 0;

        for op in ops {
            match op {
                Op::Send { size, key } => {
                    let item = Item { id: next_id, size, key };
                    next_id += 1;
                    prop_assert_eq!(label(tx.try_send(item.clone())), model.send(item));
                }
                Op::Receive => {
                    let got = pin!(&mut rx).poll_next(&mut cx);
                    match model.queue.pop_front() {
                        Some(expected) => prop_assert_eq!(got, Poll::Ready(Some(expected))),
                        None => prop_assert_eq!(got, Poll::Pending),
                    }
                }
            }
            let m = handle.metrics();
            prop_assert_eq!(m.buffered_messages, model.queue.len());
            prop_assert_eq!(m.buffered_bytes, model.bytes());
            prop_assert!(m.peak_messages <= max_messages && m.peak_bytes <= max_bytes);
        }

        let left = model.queue.len() as u64;
        if cancel_at_end {
            handle.cancel("done");
            prop_assert_eq!(pin!(&mut rx).poll_next(&mut cx), Poll::Ready(None));
            prop_assert_eq!(handle.metrics().undelivered, left);
        } else {
            tx.complete();
            for expected in model.queue {
                prop_assert_eq!(
                    pin!(&mut rx).poll_next(&mut cx),
                    Poll::Ready(Some(expected))
                );
            }
            prop_assert_eq!(pin!(&mut rx).poll_next(&mut cx), Poll::Ready(None));
            let reason = handle.termination().map(|t| t.reason);
            prop_assert!(matches!(reason, Some(Reason::Completed)));
        }
    }
}
