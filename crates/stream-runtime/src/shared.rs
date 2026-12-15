//! The bounded buffer shared by the producer side, the consumer and handles.
//!
//! All mutable state lives behind one `std::sync::Mutex` that is held only for
//! O(1) queue work. It is never held across an `.await` and never while
//! calling user code (`Event::size`, `Event::delivery`, `Drop` of events,
//! observer callbacks), so a panic in user code cannot poison it.

use std::collections::{HashMap, VecDeque};
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::{Arc, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use tokio::sync::{Notify, watch};
use tokio_util::sync::CancellationToken;

use crate::config::Limits;
use crate::error::{CancelReason, SendError};
use crate::event::{Delivery, Event};
use crate::metrics::{State, StreamMetrics, StreamObserver};
use crate::sync::{Mutex, MutexGuard, point};
use crate::termination::{Reason, StreamId, StreamStats, Termination};

/// Whether the library owns the producer task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    /// The runtime's stream task publishes the termination after the finalizer.
    Managed,
    /// No task: the termination is published once a cause is recorded and the
    /// consumer has seen the end or gone away.
    Channel,
}

/// The first recorded cause of termination, before `forced` is folded in.
#[derive(Clone, Debug)]
pub(crate) enum Cause {
    Completed,
    Failed(Arc<dyn std::error::Error + Send + Sync + 'static>),
    Panicked(String),
    ProducerDropped,
    ConsumerDropped,
    Cancelled(CancelReason),
    Shutdown,
    RuntimeDropped,
}

impl Cause {
    fn into_reason(self, forced: bool) -> Reason {
        match self {
            Self::Completed => Reason::Completed,
            Self::Failed(e) => Reason::ProducerFailed(e),
            Self::Panicked(m) => Reason::ProducerPanicked(m),
            Self::ProducerDropped => Reason::ProducerDropped,
            Self::ConsumerDropped => Reason::ConsumerDropped { forced },
            Self::Cancelled(reason) => Reason::Cancelled { reason, forced },
            Self::Shutdown => Reason::Shutdown { forced },
            Self::RuntimeDropped => Reason::RuntimeDropped,
        }
    }
}

struct Entry<T> {
    seq: u64,
    key: Option<u64>,
    size: usize,
    item: T,
}

#[derive(Default)]
struct Counters {
    delivered: u64,
    undelivered: u64,
    coalesced: u64,
    rejected: u64,
    peak_messages: usize,
    peak_bytes: usize,
    blocked: Duration,
}

struct Inner<T> {
    queue: VecDeque<Entry<T>>,
    next_seq: u64,
    bytes: usize,
    /// Coalesce key -> sequence number of the queued event with that key.
    keys: HashMap<u64, u64>,
    /// Senders that are waiting for their turn or for space. While this is
    /// non-zero, `try_send` must not append, or it would overtake them.
    waiting: usize,
    /// The single consumer's waker.
    waker: Option<Waker>,
    state: State,
    cause: Option<Cause>,
    /// When the stream was first cancelled: the start of the grace period.
    cancelled_at: Option<tokio::time::Instant>,
    forced: bool,
    /// Set when an explicit cancel discarded events after the producer had
    /// already finished. The reader must not be told the stream was complete.
    truncated: Option<CancelReason>,
    /// The producer side is finished; sends return `Closed`.
    sends_closed: bool,
    /// The buffer was discarded on cancellation; the consumer sees the end.
    discarded: bool,
    consumer_gone: bool,
    consumer_ended: bool,
    stats: Counters,
}

enum Push<T> {
    Pushed(Option<Waker>),
    /// Holds the replaced event so it is dropped outside the lock.
    Coalesced(T),
    NoSpace(T),
    Rejected(SendError<T>),
}

pub(crate) struct Shared<T> {
    inner: Mutex<Inner<T>>,
    /// Signalled when space frees up or the stream closes.
    space: Notify,
    /// Fair (FIFO) queue of blocked senders. Only the holder waits on `space`,
    /// so a large event at the head is never overtaken by smaller ones.
    admission: tokio::sync::Mutex<()>,
    pub(crate) cancel: CancellationToken,
    limits: Limits,
    pub(crate) id: StreamId,
    term_tx: watch::Sender<Option<Termination>>,
    pub(crate) observer: Arc<dyn StreamObserver>,
    started: Instant,
    mode: Mode,
}

impl<T: Event> Shared<T> {
    pub(crate) fn new(
        id: StreamId,
        limits: Limits,
        cancel: CancellationToken,
        observer: Arc<dyn StreamObserver>,
        mode: Mode,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner {
                // Starts empty: an idle stream costs no buffer memory, and the
                // queue grows as events arrive.
                queue: VecDeque::new(),
                next_seq: 0,
                bytes: 0,
                keys: HashMap::new(),
                waiting: 0,
                waker: None,
                state: State::Running,
                cause: None,
                cancelled_at: None,
                forced: false,
                truncated: None,
                sends_closed: false,
                discarded: false,
                consumer_gone: false,
                consumer_ended: false,
                stats: Counters::default(),
            }),
            space: Notify::new(),
            admission: tokio::sync::Mutex::new(()),
            cancel,
            limits,
            id,
            term_tx: watch::Sender::new(None),
            observer,
            started: Instant::now(),
            mode,
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner<T>> {
        // No user code runs under the lock, so poisoning cannot leave the
        // state inconsistent; recover rather than propagate.
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Option<Termination>> {
        self.term_tx.subscribe()
    }

    // ----- producer side ---------------------------------------------------

    fn try_push_locked(
        &self,
        g: &mut Inner<T>,
        item: T,
        size: usize,
        key: Option<u64>,
        may_append: bool,
    ) -> Push<T> {
        if g.sends_closed {
            return Push::Rejected(SendError::Closed(item));
        }
        point();
        if g.consumer_gone || g.discarded || self.cancel.is_cancelled() {
            return Push::Rejected(SendError::Cancelled(item));
        }

        if let Some(k) = key {
            if let Some(&seq) = g.keys.get(&k) {
                let front = g.queue.front().map_or(seq, |e| e.seq);
                let pos = usize::try_from(seq - front).expect("queue position fits usize");
                let old_size = g.queue[pos].size;
                // `checked_add`: with a very large `max_bytes` the sum can
                // exceed `usize::MAX`, which must count as "does not fit".
                let new_bytes = (g.bytes - old_size).checked_add(size);
                if let Some(new_bytes) = new_bytes.filter(|n| *n <= self.limits.max_bytes) {
                    let entry = &mut g.queue[pos];
                    entry.size = size;
                    let old = std::mem::replace(&mut entry.item, item);
                    g.bytes = new_bytes;
                    g.stats.peak_bytes = g.stats.peak_bytes.max(new_bytes);
                    g.stats.coalesced += 1;
                    return Push::Coalesced(old);
                }
            }
        }

        if may_append
            && g.queue.len() < self.limits.max_messages
            // Subtracting cannot underflow (`bytes <= max_bytes` always),
            // whereas `bytes + size` could overflow.
            && size <= self.limits.max_bytes - g.bytes
        {
            let seq = g.next_seq;
            g.next_seq += 1;
            g.queue.push_back(Entry {
                seq,
                key,
                size,
                item,
            });
            if let Some(k) = key {
                g.keys.insert(k, seq);
            }
            g.bytes += size;
            g.stats.peak_bytes = g.stats.peak_bytes.max(g.bytes);
            g.stats.peak_messages = g.stats.peak_messages.max(g.queue.len());
            return Push::Pushed(g.waker.take());
        }
        Push::NoSpace(item)
    }

    fn rejection(&self, item: T) -> SendError<T> {
        if self.lock().sends_closed {
            SendError::Closed(item)
        } else {
            SendError::Cancelled(item)
        }
    }

    fn reject_too_large(&self, item: T) -> SendError<T> {
        self.lock().stats.rejected += 1;
        self.observer.event_rejected(self.id);
        SendError::TooLarge(item)
    }

    /// Sends according to the event's [`Delivery`] policy.
    pub(crate) async fn send(&self, item: T) -> Result<(), SendError<T>> {
        let size = item.size();
        let delivery = item.delivery();
        if size > self.limits.max_bytes {
            return Err(self.reject_too_large(item));
        }
        match delivery {
            Delivery::FailFast => self.try_send_sized(item, size, None),
            Delivery::Coalesce(key) => self.send_blocking(item, size, Some(key)).await,
            Delivery::Block => self.send_blocking(item, size, None).await,
        }
    }

    /// Never waits. Coalesces in place when possible, otherwise appends only
    /// if there is space and no blocked sender is ahead.
    pub(crate) fn try_send(&self, item: T) -> Result<(), SendError<T>> {
        let size = item.size();
        let key = match item.delivery() {
            Delivery::Coalesce(k) => Some(k),
            _ => None,
        };
        if size > self.limits.max_bytes {
            return Err(self.reject_too_large(item));
        }
        self.try_send_sized(item, size, key)
    }

    fn try_send_sized(&self, item: T, size: usize, key: Option<u64>) -> Result<(), SendError<T>> {
        let outcome = {
            let mut g = self.lock();
            // Appending while another sender is waiting would overtake it.
            let may_append = g.waiting == 0;
            let o = self.try_push_locked(&mut g, item, size, key, may_append);
            if matches!(o, Push::NoSpace(_)) {
                g.stats.rejected += 1;
            }
            o
        };
        match outcome {
            Push::Pushed(waker) => {
                wake(waker);
                Ok(())
            }
            Push::Coalesced(old) => {
                drop(old);
                self.observer.event_coalesced(self.id);
                Ok(())
            }
            Push::NoSpace(item) => {
                self.observer.event_rejected(self.id);
                Err(SendError::Full(item))
            }
            Push::Rejected(e) => Err(e),
        }
    }

    async fn send_blocking(
        &self,
        mut item: T,
        size: usize,
        key: Option<u64>,
    ) -> Result<(), SendError<T>> {
        // Fast path: if no sender is waiting there is nobody to be fair to,
        // so try the push first and skip the admission lock and the waiter.
        {
            let mut g = self.lock();
            if g.waiting == 0 {
                match self.try_push_locked(&mut g, item, size, key, true) {
                    Push::Pushed(waker) => {
                        drop(g);
                        wake(waker);
                        return Ok(());
                    }
                    Push::Coalesced(old) => {
                        drop(g);
                        drop(old);
                        self.observer.event_coalesced(self.id);
                        return Ok(());
                    }
                    Push::Rejected(e) => return Err(e),
                    Push::NoSpace(back) => item = back,
                }
            }
        }

        // Slow path. Waiting senders line up here; a Tokio mutex hands out
        // turns in arrival order. The turn is held (as `_turn`) until this
        // function returns. `select!` gives up the wait if the stream is
        // cancelled. `queued` is declared before `_turn`, so it is dropped
        // after the turn is given up.
        point();
        let mut queued = Queued {
            shared: self,
            counted: false,
        };
        let _turn = match self.admission.try_lock() {
            Ok(turn) => turn,
            Err(_) => {
                queued.count();
                tokio::select! {
                    biased;
                    () = self.cancel.cancelled() => return Err(self.rejection(item)),
                    turn = self.admission.lock() => turn,
                }
            }
        };

        let mut waiting_since: Option<Instant> = None;
        loop {
            // Register interest before checking, so a pop between the check
            // and the await is not missed.
            point();
            let mut notified = pin!(self.space.notified());
            notified.as_mut().enable();

            let outcome = {
                let mut g = self.lock();
                let o = self.try_push_locked(&mut g, item, size, key, true);
                if let (Push::Pushed(_) | Push::Coalesced(_), Some(since)) = (&o, waiting_since) {
                    g.stats.blocked += since.elapsed();
                }
                if matches!(o, Push::NoSpace(_)) {
                    // Counted in the same critical section as the failed push.
                    // A receiver only rings the bell when someone is counted,
                    // so counting later could miss the wake-up for good.
                    queued.count_locked(&mut g);
                }
                o
            };

            match outcome {
                Push::Pushed(waker) => {
                    wake(waker);
                    self.report_blocked(waiting_since);
                    return Ok(());
                }
                Push::Coalesced(old) => {
                    drop(old);
                    self.observer.event_coalesced(self.id);
                    self.report_blocked(waiting_since);
                    return Ok(());
                }
                Push::Rejected(e) => return Err(e),
                Push::NoSpace(back) => item = back,
            }

            point();
            waiting_since.get_or_insert_with(Instant::now);
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return Err(self.rejection(item)),
                () = notified.as_mut() => {}
            }
        }
    }

    fn report_blocked(&self, since: Option<Instant>) {
        if let Some(since) = since {
            self.observer.send_blocked(self.id, since.elapsed());
        }
    }

    // ----- consumer side ---------------------------------------------------

    pub(crate) fn poll_recv(&self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let mut g = self.lock();
        if let Some(entry) = g.queue.pop_front() {
            g.bytes -= entry.size;
            if let Some(k) = entry.key {
                if g.keys.get(&k) == Some(&entry.seq) {
                    g.keys.remove(&k);
                }
            }
            g.stats.delivered += 1;
            // Ring the bell only if a sender is counted as waiting. Senders
            // count themselves under this lock in the same step in which they
            // find the buffer full, so none can be missed.
            let senders_waiting = g.waiting > 0;
            drop(g);
            if senders_waiting {
                point();
                self.space.notify_one();
            }
            return Poll::Ready(Some(entry.item));
        }
        if g.sends_closed || g.discarded {
            let first = !g.consumer_ended;
            g.consumer_ended = true;
            drop(g);
            if first {
                self.maybe_publish_channel();
            }
            return Poll::Ready(None);
        }
        match &g.waker {
            Some(w) if w.will_wake(cx.waker()) => {}
            _ => g.waker = Some(cx.waker().clone()),
        }
        Poll::Pending
    }

    pub(crate) fn consumer_ended(&self) -> bool {
        self.lock().consumer_ended
    }

    pub(crate) fn consumer_dropped(&self) {
        self.lock().consumer_gone = true;
        self.cancel_with(Cause::ConsumerDropped);
    }

    // ----- lifecycle -------------------------------------------------------

    /// Records `cause` if none is recorded yet, discards the buffer and
    /// cancels the stream token.
    pub(crate) fn cancel_with(&self, cause: Cause) {
        let (waker, discarded) = {
            let mut g = self.lock();
            // The producer's ending is already recorded and stays. But if this
            // cancel throws away events the reader had not seen, note it for
            // the reader.
            if let Cause::Cancelled(reason) = &cause {
                if g.sends_closed && !g.discarded && !g.queue.is_empty() {
                    g.truncated = Some(reason.clone());
                }
            }
            if g.cause.is_none() {
                g.cause = Some(cause);
            }
            g.cancelled_at.get_or_insert_with(tokio::time::Instant::now);
            g.discarded = true;
            g.stats.undelivered += g.queue.len() as u64;
            g.bytes = 0;
            g.keys.clear();
            if g.state == State::Running {
                g.state = State::Cancelling;
            }
            (g.waker.take(), std::mem::take(&mut g.queue))
        };
        point();
        self.cancel.cancel();
        point();
        self.space.notify_waiters();
        // Free memory now, at disconnect, not at the end of the grace period.
        // An event's destructor is user code: if it panics, the stream must
        // still be woken and terminated.
        if std::panic::catch_unwind(AssertUnwindSafe(move || drop(discarded))).is_err() {
            tracing::warn!(stream = %self.id, "destructor of a discarded event panicked");
        }
        wake(waker);
        self.maybe_publish_channel();
    }

    /// The producer side is finished. Records `cause` if none is recorded.
    pub(crate) fn close_sends(&self, cause: Option<Cause>, forced: bool) {
        let waker = {
            let mut g = self.lock();
            if g.cause.is_none() {
                g.cause = Some(cause.unwrap_or(Cause::RuntimeDropped));
            }
            g.forced |= forced;
            g.sends_closed = true;
            if matches!(g.state, State::Running | State::Cancelling) {
                g.state = State::Closing;
            }
            g.waker.take()
        };
        point();
        self.space.notify_waiters();
        point();
        self.space.notify_one();
        wake(waker);
        self.maybe_publish_channel();
    }

    pub(crate) fn cancelled_at(&self) -> Option<tokio::time::Instant> {
        self.lock().cancelled_at
    }

    /// The grace period that applies, given why the stream is stopping.
    pub(crate) fn grace_for_cause(&self, grace: Duration, disconnect: Duration) -> Duration {
        match self.lock().cause {
            Some(Cause::ConsumerDropped) => disconnect,
            _ => grace,
        }
    }

    pub(crate) fn set_state(&self, state: State) {
        self.lock().state = state;
    }

    pub(crate) fn state(&self) -> State {
        self.lock().state
    }

    /// The stream's record: how it ended, decided by the first cause.
    pub(crate) fn termination(&self) -> Termination {
        self.snapshot(&self.lock())
    }

    /// What the consumer is told. It differs from the record only when an
    /// explicit cancel cut off events after the producer had finished.
    pub(crate) fn reader_termination(&self) -> Termination {
        let g = self.lock();
        let mut t = self.snapshot(&g);
        if let Some(reason) = &g.truncated {
            t.reason = Reason::Cancelled {
                reason: reason.clone(),
                forced: false,
            };
        }
        t
    }

    fn snapshot(&self, g: &Inner<T>) -> Termination {
        Termination {
            id: self.id,
            reason: g
                .cause
                .clone()
                .unwrap_or(Cause::RuntimeDropped)
                .into_reason(g.forced),
            stats: StreamStats {
                delivered: g.stats.delivered,
                undelivered: g.stats.undelivered,
                coalesced: g.stats.coalesced,
                rejected: g.stats.rejected,
            },
            elapsed: self.started.elapsed(),
        }
    }

    /// Publishes the termination once. Returns `true` if this call published.
    pub(crate) fn publish(&self, termination: Termination) -> bool {
        self.set_state(State::Terminated);
        let mut t = Some(termination);
        let published = self.term_tx.send_if_modified(|slot| {
            if slot.is_none() {
                *slot = t.take();
                true
            } else {
                false
            }
        });
        if published {
            let current = self.term_tx.borrow().clone();
            if let Some(t) = current {
                tracing::debug!(stream = %t.id, reason = %t.reason, delivered = t.stats.delivered,
                    undelivered = t.stats.undelivered, "stream terminated");
                self.observer.stream_terminated(&t);
            }
        }
        published
    }

    fn maybe_publish_channel(&self) {
        if self.mode != Mode::Channel {
            return;
        }
        let ready = {
            let g = self.lock();
            g.cause.is_some() && (g.consumer_gone || g.consumer_ended)
        };
        if ready {
            let t = self.termination();
            self.publish(t);
        }
    }

    pub(crate) fn metrics(&self) -> StreamMetrics {
        let g = self.lock();
        StreamMetrics {
            id: self.id,
            state: g.state,
            buffered_messages: g.queue.len(),
            buffered_bytes: g.bytes,
            peak_messages: g.stats.peak_messages,
            peak_bytes: g.stats.peak_bytes,
            delivered: g.stats.delivered,
            undelivered: g.stats.undelivered,
            coalesced: g.stats.coalesced,
            rejected: g.stats.rejected,
            blocked_time: g.stats.blocked,
        }
    }
}

/// Counts one sender in `Inner::waiting` until dropped. Using `Drop` means the
/// count is also released if the caller abandons the `send` future.
struct Queued<'a, T: Event> {
    shared: &'a Shared<T>,
    counted: bool,
}

impl<T: Event> Queued<'_, T> {
    fn count(&mut self) {
        if !self.counted {
            self.counted = true;
            self.shared.lock().waiting += 1;
        }
    }

    /// Like `count`, for a caller that already holds the lock.
    fn count_locked(&mut self, g: &mut Inner<T>) {
        if !self.counted {
            self.counted = true;
            g.waiting += 1;
        }
    }
}

impl<T: Event> Drop for Queued<'_, T> {
    fn drop(&mut self) {
        if self.counted {
            self.shared.lock().waiting -= 1;
        }
    }
}

fn wake(waker: Option<Waker>) {
    if let Some(w) = waker {
        w.wake();
    }
}

/// Type-erased control surface used by [`StreamHandle`](crate::StreamHandle).
pub(crate) trait Control: Send + Sync {
    fn id(&self) -> StreamId;
    fn state(&self) -> State;
    fn cancel(&self, reason: CancelReason);
    fn metrics(&self) -> StreamMetrics;
    fn termination(&self) -> Termination;
}

impl<T: Event> Control for Shared<T> {
    fn id(&self) -> StreamId {
        self.id
    }
    fn state(&self) -> State {
        Shared::state(self)
    }
    fn cancel(&self, reason: CancelReason) {
        self.cancel_with(Cause::Cancelled(reason));
    }
    fn metrics(&self) -> StreamMetrics {
        Shared::metrics(self)
    }
    fn termination(&self) -> Termination {
        Shared::termination(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::NoopObserver;
    use std::task::Waker;

    #[derive(Debug, PartialEq)]
    struct Ev(&'static str, usize, Delivery);
    impl Event for Ev {
        fn size(&self) -> usize {
            self.1
        }
        fn delivery(&self) -> Delivery {
            self.2
        }
    }

    fn shared(max_messages: usize, max_bytes: usize) -> Arc<Shared<Ev>> {
        Shared::new(
            StreamId::next(),
            Limits::new(max_messages, max_bytes),
            CancellationToken::new(),
            Arc::new(NoopObserver),
            Mode::Channel,
        )
    }

    fn pop(s: &Shared<Ev>) -> Poll<Option<Ev>> {
        s.poll_recv(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn coalesce_replaces_in_place_and_keeps_position() {
        let s = shared(8, 1000);
        s.try_send(Ev("a", 1, Delivery::Block)).unwrap();
        s.try_send(Ev("p1", 1, Delivery::Coalesce(7))).unwrap();
        s.try_send(Ev("b", 1, Delivery::Block)).unwrap();
        s.try_send(Ev("p2", 1, Delivery::Coalesce(7))).unwrap();
        assert_eq!(s.metrics().buffered_messages, 3);
        assert_eq!(s.metrics().coalesced, 1);
        let order: Vec<_> = (0..3)
            .map(|_| match pop(&s) {
                Poll::Ready(Some(e)) => e.0,
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(order, ["a", "p2", "b"]);
        // Key index is cleared once delivered: next one appends.
        s.try_send(Ev("p3", 1, Delivery::Coalesce(7))).unwrap();
        assert_eq!(s.metrics().coalesced, 1);
    }

    #[test]
    fn byte_and_message_limits_apply() {
        let s = shared(2, 10);
        s.try_send(Ev("a", 6, Delivery::Block)).unwrap();
        assert!(
            s.try_send(Ev("b", 5, Delivery::Block))
                .unwrap_err()
                .is_full()
        );
        s.try_send(Ev("c", 4, Delivery::Block)).unwrap();
        assert!(
            s.try_send(Ev("d", 0, Delivery::Block))
                .unwrap_err()
                .is_full()
        );
        assert!(
            s.try_send(Ev("e", 11, Delivery::Block))
                .unwrap_err()
                .is_too_large()
        );
        let m = s.metrics();
        assert_eq!(
            (m.buffered_messages, m.buffered_bytes, m.rejected),
            (2, 10, 3)
        );
    }

    #[test]
    fn coalesce_that_grows_must_fit() {
        let s = shared(4, 10);
        s.try_send(Ev("p1", 2, Delivery::Coalesce(1))).unwrap();
        s.try_send(Ev("x", 7, Delivery::Block)).unwrap();
        assert!(
            s.try_send(Ev("p2", 4, Delivery::Coalesce(1)))
                .unwrap_err()
                .is_full()
        );
        s.try_send(Ev("p3", 3, Delivery::Coalesce(1))).unwrap();
        assert_eq!(s.metrics().buffered_bytes, 10);
    }

    #[test]
    fn cancel_discards_and_counts_undelivered() {
        let s = shared(4, 100);
        s.try_send(Ev("a", 1, Delivery::Block)).unwrap();
        s.try_send(Ev("b", 1, Delivery::Block)).unwrap();
        s.cancel_with(Cause::Cancelled("stop".into()));
        assert!(matches!(pop(&s), Poll::Ready(None)));
        assert!(
            s.try_send(Ev("c", 1, Delivery::Block))
                .unwrap_err()
                .is_cancelled()
        );
        let t = s.termination();
        assert_eq!(t.stats.undelivered, 2);
        assert!(matches!(t.reason, Reason::Cancelled { .. }));
    }

    #[test]
    fn first_cause_wins() {
        let s = shared(4, 100);
        s.consumer_dropped();
        s.close_sends(Some(Cause::Completed), false);
        assert!(matches!(
            s.termination().reason,
            Reason::ConsumerDropped { forced: false }
        ));
    }

    #[test]
    fn closed_after_producer_finishes() {
        let s = shared(4, 100);
        s.close_sends(Some(Cause::Completed), false);
        assert!(
            s.try_send(Ev("late", 1, Delivery::Block))
                .unwrap_err()
                .is_closed()
        );
    }
}
