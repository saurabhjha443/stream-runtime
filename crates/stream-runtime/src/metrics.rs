//! Stream state, metric snapshots and the observer hook.

use std::time::Duration;

use crate::termination::{StreamId, Termination};

/// The lifecycle state of a stream. Only the task that owns the producer
/// moves a managed stream forward; other parties can only request a move.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum State {
    /// The producer is running and sends are accepted.
    Running,
    /// A cancel arrived. Sends return `Cancelled`, the buffer has been
    /// discarded, and the producer has until the grace period that applies
    /// ends to exit.
    Cancelling,
    /// The producer has exited. The consumer drains what is left while child
    /// tasks are stopped.
    Closing,
    /// The finalizer is running.
    Finalizing,
    /// All work is done and the [`Termination`] is published.
    Terminated,
}

/// A point-in-time snapshot of one stream's buffer and counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamMetrics {
    /// The stream.
    pub id: StreamId,
    /// Its current state.
    pub state: State,
    /// Events in the buffer now.
    pub buffered_messages: usize,
    /// Bytes in the buffer now.
    pub buffered_bytes: usize,
    /// The most events ever buffered at once.
    pub peak_messages: usize,
    /// The most bytes ever buffered at once.
    pub peak_bytes: usize,
    /// Events handed to the consumer.
    pub delivered: u64,
    /// Events discarded on cancellation.
    pub undelivered: u64,
    /// Events replaced by a newer event with the same coalesce key.
    pub coalesced: u64,
    /// Sends refused with `Full` or `TooLarge`.
    pub rejected: u64,
    /// Total time producers spent waiting for buffer space.
    pub blocked_time: Duration,
}

/// Why a finalizer did not finish normally.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FinalizerFailure {
    /// The finalizer panicked.
    Panicked,
    /// The finalizer exceeded its timeout and was dropped.
    TimedOut,
}

/// Hooks for exporting stream metrics to your own system (Prometheus,
/// OpenTelemetry, logs).
///
/// Every method has an empty default. Callbacks run synchronously on runtime
/// tasks, never while a lock is held, so they must be cheap and must not
/// block or panic.
pub trait StreamObserver: Send + Sync + 'static {
    /// A managed stream was spawned.
    fn stream_started(&self, id: StreamId) {
        let _ = id;
    }

    /// A send waited for buffer space and then succeeded.
    fn send_blocked(&self, id: StreamId, waited: Duration) {
        let _ = (id, waited);
    }

    /// A send was refused with `Full` or `TooLarge`.
    fn event_rejected(&self, id: StreamId) {
        let _ = id;
    }

    /// An event replaced an undelivered event with the same coalesce key.
    fn event_coalesced(&self, id: StreamId) {
        let _ = id;
    }

    /// The finalizer panicked or timed out. The recorded reason is unchanged.
    fn finalizer_failed(&self, id: StreamId, failure: FinalizerFailure) {
        let _ = (id, failure);
    }

    /// The stream's [`Termination`] was published.
    fn stream_terminated(&self, termination: &Termination) {
        let _ = termination;
    }
}

/// An observer that does nothing. The default.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopObserver;

impl StreamObserver for NoopObserver {}
