//! Why and how a stream ended.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::error::CancelReason;

/// A process-unique stream identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId(u64);

impl StreamId {
    pub(crate) fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }

    /// The numeric value of the id.
    #[must_use]
    pub fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "stream-{}", self.0)
    }
}

/// The single recorded reason a stream ended. The first cause wins: a
/// producer error that follows a consumer drop is still
/// [`Reason::ConsumerDropped`].
///
/// `forced` is `true` when the grace period ran out (or shutdown hit its
/// deadline) and the producer future was dropped by the runtime.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Reason {
    /// The producer returned `Ok(())`.
    Completed,
    /// The producer returned an error.
    ProducerFailed(Arc<dyn std::error::Error + Send + Sync + 'static>),
    /// The producer panicked. Holds the panic message, or
    /// `"non-string panic payload"`.
    ProducerPanicked(String),
    /// Channel mode only: every `Sender` was dropped without `complete` or
    /// `fail`.
    ProducerDropped,
    /// The consumer was dropped (for example, the HTTP client disconnected).
    ConsumerDropped {
        /// The producer had to be dropped at the hard stop.
        forced: bool,
    },
    /// The stream was cancelled explicitly through a handle or the consumer.
    Cancelled {
        /// The reason given to `cancel`.
        reason: CancelReason,
        /// The producer had to be dropped at the hard stop.
        forced: bool,
    },
    /// The runtime was shut down.
    Shutdown {
        /// The producer had to be dropped at the hard stop.
        forced: bool,
    },
    /// The Tokio runtime was dropped while the stream task was still running.
    RuntimeDropped,
}

impl Reason {
    /// A stable snake_case label, suitable for metrics and wire protocols.
    #[must_use]
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::ProducerFailed(_) => "producer_failed",
            Self::ProducerPanicked(_) => "producer_panicked",
            Self::ProducerDropped => "producer_dropped",
            Self::ConsumerDropped { .. } => "consumer_dropped",
            Self::Cancelled { .. } => "cancelled",
            Self::Shutdown { .. } => "shutdown",
            Self::RuntimeDropped => "runtime_dropped",
        }
    }

    /// `true` only for [`Reason::Completed`].
    #[must_use]
    pub fn is_completed(&self) -> bool {
        matches!(self, Self::Completed)
    }

    /// `true` if the producer future was dropped at the hard stop, or the
    /// Tokio runtime went away.
    #[must_use]
    pub fn is_forced(&self) -> bool {
        match self {
            Self::ConsumerDropped { forced }
            | Self::Cancelled { forced, .. }
            | Self::Shutdown { forced } => *forced,
            Self::RuntimeDropped => true,
            _ => false,
        }
    }
}

impl fmt::Display for Reason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ProducerFailed(e) => write!(f, "producer_failed: {e}"),
            Self::ProducerPanicked(m) => write!(f, "producer_panicked: {m}"),
            Self::Cancelled { reason, .. } => write!(f, "cancelled: {reason}"),
            other => f.write_str(other.as_str()),
        }?;
        if self.is_forced() && !matches!(self, Self::RuntimeDropped) {
            f.write_str(" (forced)")?;
        }
        Ok(())
    }
}

/// Delivery counters for one stream.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamStats {
    /// Events handed to the consumer.
    pub delivered: u64,
    /// Events accepted into the buffer but discarded on cancellation.
    pub undelivered: u64,
    /// Events replaced in place by a newer event with the same coalesce key.
    pub coalesced: u64,
    /// Sends refused with `Full` or `TooLarge`.
    pub rejected: u64,
}

/// The final record of a stream: exactly one per stream.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Termination {
    /// The stream this record belongs to.
    pub id: StreamId,
    /// Why the stream ended.
    pub reason: Reason,
    /// Delivery counters at the time the record was taken.
    pub stats: StreamStats,
    /// Time from stream creation to the record.
    pub elapsed: Duration,
}

/// What [`Consumer::recv`](crate::Consumer::recv) yields.
#[derive(Debug)]
pub enum Next<T> {
    /// The next event.
    Item(T),
    /// The stream has ended and the buffer is empty.
    ///
    /// The reason describes what this reader got. If
    /// [`StreamHandle::cancel`](crate::StreamHandle::cancel) discarded unread
    /// events after the producer had already finished, it is
    /// [`Reason::Cancelled`] here, while
    /// [`StreamHandle::terminated`](crate::StreamHandle::terminated) and the
    /// finalizer still report how the producer ended.
    ///
    /// The reason is final. `forced` and the counters may still change until
    /// [`StreamHandle::terminated`](crate::StreamHandle::terminated) resolves.
    End(Termination),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_and_display() {
        assert_eq!(Reason::Completed.to_string(), "completed");
        let r = Reason::ConsumerDropped { forced: true };
        assert!(r.is_forced());
        assert_eq!(r.to_string(), "consumer_dropped (forced)");
        let r = Reason::Cancelled {
            reason: "user".into(),
            forced: false,
        };
        assert_eq!(r.to_string(), "cancelled: user");
        assert_eq!(r.as_str(), "cancelled");
    }

    #[test]
    fn ids_are_unique() {
        assert_ne!(StreamId::next(), StreamId::next());
    }
}
