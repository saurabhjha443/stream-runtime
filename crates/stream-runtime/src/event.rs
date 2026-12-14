//! The [`Event`] trait and per-event [`Delivery`] policies.

use std::sync::Arc;

/// An item that can travel through a stream.
///
/// The runtime asks each event how many bytes it accounts for and how it may
/// be treated when the buffer is full. Putting this on the type, not on each
/// `send` call, keeps producer code short and makes policy reviewable in one
/// place.
///
/// Both methods are called on the sender's task, before the buffer lock is
/// taken, so a panic in them is reported as a producer panic and can never
/// poison the buffer.
///
/// ```
/// use stream_runtime::{Delivery, Event};
///
/// enum AiEvent {
///     Token(String),
///     Progress { step: u32, of: u32 },
///     Heartbeat,
/// }
///
/// impl Event for AiEvent {
///     fn size(&self) -> usize {
///         match self {
///             AiEvent::Token(t) => t.len(),
///             _ => 16,
///         }
///     }
///
///     fn delivery(&self) -> Delivery {
///         match self {
///             AiEvent::Token(_) => Delivery::Block,
///             AiEvent::Progress { .. } => Delivery::Coalesce(1),
///             AiEvent::Heartbeat => Delivery::FailFast,
///         }
///     }
/// }
/// ```
pub trait Event: Send + 'static {
    /// The number of bytes this event counts against the stream's
    /// `max_bytes` budget.
    ///
    /// The byte limit is only as accurate as this number. It does not have to
    /// be exact, but it should be stable for the lifetime of the value.
    fn size(&self) -> usize;

    /// What happens to this event when the buffer is full.
    ///
    /// Defaults to [`Delivery::Block`].
    fn delivery(&self) -> Delivery {
        Delivery::Block
    }
}

/// How an event is treated when the stream's buffer is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Delivery {
    /// Wait for space. The event is never dropped silently. This is the
    /// default and the right choice for tokens and tool results.
    Block,
    /// Return [`SendError::Full`](crate::SendError::Full) at once and hand the
    /// event back; the producer decides what to do with it.
    FailFast,
    /// Replace the undelivered event that has the same key, keeping its queue
    /// position. If no event with this key is queued, behave like
    /// [`Delivery::Block`]. Use it for progress updates where only the latest
    /// value matters.
    Coalesce(u64),
}

impl Event for String {
    fn size(&self) -> usize {
        self.len()
    }
}

impl Event for Vec<u8> {
    fn size(&self) -> usize {
        self.len()
    }
}

impl Event for Box<str> {
    fn size(&self) -> usize {
        self.len()
    }
}

impl Event for Arc<str> {
    fn size(&self) -> usize {
        self.len()
    }
}

impl Event for &'static str {
    fn size(&self) -> usize {
        self.len()
    }
}
