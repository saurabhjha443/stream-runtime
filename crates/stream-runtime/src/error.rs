//! Error types returned to producers.

use std::fmt;
use std::sync::Arc;

/// The error type a producer returns. Any `std::error::Error` that is
/// `Send + Sync + 'static` converts into it with `?`.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Why a send did not put the event in the buffer. The event is always handed
/// back; get it with [`SendError::into_inner`].
///
/// `Debug` and `Error` are implemented without requiring `T: Debug`.
#[non_exhaustive]
pub enum SendError<T> {
    /// The stream was cancelled: the consumer was dropped, the stream was
    /// cancelled through a handle, or the runtime is shutting down. The
    /// producer should stop.
    Cancelled(T),
    /// The producer side has already finished. This is what a stray
    /// [`Emitter`](crate::Emitter) clone that outlives the producer sees.
    Closed(T),
    /// A [`Delivery::FailFast`](crate::Delivery::FailFast) event (or a
    /// `try_send`) found no space.
    Full(T),
    /// The event's size exceeds `max_bytes`, so it could never fit.
    TooLarge(T),
}

impl<T> SendError<T> {
    /// Returns the event that could not be sent.
    pub fn into_inner(self) -> T {
        match self {
            Self::Cancelled(t) | Self::Closed(t) | Self::Full(t) | Self::TooLarge(t) => t,
        }
    }

    /// Returns `true` if the stream was cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Cancelled(_))
    }

    /// Returns `true` if the producer side was already closed.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        matches!(self, Self::Closed(_))
    }

    /// Returns `true` if the buffer was full.
    #[must_use]
    pub fn is_full(&self) -> bool {
        matches!(self, Self::Full(_))
    }

    /// Returns `true` if the event could never fit in the buffer.
    #[must_use]
    pub fn is_too_large(&self) -> bool {
        matches!(self, Self::TooLarge(_))
    }

    fn name(&self) -> &'static str {
        match self {
            Self::Cancelled(_) => "Cancelled",
            Self::Closed(_) => "Closed",
            Self::Full(_) => "Full",
            Self::TooLarge(_) => "TooLarge",
        }
    }
}

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple(self.name()).finish_non_exhaustive()
    }
}

impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Cancelled(_) => "stream was cancelled",
            Self::Closed(_) => "stream producer side is closed",
            Self::Full(_) => "stream buffer is full",
            Self::TooLarge(_) => "event is larger than the stream's max_bytes",
        })
    }
}

impl<T> std::error::Error for SendError<T> {}

/// A short, human-readable reason attached to an explicit cancellation.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct CancelReason(Arc<str>);

impl CancelReason {
    /// Creates a reason from any string.
    pub fn new(reason: impl Into<Arc<str>>) -> Self {
        Self(reason.into())
    }

    /// The reason text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for CancelReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.0, f)
    }
}

impl fmt::Display for CancelReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for CancelReason {
    fn from(s: &str) -> Self {
        Self::new(s)
    }
}

impl From<String> for CancelReason {
    fn from(s: String) -> Self {
        Self::new(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct NotDebug;

    #[test]
    fn send_error_does_not_need_debug_item() {
        let e = SendError::Full(NotDebug);
        assert_eq!(format!("{e:?}"), "Full(..)");
        assert_eq!(e.to_string(), "stream buffer is full");
        assert!(e.is_full());
        let _item: NotDebug = e.into_inner();
    }

    #[test]
    fn send_error_converts_into_box_error() {
        fn f() -> Result<(), BoxError> {
            Err(SendError::Cancelled(1u8))?;
            Ok(())
        }
        assert_eq!(f().unwrap_err().to_string(), "stream was cancelled");
    }
}
