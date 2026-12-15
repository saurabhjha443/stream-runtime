//! Buffer limits and per-stream configuration.

use std::time::Duration;

/// The memory bounds of one stream's buffer.
///
/// Both limits always apply. An event is admitted only if the buffer then
/// holds at most `max_messages` events and at most `max_bytes` bytes, as
/// measured by [`Event::size`](crate::Event::size).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    pub(crate) max_messages: usize,
    pub(crate) max_bytes: usize,
}

impl Limits {
    /// The default maximum number of buffered events.
    pub const DEFAULT_MAX_MESSAGES: usize = 256;
    /// The default maximum number of buffered bytes (1 MiB).
    pub const DEFAULT_MAX_BYTES: usize = 1024 * 1024;

    /// Creates limits with the given bounds.
    ///
    /// # Panics
    ///
    /// Panics if either bound is zero.
    #[must_use]
    pub fn new(max_messages: usize, max_bytes: usize) -> Self {
        assert!(max_messages > 0, "max_messages must be at least 1");
        assert!(max_bytes > 0, "max_bytes must be at least 1");
        Self {
            max_messages,
            max_bytes,
        }
    }

    /// The maximum number of buffered events.
    #[must_use]
    pub fn max_messages(&self) -> usize {
        self.max_messages
    }

    /// The maximum number of buffered bytes.
    #[must_use]
    pub fn max_bytes(&self) -> usize {
        self.max_bytes
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self::new(Self::DEFAULT_MAX_MESSAGES, Self::DEFAULT_MAX_BYTES)
    }
}

/// Settings for a managed stream. Built through
/// [`RuntimeBuilder`](crate::RuntimeBuilder) (defaults) and
/// [`StreamBuilder`](crate::StreamBuilder) (per stream).
#[derive(Debug, Clone, Copy)]
pub(crate) struct StreamConfig {
    pub(crate) limits: Limits,
    pub(crate) grace: Duration,
    pub(crate) disconnect_grace: Duration,
    pub(crate) finalizer_timeout: Duration,
}

impl StreamConfig {
    pub(crate) const DEFAULT_GRACE: Duration = Duration::from_secs(2);
    /// Nobody is listening after a disconnect, so do not wait by default.
    pub(crate) const DEFAULT_DISCONNECT_GRACE: Duration = Duration::ZERO;
    pub(crate) const DEFAULT_FINALIZER_TIMEOUT: Duration = Duration::from_secs(5);
}

impl Default for StreamConfig {
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            grace: Self::DEFAULT_GRACE,
            disconnect_grace: Self::DEFAULT_DISCONNECT_GRACE,
            finalizer_timeout: Self::DEFAULT_FINALIZER_TIMEOUT,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults() {
        let l = Limits::default();
        assert_eq!(l.max_messages(), 256);
        assert_eq!(l.max_bytes(), 1024 * 1024);
    }

    #[test]
    #[should_panic(expected = "max_messages")]
    fn zero_messages_panics() {
        let _ = Limits::new(0, 1);
    }

    #[test]
    #[should_panic(expected = "max_bytes")]
    fn zero_bytes_panics() {
        let _ = Limits::new(1, 0);
    }
}
