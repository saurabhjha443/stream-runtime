//! [`StreamHandle`]: observe or cancel a stream without keeping it alive.

use std::fmt;
use std::sync::Arc;

use tokio::sync::watch;

use crate::error::CancelReason;
use crate::metrics::{State, StreamMetrics};
use crate::shared::Control;
use crate::termination::{StreamId, Termination};

/// A cloneable handle that observes or cancels one stream.
///
/// A handle never keeps a stream running: the stream ends when the producer
/// finishes or the consumer goes away, whether or not handles exist.
#[derive(Clone)]
pub struct StreamHandle {
    ctl: Arc<dyn Control>,
    rx: watch::Receiver<Option<Termination>>,
}

impl StreamHandle {
    pub(crate) fn new(ctl: Arc<dyn Control>, rx: watch::Receiver<Option<Termination>>) -> Self {
        Self { ctl, rx }
    }

    /// The stream's id.
    #[must_use]
    pub fn id(&self) -> StreamId {
        self.ctl.id()
    }

    /// The stream's current state.
    #[must_use]
    pub fn state(&self) -> State {
        self.ctl.state()
    }

    /// Cancels the stream. The buffer is discarded, the consumer sees the end
    /// at once, and the producer's sends return `Cancelled`. If the stream
    /// already has a recorded reason, that reason stands; if unread events are
    /// discarded, the consumer is still told the stream was cancelled (see
    /// [`Next::End`](crate::Next::End)).
    pub fn cancel(&self, reason: impl Into<CancelReason>) {
        self.ctl.cancel(reason.into());
    }

    /// A snapshot of the stream's buffer and counters.
    #[must_use]
    pub fn metrics(&self) -> StreamMetrics {
        self.ctl.metrics()
    }

    /// The published termination, if the stream has terminated.
    #[must_use]
    pub fn termination(&self) -> Option<Termination> {
        self.rx.borrow().clone()
    }

    /// `true` once the termination is published.
    #[must_use]
    pub fn is_terminated(&self) -> bool {
        self.rx.borrow().is_some()
    }

    /// Waits until the stream has terminated. For a managed stream this
    /// resolves only after the producer, its children and the finalizer have
    /// all finished, so "terminated" means all work is done.
    pub async fn terminated(&self) -> Termination {
        let mut rx = self.rx.clone();
        let result = rx.wait_for(Option::is_some).await.map(|t| t.clone());
        match result {
            Ok(Some(t)) => t,
            // The stream state was dropped without publishing, which only
            // happens if the stream task itself was lost. Report what we know.
            _ => self.ctl.termination(),
        }
    }
}

impl fmt::Debug for StreamHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamHandle")
            .field("id", &self.id())
            .field("state", &self.state())
            .finish()
    }
}
