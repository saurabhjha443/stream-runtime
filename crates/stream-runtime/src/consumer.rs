//! [`Consumer`]: the read side of a stream.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use futures_core::{FusedStream, Stream};

use crate::error::CancelReason;
use crate::event::Event;
use crate::handle::StreamHandle;
use crate::shared::{Cause, Shared};
use crate::termination::{Next, StreamId, Termination};

/// The read side of a stream. There is exactly one per stream.
///
/// `Consumer` implements [`futures_core::Stream`]. Use
/// [`recv`](Consumer::recv) instead when you also want to know why the stream
/// ended.
///
/// **Dropping the consumer cancels the stream.** The stream's cancellation
/// token is cancelled inside `Drop`, buffered events are freed at once, and a
/// pending `send` on the producer side wakes with `Cancelled`. The recorded
/// reason is [`Reason::ConsumerDropped`](crate::Reason::ConsumerDropped)
/// unless the stream had already ended for another reason.
pub struct Consumer<T: Event> {
    shared: Arc<Shared<T>>,
}

impl<T: Event> Consumer<T> {
    pub(crate) fn new(shared: Arc<Shared<T>>) -> Self {
        Self { shared }
    }

    /// The stream's id.
    #[must_use]
    pub fn id(&self) -> StreamId {
        self.shared.id
    }

    /// A handle to observe or cancel this stream.
    #[must_use]
    pub fn handle(&self) -> StreamHandle {
        StreamHandle::new(self.shared.clone(), self.shared.subscribe())
    }

    /// Receives the next event, or [`Next::End`] with the reason the stream
    /// ended once the buffer is empty. Calling it again after the end keeps
    /// returning `Next::End`.
    pub async fn recv(&mut self) -> Next<T> {
        let shared = &self.shared;
        match std::future::poll_fn(|cx| shared.poll_recv(cx)).await {
            Some(item) => Next::Item(item),
            None => Next::End(shared.reader_termination()),
        }
    }

    /// How the stream ended for this consumer, once it has seen the end. Same
    /// value as the one in [`Next::End`].
    #[must_use]
    pub fn termination(&self) -> Option<Termination> {
        self.shared
            .consumer_ended()
            .then(|| self.shared.reader_termination())
    }

    /// Cancels the stream with an explicit reason. A plain drop records
    /// `ConsumerDropped` instead.
    pub fn cancel(self, reason: impl Into<CancelReason>) {
        self.shared.cancel_with(Cause::Cancelled(reason.into()));
    }
}

impl<T: Event> Stream for Consumer<T> {
    type Item = T;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.shared.poll_recv(cx)
    }
}

impl<T: Event> FusedStream for Consumer<T> {
    fn is_terminated(&self) -> bool {
        self.shared.consumer_ended()
    }
}

impl<T: Event> Drop for Consumer<T> {
    fn drop(&mut self) {
        self.shared.consumer_dropped();
    }
}

impl<T: Event> fmt::Debug for Consumer<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consumer").field("id", &self.id()).finish()
    }
}
