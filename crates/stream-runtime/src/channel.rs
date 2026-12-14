//! Channel mode: the bounded buffer without a managed task, for callers that
//! must own their own task layout.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use tokio_util::sync::{CancellationToken, WaitForCancellationFuture};

use crate::config::Limits;
use crate::consumer::Consumer;
use crate::error::{BoxError, SendError};
use crate::event::Event;
use crate::handle::StreamHandle;
use crate::metrics::NoopObserver;
use crate::shared::{Cause, Mode, Shared};
use crate::termination::StreamId;

/// Creates a bounded stream whose producer side you drive yourself.
///
/// You get the same limits, delivery policies, drop-triggered cancellation
/// and termination reasons as a managed stream, but **no** grace enforcement,
/// panic capture, child tracking or finalizer: you own the task. The
/// termination is published once the producer side has ended (or the stream
/// was cancelled) and the consumer has seen the end or been dropped.
#[must_use]
pub fn channel<T: Event>(limits: Limits) -> (Sender<T>, Consumer<T>, StreamHandle) {
    let shared = Shared::new(
        StreamId::next(),
        limits,
        CancellationToken::new(),
        Arc::new(NoopObserver),
        Mode::Channel,
    );
    let sender = Sender {
        shared: shared.clone(),
        live: Arc::new(AtomicUsize::new(1)),
    };
    let consumer = Consumer::new(shared);
    let handle = consumer.handle();
    (sender, consumer, handle)
}

/// The producer side of a [`channel`]. Cloneable.
///
/// If every `Sender` is dropped without [`complete`](Sender::complete) or
/// [`fail`](Sender::fail), the stream ends with
/// [`Reason::ProducerDropped`](crate::Reason::ProducerDropped).
pub struct Sender<T: Event> {
    shared: Arc<Shared<T>>,
    live: Arc<AtomicUsize>,
}

impl<T: Event> Sender<T> {
    /// The stream's id.
    #[must_use]
    pub fn id(&self) -> StreamId {
        self.shared.id
    }

    /// Sends an event according to its delivery policy. See
    /// [`Emitter::send`](crate::Emitter::send).
    pub async fn send(&self, item: T) -> Result<(), SendError<T>> {
        self.shared.send(item).await
    }

    /// Sends without waiting. See [`Emitter::try_send`](crate::Emitter::try_send).
    pub fn try_send(&self, item: T) -> Result<(), SendError<T>> {
        self.shared.try_send(item)
    }

    /// `true` once the stream is cancelled.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.shared.cancel.is_cancelled()
    }

    /// Resolves when the stream is cancelled.
    pub fn cancelled(&self) -> WaitForCancellationFuture<'_> {
        self.shared.cancel.cancelled()
    }

    /// Ends the stream successfully, for every clone of this sender. The
    /// consumer receives what is buffered, then the end.
    pub fn complete(self) {
        self.shared.close_sends(Some(Cause::Completed), false);
    }

    /// Ends the stream with an error, for every clone of this sender.
    pub fn fail(self, err: impl Into<BoxError>) {
        let err: BoxError = err.into();
        self.shared
            .close_sends(Some(Cause::Failed(Arc::from(err))), false);
    }
}

impl<T: Event> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.live.fetch_add(1, Ordering::Relaxed);
        Self {
            shared: self.shared.clone(),
            live: self.live.clone(),
        }
    }
}

impl<T: Event> Drop for Sender<T> {
    fn drop(&mut self) {
        if self.live.fetch_sub(1, Ordering::AcqRel) == 1 {
            // No-op for the reason if complete/fail already recorded one.
            self.shared.close_sends(Some(Cause::ProducerDropped), false);
        }
    }
}

impl<T: Event> fmt::Debug for Sender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sender").field("id", &self.id()).finish()
    }
}
