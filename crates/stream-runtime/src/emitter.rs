//! [`Emitter`]: the producer side of a managed stream.

use std::fmt;
use std::future::Future;
use std::sync::Arc;

use tokio::task::JoinHandle;
use tokio_util::sync::{CancellationToken, WaitForCancellationFuture};

use crate::error::SendError;
use crate::event::Event;
use crate::shared::Shared;
use crate::task::Children;
use crate::termination::StreamId;

/// The only way to send into a managed stream. Cheap to clone, `Send` and
/// `Sync`.
///
/// A clone that outlives the producer future gets
/// [`SendError::Closed`]; it does not keep the stream open.
pub struct Emitter<T: Event> {
    shared: Arc<Shared<T>>,
    children: Arc<Children>,
}

impl<T: Event> Clone for Emitter<T> {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
            children: self.children.clone(),
        }
    }
}

impl<T: Event> Emitter<T> {
    pub(crate) fn new(shared: Arc<Shared<T>>, children: Arc<Children>) -> Self {
        Self { shared, children }
    }

    /// The stream's id.
    #[must_use]
    pub fn id(&self) -> StreamId {
        self.shared.id
    }

    /// Sends an event according to its [`Delivery`](crate::Delivery) policy.
    ///
    /// `Block` and `Coalesce` events wait for space; senders that wait are
    /// served in FIFO order. Returns `Err(Cancelled)` as soon as the stream is
    /// cancelled, including while waiting.
    pub async fn send(&self, item: T) -> Result<(), SendError<T>> {
        self.shared.send(item).await
    }

    /// Sends without waiting, whatever the event's policy. Returns
    /// `Err(Full)` if there is no space or another sender is already waiting.
    /// A `Coalesce` event still replaces a queued event with the same key.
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

    /// Runs `fut` until it completes (`Some`) or the stream is cancelled
    /// (`None`, and `fut` is dropped).
    ///
    /// Use it around every slow wait, such as an upstream request. A producer
    /// that does not watch for cancellation is only stopped at the hard stop,
    /// which on explicit cancel and shutdown is `grace` later.
    pub async fn run_until_cancelled<F: Future>(&self, fut: F) -> Option<F::Output> {
        tokio::select! {
            biased;
            () = self.shared.cancel.cancelled() => None,
            out = fut => Some(out),
        }
    }

    /// A token that is cancelled with the stream. Cancelling it does not
    /// cancel the stream.
    #[must_use]
    pub fn child_token(&self) -> CancellationToken {
        self.children.token().child_token()
    }

    /// Spawns a child task (a tool call, a worker) tied to the stream's
    /// lifetime. After the producer exits, children get the cancel signal,
    /// then the grace period, then they are aborted.
    ///
    /// Tasks started with plain `tokio::spawn` are outside the library's
    /// reach.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime.
    pub fn spawn<F>(&self, fut: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.children.spawn(fut)
    }
}

impl<T: Event> fmt::Debug for Emitter<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Emitter").field("id", &self.id()).finish()
    }
}
