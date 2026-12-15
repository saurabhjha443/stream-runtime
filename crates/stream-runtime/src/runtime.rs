//! [`StreamRuntime`]: spawns and owns managed streams.

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::config::{Limits, StreamConfig};
use crate::consumer::Consumer;
use crate::emitter::Emitter;
use crate::error::BoxError;
use crate::event::Event;
use crate::handle::StreamHandle;
use crate::metrics::{NoopObserver, StreamObserver};
use crate::shared::{Mode, Shared};
use crate::task::{Children, DriveArgs, Finalizer, TaskGuard, drive};
use crate::termination::{StreamId, Termination};

struct RtInner {
    cancel: CancellationToken,
    force: CancellationToken,
    tracker: TaskTracker,
    observer: Arc<dyn StreamObserver>,
    defaults: StreamConfig,
}

/// Spawns managed streams and shuts them all down together.
///
/// Cheap to clone; clones share the same set of streams. Create one per
/// server and keep it in your application state.
#[derive(Clone)]
pub struct StreamRuntime {
    inner: Arc<RtInner>,
}

impl Default for StreamRuntime {
    fn default() -> Self {
        Self::new()
    }
}

impl StreamRuntime {
    /// A runtime with default limits (256 events, 1 MiB), a 2 s grace period
    /// (zero after a consumer disconnect), a 5 s finalizer timeout and no
    /// observer.
    #[must_use]
    pub fn new() -> Self {
        Self::builder().build()
    }

    /// Configure defaults and an observer.
    pub fn builder() -> RuntimeBuilder {
        RuntimeBuilder {
            defaults: StreamConfig::default(),
            observer: Arc::new(NoopObserver),
        }
    }

    /// Starts building a stream of `T`. Finish with
    /// [`StreamBuilder::spawn`].
    pub fn stream<T: Event>(&self) -> StreamBuilder<'_, T> {
        StreamBuilder {
            rt: self,
            config: self.inner.defaults,
            finalizer: None,
            _event: PhantomData,
        }
    }

    /// The number of stream tasks still running (including those in grace or
    /// finalizing).
    ///
    /// A task exits just after publishing its termination, so this can still
    /// count a stream for an instant after
    /// [`terminated`](crate::StreamHandle::terminated) has returned.
    #[must_use]
    pub fn active_streams(&self) -> usize {
        self.inner.tracker.len()
    }

    /// `true` once [`shutdown`](Self::shutdown) has been called.
    #[must_use]
    pub fn is_shutting_down(&self) -> bool {
        self.inner.cancel.is_cancelled()
    }

    /// Cancels every stream, waits up to `deadline` for them to finish, then
    /// hard-stops the rest and waits for their finalizers.
    ///
    /// Returns within `deadline` plus the finalizer timeout (and one grace
    /// period for aborted children), with no stream tasks left running,
    /// subject to the limits in the crate docs. Streams spawned after this
    /// call are cancelled immediately with reason `Shutdown`.
    pub async fn shutdown(&self, deadline: Duration) -> ShutdownReport {
        let started = Instant::now();
        let streams = self.inner.tracker.len();
        self.inner.cancel.cancel();
        self.inner.tracker.close();
        let forced = tokio::time::timeout(deadline, self.inner.tracker.wait())
            .await
            .is_err();
        if forced {
            self.inner.force.cancel();
            self.inner.tracker.wait().await;
        }
        let report = ShutdownReport {
            streams,
            forced,
            elapsed: started.elapsed(),
        };
        tracing::info!(streams, forced, elapsed = ?report.elapsed, "stream runtime shut down");
        report
    }
}

impl fmt::Debug for StreamRuntime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamRuntime")
            .field("active_streams", &self.active_streams())
            .field("shutting_down", &self.is_shutting_down())
            .finish()
    }
}

/// What [`StreamRuntime::shutdown`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ShutdownReport {
    /// Stream tasks running when shutdown started.
    pub streams: usize,
    /// `true` if the deadline passed and remaining producers were dropped.
    pub forced: bool,
    /// How long shutdown took.
    pub elapsed: Duration,
}

/// Builds a [`StreamRuntime`].
#[must_use]
pub struct RuntimeBuilder {
    defaults: StreamConfig,
    observer: Arc<dyn StreamObserver>,
}

impl RuntimeBuilder {
    /// Default maximum number of buffered events per stream.
    ///
    /// # Panics
    ///
    /// Panics if `n` is zero.
    pub fn max_messages(mut self, n: usize) -> Self {
        self.defaults.limits = Limits::new(n, self.defaults.limits.max_bytes);
        self
    }

    /// Default maximum number of buffered bytes per stream.
    ///
    /// # Panics
    ///
    /// Panics if `n` is zero.
    pub fn max_bytes(mut self, n: usize) -> Self {
        self.defaults.limits = Limits::new(self.defaults.limits.max_messages, n);
        self
    }

    /// Default time between the cancel signal and the hard stop, for explicit
    /// cancel and shutdown. A dropped consumer uses
    /// [`disconnect_grace`](Self::disconnect_grace) instead.
    pub fn grace(mut self, grace: Duration) -> Self {
        self.defaults.grace = grace;
        self
    }

    /// Default grace period when the consumer is dropped. See
    /// [`StreamBuilder::disconnect_grace`].
    pub fn disconnect_grace(mut self, grace: Duration) -> Self {
        self.defaults.disconnect_grace = grace;
        self
    }

    /// Default bound on each finalizer.
    pub fn finalizer_timeout(mut self, timeout: Duration) -> Self {
        self.defaults.finalizer_timeout = timeout;
        self
    }

    /// Receives metric callbacks for every stream.
    pub fn observer(mut self, observer: impl StreamObserver) -> Self {
        self.observer = Arc::new(observer);
        self
    }

    /// Builds the runtime. Does not need a Tokio runtime.
    pub fn build(self) -> StreamRuntime {
        StreamRuntime {
            inner: Arc::new(RtInner {
                cancel: CancellationToken::new(),
                force: CancellationToken::new(),
                tracker: TaskTracker::new(),
                observer: self.observer,
                defaults: self.defaults,
            }),
        }
    }
}

/// Configures and spawns one managed stream.
#[must_use]
pub struct StreamBuilder<'a, T> {
    rt: &'a StreamRuntime,
    config: StreamConfig,
    finalizer: Option<Finalizer>,
    _event: PhantomData<fn() -> T>,
}

impl<T: Event> StreamBuilder<'_, T> {
    /// Maximum number of buffered events.
    ///
    /// # Panics
    ///
    /// Panics if `n` is zero.
    pub fn max_messages(mut self, n: usize) -> Self {
        self.config.limits = Limits::new(n, self.config.limits.max_bytes);
        self
    }

    /// Maximum number of buffered bytes, as measured by
    /// [`Event::size`](crate::Event::size).
    ///
    /// # Panics
    ///
    /// Panics if `n` is zero.
    pub fn max_bytes(mut self, n: usize) -> Self {
        self.config.limits = Limits::new(self.config.limits.max_messages, n);
        self
    }

    /// Time between the cancel signal and the hard stop that drops the
    /// producer future, for explicit cancel and shutdown. A dropped consumer
    /// uses [`disconnect_grace`](Self::disconnect_grace) instead.
    pub fn grace(mut self, grace: Duration) -> Self {
        self.config.grace = grace;
        self
    }

    /// Grace period used when the stream ends because the consumer was
    /// dropped, for example on an HTTP disconnect. Defaults to zero.
    ///
    /// At zero the producer is polled once more and then dropped, and its
    /// child tasks are aborted. Destructors and the finalizer still run, but
    /// an `.await` the producer makes after seeing the cancellation does not
    /// finish. Set a non-zero value if the producer has to do async cleanup
    /// itself.
    ///
    /// The first recorded cause decides which grace period applies: after an
    /// explicit cancel or a shutdown, [`grace`](Self::grace) still applies
    /// even if the consumer is dropped too.
    pub fn disconnect_grace(mut self, grace: Duration) -> Self {
        self.config.disconnect_grace = grace;
        self
    }

    /// Bound on the finalizer.
    pub fn finalizer_timeout(mut self, timeout: Duration) -> Self {
        self.config.finalizer_timeout = timeout;
        self
    }

    /// Async cleanup that runs once, after the producer future is gone and
    /// children have finished or been aborted, for every reason except
    /// `RuntimeDropped`. Panics and timeouts are reported to the observer and
    /// never change the recorded reason.
    pub fn finalizer<F, Fut>(mut self, f: F) -> Self
    where
        F: FnOnce(Termination) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.finalizer = Some(Box::new(move |t| Box::pin(f(t))));
        self
    }

    /// Spawns the stream's task and returns its consumer and a handle.
    ///
    /// The producer receives an [`Emitter`] and runs on a task owned by the
    /// runtime. Returns immediately.
    ///
    /// # Panics
    ///
    /// Panics if called outside a Tokio runtime.
    pub fn spawn<F, Fut>(self, producer: F) -> (Consumer<T>, StreamHandle)
    where
        F: FnOnce(Emitter<T>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
    {
        let rt = &self.rt.inner;
        let id = StreamId::next();
        let cancel = rt.cancel.child_token();
        let force = rt.force.child_token();
        let shared = Shared::new(
            id,
            self.config.limits,
            cancel.clone(),
            rt.observer.clone(),
            Mode::Managed,
        );
        let children = Arc::new(Children::new(cancel.child_token()));
        let emitter = Emitter::new(shared.clone(), children.clone());

        rt.observer.stream_started(id);
        tracing::debug!(stream = %id, "stream started");

        let args = DriveArgs {
            shared: shared.clone(),
            children,
            force,
            grace: self.config.grace,
            disconnect_grace: self.config.disconnect_grace,
            finalizer: self.finalizer,
            finalizer_timeout: self.config.finalizer_timeout,
            guard: TaskGuard::new(shared.clone()),
        };
        // The closure is called inside the task so a panic while building the
        // producer future is caught like any other producer panic.
        rt.tracker
            .spawn(drive(args, async move { producer(emitter).await }));

        let consumer = Consumer::new(shared);
        let handle = consumer.handle();
        (consumer, handle)
    }
}

impl fmt::Debug for RuntimeBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RuntimeBuilder")
            .field("defaults", &self.defaults)
            .finish_non_exhaustive()
    }
}

impl<T> fmt::Debug for StreamBuilder<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamBuilder")
            .field("config", &self.config)
            .field("finalizer", &self.finalizer.is_some())
            .finish_non_exhaustive()
    }
}
