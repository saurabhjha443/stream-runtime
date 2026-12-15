//! The per-stream task: runs the producer, enforces the grace period and
//! cleans up in a fixed order.

use std::any::Any;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use futures_util::FutureExt;
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::error::BoxError;
use crate::event::Event;
use crate::metrics::{FinalizerFailure, State};
use crate::shared::{Cause, Shared};
use crate::termination::Termination;

pub(crate) type Finalizer =
    Box<dyn FnOnce(Termination) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

/// The shortest time to wait for aborted children to be dropped.
const ABORT_WAIT_FLOOR: Duration = Duration::from_secs(1);

/// Child tasks started through `Emitter::spawn`.
pub(crate) struct Children {
    tracker: TaskTracker,
    token: CancellationToken,
    aborts: Mutex<ChildList>,
}

struct ChildList {
    handles: Vec<AbortHandle>,
    closed: bool,
}

impl Children {
    pub(crate) fn new(token: CancellationToken) -> Self {
        Self {
            tracker: TaskTracker::new(),
            token,
            aborts: Mutex::new(ChildList {
                handles: Vec::new(),
                closed: false,
            }),
        }
    }

    pub(crate) fn token(&self) -> &CancellationToken {
        &self.token
    }

    pub(crate) fn spawn<F>(&self, fut: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let handle = self.tracker.spawn(fut);
        let mut list = self.aborts.lock().unwrap_or_else(PoisonError::into_inner);
        if list.closed {
            // Spawned after cleanup: it must not outlive the stream.
            handle.abort();
        } else {
            list.handles.retain(|h| !h.is_finished());
            list.handles.push(handle.abort_handle());
        }
        handle
    }

    /// Cancel, wait up to `remaining` for the children (or until `force` is
    /// cancelled), then abort what is left.
    async fn shutdown(&self, remaining: Duration, grace: Duration, force: &CancellationToken) {
        self.token.cancel();
        self.tracker.close();
        // `biased` checks the branches top to bottom, so a forced shutdown
        // wins over waiting.
        let finished = if remaining.is_zero() {
            // Nothing to wait for. `sleep(ZERO)` is not free: it completes at
            // the next timer tick, about 15 ms on Windows.
            !force.is_cancelled() && self.tracker.wait().now_or_never().is_some()
        } else {
            tokio::select! {
                biased;
                () = force.cancelled() => false,
                () = self.tracker.wait() => true,
                () = tokio::time::sleep(remaining) => false,
            }
        };
        if finished {
            self.aborts
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .closed = true;
            return;
        }
        let handles = {
            let mut list = self.aborts.lock().unwrap_or_else(PoisonError::into_inner);
            list.closed = true;
            std::mem::take(&mut list.handles)
        };
        for h in &handles {
            h.abort();
        }
        // Aborted tasks finish at their next poll. A child stuck in blocking
        // code cannot be interrupted, so do not wait on it forever. The wait
        // ends as soon as the last child is gone, so the floor costs nothing
        // in the normal case; without it a zero grace period would let the
        // finalizer run while aborted children were still being dropped.
        let wait = grace.max(ABORT_WAIT_FLOOR);
        let _ = tokio::time::timeout(wait, self.tracker.wait()).await;
    }
}

enum Exit {
    Returned(std::thread::Result<Result<(), BoxError>>),
    HardStopped,
}

/// Records `RuntimeDropped` if the stream task is dropped before it finishes,
/// which happens when the Tokio runtime shuts down under us.
pub(crate) struct TaskGuard<T: Event> {
    shared: Arc<Shared<T>>,
    armed: bool,
}

impl<T: Event> TaskGuard<T> {
    pub(crate) fn new(shared: Arc<Shared<T>>) -> Self {
        Self {
            shared,
            armed: true,
        }
    }
}

impl<T: Event> Drop for TaskGuard<T> {
    fn drop(&mut self) {
        if self.armed {
            self.shared.close_sends(Some(Cause::RuntimeDropped), true);
            let t = self.shared.termination();
            self.shared.publish(t);
        }
    }
}

pub(crate) struct DriveArgs<T: Event> {
    pub(crate) shared: Arc<Shared<T>>,
    pub(crate) children: Arc<Children>,
    pub(crate) force: CancellationToken,
    pub(crate) grace: Duration,
    pub(crate) disconnect_grace: Duration,
    pub(crate) finalizer: Option<Finalizer>,
    pub(crate) finalizer_timeout: Duration,
    /// Created before the task is spawned: Tokio can drop a task that never
    /// ran, and the stream still needs its termination record then.
    pub(crate) guard: TaskGuard<T>,
}

/// The body of the one task each managed stream owns.
pub(crate) async fn drive<T, Fut>(args: DriveArgs<T>, producer: Fut)
where
    T: Event,
    Fut: Future<Output = Result<(), BoxError>> + Send + 'static,
{
    let DriveArgs {
        shared,
        children,
        force,
        grace,
        disconnect_grace,
        finalizer,
        finalizer_timeout,
        mut guard,
    } = args;

    // 1. Race the producer against the two-stage cancel.
    let mut run = Box::pin(AssertUnwindSafe(producer).catch_unwind());
    let exit = tokio::select! {
        biased;
        result = &mut run => Exit::Returned(result),
        () = hard_stop(&shared, &force, grace, disconnect_grace) => Exit::HardStopped,
    };
    // At the hard stop, dropping the unfinished producer runs its
    // destructors. A panic there must not skip the cleanup below.
    drop_catching(&shared, run);

    // 2. Record the first cause and close the send side.
    //
    // A runtime shutdown cancels the token directly, so nobody has written
    // down why yet. Do that before looking at how the producer exited, or a
    // well-behaved producer that returns `Ok(())` as soon as it sees the
    // cancel signal would be recorded as `Completed`. This is a no-op for the
    // reason if the consumer or a handle already recorded one.
    if shared.cancel.is_cancelled() {
        shared.cancel_with(Cause::Shutdown);
    }
    let forced = matches!(exit, Exit::HardStopped);
    let cause = match exit {
        Exit::Returned(Ok(Ok(()))) => Some(Cause::Completed),
        Exit::Returned(Ok(Err(e))) => Some(Cause::Failed(Arc::from(e))),
        Exit::Returned(Err(payload)) => Some(Cause::Panicked(panic_message(&*payload))),
        Exit::HardStopped => None,
    };
    if let Some(Cause::Panicked(msg)) = &cause {
        tracing::warn!(stream = %shared.id, panic = %msg, "stream producer panicked");
    }
    shared.close_sends(cause, forced);

    // 3. Stop children: cancel, grace, abort.
    //
    // A cancelled stream has one grace period, counted from the cancel signal
    // and shared by the producer and its children. After a normal finish the
    // children get a grace period starting now.
    let grace_start = shared.cancelled_at().unwrap_or_else(Instant::now);
    // Subtract the time already used instead of computing `start + grace`,
    // which overflows (and panics) for huge values such as `Duration::MAX`.
    let remaining = shared
        .grace_for_cause(grace, disconnect_grace)
        .saturating_sub(grace_start.elapsed());
    // Aborted children still need a moment to be dropped, even when the grace
    // period that applies is zero, so that wait is bounded separately.
    children
        .shutdown(remaining, grace.max(disconnect_grace), &force)
        .await;

    // 4. Async cleanup, bounded by its own timeout; never changes the reason.
    shared.set_state(State::Finalizing);
    if let Some(finalizer) = finalizer {
        let t = shared.termination();
        let mut run = Box::pin(AssertUnwindSafe(async move { finalizer(t).await }).catch_unwind());
        let failure = match tokio::time::timeout(finalizer_timeout, &mut run).await {
            Ok(Ok(())) => None,
            Ok(Err(_)) => Some(FinalizerFailure::Panicked),
            Err(_) => Some(FinalizerFailure::TimedOut),
        };
        drop_catching(&shared, run);
        if let Some(failure) = failure {
            tracing::warn!(stream = %shared.id, ?failure, "stream finalizer failed");
            shared.observer.finalizer_failed(shared.id, failure);
        }
    }

    // 5. Publish: wakes everyone waiting on `terminated()`.
    let t = shared.termination();
    shared.publish(t);
    guard.armed = false;
}

/// Resolves one grace period after the stream is cancelled, or as soon as
/// `force` is cancelled after that. Which period depends on the cause.
async fn hard_stop<T: Event>(
    shared: &Shared<T>,
    force: &CancellationToken,
    grace: Duration,
    disconnect_grace: Duration,
) {
    shared.cancel.cancelled().await;
    // No-op for the reason if the canceller already recorded one (consumer
    // drop, handle cancel); a bare token cancel means runtime shutdown.
    shared.cancel_with(Cause::Shutdown);
    let grace = shared.grace_for_cause(grace, disconnect_grace);
    // The producer is polled before this future, so even at zero it has had
    // one chance to see the cancel and return. `sleep(ZERO)` would add up to
    // a timer tick.
    if grace.is_zero() {
        return;
    }
    tokio::select! {
        () = tokio::time::sleep(grace) => {}
        () = force.cancelled() => {}
    }
}

/// Drops `value`, logging instead of unwinding if its destructor panics.
fn drop_catching<T: Event, V>(shared: &Shared<T>, value: V) {
    if let Err(payload) = std::panic::catch_unwind(AssertUnwindSafe(move || drop(value))) {
        tracing::warn!(stream = %shared.id, panic = %panic_message(&*payload),
            "destructor panicked while stopping a stream");
    }
}

fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_owned()
    }
}
