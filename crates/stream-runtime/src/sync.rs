//! The synchronisation layer, swappable for model checking.
//!
//! In normal builds this is `std`'s mutex and [`point`] does nothing. With
//! `RUSTFLAGS="--cfg stream_runtime_loom"` the mutex is loom's, so loom can
//! try every order in which threads take it.
//!
//! The Tokio primitives (`Notify`, the async mutex, `CancellationToken`) stay
//! real: loom cannot see inside them. A [`point`] before each call to one lets
//! loom switch threads there, which explores every order of *our* calls while
//! trusting each primitive to do what it documents.

#[cfg(not(stream_runtime_loom))]
pub(crate) use std::sync::{Mutex, MutexGuard};

#[cfg(stream_runtime_loom)]
pub(crate) use loom::sync::{Mutex, MutexGuard};

/// A place where the model checker may switch to another thread.
#[cfg(not(stream_runtime_loom))]
#[inline(always)]
pub(crate) fn point() {}

#[cfg(stream_runtime_loom)]
pub(crate) fn point() {
    use loom::sync::atomic::{AtomicUsize, Ordering};
    // Any loom operation is a scheduling point; this one has no other effect.
    AtomicUsize::new(0).load(Ordering::SeqCst);
}
