//! Predictable streaming under slow consumers and disconnects.
//!
//! `stream-runtime` runs one producer task per stream on Tokio and gives every
//! stream three things:
//!
//! * **Bounded memory.** A buffer limited by both event count and bytes. Full
//!   buffers apply backpressure (the producer waits) or reject, per event.
//! * **Cancellation on disconnect.** Dropping the [`Consumer`] (for example,
//!   when an HTTP client goes away) cancels the producer, frees the buffer at
//!   once and drops the producer future, at once by default or after
//!   [`StreamBuilder::disconnect_grace`].
//! * **A structured ending.** Every stream records exactly one [`Reason`] it
//!   ended, and [`StreamHandle::terminated`] resolves only after all of the
//!   stream's work, including its finalizer, is done.
//!
//! # Example
//!
//! ```
//! use std::time::Duration;
//! use stream_runtime::{Next, Reason, StreamRuntime};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! let runtime = StreamRuntime::new();
//!
//! let (mut consumer, handle) = runtime
//!     .stream::<String>()
//!     .max_messages(64)
//!     .max_bytes(64 * 1024)
//!     .grace(Duration::from_secs(2))
//!     .spawn(|tx| async move {
//!         for word in ["hello", "streaming", "world"] {
//!             // Waits when the buffer is full; Err(Cancelled) once the
//!             // consumer is gone.
//!             tx.send(word.to_string()).await?;
//!         }
//!         Ok(())
//!     });
//!
//! let mut words = Vec::new();
//! loop {
//!     match consumer.recv().await {
//!         Next::Item(w) => words.push(w),
//!         Next::End(t) => {
//!             assert!(matches!(t.reason, Reason::Completed));
//!             break;
//!         }
//!     }
//! }
//! assert_eq!(words, ["hello", "streaming", "world"]);
//! assert!(handle.terminated().await.reason.is_completed());
//! # }
//! ```
//!
//! # Delivery policies
//!
//! Each [`Event`] reports its size and its [`Delivery`] policy:
//!
//! * [`Delivery::Block`]: wait for space; never dropped silently (default).
//! * [`Delivery::FailFast`]: return [`SendError::Full`] at once.
//! * [`Delivery::Coalesce`]: replace the undelivered event with the same key in
//!   place, for progress updates where only the latest value matters.
//!
//! # Stopping promptly
//!
//! A producer waiting on something slow, such as an upstream response, does
//! not see a cancel unless it watches for it. Wrap the wait in
//! [`Emitter::run_until_cancelled`], which returns `None` as soon as the
//! stream is cancelled:
//!
//! ```
//! # async fn next_token() -> Option<String> { None }
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() {
//! # let runtime = stream_runtime::StreamRuntime::new();
//! let (consumer, handle) = runtime.stream::<String>().spawn(|tx| async move {
//!     while let Some(Some(token)) = tx.run_until_cancelled(next_token()).await {
//!         tx.send(token).await?;
//!     }
//!     Ok(())
//! });
//! # }
//! ```
//!
//! Without it, the producer is dropped at the hard stop: at once after a
//! consumer disconnect (see [`StreamBuilder::disconnect_grace`]), but only
//! after `grace`, 2 s by default, on explicit cancel or shutdown.
//!
//! # Guarantees and their limits
//!
//! An overstated guarantee is worse than none, so each promise states where
//! Rust or Tokio makes it impossible.
//!
//! | # | Guarantee | Limit |
//! |---|-----------|-------|
//! | 1 | Buffered events never exceed `max_messages` or `max_bytes`, as measured by [`Event::size`]. A coalesce that grows an event must fit the extra bytes or it waits. | Only as accurate as `size()`. An event larger than `max_bytes` is refused with `TooLarge`. |
//! | 2 | A `Block` or `Coalesce` event is never lost silently: it is delivered, replaced by a newer event with the same key (counted in `coalesced`), returned to the producer as a [`SendError`], or counted in `undelivered`. | None. |
//! | 3 | Dropping the `Consumer` cancels the stream token inside `Drop`, so a pending `send` wakes with `Cancelled` on its next poll. | A producer that neither sends nor checks the token learns of it only at the hard stop (at once after a disconnect, by default). |
//! | 4 | The producer future is dropped no later than the grace period after the cancel signal (the hard stop): `disconnect_grace` (default zero) if the consumer was dropped, otherwise `grace` (default 2 s). | Code that blocks the thread cannot be interrupted, and work inside `spawn_blocking` keeps running. |
//! | 5 | Children started with [`Emitter::spawn`] get a child token and are aborted at the hard stop. | Tasks started with plain `tokio::spawn` are outside the library's reach. |
//! | 6 | Every stream records exactly one [`Reason`], and the first cause wins. A producer error after a consumer drop is still `ConsumerDropped`. | None while unwinding works. With `panic = "abort"` the process ends and nothing is recorded. An explicit cancel that discards events after the producer finished leaves the record alone, but [`Next::End`] reports `Cancelled` to the consumer. |
//! | 7 | After the producer finishes or fails, the consumer still receives every buffered event, then the end. | On cancellation the buffer is discarded and counted in `undelivered`. |
//! | 8 | The finalizer runs once, after the producer future is gone and children have finished or been aborted, bounded by its own timeout. | If the Tokio runtime is dropped, only synchronous `Drop` code runs, and the reason is `RuntimeDropped`. |
//! | 9 | [`StreamHandle::terminated`] resolves only after the finalizer, so "terminated" means all work is done. | None. |
//! | 10 | [`StreamRuntime::shutdown`] returns within `deadline` plus the finalizer timeout, with no stream tasks left running. | Same limits as rows 4 and 8. |
//!
//! # Panics
//!
//! Producer panics are caught inside the stream task and recorded as
//! [`Reason::ProducerPanicked`]. Finalizer panics are caught and reported to
//! the [`StreamObserver`]. Builds with `panic = "abort"` skip all of this: the
//! process ends.
//!
//! # Async cleanup
//!
//! Rust has no async `Drop`, so cleanup happens in three tiers:
//!
//! 1. **In the producer, during grace.** After `send` returns `Cancelled`, the
//!    producer can still `.await` (for example, to cancel an upstream request)
//!    and must finish within the grace period. After a consumer disconnect
//!    that period is zero unless you set
//!    [`StreamBuilder::disconnect_grace`].
//! 2. **In the finalizer**, for audit logs, quota release and metrics.
//! 3. **In synchronous `Drop`**, which runs even at the hard stop.
//!
//! # Channel mode
//!
//! [`channel`] exposes the bounded buffer without a managed task, for callers
//! that must own their own tasks. It has the same limits, policies and drop
//! cancellation, but no grace enforcement, panic capture or finalizer.

#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod channel;
mod config;
mod consumer;
mod emitter;
mod error;
mod event;
mod handle;
mod metrics;
mod runtime;
mod shared;
mod sync;
mod task;
mod termination;

pub use channel::{Sender, channel};
pub use config::Limits;
pub use consumer::Consumer;
pub use emitter::Emitter;
pub use error::{BoxError, CancelReason, SendError};
pub use event::{Delivery, Event};
pub use handle::StreamHandle;
pub use metrics::{FinalizerFailure, NoopObserver, State, StreamMetrics, StreamObserver};
pub use runtime::{RuntimeBuilder, ShutdownReport, StreamBuilder, StreamRuntime};
pub use termination::{Next, Reason, StreamId, StreamStats, Termination};
