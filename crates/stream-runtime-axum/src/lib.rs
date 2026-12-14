//! Server-Sent Events (SSE) adapter for [`stream_runtime`] on Axum.
//!
//! Turn a [`Consumer`] into an SSE response. Every event goes through your
//! mapping function, and the response finishes with one extra `end` event that
//! says why the stream ended.
//!
//! When the HTTP client disconnects, Axum drops the response body. That drops
//! the `Consumer`, which cancels the producer. You write no extra code for it.
//!
//! ```
//! use axum::extract::State;
//! use axum::response::{IntoResponse, sse::Event};
//! use axum::{Router, routing::get};
//! use stream_runtime::StreamRuntime;
//!
//! async fn tokens(State(runtime): State<StreamRuntime>) -> impl IntoResponse {
//!     let (consumer, _handle) = runtime.stream::<String>().spawn(|tx| async move {
//!         for token in ["Hello", "world"] {
//!             tx.send(token.to_string()).await?;
//!         }
//!         Ok(())
//!     });
//!     stream_runtime_axum::sse(consumer, |token| Event::default().data(token))
//! }
//!
//! let app: Router = Router::new()
//!     .route("/tokens", get(tokens))
//!     .with_state(StreamRuntime::new());
//! ```
//!
//! The client receives:
//!
//! ```text
//! data: Hello
//!
//! data: world
//!
//! event: end
//! data: completed
//! ```
//!
//! # Line breaks
//!
//! Axum splits `data` on line breaks, so event text cannot inject extra SSE
//! fields. A Windows-style `\r\n` reaches the client as two line breaks; if
//! that matters, replace it with `\n` in your mapping function.
//!
//! # Server shutdown
//!
//! A long SSE response keeps a connection open, so call
//! [`StreamRuntime::shutdown`](stream_runtime::StreamRuntime::shutdown) from
//! your graceful-shutdown signal. Each open response then receives
//! `event: end` with `data: shutdown` and closes. A client that has stopped
//! reading keeps its TCP connection open even though its stream has ended, so
//! give your server's graceful shutdown its own time limit too.

#![forbid(unsafe_code)]
#![warn(missing_docs, missing_debug_implementations)]

use std::convert::Infallible;

use axum::response::sse::{Event as SseEvent, Sse};
use futures_util::Stream;
use stream_runtime::{Consumer, Event, Next, Termination};

/// The name of the last SSE event of every response built by [`sse`].
pub const END_EVENT: &str = "end";

/// The default last event: `event: end` with the reason label as data, such as
/// `completed` or `producer_failed`.
///
/// Only the label is sent. Producer error and panic messages can contain
/// internal details, so they never reach the client by default.
pub fn end_event(termination: &Termination) -> SseEvent {
    SseEvent::default()
        .event(END_EVENT)
        .data(termination.reason.as_str())
}

/// Builds an SSE response from a stream's consumer, finishing with
/// [`end_event`].
///
/// Call `.keep_alive(..)` on the result to send comments on idle connections.
/// That also helps notice a client that disappeared while nothing was being
/// produced.
pub fn sse<T, F>(
    consumer: Consumer<T>,
    map: F,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>> + Send + 'static>
where
    T: Event,
    F: FnMut(T) -> SseEvent + Send + 'static,
{
    sse_with_end(consumer, map, |t| Some(end_event(t)))
}

/// Like [`sse`], but you choose the last event. Return `None` to send none.
pub fn sse_with_end<T, F, E>(
    consumer: Consumer<T>,
    map: F,
    end: E,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>> + Send + 'static>
where
    T: Event,
    F: FnMut(T) -> SseEvent + Send + 'static,
    E: FnOnce(&Termination) -> Option<SseEvent> + Send + 'static,
{
    // `unfold` builds a stream from a piece of state. Each step takes the
    // state, produces one item and hands the state back. Returning `None`
    // ends the stream, which happens on the step after the end event.
    let stream = futures_util::stream::unfold(Some((consumer, map, end)), |state| async move {
        let (mut consumer, mut map, end) = state?;
        match consumer.recv().await {
            Next::Item(item) => Some((Ok(map(item)), Some((consumer, map, end)))),
            Next::End(termination) => end(&termination).map(|event| (Ok(event), None)),
        }
    });
    Sse::new(stream)
}

// Compiles the code in the repository README as part of `cargo test`, so the
// quick start cannot silently go stale.
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
struct ReadmeDoctests;
