# stream-runtime

**Predictable streaming under slow consumers and disconnects**, for Rust
services on Tokio. That is the whole promise.

When you stream tokens or events to a client, two things go wrong: the client
reads slowly and memory grows, or the client leaves and the work carries on.
`stream-runtime` runs one producer task per stream and gives you:

* **Bounded buffering**, by event count and by bytes.
* **Cancellation on disconnect.** Dropping the consumer cancels the producer,
  and drops it after a grace period if it does not stop.
* **One recorded reason** for every stream's end: completed, producer failed or
  panicked, consumer dropped, cancelled, shutdown.

Status: 0.1, unpublished, API may change.

## Quick start (Axum SSE)

```rust,no_run
use axum::extract::State;
use axum::response::IntoResponse;
use axum::response::sse::{Event, KeepAlive};
use axum::{Router, routing::get};
use stream_runtime::StreamRuntime;

async fn tokens(State(runtime): State<StreamRuntime>) -> impl IntoResponse {
    let (consumer, _handle) = runtime
        .stream::<String>()
        .max_messages(64)
        .max_bytes(64 * 1024)
        .finalizer(|t| async move { println!("{} ended: {}", t.id, t.reason) })
        .spawn(|tx| async move {
            for token in ["Hello", "world"] {
                // Waits while the buffer is full. Fails once the client is gone.
                tx.send(token.to_string()).await?;
            }
            Ok(())
        });

    stream_runtime_axum::sse(consumer, |t| Event::default().data(t))
        .keep_alive(KeepAlive::default())
}

let app: Router = Router::new()
    .route("/tokens", get(tokens))
    .with_state(StreamRuntime::new());
```

Try the example server, then stop `curl` with Ctrl+C and watch the log:

```sh
cargo run -p stream-runtime-axum --example sse_server
curl -N http://127.0.0.1:3000/count
```

Without Axum, a `Consumer` is a normal `futures` stream.

## Delivery policies

Your event type says how big it is and what happens when the buffer is full.

| Policy | When full | Typical use |
|--------|-----------|-------------|
| `Block` (default) | the producer waits | tokens, tool results |
| `FailFast` | `send` returns `Full` with the event | optional events |
| `Coalesce(key)` | a newer event replaces the queued one with the same key | progress |

## What it does not promise

* Code that blocks a thread cannot be interrupted, and `spawn_blocking` work
  keeps running.
* Tasks started with plain `tokio::spawn` are not tracked. Use `Emitter::spawn`.
* With `panic = "abort"`, nothing is caught or recorded.
* The byte limit is only as accurate as your `Event::size`.
* On cancellation, buffered events are discarded (and counted).
* A client that vanishes silently while nothing is being sent may go unnoticed.
  Keep-alive comments help.

The full list of guarantees and their limits is in the crate docs
(`cargo doc --open`).

Not in 0.1: WebSocket, deadlines and budgets, protocol normalization.

## Layout

| Crate | Contents |
|-------|----------|
| `stream-runtime` | the runtime, plus `channel()` if you want to own the tasks |
| `stream-runtime-axum` | the SSE adapter |

## Development

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
cargo bench -p stream-runtime
```

Developed on Rust 1.100. The declared minimum, 1.85, has not been verified.

Indicative benchmark numbers from one Windows development machine, with 32-byte
events: about 1.7 to 2.0 million events per second through a managed stream and
2.9 million in channel mode. They are a baseline for spotting regressions, not
a comparison with other libraries.
