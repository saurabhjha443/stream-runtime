# stream-runtime

Streaming for Tokio services that stays predictable when clients are slow or disappear.

When you stream LLM tokens or tool output over HTTP, a slow client makes data pile up in memory, and a client that leaves can keep your upstream work running. `stream-runtime` puts one bounded buffer and one managed producer task behind each stream, so limits, cancellation and endings do not have to be rewritten for every endpoint.

* **Bounded memory.** Buffers are limited by event count and by bytes, and a full buffer makes the producer wait.
* **Work stops when the client leaves.** Dropping the consumer cancels the producer, and child tasks started with `Emitter::spawn` are stopped with the stream.
* **Per-event delivery rules.** Tokens are never dropped silently, progress updates can merge into the latest value, and heartbeats can be refused when the buffer is full.
* **One recorded ending.** Every stream ends with exactly one reason (completed, cancelled, failed, panicked, client gone, shutdown) that you can log or bill on.
* **Server-Sent Events for Axum** in the companion crate `stream-runtime-axum`.

## Install

```sh
cargo add stream-runtime
cargo add stream-runtime-axum   # for the Axum SSE adapter
```

Requires Rust 1.85 or later.

## Quick start

```rust,no_run
use axum::extract::State;
use axum::response::IntoResponse;
use axum::response::sse::Event;
use axum::{Router, routing::get};
use stream_runtime::StreamRuntime;

async fn tokens(State(runtime): State<StreamRuntime>) -> impl IntoResponse {
    let (consumer, _handle) = runtime.stream::<String>().spawn(|tx| async move {
        for token in ["Hello", "world"] {
            tx.send(token.to_string()).await?;
        }
        Ok(())
    });

    stream_runtime_axum::sse(consumer, |token| Event::default().data(token))
}

let app: Router = Router::new()
    .route("/tokens", get(tokens))
    .with_state(StreamRuntime::new());
```

The client receives `data: Hello`, `data: world`, then `event: end` with `data: completed`. If the client disconnects midway, the producer is cancelled and the stream records `consumer_dropped`.

More runnable examples are in `crates/stream-runtime/examples` and `crates/stream-runtime-axum/examples`.

## Stopping promptly

A producer that is waiting on something slow, such as an upstream response, only learns about a cancel if it watches for it. Wrap every slow wait in `run_until_cancelled`:

```rust,no_run
# async fn next_token() -> Option<String> { None }
# let runtime = stream_runtime::StreamRuntime::new();
let (consumer, handle) = runtime.stream::<String>().spawn(|tx| async move {
    while let Some(Some(token)) = tx.run_until_cancelled(next_token()).await {
        tx.send(token).await?;
    }
    Ok(())
});
```

After a client disconnect the producer is dropped at once even without it (see `disconnect_grace`), but an explicit cancel or a server shutdown waits for a 2 second grace period unless the producer watches for the cancel itself. `run_until_cancelled` also lets the producer finish its own cleanup instead of being dropped.

## What we measured

From our own benchmark against a hand-written Tokio `mpsc` setup. One machine (Windows 11, AMD Ryzen 5 5500U), release build, one producer and one consumer. Treat the numbers as indicative, not as a guarantee.

| | Tokio `mpsc` | stream-runtime |
|---|---|---|
| Memory held by a stalled reader, 64 KiB events, buffer of 256 | 16.07 MiB | 1.07 MiB |
| Heap per idle open stream | 2,973 bytes | 2,847 bytes |
| Allocations per event | 0 | 0 |
| Time from consumer drop to the producer stopping, blocked on a full buffer (p50) | 19 µs | 26 µs |

The memory result is the reason to use it: a `tokio::sync::mpsc` channel counts messages, not bytes, so large events fill memory long before the message limit is reached.

## When to use plain Tokio instead

Use a plain `tokio::sync::mpsc` channel with a `CancellationToken` if you only need a fast channel between two tasks. This crate is **not** faster: raw event passing is slower than a bare channel in our benchmark.

Choose `stream-runtime` when you want byte limits, cancellation on client disconnect, child tasks that cannot leak, and a recorded ending for every stream without writing that yourself.

## Latency under load

With a producer sending flat out, events wait longer in the buffer than with a bare Tokio channel (p50 about 6.5 µs against 4.7 µs, p99 about 31 µs against 9 µs at a buffer of 64 in our run). A cheaper send keeps the buffer fuller, which raises throughput and queueing time together. If latency matters more than throughput, use a smaller buffer. With one event at a time the two are equal (p50 0.3 µs).

## Documentation

The API docs list every guarantee and where it stops:

```sh
cargo doc --no-deps --open
```

See also the [changelog](https://github.com/saurabhjha443/stream-runtime/blob/main/CHANGELOG.md), the [security policy](https://github.com/saurabhjha443/stream-runtime/blob/main/SECURITY.md) and the [contributing guide](https://github.com/saurabhjha443/stream-runtime/blob/main/CONTRIBUTING.md).

## License

[Apache-2.0](https://github.com/saurabhjha443/stream-runtime/blob/main/LICENSE)
