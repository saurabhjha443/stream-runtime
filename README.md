# stream-runtime

Predictable streaming for Tokio services under slow consumers and disconnects.

## Features

* Buffers bounded by event count and bytes
* Per-event delivery: block, fail fast or coalesce
* Producer cancellation when the consumer disconnects
* One recorded termination reason per stream
* Server-Sent Events adapter for Axum

## Install

Not yet published to crates.io. Depend on the Git repository:

```toml
[dependencies]
stream-runtime = { git = "https://github.com/saurabhjha443/stream-runtime" }
stream-runtime-axum = { git = "https://github.com/saurabhjha443/stream-runtime" }
```

## Usage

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

## Cancellation

Wrap every slow wait in `run_until_cancelled`, so that a producer stops as
soon as its stream is cancelled:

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

A producer that ignores cancellation is dropped: at once when the consumer
disconnects, and after a 2 s grace period on explicit cancel or shutdown. Set
`disconnect_grace` if a producer needs time for async cleanup after a
disconnect.

## Documentation

Guarantees and their limits are described in the API docs:

```sh
cargo doc --no-deps --open
```

## License

[Apache-2.0](LICENSE)
