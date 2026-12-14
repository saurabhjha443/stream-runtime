# stream-runtime

Predictable streaming for Tokio services under slow consumers and disconnects.

## Features

* Buffers bounded by event count and bytes
* Per-event delivery: block, fail fast or coalesce
* Producer cancellation when the consumer disconnects
* One recorded termination reason per stream
* Server-Sent Events adapter for Axum

## Install

Not yet published to crates.io. Clone this repository and add path dependencies:

```toml
[dependencies]
stream-runtime = { path = "../stream-runtime/crates/stream-runtime" }
stream-runtime-axum = { path = "../stream-runtime/crates/stream-runtime-axum" }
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

## Documentation

Guarantees and their limits are described in the API docs:

```sh
cargo doc --no-deps --open
```

## License

[Apache-2.0](LICENSE)
