//! A tiny SSE server.
//!
//! Run `cargo run -p stream-runtime-axum --example sse_server`, then in
//! another terminal `curl.exe -N http://127.0.0.1:3000/count`. Stop curl with
//! Ctrl+C and the server logs why the stream ended.

use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::response::IntoResponse;
use axum::response::sse::{Event, KeepAlive};
use axum::routing::get;
use stream_runtime::StreamRuntime;

async fn count(State(runtime): State<StreamRuntime>) -> impl IntoResponse {
    let (consumer, handle) = runtime
        .stream::<String>()
        .max_messages(16)
        .finalizer(|t| async move {
            println!("{} ended: {}", t.id, t.reason);
        })
        .spawn(|tx| async move {
            for n in 1..=20 {
                tx.send(n.to_string()).await?;
                // Stops at once if the client leaves or the stream is cancelled.
                tx.run_until_cancelled(tokio::time::sleep(Duration::from_millis(500)))
                    .await;
            }
            Ok(())
        });
    println!("{} started", handle.id());
    stream_runtime_axum::sse(consumer, |n| Event::default().data(n))
        .keep_alive(KeepAlive::default())
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let runtime = StreamRuntime::new();
    let app = Router::new()
        .route("/count", get(count))
        .with_state(runtime.clone());

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
    println!("listening on http://127.0.0.1:3000/count");
    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = tokio::signal::ctrl_c().await;
            // End the open streams so their connections can close.
            runtime.shutdown(Duration::from_secs(5)).await;
        })
        .await
}
