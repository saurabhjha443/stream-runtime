//! A producer that waits on a slow upstream stops as soon as the consumer goes
//! away, because it wraps the wait in `run_until_cancelled`.
//!
//! Run it with `cargo run -p stream-runtime --example disconnect`.

use std::time::{Duration, Instant};

use stream_runtime::{Next, StreamRuntime};

/// Stands in for a slow upstream, such as a model API.
async fn next_token() -> String {
    tokio::time::sleep(Duration::from_millis(100)).await;
    "token".to_string()
}

#[tokio::main]
async fn main() {
    let runtime = StreamRuntime::new();

    let (mut consumer, handle) = runtime
        .stream::<String>()
        .finalizer(|t| async move { println!("finalizer: stream ended with {}", t.reason) })
        .spawn(|tx| async move {
            loop {
                // Without `run_until_cancelled`, this wait would not notice the
                // cancel until the stream is forcibly stopped.
                let Some(token) = tx.run_until_cancelled(next_token()).await else {
                    return Ok(());
                };
                tx.send(token).await?;
            }
        });

    if let Next::Item(token) = consumer.recv().await {
        println!("received {token}, now the client goes away");
    }

    let started = Instant::now();
    drop(consumer);
    let t = handle.terminated().await;
    println!(
        "stopped after {:?} with reason {}",
        started.elapsed(),
        t.reason
    );
}
