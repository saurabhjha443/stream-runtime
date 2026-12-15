//! Streams three words and prints why the stream ended.
//!
//! Run it with `cargo run -p stream-runtime --example basic`.

use stream_runtime::{Next, StreamRuntime};

#[tokio::main]
async fn main() {
    let runtime = StreamRuntime::new();

    let (mut consumer, _handle) = runtime.stream::<String>().spawn(|tx| async move {
        for word in ["hello", "streaming", "world"] {
            tx.send(word.to_string()).await?;
        }
        Ok(())
    });

    loop {
        match consumer.recv().await {
            Next::Item(word) => println!("{word}"),
            Next::End(t) => {
                println!("ended: {} after {} events", t.reason, t.stats.delivered);
                break;
            }
        }
    }
}
