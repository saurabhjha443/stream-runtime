//! Misbehaving HTTP clients over real TCP connections.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::response::sse::Event;
use axum::routing::get;
use stream_runtime::{Reason, StreamHandle, StreamRuntime};
use stream_runtime_axum::sse;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::timeout;

#[derive(Clone, Copy)]
enum Producer {
    /// Sends 8 KiB events as fast as it is allowed to.
    Flood,
    /// Sends one event, then nothing ever again.
    Silent,
    /// Sends text containing every kind of line break.
    Multiline,
    /// One event the mapping function panics on.
    Poison,
}

async fn serve(
    runtime: StreamRuntime,
    producer: Producer,
) -> (std::net::SocketAddr, mpsc::UnboundedReceiver<StreamHandle>) {
    let (handles, receiver) = mpsc::unbounded_channel();
    let app = Router::new().route(
        "/",
        get(move || {
            let (runtime, handles) = (runtime.clone(), handles.clone());
            async move {
                let (consumer, handle) = runtime
                    .stream::<String>()
                    .max_messages(16)
                    .max_bytes(64 * 1024)
                    .spawn(move |tx| async move {
                        match producer {
                            Producer::Flood => loop {
                                tx.send("x".repeat(8 * 1024)).await?;
                            },
                            Producer::Silent => {
                                tx.send("hello".to_string()).await?;
                                std::future::pending::<()>().await;
                            }
                            Producer::Multiline => {
                                tx.send("a\nb\r\nc\rd".to_string()).await?;
                            }
                            Producer::Poison => {
                                tx.send("poison".to_string()).await?;
                                std::future::pending::<()>().await;
                            }
                        }
                        Ok(())
                    });
                handles.send(handle).unwrap();
                sse(consumer, |s| {
                    assert!(s != "poison", "mapping function panicked");
                    Event::default().data(s)
                })
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    (addr, receiver)
}

async fn connect(addr: std::net::SocketAddr) -> TcpStream {
    let mut client = TcpStream::connect(addr).await.unwrap();
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    client
}

/// Reads until `needle` has arrived.
async fn read_until(client: &mut TcpStream, needle: &str) -> String {
    let mut got = Vec::new();
    let mut buf = [0u8; 4096];
    timeout(Duration::from_secs(10), async {
        while !String::from_utf8_lossy(&got).contains(needle) {
            let n = client.read(&mut buf).await.unwrap();
            assert!(n > 0, "closed early: {}", String::from_utf8_lossy(&got));
            got.extend_from_slice(&buf[..n]);
        }
    })
    .await
    .expect("expected data never arrived");
    String::from_utf8_lossy(&got).into_owned()
}

async fn reason(handle: &StreamHandle) -> Reason {
    timeout(Duration::from_secs(10), handle.terminated())
        .await
        .expect("stream never terminated")
        .reason
}

#[tokio::test]
async fn stalled_client_cannot_grow_the_buffer() {
    let (addr, mut handles) = serve(StreamRuntime::new(), Producer::Flood).await;
    let client = connect(addr).await; // and never read
    let handle = handles.recv().await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;

    let before = handle.metrics();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let after = handle.metrics();
    assert!(after.peak_bytes <= 64 * 1024 && after.peak_messages <= 16);
    assert_eq!(
        before.delivered, after.delivered,
        "backpressure did not stop it"
    );

    drop(client);
    assert!(matches!(
        reason(&handle).await,
        Reason::ConsumerDropped { .. }
    ));
}

#[tokio::test]
async fn client_leaving_while_nothing_is_being_sent_is_noticed() {
    let (addr, mut handles) = serve(StreamRuntime::new(), Producer::Silent).await;
    let mut client = connect(addr).await;
    read_until(&mut client, "hello").await;
    let handle = handles.recv().await.unwrap();
    drop(client);
    assert!(matches!(
        reason(&handle).await,
        Reason::ConsumerDropped { .. }
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_clients_disconnecting_mid_stream() {
    const CLIENTS: usize = 200;
    let runtime = StreamRuntime::new();
    let (addr, mut handles) = serve(runtime.clone(), Producer::Flood).await;
    let done = Arc::new(AtomicUsize::new(0));
    let clients: Vec<_> = (0..CLIENTS)
        .map(|i| {
            let done = done.clone();
            tokio::spawn(async move {
                let mut client = connect(addr).await;
                read_until(&mut client, "data: ").await;
                tokio::time::sleep(Duration::from_millis((i % 20) as u64)).await;
                done.fetch_add(1, Ordering::SeqCst);
            })
        })
        .collect();
    for c in clients {
        c.await.unwrap();
    }
    assert_eq!(done.load(Ordering::SeqCst), CLIENTS);
    for _ in 0..CLIENTS {
        let handle = handles.recv().await.unwrap();
        assert!(matches!(
            reason(&handle).await,
            Reason::ConsumerDropped { .. }
        ));
    }
    // The task count can trail `terminated()` by an instant.
    timeout(Duration::from_secs(10), async {
        while runtime.active_streams() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("stream tasks left running");
}

#[tokio::test]
async fn line_breaks_in_an_event_cannot_break_the_sse_framing() {
    let (addr, _handles) = serve(StreamRuntime::new(), Producer::Multiline).await;
    let mut client = connect(addr).await;
    let text = read_until(&mut client, "data: completed").await;
    // Cut out the first event and split it the way SSE clients do: `\r\n`,
    // `\n` and `\r` all end a line. Nothing may escape its `data:` field.
    let start = text.find("data: a").unwrap();
    let end = start + text[start..].find("\n\n").unwrap();
    let event = text[start..end].replace("\r\n", "\n").replace('\r', "\n");
    assert!(event.lines().all(|l| l.starts_with("data:")), "{event:?}");
    // Axum writes `\r\n` as two line ends, which adds one empty line.
    let data: Vec<_> = event.lines().map(|l| l["data:".len()..].trim()).collect();
    assert_eq!(data, ["a", "b", "", "c", "d"]);
}

#[tokio::test]
async fn panicking_mapping_function_still_cancels_the_producer() {
    let (addr, mut handles) = serve(StreamRuntime::new(), Producer::Poison).await;
    let mut client = connect(addr).await;
    let handle = handles.recv().await.unwrap();
    assert!(matches!(
        reason(&handle).await,
        Reason::ConsumerDropped { .. }
    ));
    // The connection is closed rather than left hanging.
    let mut rest = Vec::new();
    timeout(Duration::from_secs(10), client.read_to_end(&mut rest))
        .await
        .expect("connection left open")
        .ok();
}

/// Documents a limit: the stream ends on shutdown, but a client that never
/// reads keeps its TCP connection, which the library cannot close.
#[tokio::test]
async fn shutdown_ends_the_stream_of_a_stalled_client() {
    let runtime = StreamRuntime::new();
    let (addr, mut handles) = serve(runtime.clone(), Producer::Flood).await;
    let _client = connect(addr).await;
    let handle = handles.recv().await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let report = runtime.shutdown(Duration::from_secs(5)).await;
    assert!(!report.forced);
    assert!(matches!(reason(&handle).await, Reason::Shutdown { .. }));
    assert_eq!(handle.metrics().buffered_bytes, 0);
}
