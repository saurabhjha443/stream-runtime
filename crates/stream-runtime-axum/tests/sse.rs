//! The SSE adapter, through an Axum router and over a real TCP connection.

use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::Request;
use axum::response::IntoResponse;
use axum::response::sse::Event;
use axum::routing::get;
use http_body_util::BodyExt;
use stream_runtime::{Reason, StreamHandle, StreamRuntime};
use stream_runtime_axum::{sse, sse_with_end};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tower::ServiceExt;

async fn body_text(response: axum::response::Response) -> String {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn events_are_followed_by_an_end_event() {
    let runtime = StreamRuntime::new();
    let (consumer, _handle) = runtime.stream::<String>().spawn(|tx| async move {
        tx.send("a".to_string()).await?;
        tx.send("b".to_string()).await?;
        Ok(())
    });

    let response = sse(consumer, |s| Event::default().data(s)).into_response();
    assert_eq!(response.headers()["content-type"], "text/event-stream");
    assert_eq!(
        body_text(response).await,
        "data: a\n\ndata: b\n\nevent: end\ndata: completed\n\n"
    );
}

#[tokio::test]
async fn end_event_does_not_leak_the_producer_error() {
    let runtime = StreamRuntime::new();
    let (consumer, _handle) = runtime
        .stream::<String>()
        .spawn(|_tx| async move { Err("secret internal address".into()) });

    let response = sse(consumer, |s| Event::default().data(s)).into_response();
    let body = body_text(response).await;
    assert_eq!(body, "event: end\ndata: producer_failed\n\n");
}

#[tokio::test]
async fn end_event_can_be_left_out() {
    let runtime = StreamRuntime::new();
    let (consumer, _handle) = runtime.stream::<String>().spawn(|tx| async move {
        tx.send("a".to_string()).await?;
        Ok(())
    });

    let response = sse_with_end(consumer, |s| Event::default().data(s), |_| None).into_response();
    assert_eq!(body_text(response).await, "data: a\n\n");
}

/// An endless producer behind `/`, reporting each stream's handle.
fn endless_app(runtime: StreamRuntime, handles: mpsc::UnboundedSender<StreamHandle>) -> Router {
    Router::new().route(
        "/",
        get(move || {
            let runtime = runtime.clone();
            let handles = handles.clone();
            async move {
                let (consumer, handle) =
                    runtime
                        .stream::<String>()
                        .max_messages(4)
                        .spawn(|tx| async move {
                            loop {
                                tx.send("tick".to_string()).await?;
                                // Watching the cancel here lets the producer
                                // return by itself rather than be dropped.
                                tx.run_until_cancelled(tokio::time::sleep(Duration::from_millis(
                                    5,
                                )))
                                .await;
                            }
                        });
                handles.send(handle).unwrap();
                sse(consumer, |s| Event::default().data(s))
            }
        }),
    )
}

#[tokio::test]
async fn dropping_the_response_body_cancels_the_producer() {
    let (handle_tx, mut handle_rx) = mpsc::unbounded_channel();
    let app = endless_app(StreamRuntime::new(), handle_tx);

    let response = app
        .oneshot(Request::get("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let handle = handle_rx.recv().await.unwrap();
    let mut body = response.into_body();
    assert!(body.frame().await.is_some());
    drop(body);

    let t = handle.terminated().await;
    assert!(matches!(
        t.reason,
        Reason::ConsumerDropped { forced: false }
    ));
}

#[tokio::test]
async fn closing_the_tcp_connection_cancels_the_producer() {
    let (handle_tx, mut handle_rx) = mpsc::unbounded_channel();
    let app = endless_app(StreamRuntime::new(), handle_tx);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move { axum::serve(listener, app).await });

    let mut client = TcpStream::connect(addr).await.unwrap();
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut buf = [0u8; 256];
    assert!(client.read(&mut buf).await.unwrap() > 0);
    let handle = handle_rx.recv().await.unwrap();
    drop(client); // the browser tab closes

    let t = tokio::time::timeout(Duration::from_secs(10), handle.terminated())
        .await
        .expect("disconnect was not noticed");
    assert!(matches!(t.reason, Reason::ConsumerDropped { .. }));
    server.abort();
}
