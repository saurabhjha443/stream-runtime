//! Producer and finalizer panics are caught and recorded, never propagated.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::Chunk;
use stream_runtime::{FinalizerFailure, Next, Reason, StreamObserver, StreamRuntime};

#[tokio::test]
async fn producer_panic_with_str_payload_is_captured() {
    let rt = StreamRuntime::new();
    let (mut consumer, handle) = rt.stream::<Chunk>().spawn(|tx| async move {
        tx.send(Chunk::new(1)).await?;
        panic!("boom");
    });

    // The one buffered event is still delivered before the end.
    assert!(matches!(consumer.recv().await, Next::Item(_)));
    match consumer.recv().await {
        Next::End(t) => match t.reason {
            Reason::ProducerPanicked(msg) => assert_eq!(msg, "boom"),
            other => panic!("unexpected reason: {other:?}"),
        },
        Next::Item(_) => panic!("expected end"),
    }
    assert!(handle.terminated().await.reason.as_str() == "producer_panicked");
}

#[tokio::test]
async fn producer_panic_with_string_payload_is_captured() {
    let rt = StreamRuntime::new();
    let (_consumer, handle) = rt.stream::<Chunk>().spawn(|_tx| async move {
        let detail = format!("bad input: {}", 42);
        panic!("{detail}");
    });
    let t = handle.terminated().await;
    match t.reason {
        Reason::ProducerPanicked(msg) => assert_eq!(msg, "bad input: 42"),
        other => panic!("unexpected reason: {other:?}"),
    }
}

#[tokio::test]
async fn non_string_panic_payload_gets_placeholder_message() {
    let rt = StreamRuntime::new();
    let (_consumer, handle) = rt.stream::<Chunk>().spawn(|_tx| async move {
        std::panic::panic_any(42i32);
        #[allow(unreachable_code)]
        Ok(())
    });
    let t = handle.terminated().await;
    match t.reason {
        Reason::ProducerPanicked(msg) => assert_eq!(msg, "non-string panic payload"),
        other => panic!("unexpected reason: {other:?}"),
    }
}

#[tokio::test]
async fn finalizer_panic_is_reported_and_does_not_change_reason() {
    #[derive(Default)]
    struct Obs {
        failures: std::sync::Mutex<Vec<FinalizerFailure>>,
    }
    impl StreamObserver for Obs {
        fn finalizer_failed(&self, _id: stream_runtime::StreamId, failure: FinalizerFailure) {
            self.failures.lock().unwrap().push(failure);
        }
    }
    let obs = Arc::new(Obs::default());
    let rt = StreamRuntime::builder()
        .observer(ObsRef(obs.clone()))
        .build();

    struct ObsRef(Arc<Obs>);
    impl StreamObserver for ObsRef {
        fn finalizer_failed(&self, id: stream_runtime::StreamId, failure: FinalizerFailure) {
            self.0.finalizer_failed(id, failure);
        }
    }

    let (_consumer, handle) = rt
        .stream::<Chunk>()
        .finalizer(|_t| async move { panic!("finalizer exploded") })
        .spawn(|_tx| async move { Ok(()) });

    let t = handle.terminated().await;
    assert!(t.reason.is_completed());
    assert_eq!(
        obs.failures.lock().unwrap().as_slice(),
        [FinalizerFailure::Panicked]
    );
}

#[tokio::test(start_paused = true)]
async fn finalizer_timeout_is_reported_and_does_not_change_reason() {
    #[derive(Default)]
    struct Obs(AtomicUsize);
    impl StreamObserver for Obs {
        fn finalizer_failed(&self, _id: stream_runtime::StreamId, failure: FinalizerFailure) {
            assert_eq!(failure, FinalizerFailure::TimedOut);
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }
    let obs = Arc::new(Obs::default());

    struct ObsRef(Arc<Obs>);
    impl StreamObserver for ObsRef {
        fn finalizer_failed(&self, id: stream_runtime::StreamId, failure: FinalizerFailure) {
            self.0.finalizer_failed(id, failure);
        }
    }

    let rt = StreamRuntime::builder()
        .finalizer_timeout(Duration::from_millis(50))
        .observer(ObsRef(obs.clone()))
        .build();

    let (_consumer, handle) = rt
        .stream::<Chunk>()
        .finalizer(|_t| async move {
            std::future::pending::<()>().await;
        })
        .spawn(|_tx| async move { Ok(()) });

    let t = handle.terminated().await;
    assert!(t.reason.is_completed());
    assert_eq!(obs.0.load(Ordering::SeqCst), 1);
}
