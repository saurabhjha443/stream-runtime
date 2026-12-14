//! Child tasks started through `Emitter::spawn` follow the stream's lifetime.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::Chunk;
use stream_runtime::StreamRuntime;

#[tokio::test(start_paused = true)]
async fn children_are_cancelled_then_aborted_with_the_stream() {
    let rt = StreamRuntime::new();
    let child_saw_cancel = Arc::new(AtomicBool::new(false));
    let flag = child_saw_cancel.clone();

    let (consumer, handle) = rt
        .stream::<Chunk>()
        .grace(Duration::from_millis(100))
        .spawn(move |tx| async move {
            let child_token = tx.child_token();
            let flag = flag.clone();
            let _child = tx.spawn(async move {
                child_token.cancelled().await;
                flag.store(true, Ordering::SeqCst);
                // Keeps running past its own cancellation signal, so it must
                // be aborted at the hard stop rather than waited on forever.
                std::future::pending::<()>().await;
            });
            tx.cancelled().await;
            std::future::pending::<()>().await;
            Ok(())
        });

    drop(consumer);
    let t = handle.terminated().await;
    assert!(t.reason.is_forced());
    assert!(child_saw_cancel.load(Ordering::SeqCst));
}

#[tokio::test]
async fn finished_children_do_not_block_completion() {
    use stream_runtime::Next;

    let rt = StreamRuntime::new();
    let (mut consumer, handle) = rt.stream::<Chunk>().spawn(|tx| async move {
        for i in 0..5u8 {
            let tx2 = tx.clone();
            tx.spawn(async move {
                let _ = tx2.id();
                let _: u8 = i;
            });
        }
        tx.send(Chunk::new(1)).await?;
        Ok(())
    });
    assert!(matches!(consumer.recv().await, Next::Item(_)));
    assert!(handle.terminated().await.reason.is_completed());
}

#[tokio::test(start_paused = true)]
async fn children_share_the_producers_grace_period() {
    let rt = StreamRuntime::new();
    let (consumer, handle) =
        rt.stream::<Chunk>()
            .grace(Duration::from_secs(10))
            .spawn(|tx| async move {
                tx.spawn(std::future::pending::<()>());
                tx.cancelled().await;
                // Uses most of the grace period before returning.
                tokio::time::sleep(Duration::from_secs(8)).await;
                Ok(())
            });
    tokio::task::yield_now().await;

    let started = tokio::time::Instant::now();
    drop(consumer);
    handle.terminated().await;
    // The child is aborted at the hard stop, not one grace period after the
    // producer returned.
    assert!(
        started.elapsed() < Duration::from_secs(11),
        "{:?}",
        started.elapsed()
    );
}
