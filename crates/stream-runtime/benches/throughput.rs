//! Throughput benchmarks: a skeleton to grow as the runtime is tuned.
//!
//! Run with `cargo bench -p stream-runtime`.

// The `criterion_group!` macro generates a function without docs.
#![allow(missing_docs)]

use std::hint::black_box;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use futures_util::StreamExt;
use stream_runtime::{Delivery, Event, Limits, StreamRuntime, channel};

const PAYLOAD: usize = 32;

#[derive(Clone)]
struct Progress(#[allow(dead_code)] u32);

impl Event for Progress {
    fn size(&self) -> usize {
        4
    }
    fn delivery(&self) -> Delivery {
        Delivery::Coalesce(0)
    }
}

fn managed(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");
    let mut group = c.benchmark_group("managed_send_recv");
    for &capacity in &[1usize, 16, 256] {
        let n: u64 = 10_000;
        group.throughput(Throughput::Elements(n));
        group.bench_with_input(
            BenchmarkId::from_parameter(capacity),
            &capacity,
            |b, &cap| {
                b.to_async(&rt).iter(|| async move {
                    let runtime = StreamRuntime::new();
                    let (mut consumer, _handle) = runtime
                        .stream::<Vec<u8>>()
                        .max_messages(cap)
                        .spawn(move |tx| async move {
                            for _ in 0..n {
                                tx.send(vec![0u8; PAYLOAD]).await?;
                            }
                            Ok(())
                        });
                    let mut count = 0u64;
                    while let Some(item) = consumer.next().await {
                        black_box(item);
                        count += 1;
                    }
                    assert_eq!(count, n);
                });
            },
        );
    }
    group.finish();
}

fn channel_mode(c: &mut Criterion) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");
    let n: u64 = 10_000;
    let mut group = c.benchmark_group("channel_send_recv");
    group.throughput(Throughput::Elements(n));
    group.bench_function("cap_64", |b| {
        b.to_async(&rt).iter(|| async move {
            let (tx, mut rx, _h) = channel::<Vec<u8>>(Limits::new(64, 1 << 20));
            let producer = tokio::spawn(async move {
                for _ in 0..n {
                    tx.send(vec![0u8; PAYLOAD]).await.ok();
                }
                tx.complete();
            });
            while let Some(item) = rx.next().await {
                black_box(item);
            }
            producer.await.expect("producer");
        });
    });
    group.finish();
}

fn coalesce(c: &mut Criterion) {
    c.bench_function("coalesce_try_send_full_buffer", |b| {
        let (tx, _rx, _h) = channel::<Progress>(Limits::new(1, 1024));
        tx.try_send(Progress(0)).expect("first send");
        let mut i = 0u32;
        b.iter(|| {
            i = i.wrapping_add(1);
            tx.try_send(black_box(Progress(i))).ok();
        });
    });
}

criterion_group!(benches, managed, channel_mode, coalesce);
criterion_main!(benches);
