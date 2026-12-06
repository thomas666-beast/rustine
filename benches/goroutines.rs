//! Channels running on goroutines (the scenarios mirror the Go benchmarks).
//! Run with: cargo bench --features coroutines --bench goroutines

use std::hint::black_box;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use rustine::prelude::*;
use rustine::sched::run;

const N: u64 = 100_000;
const ROUNDS: u64 = 10_000;
const CAP: usize = 1024;
const HALF: u64 = N / 2;

fn buffered_1p1c(c: &mut Criterion) {
    let mut g = c.benchmark_group("goroutines_buffered_1p1c");
    g.throughput(Throughput::Elements(N));
    g.bench_function("rustine", |b| {
        b.iter(|| {
            run(|| {
                let (tx, rx) = chan!(u64, CAP);
                let p = go!(move || {
                    for i in 0..N {
                        tx.send(i);
                    }
                });
                let mut sum = 0u64;
                for _ in 0..N {
                    sum += rx.recv().unwrap();
                }
                p.join().unwrap();
                black_box(sum);
            });
        })
    });
    g.finish();
}

fn unbuffered_pingpong(c: &mut Criterion) {
    let mut g = c.benchmark_group("goroutines_unbuffered_pingpong");
    g.throughput(Throughput::Elements(ROUNDS));
    g.bench_function("rustine", |b| {
        b.iter(|| {
            run(|| {
                let (req_tx, req_rx) = chan!(u64);
                let (resp_tx, resp_rx) = chan!(u64);
                let server = go!(move || {
                    for v in req_rx {
                        resp_tx.send(v + 1);
                    }
                });
                let mut sum = 0u64;
                for i in 0..ROUNDS {
                    req_tx.send(i);
                    sum += resp_rx.recv().unwrap();
                }
                drop(req_tx);
                server.join().unwrap();
                black_box(sum);
            });
        })
    });
    g.finish();
}

fn select_two_channels(c: &mut Criterion) {
    let mut g = c.benchmark_group("goroutines_select_2_channels");
    g.throughput(Throughput::Elements(N));

    g.bench_function("rustine", |b| {
        b.iter(|| {
            run(|| {
                let (tx_a, rx_a) = chan!(u64, 64);
                let (tx_b, rx_b) = chan!(u64, 64);
                let (pa, pb) = (tx_a.clone(), tx_b.clone());
                let ha = go!(move || {
                    for i in 0..HALF {
                        pa.send(i);
                    }
                });
                let hb = go!(move || {
                    for i in 0..HALF {
                        pb.send(i);
                    }
                });
                let mut sum = 0u64;
                for _ in 0..N {
                    select! {
                        v = rx_a => { sum += v; },
                        v = rx_b => { sum += v; }
                    }
                }
                ha.join().unwrap();
                hb.join().unwrap();
                drop((tx_a, tx_b));
                black_box(sum);
            });
        })
    });
    g.finish();
}

criterion_group!(
    benches,
    buffered_1p1c,
    unbuffered_pingpong,
    select_two_channels
);
criterion_main!(benches);
