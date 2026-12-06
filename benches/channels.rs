//! Run with: cargo bench
//!
//! Each iteration spawns its own threads, so thread start-up cost is included
//! equally for every library. Compare the *relative* numbers.

use std::hint::black_box;
use std::sync::mpsc;
use std::thread;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};

const N: u64 = 100_000;
const ROUNDS: u64 = 10_000;
const CAP: usize = 1024;

fn buffered_1p1c(c: &mut Criterion) {
    let mut g = c.benchmark_group("buffered_1p1c");
    g.throughput(Throughput::Elements(N));

    g.bench_function("rustine", |b| {
        b.iter(|| {
            let (tx, rx) = rustine::chan::channel::<u64>(CAP);
            let p = thread::spawn(move || {
                for i in 0..N {
                    tx.send(i);
                }
            });
            let mut sum = 0u64;
            for _ in 0..N {
                sum += rx.recv().unwrap();
            }
            p.join().unwrap();
            black_box(sum)
        })
    });

    g.bench_function("std_mpsc", |b| {
        b.iter(|| {
            let (tx, rx) = mpsc::sync_channel::<u64>(CAP);
            let p = thread::spawn(move || {
                for i in 0..N {
                    tx.send(i).unwrap();
                }
            });
            let mut sum = 0u64;
            for _ in 0..N {
                sum += rx.recv().unwrap();
            }
            p.join().unwrap();
            black_box(sum)
        })
    });

    g.bench_function("crossbeam", |b| {
        b.iter(|| {
            let (tx, rx) = crossbeam_channel::bounded::<u64>(CAP);
            let p = thread::spawn(move || {
                for i in 0..N {
                    tx.send(i).unwrap();
                }
            });
            let mut sum = 0u64;
            for _ in 0..N {
                sum += rx.recv().unwrap();
            }
            p.join().unwrap();
            black_box(sum)
        })
    });

    g.bench_function("flume", |b| {
        b.iter(|| {
            let (tx, rx) = flume::bounded::<u64>(CAP);
            let p = thread::spawn(move || {
                for i in 0..N {
                    tx.send(i).unwrap();
                }
            });
            let mut sum = 0u64;
            for _ in 0..N {
                sum += rx.recv().unwrap();
            }
            p.join().unwrap();
            black_box(sum)
        })
    });

    g.finish();
}

fn unbuffered_pingpong(c: &mut Criterion) {
    let mut g = c.benchmark_group("unbuffered_pingpong");
    g.throughput(Throughput::Elements(ROUNDS));

    g.bench_function("rustine", |b| {
        b.iter(|| {
            let (req_tx, req_rx) = rustine::chan::channel::<u64>(0);
            let (resp_tx, resp_rx) = rustine::chan::channel::<u64>(0);
            let server = thread::spawn(move || {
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
            black_box(sum)
        })
    });

    g.bench_function("std_mpsc", |b| {
        b.iter(|| {
            let (req_tx, req_rx) = mpsc::sync_channel::<u64>(0);
            let (resp_tx, resp_rx) = mpsc::sync_channel::<u64>(0);
            let server = thread::spawn(move || {
                for v in req_rx {
                    resp_tx.send(v + 1).unwrap();
                }
            });
            let mut sum = 0u64;
            for i in 0..ROUNDS {
                req_tx.send(i).unwrap();
                sum += resp_rx.recv().unwrap();
            }
            drop(req_tx);
            server.join().unwrap();
            black_box(sum)
        })
    });

    g.bench_function("crossbeam", |b| {
        b.iter(|| {
            let (req_tx, req_rx) = crossbeam_channel::bounded::<u64>(0);
            let (resp_tx, resp_rx) = crossbeam_channel::bounded::<u64>(0);
            let server = thread::spawn(move || {
                for v in req_rx {
                    resp_tx.send(v + 1).unwrap();
                }
            });
            let mut sum = 0u64;
            for i in 0..ROUNDS {
                req_tx.send(i).unwrap();
                sum += resp_rx.recv().unwrap();
            }
            drop(req_tx);
            server.join().unwrap();
            black_box(sum)
        })
    });

    g.bench_function("flume", |b| {
        b.iter(|| {
            let (req_tx, req_rx) = flume::bounded::<u64>(0);
            let (resp_tx, resp_rx) = flume::bounded::<u64>(0);
            let server = thread::spawn(move || {
                for v in req_rx {
                    resp_tx.send(v + 1).unwrap();
                }
            });
            let mut sum = 0u64;
            for i in 0..ROUNDS {
                req_tx.send(i).unwrap();
                sum += resp_rx.recv().unwrap();
            }
            drop(req_tx);
            server.join().unwrap();
            black_box(sum)
        })
    });

    g.finish();
}

/// Two producers feed two channels; one consumer selects over both.
/// The consumer keeps the original senders alive until it is done so a
/// finished producer never makes a channel look "closed" mid-run.
fn select_two_channels(c: &mut Criterion) {
    let mut g = c.benchmark_group("select_2_channels");
    g.throughput(Throughput::Elements(N));
    let half = N / 2;

    g.bench_function("rustine", |b| {
        b.iter(|| {
            let (tx_a, rx_a) = rustine::chan::channel::<u64>(64);
            let (tx_b, rx_b) = rustine::chan::channel::<u64>(64);
            let (pa, pb) = (tx_a.clone(), tx_b.clone());
            let ha = thread::spawn(move || {
                for i in 0..half {
                    pa.send(i);
                }
            });
            let hb = thread::spawn(move || {
                for i in 0..half {
                    pb.send(i);
                }
            });
            let mut sum = 0u64;
            for _ in 0..N {
                rustine::select! {
                    v = rx_a => { sum += v; },
                    v = rx_b => { sum += v; }
                }
            }
            ha.join().unwrap();
            hb.join().unwrap();
            drop((tx_a, tx_b));
            black_box(sum)
        })
    });

    g.bench_function("crossbeam", |b| {
        b.iter(|| {
            let (tx_a, rx_a) = crossbeam_channel::bounded::<u64>(64);
            let (tx_b, rx_b) = crossbeam_channel::bounded::<u64>(64);
            let (pa, pb) = (tx_a.clone(), tx_b.clone());
            let ha = thread::spawn(move || {
                for i in 0..half {
                    pa.send(i).unwrap();
                }
            });
            let hb = thread::spawn(move || {
                for i in 0..half {
                    pb.send(i).unwrap();
                }
            });
            let mut sum = 0u64;
            for _ in 0..N {
                crossbeam_channel::select! {
                    recv(rx_a) -> m => { sum += m.unwrap(); },
                    recv(rx_b) -> m => { sum += m.unwrap(); },
                }
            }
            ha.join().unwrap();
            hb.join().unwrap();
            drop((tx_a, tx_b));
            black_box(sum)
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
