//! Run with: cargo bench --features coroutines --bench sched

use std::cell::Cell;
use std::hint::black_box;
use std::rc::Rc;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use rustine::sched::{run, spawn, yield_now};

const SWITCHES: u64 = 100_000;
const SPAWNS: u64 = 10_000;

/// Two goroutines alternate via yield_now: measures a context switch plus queue ops.
fn switch(c: &mut Criterion) {
    let mut g = c.benchmark_group("sched");
    g.throughput(Throughput::Elements(SWITCHES * 2));
    g.bench_function("yield_switch", |b| {
        b.iter(|| {
            let n = Rc::new(Cell::new(0u64));
            let n2 = n.clone();
            run(move || {
                for _ in 0..2 {
                    let n = n2.clone();
                    spawn(move || {
                        for _ in 0..SWITCHES {
                            n.set(n.get() + 1);
                            yield_now();
                        }
                    });
                }
            });
            black_box(n.get())
        })
    });
    g.finish();
}

/// Create, run and finish many goroutines.
fn spawn_many(c: &mut Criterion) {
    let mut g = c.benchmark_group("sched");
    g.throughput(Throughput::Elements(SPAWNS));
    g.bench_function("spawn_10k", |b| {
        b.iter(|| {
            let n = Rc::new(Cell::new(0u64));
            let n2 = n.clone();
            run(move || {
                for _ in 0..SPAWNS {
                    let n = n2.clone();
                    spawn(move || n.set(n.get() + 1));
                }
            });
            black_box(n.get())
        })
    });
    g.finish();
}

fn spawn_reused(c: &mut Criterion) {
    let mut g = c.benchmark_group("sched");
    g.throughput(Throughput::Elements(SPAWNS));
    g.bench_function("spawn_reused_10k", |b| {
        b.iter(|| {
            let n = Rc::new(Cell::new(0u64));
            let n2 = n.clone();
            run(move || {
                for _ in 0..SPAWNS {
                    let n = n2.clone();
                    spawn(move || n.set(n.get() + 1));
                    yield_now();
                }
            });
            black_box(n.get())
        })
    });
    g.finish();
}

criterion_group!(benches, switch, spawn_many, spawn_reused);
criterion_main!(benches);
