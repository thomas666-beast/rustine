//! Park N goroutines on a channel and report time and memory.
//!
//!   cargo run --release --features coroutines --example many -- 10000
//!
//! (Memory is read from /proc, so it only reports on Linux.)

use std::time::Instant;

use rustine::prelude::*;
use rustine::sched::{run, yield_now};

fn rss_mib() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse::<u64>().ok())
        })
        .map_or(0, |kib| kib / 1024)
}

fn main() {
    let n: usize = std::env::args()
        .nth(1)
        .and_then(|a| a.parse().ok())
        .unwrap_or(10_000);
    let start = Instant::now();

    run(move || {
        let (tx, rx) = chan!(u8);
        let mut handles = Vec::with_capacity(n);
        for _ in 0..n {
            let rx = rx.clone();
            handles.push(go!(move || {
                let _ = rx.recv();
            }));
        }
        // One yield lets every spawned goroutine start and block on recv.
        yield_now();
        println!(
            "{n} goroutines parked: rss={} MiB, elapsed={:?}",
            rss_mib(),
            start.elapsed()
        );
        tx.close();
        for h in handles {
            h.join().unwrap();
        }
    });

    println!("all finished: elapsed={:?}", start.elapsed());
}
