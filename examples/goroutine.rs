//! Run with: cargo run --example goroutine
//!
//! The simplest Go-style pattern: spawn a goroutine, have it send a value,
//! receive that value on the main thread.

use rustine::prelude::*;

fn main() {
    let (tx, rx) = chan!(&'static str);

    // Spawn a goroutine. `move` is required by Rust for `'static` closures.
    go!(move || {
        tx.send("hello from goroutine");
    });

    // Block until the goroutine sends.
    let msg = rx.recv().unwrap();
    println!("main received: {msg}");
}
