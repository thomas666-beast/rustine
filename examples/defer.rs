//! Run with: cargo run --example defer
//!
//! `defer!` runs a block when the scope exits. Multiple `defer!`s run LIFO
//! (last registered, first run) — same as Go.

use rustine::prelude::*;

fn work() {
    println!("work: start");

    defer!({
        println!("work: cleanup A (registered first)");
    });
    defer!({
        println!("work: cleanup B (registered second)");
    });

    println!("work: doing stuff...");

    // Even if we return early, both defers run, in LIFO order.
}

fn main() {
    work();
    println!("main: done");
}
