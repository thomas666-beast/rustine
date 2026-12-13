//! Run with: cargo run --example fibonacci
//!
//! Go's fibonacci/select example, using a send arm in `select!`.

use rustine::prelude::*;

fn fibonacci(c: Sender<u64>, quit: Receiver<i32>) {
    let (mut x, mut y) = (0u64, 1u64);
    loop {
        select! {
            c <- x => { (x, y) = (y, x + y); },
            _q = quit => { println!("quit"); return; }
        }
    }
}

fn main() {
    let (c_tx, c_rx) = chan!(u64);
    let (quit_tx, quit_rx) = chan!(i32);
    go!(move || {
        for _ in 0..10 {
            println!("{}", c_rx.recv().unwrap());
        }
        quit_tx.send(0);
    });
    fibonacci(c_tx, quit_rx);
}
