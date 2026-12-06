# rustine

> Go-style concurrency for Rust: goroutines, MPMC channels, `select`, and `defer` — no async, no Tokio, no `unsafe`.

`rustine` gives you the parts of Go's concurrency model that are pleasant to use, built on Rust's standard library primitives (`Mutex`, `Condvar`, `Arc`, `thread`). Everything is safe Rust. Everything blocks. There is no runtime to initialize and no `Future` to poll.

Requires Rust 1.85+ (edition 2024).

## Install

```toml
[dependencies]
rustine = "0.1"
```

## The Go → rustine mapping

| Go                          | rustine                                   |
|-----------------------------|-------------------------------------------|
| `go f()`                    | `go!(move \|\| { f(); })`                 |
| `make(chan T)`              | `chan!(T)`                                |
| `make(chan T, n)`           | `chan!(T, n)`                             |
| `ch <- v`                   | `tx.send(v)`                              |
| `<-ch`                      | `rx.recv()`                               |
| `for v := range ch`         | `for v in rx`                             |
| `close(ch)`                 | `tx.close()`                              |
| `select { case v := <-ch }` | `select! { v = rx => { ... } }`           |
| `select { default: ... }`   | `select! { ..., _ => { ... } }`           |
| `defer f()`                 | `defer!({ f(); });`                       |
| `wg.Add / wg.Wait`          | `runtime::JoinSet`                        |

## Example

```rust
use rustine::prelude::*;

fn main() {
    let (tx, rx) = chan!(i32, 4);

    let producer = go!(move || {
        for i in 0..10 {
            tx.send(i);
        }
        tx.close();
    });

    let consumer = go!(move || {
        for v in rx {
            println!("got {v}");
        }
    });

    producer.join().unwrap();
    consumer.join().unwrap();
}
```

### `select!`

```rust
use rustine::prelude::*;

fn main() {
    let (tx_a, rx_a) = chan!(i32, 1);
    let (_tx_b, rx_b) = chan!(i32, 1);
    tx_a.send(1);

    let label = select! {
        v = rx_a => { format!("a: {v}") },
        v = rx_b => { format!("b: {v}") },
        _ => { "nothing ready".to_string() }
    };
    println!("{label}");
}
```

## Features

- **MPMC channels** — multiple senders and receivers. Unbuffered channels rendezvous: `send` returns only once a receiver has taken the value. Buffered channels block only when full.
- **Go close semantics** — `close()` is idempotent and sticky. Receivers drain buffered values first, then see `Closed`. `send()` on a closed channel panics; use `send_checked()` to get a `Result` instead.
- **Non-blocking send** — `try_send()` never blocks and returns `TrySendError::{Full, Closed}`. On an unbuffered channel it succeeds only if a receiver is already waiting.
- **Disconnect detection** — when every `Receiver` is dropped, blocked and future sends fail; when every `Sender` is dropped (or the channel is closed), receivers drain then see `Closed`.
- **Fair `select!`** — arms are polled in random order on each wake, so no channel starves. No busy-waiting: a blocked `select!` parks on a condvar and is woken by channel state changes.
- **`select!` is an expression** — it evaluates to the chosen arm's value (all arms must have the same type). Arm bodies run in your scope, so `break`, `continue`, `return`, `?` and shared `&mut` captures work.
- **`defer!`** — LIFO cleanup on scope exit, also on panic unwinding.
- **`JoinSet`** — spawn N goroutines and join them all. `join_all()` panics if a child panicked; `join_all_results()` returns each result.
- **`CloseOnDrop`** — a `Sender` wrapper that closes its channel when dropped.

## Caveats

- **`go!` requires `move`** on the closure: spawned work must be `'static`.
- **`select!` supports receive arms only** (no send arms, no timeout arm yet), with at most 16 arms. The catch-all is `_`, not `default`, because `default` is an ordinary identifier to `macro_rules!`.
- **`select!` without `_` panics** if every channel is closed (Go would deadlock; panicking makes the bug loud). With a `_` arm, `_` runs when nothing is ready, including when all channels are closed.
- **`defer!` is statement-only.** Write `defer!(...);`, not `let _g = defer!(...);`. If a deferred block panics while the thread is already unwinding, the process aborts.
- **Currently OS-thread-backed.** `go!` spawns a real OS thread (~2 MB virtual stack by default). Fine for hundreds to low thousands of goroutines, not for millions. `go!` panics if the OS refuses a thread; use `runtime::try_spawn` to handle that.
- **Dropping a `JoinHandle` or `JoinSet` detaches** its goroutines.

## What this is *not*

- Not an async runtime: no `Future`, no event loop, no I/O.
- Not a scheduler: no M:N multiplexing and no work stealing.
- Not a replacement for `rayon` (data parallelism), `tokio` (async I/O), or `crossbeam` (lock-free structures).

If you want Go-shaped blocking concurrency in synchronous Rust, this is it.

## Testing

```bash
cargo test
cargo test --release
cargo clippy --all-targets -- -D warnings
```

The suite covers buffered and unbuffered semantics, close-drains-then-closed, disconnect handling, many senders on an unbuffered channel, an MPMC stress test, `select!` fairness, `break`/shared-`&mut` arms, lost-wakeup stress, selector-registration bounds, `defer!` ordering and `JoinSet`.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT) at your option.
