# rustine

> Go-style concurrency for Rust: goroutines, MPMC channels, `select`, and `defer` — no async, no Tokio, no `unsafe` in user code.

`rustine` gives you the parts of Go's concurrency model that are pleasant to use, built on Rust's standard library primitives (`Mutex`, `Condvar`, `Arc`, `thread`). Everything is safe Rust. Everything blocks. There is no runtime to initialize, no `#[tokio::main]`, no `Future` to poll.

## Install

```toml
[dependencies]
rustine = "0.1"
```

## The Go → rustine mapping

| Go                          | rustine                              |
|-----------------------------|--------------------------------------|
| `go f()`                    | `go!(move \|\| { f(); })`            |
| `make(chan T)`              | `chan!(T)`                           |
| `make(chan T, n)`           | `chan!(T, n)`                        |
| `ch <- v`                   | `tx.send(v)`                         |
| `<-ch`                      | `rx.recv()`                          |
| `close(ch)`                 | `tx.close()`                         |
| `select { case ... }`       | `select! { v = rx => { ... } }`      |
| `select { default: ... }`   | `select! { ..., _ => { ... } }`      |
| `defer f()`                 | `defer!({ f(); });`                  |
| `wg.Add / wg.Wait`          | `runtime::JoinSet`                   |

## Example

```rust
use rustine::prelude::*;

fn main() {
    let (tx, rx) = chan!(i32, 4);

    // Producer goroutine.
    go!(move || {
        for i in 0..10 {
            tx.send(i);
        }
        tx.close();
    });

    // Consumer goroutine.
    go!(move || {
        for v in rx {
            println!("got {v}");
        }
    });
}
```

## Features

- **MPMC channels** — multiple senders and multiple receivers, unlike `std::sync::mpsc`. Unbuffered channels rendezvous; buffered channels block only when full.
- **Go close semantics** — `close()` is sticky; receivers drain remaining buffered values first, then observe `Closed`. `send()` on a closed channel panics, matching Go.
- **Fair `select!`** — random arm order on each wake, so no channel starves. Catch-all arm via `_ => { ... }` (Go's `default`). No busy-wait; blocked selectors park on a condvar and are woken by channel state changes.
- **`defer!`** — LIFO cleanup on scope exit, runs on panic too.
- **`JoinSet`** — spawn N goroutines, join all at scope end.
- **`CloseOnDrop`** — a `Sender` that closes its channel when dropped.

## Caveats

- **`go!` requires `move`** on the closure. This is a Rust language requirement for spawning `'static` work, not a rustine design choice.
- **`select!`'s catch-all is `_`, not `default`.** `default` is an ordinary identifier to `macro_rules!` and causes a parse ambiguity; `_` is unambiguous and matches the `match` idiom.
- **Each `select!` arm must own its `&mut` captures.** Two arms cannot share a `&mut` local — wrap in `Cell`/`RefCell`/`AtomicXxx` if multiple arms need to mutate the same thing.
- **All-closed `select!` panics.** Go would deadlock; rustine panics with `"select! on all-closed channels"` so the bug is loud.
- **`defer!` is statement-only.** Write `defer!(...);`, not `let _g = defer!(...);`.
- **Currently OS-thread-backed.** `go!` spawns a real OS thread per goroutine (~8 MB virtual stack). Fine for hundreds to low thousands of goroutines; not for millions. A coroutine executor is on the roadmap but not implemented.

## What this is *not*

- Not an async runtime. It doesn't play with `Future`, it doesn't have an event loop, it doesn't do I/O.
- Not a scheduler. There is no M:N multiplexing, no work stealing, no parking of blocked tasks on a smaller thread pool.
- Not a replacement for `rayon` (data parallelism), `tokio` (async I/O), or `crossbeam` (lock-free data structures). It's a *channel and goroutine* layer, closer in spirit to Go's `sync` + `go` statements than to any Rust async stack.

If you need any of those, use the library designed for it. If you want Go-shaped blocking concurrency in synchronous Rust, this is it.

## Testing

```bash
cargo test
cargo test --release
cargo clippy --all-targets -- -D warnings
```

26 tests, including:
- Buffered and unbuffered send/recv semantics
- Close-drains-then-reports-closed
- Panic on send-after-close
- MPMC stress test (4 senders × 4 receivers × 1000 messages)
- `select!` fairness over 200 runs
- Lost-wakeup stress test (1000 iterations of selector-wakes-on-send)
- `defer!` LIFO ordering and scope-exit semantics

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT License](LICENSE-MIT) at your option.
