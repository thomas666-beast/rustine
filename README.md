# rustine

> ## ⚠️ Research project: not for production
>
> `rustine` is an **experiment**. It exists to study how close a Rust library can get to (or beat) Go's goroutines and channels in raw speed. It is not audited, not stable, has no API guarantees, uses `unsafe` code in the scheduler, and lacks features production code needs (multi-core scheduling, preemption, growable stacks). **Do not use it in production.** Benchmarks below were taken in a noisy virtual machine and should be read as rough indications, not as claims.

Go-style concurrency for Rust: goroutines (`go!`), channels, `select!` (receive and send arms), `WaitGroup`, `defer!`, `sleep` and `after`, running on a small hand-built coroutine scheduler.

---

## Contents

1. [Goals and non-goals](#goals-and-non-goals)
2. [Status](#status)
3. [Features](#features)
4. [Building and feature flags](#building-and-feature-flags)
5. [Quick start](#quick-start)
6. [Examples](#examples)
7. [How it works](#how-it-works)
8. [Benchmarks](#benchmarks)
9. [Detailed comparison with Go](#detailed-comparison-with-go)
10. [Limitations](#limitations)
11. [Platform support](#platform-support)
12. [Lessons learned](#lessons-learned)
13. [Running tests and benchmarks](#running-tests-and-benchmarks)
14. [Roadmap](#roadmap)
15. [License](#license)

---

## Goals and non-goals

**Goal.** Find out whether Rust can match or beat Go's goroutine and channel performance, and where the costs actually are. Every design choice was tested against a benchmark, and some were reverted when they made things slower.

**Non-goals.**

- Replacing `tokio`, `async-std`, `crossbeam` or the Go runtime.
- Being production-ready or API-stable.
- Reproducing every Go feature (see [Limitations](#limitations)).

## Status

| Area | State |
|---|---|
| Goroutines on a single-threaded coroutine scheduler | Working (`coroutines` feature) |
| Channels with waiter-based blocking | Working |
| `select!` with receive arms and a `_` default arm | Working |
| `select!` with send arms (`c <- x`) | Working, with one limit: a send arm only sees receivers parked in a plain `recv` (see [Limitations](#limitations)) |
| `WaitGroup`, `defer!` | Working |
| `sleep`, `after`, timers | Working |
| Deadlock detection ("all goroutines are asleep") | Working |
| Multi-core scheduling | **Not implemented** |
| Preemption | **Not implemented** |
| Growable stacks | **Not implemented** |
| Platforms | Linux tested; other Unix systems untested; Windows unsupported with `coroutines` |

## Features

- **`go!`** starts a goroutine on the scheduler.
- **Channels** that block by parking the goroutine, not by spinning or blocking the OS thread.
- **`select!`** over several channel operations, with Go's syntax for both directions. It polls every arm first and only registers a selector if none is ready. Arm bodies run in the caller's scope, so `break`, `continue`, `return` and `?` work inside them.
- **`WaitGroup`** with `add`, `done` and `wait`, like Go's `sync.WaitGroup`.
- **`defer!`** runs a block when the enclosing scope exits.
- **`sleep(duration)`** parks only the calling goroutine; others keep running.
- **`after(duration)`** gives a timer-driven wakeup.
- **Deadlock detection** like Go's: if goroutines are alive but none can run and no timer is pending, `run` panics with an "all goroutines are asleep - deadlock!" message. It can be turned off for programs where other OS threads may still wake goroutines.
- **Thread-safe wakers.** A `Waker` is `Send + Sync`, so any OS thread can wake a parked goroutine.

## Building and feature flags

```toml
[dependencies]
rustine = { path = ".", features = ["coroutines"] }
```

The `coroutines` feature enables the scheduler and pulls in two optional dependencies:

- [`corosensei`](https://crates.io/crates/corosensei) for stackful coroutines (the context switch).
- [`libc`](https://crates.io/crates/libc) for the stack arena (`mmap`, `mprotect`, `madvise`).

```
cargo build --features coroutines
cargo test  --features coroutines
```

## Quick start

The scheduler can be used directly. This example is built from the public functions in `sched`:

```rust
use rustine::sched;

fn main() {
    sched::run(|| {
        sched::spawn(|| {
            println!("hello from a goroutine");
            sched::yield_now();
            println!("back again");
        });

        sched::spawn(|| {
            sched::sleep(std::time::Duration::from_millis(10));
            println!("slept without blocking anyone else");
        });
    });
}
```

`run` returns when every goroutine has finished. Closures passed to `spawn` do **not** need to be `Send`, because a goroutine never leaves the thread that created it.

The `go!` macro, channels and `select!` sit on top of this. Here is Go's Fibonacci-with-`select` example (`examples/fibonacci.rs`):

```rust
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
```

### `select!` syntax

```rust
select! {
    v = rx => { /* received v */ },
    tx <- value => { /* value was sent */ },
    _ => { /* nothing ready; the macro never blocks when this arm exists */ }
}
```

- The value in a send arm is evaluated once, before any arm is polled, as in Go.
- The channel in a send arm must be a plain identifier (bind a field to a local first).
- Without a `_` arm the macro blocks, and panics if every channel is closed.
- Sending on a closed channel panics, as in Go.
- At most 16 arms.

## Examples

```
cargo run --release --features coroutines --example defer
cargo run --release --features coroutines --example goroutine
cargo run --release --features coroutines --example say
cargo run --release --features coroutines --example fibonacci
cargo run --release --features coroutines --example many -- 10000
```

`say` is Go's `say("world")` / `say("hello")` program using `WaitGroup`. Note that the order of "hello" and "world" within each 100 ms tick is not guaranteed, as in Go.

---

## How it works

### 1. Coroutines, not OS threads

Each goroutine is a stackful coroutine from `corosensei`. Switching between goroutines saves and restores a few registers on the same OS thread, with no system call and no kernel scheduler involved. A switch costs about 12 ns in our benchmark.

### 2. A single-threaded run loop

One worker thread owns every coroutine. Its loop does this:

1. Fire any expired timers.
2. Move wakeups that arrived from other threads (the inbox) onto the ready queue.
3. Pop the next ready goroutine and resume it.
4. When it suspends, either re-queue it (yield), leave it parked (blocked), or reclaim its stack (finished).
5. If nothing is ready, sleep on a condition variable until the earliest timer or a cross-thread wakeup, or report a deadlock.

Because one thread owns all coroutines, goroutine closures can hold `!Send` values like `Rc` safely.

### 3. Park and wake

A blocked goroutine **parks**: it suspends and is *not* put back on the ready queue. A `Waker` makes it runnable again. Each goroutine has an atomic state:

| State | Meaning |
|---|---|
| `QUEUED` | In the ready queue |
| `RUNNING` | Being resumed right now |
| `PARKED` | Waiting for a wake |
| `NOTIFIED` | A wake arrived while it was still running |
| `DONE` | Finished; its slab index may be reused |

`NOTIFIED` is what prevents lost wakeups: if a wake arrives between taking a waker and calling `park`, the goroutine skips sleeping and re-queues itself. A stale waker for a finished goroutine can never wake a different goroutine that reuses its slot, because a `DONE` handle never schedules again (covered by a test).

### 4. Cheap wakeups

- A wake from the same worker thread pushes directly onto the ready queue with no lock.
- A wake from another thread goes through a mutex-protected inbox. The run loop only takes that lock when an atomic `pending` flag says something is waiting.

### 5. Channels and `select!`

A channel keeps three wait queues: receivers waiting for data, buffered senders waiting for space, and unbuffered senders waiting for their value to be taken. `select!` registers a `Selector` on each channel it watches. Any change that could unblock an arm bumps the selector's generation counter and wakes it. The protocol is: read the generation, poll every arm, and only if all are pending wait on the observed generation. A signal after the read makes the wait return immediately, so wakeups are not lost.

A send arm polls with `try_send`. On a buffered channel it is ready when there is space. On an unbuffered channel it is ready only if a receiver is already parked and unclaimed. A parked receiver, freed buffer space, a closed channel and a dropped last receiver all signal waiting selectors.

### 6. Timers

`sleep` and `wake_at` push into a per-worker binary heap ordered by deadline. The run loop checks the heap each iteration, and an idle worker sleeps exactly until the earliest deadline. Wakeups can be spurious, so `sleep` re-checks the clock in a loop.

### 7. Stacks

- **Lazy.** A spawned goroutine owns no stack until it first runs. Its closure waits in a separate list, which keeps the switch path as simple as possible.
- **Pooled.** When a goroutine finishes, its stack goes into a pool and is reused by the next one.
- **Arena-allocated (Unix).** Stacks come from a chunked arena: one `mmap` covers 64 stacks, and a guard page (`PROT_NONE`) is installed below each stack the first time it is handed out. Memory is returned to the OS when `run` ends.
- **256 KiB of address space each.** Pages are committed lazily by the kernel, so an idle goroutine costs about one 4 KiB page.
- **Transparent huge pages disabled.** On Linux the arena calls `madvise(MADV_NOHUGEPAGE)`. Without it, a system with THP set to `always` backed the arena with 2 MiB pages and 10,000 parked goroutines used 252–357 MiB instead of 44 MiB.

### 8. Safety model

The scheduler contains `unsafe` code in three places: the raw pointer to the current goroutine's yielder and task handle (thread-locals), the custom `Stack` implementation, and the `mmap` calls. Each has a `SAFETY` comment explaining its invariants. A coroutine never leaves its worker thread, and only the atomics-and-mutex `Waker` crosses threads. This code has not been audited. See the warning at the top.

---

## Benchmarks

### Method and caveats

- Benchmarks use Criterion (`cargo bench`). Go controls come from `go test -bench` on the same machine in the same session.
- Everything ran in a **virtual machine** with the source on a mounted HDD. Disk speed affects build time, not a running benchmark, but VM scheduling noise does move results by 10–25% between runs. Earlier measurements in this project shifted by that much between sessions, so **only compare numbers taken in the same session.**
- Go's scheduler can use several CPUs. Where noted, Go was run with 1 and 2 CPUs; rustine always uses one.
- Memory figures are not like-for-like: rustine reports resident set size (RSS), while the Go program reported the runtime's `Sys` and `StackInuse` counters.
- The Go numbers in the table are from an earlier session and were **not** re-run alongside the latest rustine numbers.

### Results (latest)

| Benchmark | rustine | Go |
|---|---|---|
| Context switch, 200k yields (`sched/yield_switch`) | 2.43 ms total, about 12 ns per switch | not measured |
| Spawn 10,000 goroutines (`spawn_10k`) | 1.30 ms (about 130 ns each) | 6.67 ms (1 CPU), 3.77 ms (2 CPU) |
| Spawn 10,000 with stack reuse (`spawn_reused_10k`) | 0.78 ms (about 78 ns each) | not measured |
| Unbuffered channel ping-pong | 2.10 ms (after send arms) | 3.15 ms/op (earlier session) |
| Buffered channel, 1 producer, 1 consumer | 3.63 ms (after send arms) | 3.43 ms/op (earlier session) |
| `select`, 2 channels | 7.77 ms (after send arms; 6.53 ms before) | not re-measured |
| Park 10,000 goroutines: time | 53–64 ms | about 13 ms |
| Park 10,000 goroutines: memory | 43–44 MiB resident | 35 MiB `Sys`, 20 MiB `StackInuse` |

Reading the table:

- **Spawning is where rustine wins clearly:** about 5× faster than Go on one CPU and about 3× on two. A new goroutine costs a slab slot, a boxed closure and an `Arc`, and the stack is only allocated when the goroutine first runs.
- **Switching is very cheap** at about 12 ns, but there is no matching Go number in this table, so no ratio is claimed.
- **Channel results moved after adding send arms.** Criterion reported the buffered case about 32% slower, ping-pong about 10% slower and select about 36% slower than its previously saved runs. Those comparisons are against older saved baselines in a noisy VM, not a same-session A/B test, so the size of any real regression is unknown. Ping-pong is still ahead of the old Go figure; buffered is roughly level with it.
- **Parking many goroutines is where rustine loses.** About 5–6 µs per goroutine, against about 1.3 µs for Go. Even after the arena cut system calls from three per goroutine to about one, total time did not change, so the remaining cost is probably the guard-page `mprotect` plus a page fault on each first-touched stack. This has not been profiled.

### Memory: the floor

Each parked goroutine touches at least one 4 KiB page for its stack. At 10,000 goroutines that is about 40 MiB before any bookkeeping, so about 44 MiB is close to the floor for fixed-size stacks. Go reaches lower numbers by starting stacks at about 2 KiB and growing them by copying, which fixed stacks cannot do because Rust code may hold pointers into its own stack.

### Optimization history

| Step | Effect |
|---|---|
| Waiter-based channel and select blocking | Removed spinning and OS-thread blocking |
| Slab of tasks instead of a hash map | Cheaper lookups on every switch |
| Same-thread wakes with no lock; atomic `pending` flag for the inbox | Fewer lock acquisitions |
| `select!` polls arms before registering a selector | `select` from about 12.9 ms to about 6.5 ms |
| Stack pool | Finished goroutines reuse stacks |
| Lazy stacks (stack on first run) | Spawn does no stack work |
| Arena with lazy guard pages | System calls per new stack 3 → about 1 |
| `MADV_NOHUGEPAGE` | Parked memory 252–357 MiB → 44 MiB |
| `select!` send arms | New feature; channel benchmark impact under investigation |

---

## Detailed comparison with Go

| Aspect | Go | rustine |
|---|---|---|
| Scheduling model | M:N: goroutines multiplexed across OS threads and CPU cores (work-stealing scheduler) | M:1: all goroutines on one OS thread |
| Parallelism | Yes, uses all cores | **No**, one core per `run` |
| Preemption | Yes, a running goroutine can be interrupted | **No**, cooperative: switches only on yield, block, sleep or finish |
| Stack start size | About 2 KiB | 256 KiB of address space, about 4 KiB resident when idle |
| Stack growth | Yes, copied to larger stack when needed | **No**, fixed size; deep recursion hits the guard page |
| Stack overflow | Grows, or fatal error at the limit | Guard page faults the process |
| Cost of one parked goroutine | About 2 KiB plus runtime structures | At least 4 KiB plus a guard-page mapping |
| Spawn cost | Higher in our measurements | Lower (about 130 ns) |
| Context switch | A few tens of nanoseconds in the runtime | About 12 ns |
| Park many goroutines at once | Fast (about 13 ms for 10,000) | Slower (about 55 ms for 10,000) |
| Channels | Built in, unbuffered and buffered | Waiter-based, park the goroutine |
| `select` | Receive and send arms, `default` | Receive and send arms, `_` default arm; a send arm does not yet pair with a receiver waiting inside another `select!` |
| Timers | Runtime timer heap per P | Per-worker deadline heap |
| Deadlock detection | "all goroutines are asleep" fatal error | Same message, as a panic |
| Closure captures | Anything (garbage collected) | Any value, including `!Send`, because goroutines never migrate |
| Memory safety | Garbage collected, race detector optional | Rust's type system, plus `unsafe` in the scheduler |
| Garbage collection | Yes | None |
| Blocking system calls | Runtime hands off the OS thread so other goroutines keep running | **A blocking call stalls every goroutine** |
| Maturity | Production runtime for over a decade | Research prototype |

### Why rustine is faster in some tests

- **No garbage collector** and no write barriers.
- **No cross-thread synchronization on the hot path.** A single worker means wakes need no atomics beyond the task's own state, and the ready queue needs no lock.
- **Spawning defers the stack.** Go allocates a goroutine's stack at spawn; rustine does it on first run and reuses it afterwards.
- **No preemption bookkeeping.**

### Why it is slower in others

- **Fixed 4 KiB-or-more stacks.** Parking thousands of goroutines costs page faults and `mprotect` calls that Go's packed 2 KiB stacks avoid.
- **One core.** Any workload that scales with CPUs favors Go.

### When the comparison is unfair to Go

A microbenchmark of spawn or yield on one core measures what rustine was built to do well. It says nothing about throughput on eight cores, tail latency under load, or fairness, where Go's preemption and work stealing matter.

---

## Limitations

- **Single-threaded.** One worker thread per `run`. No work stealing.
- **Cooperative.** A goroutine that loops without yielding starves all the others.
- **A blocking call blocks everything.** Calling a blocking function (file I/O, `std::thread::sleep`, a blocking socket read) inside a goroutine stalls the whole scheduler. Use `sleep` from this crate instead.
- **Fixed stacks.** Deep recursion or large stack arrays can overflow the 256 KiB stack, which kills the process through the guard page.
- **`select!` send arms see only parked `recv` calls on unbuffered channels.** A send arm is ready when a receiver is already parked in a plain `recv`. If the receiver is itself waiting inside another `select!` receive arm on the same unbuffered channel, neither side sees the other as ready, and both wait forever. Buffered channels are not affected.
- **`select!` send arms panic when no receiver remains.** Sending on a closed channel, or on a channel whose receivers have all been dropped, panics.
- **Memory is retained until `run` returns.** Stack pages touched by a goroutine stay resident after it finishes, until the arena is dropped.
- **Mapping count.** Each stack uses two kernel mappings (guard and usable region). With Linux's default `vm.max_map_count` of 65,530, that caps live goroutines near 32,000 unless the limit is raised.
- **Panics.** If a goroutine panics, suspended coroutines are leaked (their stacks are not unwound) to avoid a double panic.

## Platform support

| Platform | Status |
|---|---|
| Linux (x86-64) | Developed and tested here |
| Other Linux architectures | Depends on `corosensei`; untested |
| FreeBSD, macOS and other Unix | Untested. `MAP_NORESERVE` is only used on systems that have it, and the huge-page `madvise` is Linux-only |
| Windows | Not supported with the `coroutines` feature (the arena uses `mmap`) |

## Lessons learned

- **Never add work to the switch path without measuring.** Replacing `Option<Co>` with a three-variant enum slot made `yield_switch` almost twice as slow (3.35 ms to 5.97 ms). Reverting to the simple type and keeping unstarted bodies in a separate list restored it.
- **Transparent huge pages can silently inflate memory.** A large contiguous mapping for small, sparse stacks was backed by 2 MiB pages. `MADV_NOHUGEPAGE` fixed it.
- **A removed system call isn't always a faster program.** The arena cut system calls to a third, yet parking 10,000 goroutines took the same time.
- **Benchmark noise is real.** The same code measured 3.2 ms and 5.6 ms in different sessions of the same VM. Always run the control in the same session.
- **Measure before theorizing.** The timer check was the first suspect for the slowdown; disabling it changed nothing.
- **Arm bodies in the caller's scope beat closures.** Running `select!` arm bodies inline (instead of in closures) lets `break`, `return` and `?` work inside them, which makes Go programs translate almost line for line.

## Running tests and benchmarks

```
cargo fmt
cargo test   --features coroutines
cargo test   --doc
cargo clippy --all-targets --features coroutines -- -D warnings

# scheduler benchmarks
cargo bench --features coroutines --bench sched

# goroutine and channel benchmarks
cargo bench --features coroutines --bench goroutines

# memory of 10,000 parked goroutines (resident set size)
cargo build --release --features coroutines --example many
./target/release/examples/many 10000
```

To compare two versions of the code, use Criterion baselines in the same session:

```
git checkout <old>
cargo bench --features coroutines --bench goroutines -- --save-baseline before
git checkout <new>
cargo bench --features coroutines --bench goroutines -- --baseline before
```

To compare with Go, run the equivalent Go benchmark in the same shell session, since VM noise between sessions can exceed the differences you are measuring.

## Roadmap

Ideas, not promises:

- A same-session A/B run of the channel and select benchmarks, before and after send arms, to see whether the reported slowdown is real.
- `select!` send arms that pair with receivers waiting inside another `select!` (a waiter queue with an atomic "fired" flag, so only one arm of each select can win).
- `loom` tests for the send-arm wakeup path.
- Profile the parked-goroutine path (`perf record`) to find why 10,000 parks take about 4× longer than Go.
- Multi-threaded scheduling with work stealing.
- Growable or segmented stacks, which is the only way to approach Go's memory per goroutine.
- Keep the arena across `run` calls so repeated runs skip `mmap` and `munmap`.
- Verify FreeBSD and macOS.

## License

Licensed under either of MIT or Apache-2.0, at your option (see `license` in `Cargo.toml`). Add the `LICENSE-MIT` and `LICENSE-APACHE` files before publishing.
