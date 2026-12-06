//! "Goroutine" runtime. Without the `coroutines` feature (or outside
//! `sched::run`), `go!` spawns an OS thread. Inside `sched::run` with the
//! feature on, `go!` starts a lightweight goroutine on the current worker.

use std::io;

use std::time::{Duration, Instant};

use crate::chan::{Receiver, Sender};

enum Repr<T> {
    Thread(std::thread::JoinHandle<T>),
    #[cfg(feature = "coroutines")]
    Task(std::sync::Arc<Packet<T>>),
}

/// Result slot shared between a goroutine and its `JoinHandle`.
#[cfg(feature = "coroutines")]
struct Packet<T> {
    slot: std::sync::Mutex<PacketState<T>>,
}

#[cfg(feature = "coroutines")]
struct PacketState<T> {
    result: Option<std::thread::Result<T>>,
    waiter: Option<crate::waiter::Waiter>,
}

/// Handle to a spawned goroutine. Dropping it detaches the goroutine.
pub struct JoinHandle<T> {
    repr: Repr<T>,
}

impl<T> JoinHandle<T> {
    /// Wait for the goroutine; `Err` carries its panic payload.
    pub fn join(self) -> std::thread::Result<T> {
        match self.repr {
            Repr::Thread(h) => h.join(),
            #[cfg(feature = "coroutines")]
            Repr::Task(p) => loop {
                {
                    let mut s = p
                        .slot
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if let Some(r) = s.result.take() {
                        return r;
                    }
                    s.waiter = Some(crate::waiter::Waiter::current());
                }
                crate::waiter::park();
            },
        }
    }

    /// `true` once the goroutine has returned (or panicked).
    pub fn is_finished(&self) -> bool {
        match &self.repr {
            Repr::Thread(h) => h.is_finished(),
            #[cfg(feature = "coroutines")]
            Repr::Task(p) => p
                .slot
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .result
                .is_some(),
        }
    }
}

/// Spawn a goroutine, reporting OS thread-creation failure instead of panicking.
pub fn try_spawn<F, T>(f: F) -> io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    #[cfg(feature = "coroutines")]
    {
        if crate::sched::in_goroutine() {
            return Ok(spawn_task(f));
        }
    }
    std::thread::Builder::new().spawn(f).map(|h| JoinHandle {
        repr: Repr::Thread(h),
    })
}

#[cfg(feature = "coroutines")]
fn spawn_task<F, T>(f: F) -> JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::{Arc, Mutex, PoisonError};

    let packet = Arc::new(Packet {
        slot: Mutex::new(PacketState {
            result: None,
            waiter: None,
        }),
    });
    let p = packet.clone();
    crate::sched::spawn(move || {
        let r = catch_unwind(AssertUnwindSafe(f));
        let mut s = p.slot.lock().unwrap_or_else(PoisonError::into_inner);
        s.result = Some(r);
        if let Some(w) = s.waiter.take() {
            w.wake();
        }
    });
    JoinHandle {
        repr: Repr::Task(packet),
    }
}

/// Spawn a goroutine. Panics if the OS cannot create a thread; use
/// [`try_spawn`] to handle that case.
pub fn spawn<F, T>(f: F) -> JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    try_spawn(f).expect("failed to spawn goroutine thread")
}

/// Runs its closure on drop. If the closure panics while the thread is
/// already unwinding, the process aborts (standard Rust behavior).
#[must_use = "the deferred closure runs when this guard is dropped; bind it to a variable"]
pub struct Defer<F: FnOnce()> {
    f: Option<F>,
}

impl<F: FnOnce()> Drop for Defer<F> {
    fn drop(&mut self) {
        if let Some(f) = self.f.take() {
            f();
        }
    }
}

#[must_use = "the deferred closure runs when this guard is dropped; bind it to a variable"]
pub fn defer<F: FnOnce()>(f: F) -> Defer<F> {
    Defer { f: Some(f) }
}

/// A `Sender` wrapper that closes its channel when dropped.
pub struct CloseOnDrop<T>(pub Sender<T>);

impl<T> Drop for CloseOnDrop<T> {
    fn drop(&mut self) {
        self.0.close();
    }
}

/// Spawn N goroutines and join them together (Go's `sync.WaitGroup`).
/// Dropping a `JoinSet` without joining detaches its goroutines.
pub struct JoinSet<T> {
    handles: Vec<JoinHandle<T>>,
}

impl<T> JoinSet<T> {
    pub fn new() -> Self {
        Self {
            handles: Vec::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.handles.len()
    }

    pub fn is_empty(&self) -> bool {
        self.handles.is_empty()
    }

    /// Join everything, in spawn order. Panics if any goroutine panicked.
    pub fn join_all(self) -> Vec<T> {
        self.handles
            .into_iter()
            .map(|h| h.join().expect("child goroutine panicked"))
            .collect()
    }

    /// Join everything, in spawn order, keeping each goroutine's panic as `Err`.
    pub fn join_all_results(self) -> Vec<std::thread::Result<T>> {
        self.handles.into_iter().map(JoinHandle::join).collect()
    }
}

impl<T: Send + 'static> JoinSet<T> {
    pub fn spawn<F>(&mut self, f: F)
    where
        F: FnOnce() -> T + Send + 'static,
    {
        self.handles.push(spawn(f));
    }
}

impl<T> Default for JoinSet<T> {
    fn default() -> Self {
        Self::new()
    }
}

/// Pause the current goroutine for `d`. Inside `sched::run` only this
/// goroutine sleeps; elsewhere it sleeps the OS thread.
pub fn sleep(d: Duration) {
    #[cfg(feature = "coroutines")]
    {
        if crate::sched::in_goroutine() {
            crate::sched::sleep(d);
            return;
        }
    }
    std::thread::sleep(d);
}

/// A channel that receives one value after `d` (Go's `time.After`).
/// Note: inside `sched::run`, the timer goroutine keeps `run` alive until it fires.
pub fn after(d: Duration) -> Receiver<Instant> {
    let (tx, rx) = crate::chan::channel(1);
    let _ = spawn(move || {
        sleep(d);
        let _ = tx.send_checked(Instant::now());
    });
    rx
}

#[cfg(test)]
mod tests {
    use crate::{defer, go};

    #[test]
    fn go_returns_value() {
        let h = go!(move || 42);
        assert_eq!(h.join().unwrap(), 42);
    }

    #[test]
    fn go_runs_concurrently() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::time::Duration;

        let hits = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let hits = hits.clone();
            handles.push(go!(move || {
                std::thread::sleep(Duration::from_millis(20));
                hits.fetch_add(1, Ordering::Relaxed);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(hits.load(Ordering::Relaxed), 8);
    }

    #[test]
    fn go_panic_surfaces_on_join() {
        let h = go!(move || {
            panic!("boom");
        });
        assert!(h.join().is_err());
    }

    #[test]
    fn go_with_channel() {
        use crate::chan::channel;
        let (tx, rx) = channel(0);
        let _h = go!(move || {
            tx.send("hello from goroutine");
        });
        assert_eq!(rx.recv().unwrap(), "hello from goroutine");
    }

    #[test]
    fn try_spawn_works_and_is_finished_settles() {
        let h = crate::runtime::try_spawn(|| 5).unwrap();
        while !h.is_finished() {
            std::thread::yield_now();
        }
        assert_eq!(h.join().unwrap(), 5);
    }

    #[test]
    fn defer_runs_on_scope_exit() {
        use std::cell::RefCell;
        let log = RefCell::new(Vec::<&'static str>::new());
        {
            defer!({
                log.borrow_mut().push("deferred");
            });
            assert!(log.borrow().is_empty());
        }
        assert_eq!(*log.borrow(), vec!["deferred"]);
    }

    #[test]
    fn defer_lifo() {
        use std::cell::RefCell;
        let log = RefCell::new(Vec::<&'static str>::new());
        {
            defer!({
                log.borrow_mut().push("first");
            });
            defer!({
                log.borrow_mut().push("second");
            });
        }
        assert_eq!(*log.borrow(), vec!["second", "first"]);
    }

    #[test]
    fn close_on_drop_closes() {
        use crate::chan::{TryRecvError, channel};
        let (tx, rx) = channel::<i32>(0);
        let guarded = crate::runtime::CloseOnDrop(tx);
        drop(guarded);
        assert!(matches!(rx.try_recv(), Err(TryRecvError::Closed)));
    }

    #[test]
    fn join_set_joins_all() {
        let mut set: crate::runtime::JoinSet<u32> = crate::runtime::JoinSet::new();
        for i in 0..5u32 {
            set.spawn(move || i * 10);
        }
        let out = set.join_all();
        assert_eq!(out, vec![0, 10, 20, 30, 40]);
    }

    #[test]
    fn join_set_keeps_panics_as_errors() {
        let mut set: crate::runtime::JoinSet<u32> = crate::runtime::JoinSet::new();
        set.spawn(|| 1);
        set.spawn(|| panic!("boom"));
        let out = set.join_all_results();
        assert!(out[0].is_ok());
        assert!(out[1].is_err());
    }
}

/// Channels, `select!` and `go!` running on the coroutine scheduler.
#[cfg(all(test, feature = "coroutines"))]
mod goroutine_tests {
    use crate::sched::{Options, run, run_with};
    use crate::{chan, go, select};

    #[test]
    fn unbuffered_producer_consumer() {
        run(|| {
            let (tx, rx) = chan!(u32);
            let h = go!(move || {
                for i in 0..100 {
                    tx.send(i);
                }
            });
            let mut sum = 0;
            for _ in 0..100 {
                sum += rx.recv().unwrap();
            }
            h.join().unwrap();
            assert_eq!(sum, 4950);
        });
    }

    #[test]
    fn ping_pong_between_goroutines() {
        run(|| {
            let (req_tx, req_rx) = chan!(u32);
            let (resp_tx, resp_rx) = chan!(u32);
            let h = go!(move || {
                for v in req_rx {
                    resp_tx.send(v + 1);
                }
            });
            let mut sum = 0;
            for i in 0..1000 {
                req_tx.send(i);
                sum += resp_rx.recv().unwrap();
            }
            drop(req_tx);
            h.join().unwrap();
            assert_eq!(sum, (0..1000).map(|i| i + 1).sum::<u32>());
        });
    }

    #[test]
    fn many_goroutines_fan_in() {
        run(|| {
            const N: u32 = 2000;
            let (tx, rx) = chan!(u32, 16);
            let mut handles = Vec::new();
            for i in 0..N {
                let tx = tx.clone();
                handles.push(go!(move || tx.send(i)));
            }
            drop(tx);
            let total: u64 = rx.map(u64::from).sum();
            for h in handles {
                h.join().unwrap();
            }
            assert_eq!(total, (0..N as u64).sum::<u64>());
        });
    }

    #[test]
    fn select_between_goroutine_producers() {
        run(|| {
            let (tx_a, rx_a) = chan!(u32, 4);
            let (tx_b, rx_b) = chan!(u32, 4);
            let (pa, pb) = (tx_a.clone(), tx_b.clone());
            let ha = go!(move || (0..50).for_each(|i| pa.send(i)));
            let hb = go!(move || (0..50).for_each(|i| pb.send(i)));
            let mut sum = 0;
            for _ in 0..100 {
                select! {
                    v = rx_a => { sum += v; },
                    v = rx_b => { sum += v; }
                }
            }
            ha.join().unwrap();
            hb.join().unwrap();
            drop((tx_a, tx_b));
            assert_eq!(sum, 2 * (0..50).sum::<u32>());
        });
    }

    #[test]
    fn goroutine_panic_is_caught_by_join() {
        run(|| {
            let h = go!(move || {
                if true {
                    panic!("boom");
                }
            });
            assert!(h.join().is_err());
        });
    }

    #[test]
    fn os_thread_feeds_a_goroutine() {
        let (tx, rx) = chan!(u32);
        let t = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(20));
            tx.send(99);
        });
        run_with(
            Options {
                detect_deadlock: false,
            },
            move || {
                assert_eq!(rx.recv().unwrap(), 99);
            },
        );
        t.join().unwrap();
    }

    #[test]
    #[should_panic(expected = "deadlock")]
    fn blocked_on_channel_is_a_deadlock() {
        run(|| {
            let (_tx, rx) = chan!(u8);
            let _ = rx.recv();
        });
    }

    #[test]
    fn select_timeout_with_after() {
        use std::time::{Duration, Instant};
        run(|| {
            let (_tx, rx) = chan!(u8);
            let timeout = crate::runtime::after(Duration::from_millis(20));
            let start = Instant::now();
            let timed_out = select! {
                v = rx => { let _ = v; false },
                t = timeout => { let _ = t; true }
            };
            assert!(timed_out);
            assert!(start.elapsed() >= Duration::from_millis(20));
        });
    }

    #[test]
    fn message_beats_timeout() {
        use std::time::Duration;
        run(|| {
            let (tx, rx) = chan!(u8, 1);
            tx.send(7);
            let timeout = crate::runtime::after(Duration::from_millis(100));
            let got = select! {
                v = rx => { v },
                t = timeout => { let _ = t; 0 }
            };
            assert_eq!(got, 7);
        });
    }
}
