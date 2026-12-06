//! Minimal "goroutine" runtime. Currently `std::thread`-backed.
//! A coroutine executor may replace this later while keeping the public API stable.

use std::io;

use crate::chan::Sender;

/// Handle to a spawned goroutine. Dropping it detaches the goroutine.
pub struct JoinHandle<T> {
    inner: std::thread::JoinHandle<T>,
}

impl<T> JoinHandle<T> {
    /// Wait for the goroutine; `Err` carries its panic payload.
    pub fn join(self) -> std::thread::Result<T> {
        self.inner.join()
    }

    /// `true` once the goroutine has returned (or panicked).
    pub fn is_finished(&self) -> bool {
        self.inner.is_finished()
    }
}

/// Spawn a goroutine, reporting OS thread-creation failure instead of panicking.
pub fn try_spawn<F, T>(f: F) -> io::Result<JoinHandle<T>>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    std::thread::Builder::new()
        .spawn(f)
        .map(|inner| JoinHandle { inner })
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
