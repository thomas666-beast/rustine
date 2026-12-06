//! Minimal "goroutine" runtime. Currently `std::thread`-backed.
//! Task 6 will replace the executor with stackful coroutines while keeping
//! this module's public API stable.

/// Handle to a spawned goroutine.
pub struct JoinHandle<T> {
    inner: std::thread::JoinHandle<T>,
}

impl<T> JoinHandle<T> {
    pub fn join(self) -> std::thread::Result<T> {
        self.inner.join()
    }
}

pub fn spawn<F, T>(f: F) -> JoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    JoinHandle { inner: std::thread::spawn(f) }
}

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

pub fn defer<F: FnOnce()>(f: F) -> Defer<F> {
    Defer { f: Some(f) }
}

use crate::chan::Sender;

pub struct CloseOnDrop<T>(pub Sender<T>);

impl<T> Drop for CloseOnDrop<T> {
    fn drop(&mut self) {
        self.0.close();
    }
}

pub struct JoinSet<T> {
    handles: Vec<JoinHandle<T>>,
}

impl<T: Send + 'static> JoinSet<T> {
    pub fn new() -> Self {
        Self { handles: Vec::new() }
    }

    pub fn spawn<F>(&mut self, f: F)
    where
        F: FnOnce() -> T + Send + 'static,
    {
        self.handles.push(crate::runtime::spawn(f));
    }

    pub fn len(&self) -> usize {
        self.handles.len()
    }

    pub fn is_empty(&self) -> bool {
        self.handles.is_empty()
    }

    pub fn join_all(self) -> Vec<T> {
        self.handles
            .into_iter()
            .map(|h| h.join().expect("child goroutine panicked"))
            .collect()
    }
}

impl<T: Send + 'static> Default for JoinSet<T> {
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
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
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
        for h in handles { h.join().unwrap(); }
        assert_eq!(hits.load(Ordering::Relaxed), 8);
    }

    #[test]
    fn go_panic_surfaces_on_join() {
        let h = go!(move || { panic!("boom"); });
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
    fn defer_runs_on_scope_exit() {
        use std::cell::RefCell;
        let log = RefCell::new(Vec::<&'static str>::new());
        {
            defer!({ log.borrow_mut().push("deferred"); });
            assert!(log.borrow().is_empty());
        }
        assert_eq!(*log.borrow(), vec!["deferred"]);
    }

    #[test]
    fn defer_lifo() {
        use std::cell::RefCell;
        let log = RefCell::new(Vec::<&'static str>::new());
        {
            defer!({ log.borrow_mut().push("first"); });
            defer!({ log.borrow_mut().push("second"); });
        }
        assert_eq!(*log.borrow(), vec!["second", "first"]);
    }

    #[test]
    fn close_on_drop_closes() {
        use crate::chan::{channel, TryRecvError};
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
}
