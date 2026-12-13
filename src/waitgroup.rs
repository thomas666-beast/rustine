//! Go-style `sync.WaitGroup`.
//!
//! * `add(n)`  ~ `wg.Add(n)`
//! * `done()`  ~ `wg.Done()`
//! * `wait()`  ~ `wg.Wait()`
//! * `go_(f)`  ~ Go 1.25's `wg.Go(f)`: add 1, run `f` as a goroutine, call
//!   `done` when it ends (even if it panics).
//!
//! `wait` parks only the calling goroutine when it runs on the coroutine
//! scheduler, and blocks the OS thread otherwise, so it works in both modes.
//! Like Go, a counter that goes negative panics.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

#[cfg(feature = "coroutines")]
use crate::sched::{self, Waker};

#[derive(Default)]
struct State {
    count: isize,
    #[cfg(feature = "coroutines")]
    waiters: Vec<Waker>,
}

#[derive(Default)]
struct Inner {
    state: Mutex<State>,
    cv: Condvar,
}

/// Cloning gives another handle to the same counter (like passing `&wg` in Go).
#[derive(Clone, Default)]
pub struct WaitGroup {
    inner: Arc<Inner>,
}

impl WaitGroup {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Adjust the counter by `delta`. Panics if it would become negative.
    /// Waiters are released when it reaches zero.
    pub fn add(&self, delta: isize) {
        let mut st = self.lock();
        let new = st.count + delta;
        if new < 0 {
            drop(st);
            panic!("negative WaitGroup counter");
        }
        st.count = new;
        if new == 0 {
            self.release(st);
        }
    }

    /// Decrement the counter by one.
    pub fn done(&self) {
        self.add(-1);
    }

    #[cfg_attr(not(feature = "coroutines"), allow(unused_mut))]
    fn release(&self, mut st: MutexGuard<'_, State>) {
        #[cfg(feature = "coroutines")]
        let waiters = std::mem::take(&mut st.waiters);
        drop(st);
        self.inner.cv.notify_all();
        #[cfg(feature = "coroutines")]
        for w in waiters {
            w.wake();
        }
    }

    /// Block until the counter is zero.
    pub fn wait(&self) {
        let mut st = self.lock();
        while st.count > 0 {
            #[cfg(feature = "coroutines")]
            if sched::in_goroutine() {
                st.waiters.push(sched::current_waker());
                drop(st);
                sched::park();
                st = self.lock();
                continue;
            }
            st = self
                .inner
                .cv
                .wait(st)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    /// Add one, run `f` as a goroutine, and call `done` when it finishes.
    pub fn go_<F>(&self, f: F) -> crate::runtime::JoinHandle<()>
    where
        F: FnOnce() + Send + 'static,
    {
        self.add(1);
        let guard = DoneOnDrop(self.clone());
        crate::runtime::spawn(move || {
            let _guard = guard;
            f();
        })
    }
}

struct DoneOnDrop(WaitGroup);

impl Drop for DoneOnDrop {
    fn drop(&mut self) {
        self.0.done();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::go;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[test]
    fn wait_returns_immediately_at_zero() {
        WaitGroup::new().wait();
    }

    #[test]
    fn waits_for_many_goroutines() {
        let wg = WaitGroup::new();
        let hits = Arc::new(AtomicUsize::new(0));
        wg.add(10);
        for _ in 0..10 {
            let (wg, hits) = (wg.clone(), hits.clone());
            go!(move || {
                std::thread::sleep(Duration::from_millis(10));
                hits.fetch_add(1, Ordering::SeqCst);
                wg.done();
            });
        }
        wg.wait();
        assert_eq!(hits.load(Ordering::SeqCst), 10);
    }

    #[test]
    fn go_helper_counts_and_finishes() {
        let wg = WaitGroup::new();
        let hits = Arc::new(AtomicUsize::new(0));
        for _ in 0..5 {
            let hits = hits.clone();
            wg.go_(move || {
                hits.fetch_add(1, Ordering::SeqCst);
            });
        }
        wg.wait();
        assert_eq!(hits.load(Ordering::SeqCst), 5);
    }

    #[test]
    fn go_helper_calls_done_even_if_goroutine_panics() {
        let wg = WaitGroup::new();
        let h = wg.go_(|| panic!("boom"));
        wg.wait();
        assert!(h.join().is_err());
    }

    #[test]
    #[should_panic(expected = "negative WaitGroup counter")]
    fn negative_counter_panics() {
        WaitGroup::new().done();
    }

    #[test]
    fn can_be_reused() {
        let wg = WaitGroup::new();
        for _ in 0..3 {
            wg.go_(|| {});
            wg.wait();
        }
    }

    #[cfg(feature = "coroutines")]
    #[test]
    fn wait_parks_only_the_waiting_goroutine() {
        use std::cell::Cell;
        use std::rc::Rc;
        let order = Rc::new(std::cell::RefCell::new(Vec::<&'static str>::new()));
        let finished = Rc::new(Cell::new(false));
        let (o, f) = (order.clone(), finished.clone());
        sched::run(move || {
            let wg = WaitGroup::new();
            wg.add(1);
            let (wg2, o2) = (wg.clone(), o.clone());
            sched::spawn(move || {
                sched::sleep(Duration::from_millis(20));
                o2.borrow_mut().push("worker done");
                wg2.done();
            });
            let o3 = o.clone();
            sched::spawn(move || o3.borrow_mut().push("other goroutine ran"));
            wg.wait();
            o.borrow_mut().push("wait returned");
            f.set(true);
        });
        assert!(finished.get());
        assert_eq!(
            *order.borrow(),
            vec!["other goroutine ran", "worker done", "wait returned"]
        );
    }
}
