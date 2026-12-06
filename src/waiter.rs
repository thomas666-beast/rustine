//! Unified "who do I wake?" handle: an OS thread or (with the `coroutines`
//! feature) a goroutine. Channels and selectors register a `Waiter` instead of
//! using a `Condvar`, so the same code blocks threads and parks goroutines.
//!
//! Usage rule: register, release your lock, call [`park`], then re-check the
//! condition in a loop. `park` may return spuriously, and a `wake` that lands
//! before `park` is not lost.

use crate::sync::thread::{self, Thread};

pub enum Waiter {
    Thread(Thread),
    #[cfg(feature = "coroutines")]
    Task(crate::sched::Waker),
}

impl Waiter {
    /// Waiter for whoever is running right now.
    pub fn current() -> Self {
        #[cfg(feature = "coroutines")]
        {
            if crate::sched::in_goroutine() {
                return Waiter::Task(crate::sched::current_waker());
            }
        }
        Waiter::Thread(thread::current())
    }

    pub fn wake(&self) {
        match self {
            Waiter::Thread(t) => t.unpark(),
            #[cfg(feature = "coroutines")]
            Waiter::Task(w) => w.wake(),
        }
    }
}

/// `true` when running inside a goroutine.
pub fn in_goroutine() -> bool {
    #[cfg(feature = "coroutines")]
    {
        crate::sched::in_goroutine()
    }
    #[cfg(not(feature = "coroutines"))]
    {
        false
    }
}

/// Block the current thread, or park the current goroutine.
pub fn park() {
    #[cfg(feature = "coroutines")]
    {
        if crate::sched::in_goroutine() {
            crate::sched::park();
            return;
        }
    }
    thread::park();
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    #[test]
    fn thread_waiter_wakes_across_threads() {
        let flag = Arc::new(AtomicBool::new(false));
        let f = flag.clone();
        let w = Waiter::current();
        let h = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(20));
            f.store(true, Ordering::SeqCst);
            w.wake();
        });
        while !flag.load(Ordering::SeqCst) {
            park();
        }
        h.join().unwrap();
    }

    #[cfg(feature = "coroutines")]
    #[test]
    fn task_waiter_wakes_from_another_goroutine() {
        use std::cell::{Cell, RefCell};
        use std::rc::Rc;

        let flag = Rc::new(Cell::new(false));
        let slot: Rc<RefCell<Option<Waiter>>> = Rc::new(RefCell::new(None));
        let (fl, sl) = (flag.clone(), slot.clone());
        crate::sched::run(move || {
            let (f1, s1) = (fl.clone(), sl.clone());
            crate::sched::spawn(move || {
                *s1.borrow_mut() = Some(Waiter::current());
                while !f1.get() {
                    park();
                }
            });
            let (f2, s2) = (fl.clone(), sl.clone());
            crate::sched::spawn(move || {
                f2.set(true);
                s2.borrow().as_ref().expect("waiter stored").wake();
            });
        });
        assert!(flag.get());
    }
}
