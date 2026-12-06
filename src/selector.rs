//! Selector: the plumbing under `select!`.
//!
//! Protocol: read `generation()`, poll every arm, and only if all were empty call
//! `wait(observed)`. Any signal after the read makes `wait` return immediately.
//!
//! A `Selector` has a single waiter at a time (the thread or goroutine running
//! the `select!`). The generation counter is bumped under the same mutex that
//! guards the waiter slot, so a signal can never slip between the check and
//! the registration.

use std::sync::atomic::Ordering::SeqCst;

use crate::sync::{Arc, AtomicU64, Mutex, PoisonError};
use crate::waiter::{self, Waiter};

pub struct SelectorShared {
    generation: AtomicU64,
    waiter: Mutex<Option<Waiter>>,
}

impl SelectorShared {
    fn new() -> Self {
        Self {
            generation: AtomicU64::new(0),
            waiter: Mutex::new(None),
        }
    }

    pub(crate) fn signal(&self) {
        let mut slot = self.waiter.lock().unwrap_or_else(PoisonError::into_inner);
        self.generation.fetch_add(1, SeqCst);
        if let Some(w) = slot.take() {
            w.wake();
        }
    }
}

pub struct Selector {
    shared: Arc<SelectorShared>,
}

impl Selector {
    pub fn new() -> Self {
        Self {
            shared: Arc::new(SelectorShared::new()),
        }
    }

    /// Lock-free read. Call it *before* polling the channels.
    #[must_use]
    #[inline]
    pub fn generation(&self) -> u64 {
        self.shared.generation.load(SeqCst)
    }

    /// Block the thread (or park the goroutine) until the generation differs
    /// from `observed`.
    pub fn wait(&self, observed: u64) {
        let s = &*self.shared;
        loop {
            {
                let mut slot = s.waiter.lock().unwrap_or_else(PoisonError::into_inner);
                if s.generation.load(SeqCst) != observed {
                    *slot = None;
                    return;
                }
                *slot = Some(Waiter::current());
            }
            waiter::park();
        }
    }

    /// Like `wait`, but gives up after `timeout`. Returns `true` if signalled.
    /// Works on OS threads and, with the `coroutines` feature, inside goroutines
    /// (where only the calling goroutine sleeps).
    #[cfg(not(loom))]
    pub fn wait_timeout(&self, observed: u64, timeout: std::time::Duration) -> bool {
        use std::time::Instant;

        let s = &*self.shared;
        let deadline = Instant::now() + timeout;
        loop {
            {
                let mut slot = s.waiter.lock().unwrap_or_else(PoisonError::into_inner);
                if s.generation.load(SeqCst) != observed {
                    *slot = None;
                    return true;
                }
                *slot = Some(Waiter::current());
            }
            let now = Instant::now();
            if now >= deadline {
                let mut slot = s.waiter.lock().unwrap_or_else(PoisonError::into_inner);
                *slot = None;
                return s.generation.load(SeqCst) != observed;
            }
            #[cfg(feature = "coroutines")]
            {
                if waiter::in_goroutine() {
                    crate::sched::wake_at(deadline);
                    waiter::park();
                    continue;
                }
            }
            std::thread::park_timeout(deadline - now);
        }
    }

    pub(crate) fn shared(&self) -> &Arc<SelectorShared> {
        &self.shared
    }
}

impl Default for Selector {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(all(test, not(loom), feature = "coroutines"))]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn wait_timeout_expires_inside_a_goroutine() {
        let sel = Selector::new();
        let observed = sel.generation();
        let start = Instant::now();
        crate::sched::run(move || {
            assert!(!sel.wait_timeout(observed, Duration::from_millis(30)));
        });
        assert!(start.elapsed() >= Duration::from_millis(30));
    }
}
