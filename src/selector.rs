//! Selector: the plumbing under `select!`.
//!
//! Protocol: read `generation()`, poll every arm, and only if all were empty call
//! `wait(observed)`. Any signal after the read makes `wait` return immediately.

use std::sync::atomic::Ordering::SeqCst;
use std::time::{Duration, Instant};

use crate::sync::{Arc, AtomicU64, Condvar, Mutex, PoisonError};

/// Shared state between a `Selector` and the channels it watches.
///
/// Both `signal` and `wait` run their critical steps under `state`'s mutex,
/// so the mutex alone orders them: a waiter either sees the new generation
/// before sleeping, or is already registered and gets notified. The mutex
/// holds the count of parked waiters so `signal` can skip the notify syscall
/// when nobody is parked.
pub struct SelectorShared {
    generation: AtomicU64,
    /// Number of threads currently parked in `wait`/`wait_timeout`.
    waiters: Mutex<usize>,
    cv: Condvar,
}

impl SelectorShared {
    fn new() -> Self {
        Self {
            generation: AtomicU64::new(0),
            waiters: Mutex::new(0),
            cv: Condvar::new(),
        }
    }

    pub(crate) fn signal(&self) {
        let waiters = self.waiters.lock().unwrap_or_else(PoisonError::into_inner);
        self.generation.fetch_add(1, SeqCst);
        if *waiters > 0 {
            self.cv.notify_all();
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

    /// Block until the generation differs from `observed`.
    pub fn wait(&self, observed: u64) {
        let s = &*self.shared;
        let mut w = s.waiters.lock().unwrap_or_else(PoisonError::into_inner);
        *w += 1;
        while s.generation.load(SeqCst) == observed {
            w = s.cv.wait(w).unwrap_or_else(PoisonError::into_inner);
        }
        *w -= 1;
    }

    /// Like `wait`, but gives up after `timeout`. Returns `true` if signalled.
    pub fn wait_timeout(&self, observed: u64, timeout: Duration) -> bool {
        let s = &*self.shared;
        let deadline = Instant::now() + timeout;
        let mut w = s.waiters.lock().unwrap_or_else(PoisonError::into_inner);
        *w += 1;
        let signalled = loop {
            if s.generation.load(SeqCst) != observed {
                break true;
            }
            let now = Instant::now();
            if now >= deadline {
                break false;
            }
            w =
                s.cv.wait_timeout(w, deadline - now)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
        };
        *w -= 1;
        signalled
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
