//! Selector: the plumbing under `select!`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};

/// Shared state between a `Selector` and the channels it watches.
pub struct SelectorShared {
    generation: AtomicU64,
    lock: Mutex<()>,
    cv: Condvar,
}

impl SelectorShared {
    fn new() -> Self {
        Self {
            generation: AtomicU64::new(0),
            lock: Mutex::new(()),
            cv: Condvar::new(),
        }
    }

    pub(crate) fn signal(&self) {
        let _g = self.lock.lock().unwrap();
        self.generation.fetch_add(1, Ordering::SeqCst);
        self.cv.notify_all();
    }

    fn current_generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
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

    pub fn generation(&self) -> u64 {
        self.shared.current_generation()
    }

    pub fn wait(&self, observed_generation: u64) {
        let mut g = self.shared.lock.lock().unwrap();
        while self.shared.generation.load(Ordering::SeqCst) == observed_generation {
            g = self.shared.cv.wait(g).unwrap();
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
