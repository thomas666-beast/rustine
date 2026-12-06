//! Sync primitives. Swapped for `loom`'s model-checked versions under `--cfg loom`.

#[cfg(not(loom))]
pub(crate) use std::sync::atomic::AtomicU64;
#[cfg(not(loom))]
pub(crate) use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
#[cfg(not(loom))]
pub(crate) use std::thread;

#[cfg(loom)]
pub(crate) use loom::sync::atomic::AtomicU64;
#[cfg(loom)]
pub(crate) use loom::sync::{Arc, Mutex, MutexGuard};
#[cfg(loom)]
pub(crate) use loom::thread;
#[cfg(loom)]
pub(crate) use std::sync::PoisonError;

/// Non-owning reference to a selector. `loom` has no `Weak`, so under loom
/// this is a strong reference (registrations are never pruned there).
#[cfg(not(loom))]
pub(crate) struct SelRef<T>(std::sync::Weak<T>);

#[cfg(not(loom))]
impl<T> SelRef<T> {
    pub(crate) fn new(a: &Arc<T>) -> Self {
        Self(Arc::downgrade(a))
    }
    pub(crate) fn upgrade(&self) -> Option<Arc<T>> {
        self.0.upgrade()
    }
    pub(crate) fn is_alive(&self) -> bool {
        self.0.strong_count() > 0
    }
    pub(crate) fn same(&self, a: &Arc<T>) -> bool {
        std::ptr::eq(self.0.as_ptr(), Arc::as_ptr(a))
    }
}

#[cfg(loom)]
pub(crate) struct SelRef<T>(Arc<T>);

#[cfg(loom)]
impl<T> SelRef<T> {
    pub(crate) fn new(a: &Arc<T>) -> Self {
        Self(a.clone())
    }
    pub(crate) fn upgrade(&self) -> Option<Arc<T>> {
        Some(self.0.clone())
    }
    pub(crate) fn is_alive(&self) -> bool {
        true
    }
    pub(crate) fn same(&self, a: &Arc<T>) -> bool {
        std::ptr::eq(&*self.0, &**a)
    }
}
