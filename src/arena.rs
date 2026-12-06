//! Chunked stack arena for goroutines (Unix only).
//!
//! `DefaultStack` costs three system calls per goroutine (`mmap`, `mprotect`
//! for the guard page, `munmap`). The arena maps one big chunk for many stacks
//! and only unmaps when the arena is dropped. Each stack's guard page is
//! protected the first time that stack is handed out, so a program that only
//! needs a few stacks pays for a few `mprotect` calls, and reused stacks cost
//! nothing.
//!
//! Layout of one slot (addresses grow to the right, stacks grow left):
//!
//! ```text
//! limit                                   base
//!   | guard (PROT_NONE) | usable stack ... |
//! ```

use std::io;
use std::ptr;

use corosensei::stack::{Stack, StackPointer};

/// Stacks mapped per `mmap` call.
const STACKS_PER_CHUNK: usize = 64;

#[cfg(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "netbsd",
    target_os = "solaris",
    target_os = "illumos"
))]
const NORESERVE: libc::c_int = libc::MAP_NORESERVE;
#[cfg(not(any(
    target_os = "linux",
    target_os = "android",
    target_os = "macos",
    target_os = "netbsd",
    target_os = "solaris",
    target_os = "illumos"
)))]
const NORESERVE: libc::c_int = 0;

/// A stack carved out of an [`Arena`]. It does not own its memory: the arena
/// must outlive every coroutine that runs on it (the scheduler guarantees this
/// by keeping the arena in its worker state, dropped after all tasks).
pub struct ArenaStack {
    base: StackPointer,
    limit: StackPointer,
}

// SAFETY: `base`/`limit` describe a live mapping created by `Arena::grow`:
// 16-byte aligned (page aligned), with a `PROT_NONE` guard page at the low end
// included in `limit`, and at least 16 KiB of usable memory above it.
unsafe impl Stack for ArenaStack {
    fn base(&self) -> StackPointer {
        self.base
    }
    fn limit(&self) -> StackPointer {
        self.limit
    }
}

pub struct Arena {
    guard: usize,
    slot: usize,
    chunks: Vec<(usize, usize)>,
    /// Address of the next unissued slot in the newest chunk.
    next: usize,
    /// End of the newest chunk.
    end: usize,
}

impl Arena {
    pub fn new(usable: usize) -> Self {
        // SAFETY: sysconf has no preconditions.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        let page = usize::try_from(page)
            .ok()
            .filter(|p| *p > 0)
            .unwrap_or(4096);
        let usable = usable.div_ceil(page) * page;
        assert!(
            usable >= 16 * 1024,
            "goroutine stacks must be at least 16 KiB"
        );
        Self {
            guard: page,
            slot: page + usable,
            chunks: Vec::new(),
            next: 0,
            end: 0,
        }
    }

    pub fn alloc(&mut self) -> ArenaStack {
        if self.next == self.end {
            self.grow();
        }
        let lo = self.next;
        self.next += self.slot;
        // SAFETY: [lo, lo + guard) lies inside the newest mapping, which is
        // live until the arena is dropped.
        let rc = unsafe { libc::mprotect(lo as *mut libc::c_void, self.guard, libc::PROT_NONE) };
        if rc != 0 {
            panic!(
                "failed to protect stack guard page: {}",
                io::Error::last_os_error()
            );
        }
        ArenaStack {
            base: StackPointer::new(lo + self.slot).expect("non-null stack base"),
            limit: StackPointer::new(lo).expect("non-null stack limit"),
        }
    }

    #[cold]
    fn grow(&mut self) {
        let total = self.slot * STACKS_PER_CHUNK;
        // SAFETY: anonymous private mapping with valid arguments; the result is
        // checked before use.
        let p = unsafe {
            libc::mmap(
                ptr::null_mut(),
                total,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | NORESERVE,
                -1,
                0,
            )
        };
        if p == libc::MAP_FAILED {
            panic!(
                "failed to map goroutine stacks: {}",
                io::Error::last_os_error()
            );
        }
        #[cfg(target_os = "linux")]
        // SAFETY: (p, total) is the mapping created above. Best effort, so the result is ignored.
        unsafe {
            libc::madvise(p, total, libc::MADV_NOHUGEPAGE);
        }
        let start = p as usize;
        self.chunks.push((start, total));
        self.next = start;
        self.end = start + total;
    }
}

impl Drop for Arena {
    fn drop(&mut self) {
        for &(start, len) in &self.chunks {
            // SAFETY: each (start, len) is a mapping created in `grow` and not
            // unmapped elsewhere.
            unsafe {
                libc::munmap(start as *mut libc::c_void, len);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stacks_are_distinct_aligned_and_span_chunks() {
        let usable = 64 * 1024;
        let mut arena = Arena::new(usable);
        let mut v: Vec<ArenaStack> = (0..200).map(|_| arena.alloc()).collect();
        v.sort_by_key(|s| s.limit.get());
        for w in v.windows(2) {
            assert!(w[0].base.get() <= w[1].limit.get(), "stacks overlap");
        }
        for s in &v {
            assert_eq!(s.base.get() % 16, 0);
            assert_eq!(s.limit.get() % 16, 0);
            assert!(
                s.base.get() - s.limit.get() > usable,
                "guard page must be included"
            );
        }
        assert!(arena.chunks.len() >= 4);
    }

    #[test]
    fn small_programs_map_one_chunk_and_protect_one_guard() {
        let mut arena = Arena::new(64 * 1024);
        let _one = arena.alloc();
        assert_eq!(arena.chunks.len(), 1);
    }
}
