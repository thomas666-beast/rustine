//! Stackful-coroutine scheduler (experimental, feature `coroutines`, Unix only).
//!
//! Goroutines are coroutines on small lazily-committed stacks. A blocked
//! goroutine *parks* (suspends without being re-queued) until a `Waker` wakes it.
//!
//! Soundness design: a coroutine never leaves the worker thread it was created
//! on, because its stack may hold `!Send` values. Only the `Waker` (an
//! `Arc<TaskHandle>` made of atomics plus a mutex-protected inbox) crosses
//! threads, so wakers are `Send + Sync` and can be woken from anywhere.
//!
//! Hot-path design: tasks live in a slab (no hashing); a spawned goroutine owns
//! no stack until it first runs; stacks come from a chunked arena and finished
//! goroutines return theirs to a pool; same-worker wakes skip every lock; the
//! cross-thread inbox is only locked when the atomic `pending` flag says
//! something is waiting.
//!
//! Timers: [`sleep`] and [`wake_at`] use a per-worker deadline heap. An idle
//! worker sleeps until the earliest deadline.
//!
//! Like Go, `run` reports a deadlock when goroutines are alive but none can
//! run and no timer is pending. Use [`run_with`] with `detect_deadlock: false`
//! if other OS threads may still wake goroutines.

use std::cell::{Cell, RefCell};
use std::cmp::Ordering as CmpOrdering;
use std::collections::{BinaryHeap, VecDeque};
use std::rc::Rc;
use std::sync::atomic::Ordering::{AcqRel, Acquire, Release};
use std::sync::atomic::{AtomicBool, AtomicU8};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::{Duration, Instant};

use corosensei::{Coroutine, CoroutineResult, Yielder};

use crate::arena::{Arena, ArenaStack};

/// Usable stack size per goroutine. Pages are committed lazily by the OS.
const STACK_SIZE: usize = 256 * 1024;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Signal {
    Yield,
    Park,
}

const QUEUED: u8 = 0;
const RUNNING: u8 = 1;
const PARKED: u8 = 2;
/// `wake` arrived while running: re-queue instead of parking.
const NOTIFIED: u8 = 3;
const DONE: u8 = 4;

type Co = Coroutine<(), Signal, (), ArenaStack>;
type Body = Box<dyn FnOnce()>;

/// Cross-thread part of a worker: where foreign threads deliver wakeups.
struct WorkerShared {
    inbox: Mutex<Vec<Arc<TaskHandle>>>,
    /// `true` iff `inbox` may be non-empty. Written only under the inbox lock.
    pending: AtomicBool,
    /// `true` while the worker waits on `cv`. Written only under the inbox lock.
    sleeping: AtomicBool,
    cv: Condvar,
}

struct TaskHandle {
    /// Slab index. Reused after the task finishes, which is safe: a finished
    /// handle is `DONE` and can never be scheduled again.
    id: usize,
    state: AtomicU8,
    worker: Arc<WorkerShared>,
}

/// A pending wakeup. Ordered so the *earliest* deadline is the heap's top.
struct Timer {
    deadline: Instant,
    seq: u64,
    waker: Waker,
}

impl PartialEq for Timer {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline && self.seq == other.seq
    }
}
impl Eq for Timer {}
impl PartialOrd for Timer {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}
impl Ord for Timer {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        other
            .deadline
            .cmp(&self.deadline)
            .then(other.seq.cmp(&self.seq))
    }
}

/// Worker-thread-local state. Never shared: it owns the (non-`Send`) coroutines.
///
/// Field order matters: fields drop top to bottom, and `arena` must be dropped
/// last because every coroutine in `tasks` runs on memory it owns.
struct Local {
    shared: Arc<WorkerShared>,
    ready: RefCell<VecDeque<Arc<TaskHandle>>>,
    /// Started, suspended coroutines. Kept as plain `Option<Co>` so the
    /// switch path stays as cheap as possible.
    tasks: RefCell<Vec<Option<Co>>>,
    /// Spawned-but-not-started bodies (no stack yet). Same indices as `tasks`.
    bodies: RefCell<Vec<Option<Body>>>,
    free: RefCell<Vec<usize>>,
    /// Stacks returned by finished goroutines, ready for reuse.
    stacks: RefCell<Vec<ArenaStack>>,
    timers: RefCell<BinaryHeap<Timer>>,
    timer_seq: Cell<u64>,
    live: Cell<usize>,
    arena: RefCell<Arena>,
}

thread_local! {
    static LOCAL: RefCell<Option<Rc<Local>>> = const { RefCell::new(None) };
    /// Points at the handle the run loop is currently resuming (the loop's
    /// `Arc` keeps it alive for the whole resume).
    static CURRENT: Cell<*const TaskHandle> = const { Cell::new(std::ptr::null()) };
    static YIELDER: Cell<*const Yielder<(), Signal>> = const { Cell::new(std::ptr::null()) };
    static IN_CO: Cell<bool> = const { Cell::new(false) };
}

/// Handle used to make a parked goroutine runnable again. `Send + Sync`.
#[derive(Clone)]
pub struct Waker(Arc<TaskHandle>);

impl Waker {
    /// Wake the goroutine. Safe to call from any thread, before or after the
    /// goroutine parks, and any number of times.
    pub fn wake(&self) {
        let h = &self.0;
        loop {
            match h.state.load(Acquire) {
                PARKED => {
                    if h.state
                        .compare_exchange(PARKED, QUEUED, AcqRel, Acquire)
                        .is_ok()
                    {
                        schedule(h);
                        return;
                    }
                }
                RUNNING => {
                    if h.state
                        .compare_exchange(RUNNING, NOTIFIED, AcqRel, Acquire)
                        .is_ok()
                    {
                        return;
                    }
                }
                _ => return,
            }
        }
    }
}

/// Make a handle runnable on its worker: directly if we are on that worker,
/// otherwise through its inbox.
fn schedule(h: &Arc<TaskHandle>) {
    let local_hit = LOCAL.with(|l| match &*l.borrow() {
        Some(l) if Arc::ptr_eq(&l.shared, &h.worker) => {
            l.ready.borrow_mut().push_back(h.clone());
            true
        }
        _ => false,
    });
    if local_hit {
        return;
    }
    let w = &h.worker;
    let mut inbox = w.inbox.lock().unwrap_or_else(PoisonError::into_inner);
    inbox.push(h.clone());
    w.pending.store(true, Release);
    let sleeping = w.sleeping.load(Acquire);
    drop(inbox);
    if sleeping {
        w.cv.notify_one();
    }
}

/// `true` while executing inside a goroutine on this thread.
pub fn in_goroutine() -> bool {
    IN_CO.with(|c| c.get())
}

fn suspend(sig: Signal) {
    let y = YIELDER.with(|c| c.get());
    assert!(
        in_goroutine() && !y.is_null(),
        "not running inside a goroutine"
    );
    // SAFETY: `y` is the Yielder of the coroutine executing on this thread
    // right now (set when it started and restored below after every resume).
    // It is valid while that coroutine's stack is alive, and we are on it.
    unsafe { (*y).suspend(sig) };
    // Other goroutines may have overwritten the thread-local meanwhile.
    YIELDER.with(|c| c.set(y));
}

/// Let other goroutines run; this one stays runnable.
pub fn yield_now() {
    suspend(Signal::Yield);
}

/// Block this goroutine until its `Waker` is woken. Callers must re-check
/// their condition in a loop. A `wake` between taking the waker and calling
/// `park` is not lost.
pub fn park() {
    suspend(Signal::Park);
}

/// Waker for the goroutine that is running right now.
pub fn current_waker() -> Waker {
    let p = CURRENT.with(|c| c.get());
    assert!(
        in_goroutine() && !p.is_null(),
        "not running inside a goroutine"
    );
    // SAFETY: `p` was produced by `Arc::as_ptr` on the `Arc<TaskHandle>` that
    // the run loop holds for the entire duration of this resume, so the
    // strong count is at least 1 and the allocation is live.
    unsafe {
        Arc::increment_strong_count(p);
        Waker(Arc::from_raw(p))
    }
}

/// Arrange for the current goroutine to be woken at `deadline`. Pair it with
/// [`park`] inside a loop that re-checks the clock: wakeups can be spurious.
pub fn wake_at(deadline: Instant) {
    let waker = current_waker();
    let l = LOCAL
        .with(|l| l.borrow().clone())
        .expect("sched::wake_at called outside sched::run");
    let seq = l.timer_seq.get();
    l.timer_seq.set(seq + 1);
    l.timers.borrow_mut().push(Timer {
        deadline,
        seq,
        waker,
    });
}

/// Park only this goroutine for at least `d`; other goroutines keep running.
pub fn sleep(d: Duration) {
    let deadline = Instant::now() + d;
    while Instant::now() < deadline {
        wake_at(deadline);
        park();
    }
}

/// Build the coroutine for a goroutine that is about to run for the first time.
#[cold]
#[inline(never)]
fn start(l: &Local, id: usize) -> Co {
    let f = l.bodies.borrow_mut()[id]
        .take()
        .expect("scheduled task has no body");
    let pooled = l.stacks.borrow_mut().pop();
    let stack = match pooled {
        Some(s) => s,
        None => l.arena.borrow_mut().alloc(),
    };
    Coroutine::with_stack(stack, move |y: &Yielder<(), Signal>, ()| {
        YIELDER.with(|c| c.set(y as *const Yielder<(), Signal>));
        f();
    })
}

/// Start a goroutine on this worker. Must be called from inside `run`.
/// The closure need not be `Send`: the goroutine never leaves this thread.
pub fn spawn<F: FnOnce() + 'static>(f: F) {
    let l = LOCAL
        .with(|l| l.borrow().clone())
        .expect("sched::spawn called outside sched::run");
    let popped = l.free.borrow_mut().pop();
    let id = match popped {
        Some(i) => i,
        None => {
            let mut t = l.tasks.borrow_mut();
            t.push(None);
            l.bodies.borrow_mut().push(None);
            t.len() - 1
        }
    };
    l.bodies.borrow_mut()[id] = Some(Box::new(f));
    let handle = Arc::new(TaskHandle {
        id,
        state: AtomicU8::new(QUEUED),
        worker: l.shared.clone(),
    });
    l.live.set(l.live.get() + 1);
    l.ready.borrow_mut().push_back(handle);
}

pub struct Options {
    /// Panic with Go's "all goroutines are asleep" message when every
    /// goroutine is blocked. Turn off if other OS threads may wake goroutines.
    pub detect_deadlock: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self {
            detect_deadlock: true,
        }
    }
}

struct Reset;

impl Drop for Reset {
    fn drop(&mut self) {
        // Take the scheduler out first so destructors that run while it is
        // dropped can still use the thread-locals.
        let local = LOCAL.with(|c| c.borrow_mut().take());
        if std::thread::panicking() {
            // Unwinding suspended coroutines while already panicking could
            // double-panic; leak them (and their stacks) instead.
            std::mem::forget(local);
        } else {
            drop(local);
        }
        CURRENT.with(|c| c.set(std::ptr::null()));
        YIELDER.with(|c| c.set(std::ptr::null()));
        IN_CO.with(|c| c.set(false));
    }
}

/// Wake every goroutine whose timer has expired.
#[inline]
fn fire_timers(l: &Local) {
    if l.timers.borrow().is_empty() {
        return;
    }
    fire_due(l);
}

#[cold]
#[inline(never)]
fn fire_due(l: &Local) {
    let now = Instant::now();
    loop {
        let due = {
            let mut t = l.timers.borrow_mut();
            match t.peek() {
                Some(top) if top.deadline <= now => t.pop(),
                _ => None,
            }
        };
        match due {
            Some(t) => t.waker.wake(),
            None => break,
        }
    }
}

/// Run `main` as the first goroutine until every goroutine has finished.
pub fn run<F: FnOnce() + 'static>(main: F) {
    run_with(Options::default(), main);
}

pub fn run_with<F: FnOnce() + 'static>(opts: Options, main: F) {
    let shared = Arc::new(WorkerShared {
        inbox: Mutex::new(Vec::new()),
        pending: AtomicBool::new(false),
        sleeping: AtomicBool::new(false),
        cv: Condvar::new(),
    });
    let local = Rc::new(Local {
        shared: shared.clone(),
        ready: RefCell::new(VecDeque::new()),
        tasks: RefCell::new(Vec::new()),
        bodies: RefCell::new(Vec::new()),
        free: RefCell::new(Vec::new()),
        stacks: RefCell::new(Vec::new()),
        timers: RefCell::new(BinaryHeap::new()),
        timer_seq: Cell::new(0),
        live: Cell::new(0),
        arena: RefCell::new(Arena::new(STACK_SIZE)),
    });
    LOCAL.with(|c| {
        let mut slot = c.borrow_mut();
        assert!(slot.is_none(), "sched::run is not re-entrant");
        *slot = Some(local.clone());
    });
    let _reset = Reset;

    spawn(main);

    loop {
        fire_timers(&local);

        if shared.pending.load(Acquire) {
            let mut inbox = shared.inbox.lock().unwrap_or_else(PoisonError::into_inner);
            local.ready.borrow_mut().extend(inbox.drain(..));
            shared.pending.store(false, Release);
        }

        let next = local.ready.borrow_mut().pop_front();
        let Some(h) = next else {
            if local.live.get() == 0 {
                break;
            }
            let next_deadline = local.timers.borrow().peek().map(|t| t.deadline);
            let mut inbox = shared.inbox.lock().unwrap_or_else(PoisonError::into_inner);
            if inbox.is_empty() {
                match next_deadline {
                    Some(deadline) => {
                        // A timer is pending: sleep until it is due (or woken).
                        let now = Instant::now();
                        if deadline > now {
                            shared.sleeping.store(true, Release);
                            let (guard, _) = shared
                                .cv
                                .wait_timeout(inbox, deadline - now)
                                .unwrap_or_else(PoisonError::into_inner);
                            inbox = guard;
                            shared.sleeping.store(false, Release);
                        }
                        drop(inbox);
                    }
                    None => {
                        if opts.detect_deadlock {
                            drop(inbox);
                            panic!(
                                "all goroutines are asleep - deadlock! ({} blocked)",
                                local.live.get()
                            );
                        }
                        shared.sleeping.store(true, Release);
                        while inbox.is_empty() {
                            inbox = shared
                                .cv
                                .wait(inbox)
                                .unwrap_or_else(PoisonError::into_inner);
                        }
                        shared.sleeping.store(false, Release);
                    }
                }
            }
            continue;
        };

        h.state.store(RUNNING, Release);
        let parked = local.tasks.borrow_mut()[h.id].take();
        let mut co = match parked {
            Some(co) => co,
            None => start(&local, h.id),
        };
        CURRENT.with(|c| c.set(Arc::as_ptr(&h)));
        IN_CO.with(|c| c.set(true));
        let res = co.resume(());
        IN_CO.with(|c| c.set(false));

        match res {
            CoroutineResult::Yield(Signal::Yield) => {
                local.tasks.borrow_mut()[h.id] = Some(co);
                h.state.store(QUEUED, Release);
                local.ready.borrow_mut().push_back(h);
            }
            CoroutineResult::Yield(Signal::Park) => {
                local.tasks.borrow_mut()[h.id] = Some(co);
                if h.state
                    .compare_exchange(RUNNING, PARKED, AcqRel, Acquire)
                    .is_err()
                {
                    // NOTIFIED while running: do not sleep.
                    h.state.store(QUEUED, Release);
                    local.ready.borrow_mut().push_back(h);
                }
            }
            CoroutineResult::Return(()) => {
                h.state.store(DONE, Release);
                local.live.set(local.live.get() - 1);
                local.free.borrow_mut().push(h.id);
                local.stacks.borrow_mut().push(co.into_stack());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn waker_is_send_and_sync() {
        fn check<T: Send + Sync>() {}
        check::<Waker>();
    }

    #[test]
    fn spawn_runs_and_yield_interleaves() {
        let log = Rc::new(RefCell::new(Vec::<&'static str>::new()));
        let l = log.clone();
        run(move || {
            let (a, b) = (l.clone(), l.clone());
            spawn(move || {
                a.borrow_mut().push("a1");
                yield_now();
                a.borrow_mut().push("a2");
            });
            spawn(move || {
                b.borrow_mut().push("b1");
                yield_now();
                b.borrow_mut().push("b2");
            });
        });
        assert_eq!(*log.borrow(), vec!["a1", "b1", "a2", "b2"]);
    }

    #[test]
    fn park_and_wake_same_worker() {
        let log = Rc::new(RefCell::new(Vec::<&'static str>::new()));
        let slot: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));
        let (l, s) = (log.clone(), slot.clone());
        run(move || {
            let (la, sa) = (l.clone(), s.clone());
            spawn(move || {
                *sa.borrow_mut() = Some(current_waker());
                la.borrow_mut().push("parking");
                park();
                la.borrow_mut().push("woken");
            });
            let (lb, sb) = (l.clone(), s.clone());
            spawn(move || {
                lb.borrow_mut().push("waking");
                sb.borrow_mut().take().expect("waker stored").wake();
            });
        });
        assert_eq!(*log.borrow(), vec!["parking", "waking", "woken"]);
    }

    #[test]
    fn wake_before_park_is_not_lost() {
        let done = Rc::new(Cell::new(false));
        let d = done.clone();
        run(move || {
            current_waker().wake();
            park();
            d.set(true);
        });
        assert!(done.get());
    }

    #[test]
    fn wake_from_another_os_thread() {
        let done = Arc::new(AtomicBool::new(false));
        let d = done.clone();
        let (tx, rx) = std::sync::mpsc::channel::<Waker>();
        let t = std::thread::spawn(move || {
            let w = rx.recv().unwrap();
            std::thread::sleep(Duration::from_millis(20));
            w.wake();
        });
        run_with(
            Options {
                detect_deadlock: false,
            },
            move || {
                tx.send(current_waker()).unwrap();
                park();
                d.store(true, Ordering::SeqCst);
            },
        );
        t.join().unwrap();
        assert!(done.load(Ordering::SeqCst));
    }

    #[test]
    fn many_cross_thread_wakes_never_hang() {
        const N: usize = 2000;
        let done = Arc::new(AtomicBool::new(false));
        let d = done.clone();
        let (tx, rx) = std::sync::mpsc::channel::<Waker>();
        let t = std::thread::spawn(move || {
            for w in rx {
                w.wake();
            }
        });
        run_with(
            Options {
                detect_deadlock: false,
            },
            move || {
                for _ in 0..N {
                    tx.send(current_waker()).unwrap();
                    park();
                }
                d.store(true, Ordering::SeqCst);
                drop(tx);
            },
        );
        t.join().unwrap();
        assert!(done.load(Ordering::SeqCst));
    }

    #[test]
    fn stale_waker_cannot_wake_a_task_reusing_its_slot() {
        let log = Rc::new(RefCell::new(Vec::<&'static str>::new()));
        let l = log.clone();
        run(move || {
            let stale: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));
            let s = stale.clone();
            spawn(move || *s.borrow_mut() = Some(current_waker()));
            yield_now(); // task A runs and finishes; its slab slot is freed

            let b_waker: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));
            let (bw, lb) = (b_waker.clone(), l.clone());
            spawn(move || {
                *bw.borrow_mut() = Some(current_waker());
                park();
                lb.borrow_mut().push("b-woken");
            });
            yield_now(); // B runs and parks (it reused A's slot)

            stale.borrow().as_ref().expect("stale waker").wake();
            yield_now();
            assert!(l.borrow().is_empty(), "stale waker woke an unrelated task");

            b_waker.borrow().as_ref().expect("b waker").wake();
            yield_now();
            assert_eq!(*l.borrow(), vec!["b-woken"]);
        });
    }

    #[test]
    fn sequential_spawns_reuse_stacks() {
        let count = Rc::new(Cell::new(0usize));
        let c = count.clone();
        run(move || {
            for _ in 0..100_000 {
                let c = c.clone();
                spawn(move || c.set(c.get() + 1));
                yield_now();
            }
        });
        assert_eq!(count.get(), 100_000);
    }

    #[test]
    fn sleep_parks_only_the_sleeper() {
        let log = Rc::new(RefCell::new(Vec::<&'static str>::new()));
        let l = log.clone();
        let start = Instant::now();
        run(move || {
            let a = l.clone();
            spawn(move || {
                sleep(Duration::from_millis(40));
                a.borrow_mut().push("a-done");
            });
            let b = l.clone();
            spawn(move || b.borrow_mut().push("b-done"));
        });
        assert_eq!(*log.borrow(), vec!["b-done", "a-done"]);
        assert!(start.elapsed() >= Duration::from_millis(40));
    }

    #[test]
    fn timers_fire_in_deadline_order() {
        let log = Rc::new(RefCell::new(Vec::<&'static str>::new()));
        let l = log.clone();
        run(move || {
            for (name, ms) in [("c", 60u64), ("a", 20), ("b", 40)] {
                let l = l.clone();
                spawn(move || {
                    sleep(Duration::from_millis(ms));
                    l.borrow_mut().push(name);
                });
            }
        });
        assert_eq!(*log.borrow(), vec!["a", "b", "c"]);
    }

    #[test]
    fn pending_timer_is_not_a_deadlock() {
        let done = Rc::new(Cell::new(false));
        let d = done.clone();
        run(move || {
            sleep(Duration::from_millis(30));
            d.set(true);
        });
        assert!(done.get());
    }

    #[test]
    #[should_panic(expected = "deadlock")]
    fn deadlock_is_reported() {
        run(park);
    }

    #[test]
    fn ten_thousand_goroutines() {
        const N: usize = 10_000;
        let count = Rc::new(Cell::new(0usize));
        let c = count.clone();
        run(move || {
            for _ in 0..N {
                let c = c.clone();
                spawn(move || {
                    for _ in 0..3 {
                        yield_now();
                    }
                    c.set(c.get() + 1);
                });
            }
        });
        assert_eq!(count.get(), N);
    }

    #[test]
    fn ten_thousand_parked_goroutines_all_wake() {
        const N: usize = 10_000;
        let wakers: Rc<RefCell<Vec<Waker>>> = Rc::new(RefCell::new(Vec::new()));
        let count = Rc::new(Cell::new(0usize));
        let (w, c) = (wakers.clone(), count.clone());
        run(move || {
            for _ in 0..N {
                let (w, c) = (w.clone(), c.clone());
                spawn(move || {
                    w.borrow_mut().push(current_waker());
                    park();
                    c.set(c.get() + 1);
                });
            }
            yield_now(); // everyone starts and parks
            assert_eq!(w.borrow().len(), N);
            for waker in w.borrow().iter() {
                waker.wake();
            }
        });
        assert_eq!(count.get(), N);
    }

    #[test]
    fn run_can_be_called_again_on_the_same_thread() {
        for _ in 0..3 {
            let hit = Rc::new(Cell::new(false));
            let h = hit.clone();
            run(move || h.set(true));
            assert!(hit.get());
        }
    }
}
