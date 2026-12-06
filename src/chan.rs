//! Go-style MPMC channels.

use std::collections::VecDeque;
use std::fmt;

use crate::selector::{Selector, SelectorShared};
use crate::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, SelRef};

#[derive(Debug, PartialEq, Eq)]
pub enum RecvError {
    Closed,
}

#[derive(Debug, PartialEq, Eq)]
pub enum TryRecvError {
    Empty,
    Closed,
}

#[derive(PartialEq, Eq)]
pub enum SendError<T> {
    Closed(T),
}

#[derive(PartialEq, Eq)]
pub enum TrySendError<T> {
    Full(T),
    Closed(T),
}

impl<T> fmt::Debug for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SendError::Closed(..)")
    }
}
impl<T> fmt::Debug for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("TrySendError::Full(..)"),
            Self::Closed(_) => f.write_str("TrySendError::Closed(..)"),
        }
    }
}
impl fmt::Display for RecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("receiving on a closed channel")
    }
}
impl fmt::Display for TryRecvError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("channel is empty"),
            Self::Closed => f.write_str("receiving on a closed channel"),
        }
    }
}
impl<T> fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("sending on a closed channel")
    }
}
impl<T> fmt::Display for TrySendError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full(_) => f.write_str("channel is full"),
            Self::Closed(_) => f.write_str("sending on a closed channel"),
        }
    }
}
impl std::error::Error for RecvError {}
impl std::error::Error for TryRecvError {}
impl<T> std::error::Error for SendError<T> {}
impl<T> std::error::Error for TrySendError<T> {}

struct Inner<T> {
    /// (ticket, value). Tickets increase monotonically, so a sender knows its
    /// value was taken once the front ticket is greater than its own.
    buf: VecDeque<(u64, T)>,
    cap: usize,
    closed: bool,
    senders: usize,
    receivers: usize,
    next_ticket: u64,
    // Parked-thread counts: let us skip futex syscalls when nobody waits.
    recv_waiters: usize,
    send_waiters: usize,
    ack_waiters: usize,
    selectors: Vec<SelRef<SelectorShared>>,
}

impl<T> Inner<T> {
    #[inline]
    fn wake_selectors(&mut self) {
        if self.selectors.is_empty() {
            return;
        }
        self.selectors.retain(|w| match w.upgrade() {
            Some(s) => {
                s.signal();
                true
            }
            None => false,
        });
    }

    #[inline]
    fn push(&mut self, value: T) -> u64 {
        let t = self.next_ticket;
        self.next_ticket += 1;
        self.buf.push_back((t, value));
        t
    }
}

struct Shared<T> {
    inner: Mutex<Inner<T>>,
    can_recv: Condvar, // data available / closed
    can_send: Condvar, // buffered: space available
    acked: Condvar,    // unbuffered: a value was taken
}

impl<T> Shared<T> {
    #[inline]
    fn lock(&self) -> MutexGuard<'_, Inner<T>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[inline]
fn wait<'a, T>(cv: &Condvar, g: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    cv.wait(g).unwrap_or_else(PoisonError::into_inner)
}

pub fn channel<T>(cap: usize) -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared {
        inner: Mutex::new(Inner {
            buf: VecDeque::with_capacity(cap.min(1024)),
            cap,
            closed: false,
            senders: 1,
            receivers: 1,
            next_ticket: 0,
            recv_waiters: 0,
            send_waiters: 0,
            ack_waiters: 0,
            selectors: Vec::new(),
        }),
        can_recv: Condvar::new(),
        can_send: Condvar::new(),
        acked: Condvar::new(),
    });
    (
        Sender {
            shared: shared.clone(),
        },
        Receiver { shared },
    )
}

pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}

pub struct Receiver<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.shared.lock().senders += 1;
        Sender {
            shared: self.shared.clone(),
        }
    }
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        self.shared.lock().receivers += 1;
        Receiver {
            shared: self.shared.clone(),
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let mut g = self.shared.lock();
        g.senders -= 1;
        if g.senders == 0 {
            g.wake_selectors();
            if g.recv_waiters > 0 {
                self.shared.can_recv.notify_all();
            }
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let mut g = self.shared.lock();
        g.receivers -= 1;
        if g.receivers == 0 {
            // Blocked senders must observe the disconnect.
            if g.send_waiters > 0 {
                self.shared.can_send.notify_all();
            }
            if g.ack_waiters > 0 {
                self.shared.acked.notify_all();
            }
        }
    }
}

impl<T> Sender<T> {
    /// Blocking send. Panics if the channel is closed (Go semantics).
    pub fn send(&self, value: T) {
        if self.send_checked(value).is_err() {
            panic!("send on closed rustine channel");
        }
    }

    /// Blocking send that reports closure instead of panicking.
    pub fn send_checked(&self, value: T) -> Result<(), SendError<T>> {
        self.send_impl(value, true).map_err(|e| match e {
            TrySendError::Closed(v) | TrySendError::Full(v) => SendError::Closed(v),
        })
    }

    /// Never blocks. For unbuffered channels it succeeds only if a receiver
    /// is already parked and unclaimed.
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        self.send_impl(value, false)
    }

    fn send_impl(&self, value: T, block: bool) -> Result<(), TrySendError<T>> {
        let sh = &*self.shared;
        let mut g = sh.lock();
        if g.cap == 0 {
            return Self::handoff(sh, g, value, block);
        }
        loop {
            if g.closed || g.receivers == 0 {
                return Err(TrySendError::Closed(value));
            }
            if g.buf.len() < g.cap {
                g.push(value);
                g.wake_selectors();
                if g.recv_waiters > 0 {
                    sh.can_recv.notify_one();
                }
                return Ok(());
            }
            if !block {
                return Err(TrySendError::Full(value));
            }
            g.send_waiters += 1;
            g = wait(&sh.can_send, g);
            g.send_waiters -= 1;
        }
    }

    fn handoff(
        sh: &Shared<T>,
        mut g: MutexGuard<'_, Inner<T>>,
        value: T,
        block: bool,
    ) -> Result<(), TrySendError<T>> {
        if g.closed || g.receivers == 0 {
            return Err(TrySendError::Closed(value));
        }
        if !block && g.recv_waiters <= g.buf.len() {
            return Err(TrySendError::Full(value));
        }
        let ticket = g.push(value);
        g.wake_selectors();
        if g.recv_waiters > 0 {
            sh.can_recv.notify_one();
        }
        if !block {
            return Ok(());
        }
        loop {
            // Taken once the oldest queued ticket is newer than ours.
            if g.buf.front().is_none_or(|(t, _)| *t > ticket) {
                return Ok(());
            }
            if g.closed || g.receivers == 0 {
                let pos = g
                    .buf
                    .iter()
                    .position(|(t, _)| *t == ticket)
                    .expect("ticket queued");
                let (_, v) = g.buf.remove(pos).expect("valid index");
                return Err(TrySendError::Closed(v));
            }
            g.ack_waiters += 1;
            g = wait(&sh.acked, g);
            g.ack_waiters -= 1;
        }
    }

    /// Idempotent. Receivers drain buffered values, then observe `Closed`.
    pub fn close(&self) {
        let mut g = self.shared.lock();
        g.closed = true;
        g.wake_selectors();
        drop(g);
        self.shared.can_recv.notify_all();
        self.shared.can_send.notify_all();
        self.shared.acked.notify_all();
    }
}

impl<T> Receiver<T> {
    pub fn recv(&self) -> Result<T, RecvError> {
        self.recv_impl(true).map_err(|_| RecvError::Closed)
    }

    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        self.recv_impl(false)
    }

    fn recv_impl(&self, block: bool) -> Result<T, TryRecvError> {
        let sh = &*self.shared;
        let mut g = sh.lock();
        loop {
            if let Some((_, v)) = g.buf.pop_front() {
                if g.cap == 0 {
                    if g.ack_waiters > 0 {
                        sh.acked.notify_all();
                    }
                } else if g.send_waiters > 0 {
                    sh.can_send.notify_one();
                }
                return Ok(v);
            }
            if g.closed || g.senders == 0 {
                return Err(TryRecvError::Closed);
            }
            if !block {
                return Err(TryRecvError::Empty);
            }
            g.recv_waiters += 1;
            g = wait(&sh.can_recv, g);
            g.recv_waiters -= 1;
        }
    }

    /// Register `selector`. Dead registrations are pruned here, so the list
    /// stays bounded by the number of live selectors even if nothing is sent.
    pub fn watch_selector(&self, selector: &Selector) {
        let mut g = self.shared.lock();
        g.selectors.retain(|x| x.is_alive());
        if !g.selectors.iter().any(|x| x.same(selector.shared())) {
            g.selectors.push(SelRef::new(selector.shared()));
        }
    }
}

/// `for v in rx` drains until the channel is closed.
impl<T> Iterator for Receiver<T> {
    type Item = T;
    fn next(&mut self) -> Option<T> {
        self.recv().ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;
    use std::time::Duration;

    #[test]
    fn buffered_send_recv() {
        let (tx, rx) = channel(2);
        tx.send(1);
        tx.send(2);
        assert_eq!(rx.recv(), Ok(1));
        assert_eq!(rx.recv(), Ok(2));
    }

    #[test]
    fn unbuffered_rendezvous() {
        let (tx, rx) = channel(0);
        let t = thread::spawn(move || {
            tx.send(42);
        });
        thread::sleep(Duration::from_millis(50));
        assert_eq!(rx.recv(), Ok(42));
        t.join().unwrap();
    }

    #[test]
    fn close_drains_then_reports_closed() {
        let (tx, rx) = channel(2);
        tx.send(1);
        tx.send(2);
        tx.close();
        assert_eq!(rx.recv(), Ok(1));
        assert_eq!(rx.recv(), Ok(2));
        assert_eq!(rx.recv(), Err(RecvError::Closed));
    }

    #[test]
    #[should_panic(expected = "closed rustine channel")]
    fn send_after_close_panics() {
        let (tx, _rx) = channel(1);
        tx.close();
        tx.send(0);
    }

    #[test]
    fn unbuffered_many_senders_all_return() {
        for _ in 0..200 {
            let (tx, rx) = channel(0);
            let hs: Vec<_> = (0..8)
                .map(|i| {
                    let tx = tx.clone();
                    thread::spawn(move || tx.send(i))
                })
                .collect();
            drop(tx);
            let mut got: Vec<_> = rx.collect();
            got.sort();
            assert_eq!(got, (0..8).collect::<Vec<_>>());
            for h in hs {
                h.join().unwrap();
            }
        }
    }

    #[test]
    fn blocked_sender_errors_when_receivers_drop() {
        let (tx, rx) = channel::<u8>(0);
        let h = thread::spawn(move || tx.send_checked(1));
        thread::sleep(Duration::from_millis(30));
        drop(rx);
        assert!(h.join().unwrap().is_err());
    }

    #[test]
    fn try_send_never_blocks() {
        let (tx, _rx) = channel::<u8>(1);
        assert!(tx.try_send(1).is_ok());
        assert!(matches!(tx.try_send(2), Err(TrySendError::Full(2))));
        let (tx0, _rx0) = channel::<u8>(0);
        assert!(matches!(tx0.try_send(1), Err(TrySendError::Full(1))));
    }

    #[test]
    fn selector_list_stays_bounded() {
        let (_tx, rx) = channel::<u8>(0);
        for _ in 0..10_000 {
            let s = Selector::new();
            rx.watch_selector(&s);
        }
        assert!(rx.shared.lock().selectors.len() <= 2);
    }

    #[test]
    fn selector_wakes_on_send() {
        let (_tx_a, rx_a) = channel::<i32>(0);
        let (tx_b, rx_b) = channel::<i32>(0);
        let sel = Selector::new();
        rx_a.watch_selector(&sel);
        rx_b.watch_selector(&sel);
        let generation_before = sel.generation();
        let h = thread::spawn(move || {
            thread::sleep(Duration::from_millis(30));
            tx_b.send(7);
        });
        sel.wait(generation_before);
        let got = rx_a.try_recv().or_else(|_| rx_b.try_recv());
        assert_eq!(got, Ok(7));
        h.join().unwrap();
    }

    #[test]
    fn selector_no_lost_wakeups() {
        for _ in 0..1000 {
            let (tx, rx) = channel::<u8>(0);
            let sel = Selector::new();
            rx.watch_selector(&sel);
            let generation_before = sel.generation();
            let h = thread::spawn(move || {
                tx.send(1);
            });
            sel.wait(generation_before);
            assert_eq!(rx.try_recv(), Ok(1));
            h.join().unwrap();
        }
    }

    #[test]
    fn mpmc_counter() {
        const N: usize = 4;
        const M: usize = 1000;
        let (tx, rx) = channel(64);
        let received = Arc::new(AtomicUsize::new(0));
        let senders: Vec<_> = (0..N)
            .map(|_| {
                let tx = tx.clone();
                thread::spawn(move || (0..M).for_each(|i| tx.send(i)))
            })
            .collect();
        drop(tx);
        let receivers: Vec<_> = (0..N)
            .map(|_| {
                let rx = rx.clone();
                let r = received.clone();
                thread::spawn(move || {
                    for _ in rx {
                        r.fetch_add(1, Ordering::Relaxed);
                    }
                })
            })
            .collect();
        drop(rx);
        senders.into_iter().for_each(|s| s.join().unwrap());
        receivers.into_iter().for_each(|r| r.join().unwrap());
        assert_eq!(received.load(Ordering::Relaxed), N * M);
    }
}
