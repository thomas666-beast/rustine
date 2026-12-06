//! Go-style MPMC channels.

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex, Weak};

use crate::selector::{Selector, SelectorShared};

#[derive(Debug, PartialEq, Eq)]
pub enum RecvError {
    Closed,
}

#[derive(Debug, PartialEq, Eq)]
pub enum TryRecvError {
    Empty,
    Closed,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SendError<T> {
    Closed(T),
}

struct Inner<T> {
    buffer: VecDeque<T>,
    capacity: usize,
    closed: bool,
    senders: usize,
    receivers: usize,
    selectors: Vec<Weak<SelectorShared>>,
}

struct Shared<T> {
    inner: Mutex<Inner<T>>,
    can_send: Condvar,
    can_recv: Condvar,
}

pub fn channel<T>(cap: usize) -> (Sender<T>, Receiver<T>) {
    let shared = Arc::new(Shared {
        inner: Mutex::new(Inner {
            buffer: VecDeque::with_capacity(cap),
            capacity: cap,
            closed: false,
            senders: 1,
            receivers: 1,
            selectors: Vec::new(),
        }),
        can_send: Condvar::new(),
        can_recv: Condvar::new(),
    });
    (
        Sender { shared: shared.clone() },
        Receiver { shared },
    )
}

/// Signal all live selectors, pruning dead ones.
fn signal_all(selectors: &mut Vec<Weak<SelectorShared>>) {
    selectors.retain(|weak| {
        if let Some(s) = weak.upgrade() {
            s.signal();
            true
        } else {
            false
        }
    });
}

pub struct Sender<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        let mut g = self.shared.inner.lock().unwrap();
        g.senders += 1;
        drop(g);
        Sender { shared: self.shared.clone() }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let last = {
            let mut g = self.shared.inner.lock().unwrap();
            g.senders -= 1;
            if g.senders == 0 {
                signal_all(&mut g.selectors);
                true
            } else {
                false
            }
        };
        if last {
            self.shared.can_recv.notify_all();
        }
    }
}

pub struct Receiver<T> {
    shared: Arc<Shared<T>>,
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        let mut g = self.shared.inner.lock().unwrap();
        g.receivers += 1;
        drop(g);
        Receiver { shared: self.shared.clone() }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        let last = {
            let mut g = self.shared.inner.lock().unwrap();
            g.receivers -= 1;
            if g.receivers == 0 {
                signal_all(&mut g.selectors);
                true
            } else {
                false
            }
        };
        if last {
            self.shared.can_send.notify_all();
        }
    }
}

impl<T> Sender<T> {
    pub fn send(&self, value: T) {
        if self.try_send(value).is_err() {
            panic!("send on closed rustine channel");
        }
    }

    pub fn try_send(&self, value: T) -> Result<(), SendError<T>> {
        let value = value;
        let mut g = self.shared.inner.lock().unwrap();
        loop {
            if g.closed {
                return Err(SendError::Closed(value));
            }
            if g.capacity > 0 {
                if g.buffer.len() < g.capacity {
                    g.buffer.push_back(value);
                    signal_all(&mut g.selectors);
                    drop(g);
                    self.shared.can_recv.notify_one();
                    return Ok(());
                }
                g = self.shared.can_send.wait(g).unwrap();
                continue;
            }
            if g.receivers == 0 {
                g = self.shared.can_send.wait(g).unwrap();
                continue;
            }
            g.buffer.push_back(value);
            signal_all(&mut g.selectors);
            drop(g);
            self.shared.can_recv.notify_one();
            let mut g = self.shared.inner.lock().unwrap();
            loop {
                if g.buffer.is_empty() {
                    return Ok(());
                }
                if g.closed {
                    let v = g.buffer.pop_front().expect("handoff value present");
                    return Err(SendError::Closed(v));
                }
                g = self.shared.can_send.wait(g).unwrap();
            }
        }
    }

    pub fn close(&self) {
        let mut g = self.shared.inner.lock().unwrap();
        g.closed = true;
        signal_all(&mut g.selectors);
        drop(g);
        self.shared.can_recv.notify_all();
        self.shared.can_send.notify_all();
    }
}

impl<T> Receiver<T> {
    pub fn recv(&self) -> Result<T, RecvError> {
        let mut g = self.shared.inner.lock().unwrap();
        loop {
            if let Some(v) = g.buffer.pop_front() {
                signal_all(&mut g.selectors);
                drop(g);
                self.shared.can_send.notify_one();
                return Ok(v);
            }
            if g.closed || g.senders == 0 {
                return Err(RecvError::Closed);
            }
            g = self.shared.can_recv.wait(g).unwrap();
        }
    }

    pub fn try_recv(&self) -> Result<T, TryRecvError> {
        let mut g = self.shared.inner.lock().unwrap();
        if let Some(v) = g.buffer.pop_front() {
            signal_all(&mut g.selectors);
            drop(g);
            self.shared.can_send.notify_one();
            Ok(v)
        } else if g.closed || g.senders == 0 {
            Err(TryRecvError::Closed)
        } else {
            Err(TryRecvError::Empty)
        }
    }

    /// Register `selector` with this receiver. Dead selector weaks are pruned
    /// on the next `signal_all` call.
    pub fn watch_selector(&self, selector: &Selector) {
        let mut g = self.shared.inner.lock().unwrap();
        g.selectors.push(Arc::downgrade(selector.shared()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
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
        let t = thread::spawn(move || { tx.send(42); });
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
    fn mpmc_counter() {
        const N: usize = 4;
        const M: usize = 1000;
        let (tx, rx) = channel(64);
        let received = Arc::new(AtomicUsize::new(0));

        let mut senders = Vec::new();
        for _ in 0..N {
            let tx = tx.clone();
            senders.push(thread::spawn(move || {
                for i in 0..M { tx.send(i); }
            }));
        }
        drop(tx);

        let mut receivers = Vec::new();
        for _ in 0..N {
            let rx = rx.clone();
            let received = received.clone();
            receivers.push(thread::spawn(move || {
                while rx.recv().is_ok() {
                    received.fetch_add(1, Ordering::Relaxed);
                }
            }));
        }
        drop(rx);

        for s in senders { s.join().unwrap(); }
        for r in receivers { r.join().unwrap(); }
        assert_eq!(received.load(Ordering::Relaxed), N * M);
    }

    #[test]
    fn selector_wakes_on_send() {
        use crate::selector::Selector;
        let (tx_a, rx_a) = channel::<i32>(0);
        let (tx_b, rx_b) = channel::<i32>(0);
        let _ = tx_a;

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
        use crate::selector::Selector;
        for _ in 0..1000 {
            let (tx, rx) = channel::<u8>(0);
            let sel = Selector::new();
            rx.watch_selector(&sel);
            let generation_before = sel.generation();
            let h = thread::spawn(move || { tx.send(1); });
            sel.wait(generation_before);
            assert_eq!(rx.try_recv(), Ok(1));
            h.join().unwrap();
        }
    }
}
