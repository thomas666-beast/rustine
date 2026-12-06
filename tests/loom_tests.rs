//! Model-checked concurrency tests. Run with:
//!
//!   RUSTFLAGS="--cfg loom" cargo test --release --test loom_tests
//!
//! Optionally bound the search: LOOM_MAX_PREEMPTIONS=3
//!
//! `select!` is not used here: its random arm order is non-deterministic,
//! which loom forbids. The tests follow the same protocol by hand instead.
#![cfg(loom)]

use loom::thread;
use rustine::chan::{RecvError, TryRecvError, channel};
use rustine::selector::Selector;

/// generation() -> poll -> wait(): the protocol `select!` uses.
#[test]
fn loom_selector_never_loses_a_wakeup() {
    loom::model(|| {
        let (tx, rx) = channel::<u8>(1);
        let sel = Selector::new();
        rx.watch_selector(&sel);

        let h = thread::spawn(move || {
            tx.send(1);
        });

        let got = loop {
            let g = sel.generation();
            match rx.try_recv() {
                Ok(v) => break v,
                Err(TryRecvError::Empty) => sel.wait(g),
                Err(TryRecvError::Closed) => panic!("closed before delivery"),
            }
        };
        assert_eq!(got, 1);
        h.join().unwrap();
    });
}

/// Two blocked senders on an unbuffered channel must both return.
#[test]
fn loom_unbuffered_two_senders_both_return() {
    loom::model(|| {
        let (tx, rx) = channel::<u8>(0);
        let tx2 = tx.clone();
        let h1 = thread::spawn(move || tx.send(1));
        let h2 = thread::spawn(move || tx2.send(2));

        let mut got = [rx.recv().unwrap(), rx.recv().unwrap()];
        got.sort();
        assert_eq!(got, [1, 2]);
        h1.join().unwrap();
        h2.join().unwrap();
    });
}

/// A sender blocked in the handoff must fail once every receiver is gone.
#[test]
fn loom_blocked_sender_sees_receiver_drop() {
    loom::model(|| {
        let (tx, rx) = channel::<u8>(0);
        let h = thread::spawn(move || tx.send_checked(1).is_err());
        drop(rx);
        assert!(h.join().unwrap());
    });
}

/// close() must wake a receiver parked in recv().
#[test]
fn loom_close_wakes_receiver() {
    loom::model(|| {
        let (tx, rx) = channel::<u8>(1);
        let h = thread::spawn(move || rx.recv());
        tx.close();
        assert_eq!(h.join().unwrap(), Err(RecvError::Closed));
    });
}

/// Dropping the last sender must wake a parked receiver.
#[test]
fn loom_last_sender_drop_wakes_receiver() {
    loom::model(|| {
        let (tx, rx) = channel::<u8>(1);
        let h = thread::spawn(move || rx.recv());
        drop(tx);
        assert_eq!(h.join().unwrap(), Err(RecvError::Closed));
    });
}
