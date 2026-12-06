//! Runtime helpers for `select!`.

use crate::selector::Selector;

pub enum ArmResult {
    Handled,
    Empty,
    Closed,
}

pub enum SelectOutcome {
    Handled,
    AllClosed,
    AllEmpty,
}

/// Boxed arm closure type. The lifetime `'a` is the borrow scope of anything
/// the arm body captures.
pub type Arm<'a> = Box<dyn FnMut(&Selector) -> ArmResult + 'a>;

pub fn try_arms(arms: &mut [Arm<'_>], selector: &Selector) -> SelectOutcome {
    let n = arms.len();
    let mut order: Vec<usize> = (0..n).collect();
    shuffle(&mut order, next_seed());

    let mut any_empty = false;
    for &i in &order {
        match arms[i](selector) {
            ArmResult::Handled => return SelectOutcome::Handled,
            ArmResult::Empty => any_empty = true,
            ArmResult::Closed => {}
        }
    }
    if any_empty {
        SelectOutcome::AllEmpty
    } else {
        SelectOutcome::AllClosed
    }
}

fn next_seed() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);
    let x = COUNTER.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
    let mut z = x;
    z ^= z >> 12;
    z ^= z << 25;
    z ^= z >> 27;
    z.wrapping_mul(0x2545_F491_4F6C_DD1D)
}

fn shuffle(v: &mut [usize], mut seed: u64) {
    for i in (1..v.len()).rev() {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let j = (seed as usize) % (i + 1);
        v.swap(i, j);
    }
}

#[cfg(test)]
mod tests {
    use crate::prelude::*;
    use std::cell::Cell;

    #[test]
    fn select_two_channels_one_ready() {
        let (tx_a, rx_a) = chan!(i32);
        let (tx_b, rx_b) = chan!(i32);
        drop(tx_a);
        let h = go!(move || { tx_b.send(7); });

        let hit_a = Cell::new(false);
        let got_b = Cell::new(0i32);

        select! {
            v = rx_a => { let _ = v; hit_a.set(true); },
            v = rx_b => { got_b.set(v); }
        }

        assert!(!hit_a.get(), "arm a should not fire: its sender was dropped");
        assert_eq!(got_b.get(), 7);
        h.join().unwrap();
    }

    #[test]
    fn select_fairness_no_starvation() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static A_WINS: AtomicUsize = AtomicUsize::new(0);
        static B_WINS: AtomicUsize = AtomicUsize::new(0);
        for _ in 0..200 {
            let (tx_a, rx_a) = chan!(u8, 1);
            let (tx_b, rx_b) = chan!(u8, 1);
            tx_a.try_send(1).unwrap();
            tx_b.try_send(2).unwrap();
            let hit_a = Cell::new(false);
            let hit_b = Cell::new(false);
            select! {
                v = rx_a => { assert_eq!(v, 1); hit_a.set(true); },
                v = rx_b => { assert_eq!(v, 2); hit_b.set(true); }
            }
            if hit_a.get() { A_WINS.fetch_add(1, Ordering::Relaxed); }
            if hit_b.get() { B_WINS.fetch_add(1, Ordering::Relaxed); }
        }
        let a = A_WINS.load(Ordering::Relaxed);
        let b = B_WINS.load(Ordering::Relaxed);
        assert!(a > 20 && b > 20, "unfair: a={a} b={b}");
    }

    #[test]
    #[should_panic(expected = "all-closed")]
    fn select_all_closed_panics() {
        let (tx_a, rx_a) = chan!(i32);
        let (tx_b, rx_b) = chan!(i32);
        tx_a.close();
        tx_b.close();
        select! {
            v = rx_a => { let _ = v; },
            v = rx_b => { let _ = v; }
        }
    }

    #[test]
    fn select_arms_are_statements_returning_unit() {
        let (tx, rx) = chan!(u8, 1);
        tx.try_send(9).unwrap();
        let out = Cell::new(None::<u8>);
        select! {
            v = rx => { out.set(Some(v)); }
        }
        assert_eq!(out.get(), Some(9));
    }

    #[test]
    fn select_default_when_nothing_ready() {
        let (_tx_a, rx_a) = chan!(i32);
        let (_tx_b, rx_b) = chan!(i32);
        let fired_arm = Cell::new(false);
        let fired_default = Cell::new(false);
        select! {
            v = rx_a => { let _ = v; fired_arm.set(true); },
            v = rx_b => { let _ = v; fired_arm.set(true); },
            _ => { fired_default.set(true); }
        }
        assert!(fired_default.get() && !fired_arm.get());
    }

    #[test]
    fn select_default_does_not_run_when_arm_ready() {
        let (tx_a, rx_a) = chan!(i32, 1);
        let (_tx_b, rx_b) = chan!(i32);
        tx_a.try_send(5).unwrap();
        let got = Cell::new(None::<i32>);
        let fired_default = Cell::new(false);
        select! {
            v = rx_a => { got.set(Some(v)); },
            v = rx_b => { let _ = v; },
            _ => { fired_default.set(true); }
        }
        assert_eq!(got.get(), Some(5));
        assert!(!fired_default.get());
    }

    #[test]
    fn select_default_does_not_block() {
        use std::time::{Duration, Instant};
        let (_tx, rx) = chan!(u8);
        let start = Instant::now();
        select! {
            v = rx => { let _ = v; },
            _ => {}
        }
        assert!(start.elapsed() < Duration::from_millis(100));
    }
}
