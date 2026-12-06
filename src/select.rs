//! Runtime helpers for `select!`.

use std::cell::Cell;
use std::sync::atomic::{AtomicU64, Ordering};

/// Per-thread xorshift64*: no shared atomic on the hot path.
fn next_u64() -> u64 {
    static SEED: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);
    thread_local! { static STATE: Cell<u64> = const { Cell::new(0) }; }
    STATE.with(|s| {
        let mut x = s.get();
        if x == 0 {
            let mut z = SEED.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            x = (z ^ (z >> 31)) | 1;
        }
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        s.set(x);
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    })
}

/// Fisher-Yates with multiply-shift (no modulo bias). Used by `select!`.
#[doc(hidden)]
#[inline]
pub fn shuffle(v: &mut [usize]) {
    for i in (1..v.len()).rev() {
        let j = ((next_u64() as u128 * (i as u128 + 1)) >> 64) as usize;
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
        let h = go!(move || {
            tx_b.send(7);
        });

        let hit_a = Cell::new(false);
        let got_b = Cell::new(0i32);

        select! {
            v = rx_a => { let _ = v; hit_a.set(true); },
            v = rx_b => { got_b.set(v); }
        }

        assert!(
            !hit_a.get(),
            "arm a should not fire: its sender was dropped"
        );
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
            if hit_a.get() {
                A_WINS.fetch_add(1, Ordering::Relaxed);
            }
            if hit_b.get() {
                B_WINS.fetch_add(1, Ordering::Relaxed);
            }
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

    #[test]
    fn select_arms_share_mut_and_break() {
        let (tx_a, rx_a) = chan!(i32, 4);
        let (tx_b, rx_b) = chan!(i32, 4);
        for i in 1..=3 {
            tx_a.try_send(i).unwrap();
        }
        tx_b.try_send(10).unwrap();
        drop(tx_a);
        drop(tx_b);
        let mut sum = 0;
        loop {
            select! {
                v = rx_a => { sum += v; },
                v = rx_b => { sum += v; },
                _ => { break; }
            }
        }
        assert_eq!(sum, 16);
    }

    #[test]
    fn select_is_an_expression() {
        let (tx, rx) = chan!(u8, 1);
        tx.try_send(4).unwrap();
        let doubled = select! { v = rx => { v * 2 } };
        assert_eq!(doubled, 8);
    }

    #[test]
    fn select_blocks_until_send() {
        let (tx, rx) = chan!(u8);
        let h = go!(move || {
            std::thread::sleep(std::time::Duration::from_millis(30));
            tx.send(1);
        });
        let got = select! { v = rx => { v } };
        assert_eq!(got, 1);
        h.join().unwrap();
    }
}
