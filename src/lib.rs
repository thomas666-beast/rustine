//! rustine — Go-style concurrency for Rust.

pub mod chan;
pub mod runtime;
pub mod select;
pub mod selector;
mod sync;

#[cfg(feature = "coroutines")]
pub mod sched;

pub mod waiter;

#[cfg(feature = "coroutines")]
mod arena;

pub use crate::runtime::{CloseOnDrop, JoinHandle, JoinSet, after, sleep};

#[macro_export]
macro_rules! go {
    ($body:expr) => {{ $crate::runtime::spawn($body) }};
}

#[macro_export]
macro_rules! chan {
    ($t:ty) => {
        $crate::chan::channel::<$t>(0)
    };
    ($t:ty, $cap:expr) => {
        $crate::chan::channel::<$t>($cap)
    };
}

/// Go-style `select!` over receivers (max 16 arms).
///
/// Arm bodies run in the caller's scope, not in closures, so `break`,
/// `continue`, `return`, `?` and shared `&mut` captures all work. The macro
/// evaluates to the value of the chosen arm (all arms must share one type).
///
/// Without a `_` arm it blocks, and panics if every channel is closed.
/// With a `_` arm it never blocks; `_` runs when nothing is ready, including
/// when every channel is closed.
#[macro_export]
macro_rules! select {
    (@none $i:tt) => { None };

    (@zip ($($done:tt)*) ($idx:tt $($idxs:tt)*)
          (($v:ident, $rx:expr, $body:block) $($rest:tt)*) $wait:tt $idle:tt) => {
        $crate::select!(@zip ($($done)* ($idx, $v, $rx, $body)) ($($idxs)*) ($($rest)*) $wait $idle)
    };
    (@zip ($($done:tt)*) ($($idxs:tt)*) () $wait:tt $idle:tt) => {
        $crate::select!(@emit ($($done)*) $wait $idle)
    };

    (@emit ($(($idx:tt, $v:ident, $rx:expr, $body:block))+) $wait:tt $idle:tt) => {{
        let rxs = ($(&$rx,)+);
        let mut vals = ($($crate::select!(@none $idx),)+);
        let mut order = [$($idx),+];
        // Created lazily: only if every arm is empty and we have to block.
        let mut selector: ::core::option::Option<$crate::selector::Selector> =
            ::core::option::Option::None;

        #[allow(clippy::never_loop)]
        let picked: ::core::option::Option<usize> = 'sel: loop {
            // Read before polling so a signal after this point is never missed.
            let generation_before = selector.as_ref().map_or(0, |s| s.generation());
            $crate::select::shuffle(&mut order);
            let mut any_empty = false;
            for &i in order.iter() {
                match i {
                    $(
                        $idx => match rxs.$idx.try_recv() {
                            Ok(v) => {
                                vals.$idx = Some(v);
                                break 'sel Some($idx);
                            }
                            Err($crate::chan::TryRecvError::Empty) => any_empty = true,
                            Err($crate::chan::TryRecvError::Closed) => {}
                        },
                    )+
                    _ => unreachable!(),
                }
            }
            if $wait {
                if !any_empty {
                    panic!("select! on all-closed channels");
                }
                match selector.as_ref() {
                    ::core::option::Option::Some(s) => s.wait(generation_before),
                    ::core::option::Option::None => {
                        // Register, then loop to poll again before sleeping.
                        let s = $crate::selector::Selector::new();
                        $( rxs.$idx.watch_selector(&s); )+
                        selector = ::core::option::Option::Some(s);
                    }
                }
            } else {
                break 'sel None;
            }
        };

        match picked {
            $(
                Some($idx) => {
                    let $v = vals.$idx.take().expect("select arm value");
                    $body
                }
            )+
            Some(_) => unreachable!(),
            None => $idle,
        }
    }};

    ($($v:ident = $rx:expr => $body:block),+ $(,)? _ => $default:block $(,)?) => {
        $crate::select!(@zip () (0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15)
            ($(($v, $rx, $body))+) false $default)
    };
    ($($v:ident = $rx:expr => $body:block),+ $(,)?) => {
        $crate::select!(@zip () (0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15)
            ($(($v, $rx, $body))+) true { unreachable!() })
    };
}

/// Run a block when the enclosing scope exits. Statement-only.
#[macro_export]
macro_rules! defer {
    ($body:expr) => {
        let _guard = $crate::runtime::defer(|| $body);
    };
}

pub mod prelude {
    pub use crate::chan::{
        Receiver, RecvError, SendError, Sender, TryRecvError, TrySendError, channel,
    };
    pub use crate::runtime::{CloseOnDrop, JoinHandle, JoinSet};
    pub use crate::selector::Selector;
    pub use crate::{chan, defer, go, select};
}

#[cfg(test)]
mod macro_tests {
    use crate::prelude::*;

    #[test]
    fn chan_unbuffered_macro() {
        let (tx, rx) = chan!(i32);
        let h = go!(move || tx.send(7));
        assert_eq!(rx.recv().unwrap(), 7);
        h.join().unwrap();
    }

    #[test]
    fn chan_buffered_macro() {
        let (tx, rx) = chan!(String, 2);
        tx.send("a".into());
        tx.send("b".into());
        assert_eq!(rx.recv().unwrap(), "a");
        assert_eq!(rx.recv().unwrap(), "b");
    }

    #[test]
    fn chan_full_path_form() {
        let (tx, rx) = crate::chan!(u8, 1);
        tx.send(9);
        assert_eq!(rx.recv().unwrap(), 9);
    }

    #[test]
    fn prelude_brings_in_macros_and_types() {
        let (tx, rx): (Sender<u8>, Receiver<u8>) = chan!(u8, 1);
        tx.send(9);
        assert_eq!(rx.recv().unwrap(), 9);
    }
}
