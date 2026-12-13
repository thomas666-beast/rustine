//! rustine — Go-style concurrency for Rust.

pub mod chan;
pub mod runtime;
pub mod select;
pub mod selector;
mod sync;
pub mod waitgroup;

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

/// Go-style `select!` over receive and send arms (max 16 arms).
///
/// ```ignore
/// select! {
///     v = rx => { /* received v */ },
///     tx <- value => { /* value was sent */ },
///     _ => { /* nothing ready (non-blocking) */ }
/// }
/// ```
///
/// Arm bodies run in the caller's scope, not in closures, so `break`,
/// `continue`, `return`, `?` and shared `&mut` captures all work. The macro
/// evaluates to the value of the chosen arm (all arms must share one type).
///
/// Send values are evaluated once, before polling. The channel in a send arm
/// must be a plain identifier. A send arm on an unbuffered channel is ready
/// only if a receiver is already parked in `recv`; a receiver waiting inside
/// another `select!` is not yet seen. Sending on a closed channel panics.
///
/// Without a `_` arm it blocks, and panics if every channel is closed.
/// With a `_` arm it never blocks; `_` runs when nothing is ready, including
/// when every channel is closed.
#[macro_export]
macro_rules! select {
    (@none $i:tt) => { None };

    // receive arm:  v = rx => { ... }
    (@parse ($($done:tt)*) ($idx:tt $($idxs:tt)*)
        $v:ident = $rx:expr => $body:block $(, $($rest:tt)*)?) => {
        $crate::select!(@parse
            ($($done)* ($idx, $v, $crate::select::RecvArm(&$rx), (), $body))
            ($($idxs)*) $($($rest)*)?)
    };
    // send arm:  tx <- value => { ... }
    (@parse ($($done:tt)*) ($idx:tt $($idxs:tt)*)
        $tx:ident <- $val:expr => $body:block $(, $($rest:tt)*)?) => {
        $crate::select!(@parse
            ($($done)* ($idx, _, $crate::select::SendArm(&$tx), Some($val), $body))
            ($($idxs)*) $($($rest)*)?)
    };
    (@parse ($($done:tt)*) ($($idxs:tt)*) _ => $default:block $(,)?) => {
        $crate::select!(@emit ($($done)*) false $default)
    };
    (@parse ($($done:tt)*) ($($idxs:tt)*)) => {
        $crate::select!(@emit ($($done)*) true { unreachable!() })
    };

    (@emit ($(($idx:tt, $v:pat, $arm:expr, $pend:expr, $body:block))+) $wait:tt $idle:tt) => {{
        let arms = ($($arm,)+);
        let mut pend = ($($pend,)+);
        let mut outs = ($($crate::select!(@none $idx),)+);
        let mut order = [$($idx),+];
        // Created lazily: only if every arm is pending and we have to block.
        let mut selector: ::core::option::Option<$crate::selector::Selector> =
            ::core::option::Option::None;

        #[allow(clippy::never_loop)]
        let picked: ::core::option::Option<usize> = 'sel: loop {
            // Read before polling so a signal after this point is never missed.
            let generation_before = selector.as_ref().map_or(0, |s| s.generation());
            $crate::select::shuffle(&mut order);
            let mut any_pending = false;
            for &i in order.iter() {
                match i {
                    $(
                        $idx => match $crate::select::Arm::poll(
                            &arms.$idx, &mut pend.$idx, &mut outs.$idx,
                        ) {
                            $crate::select::Poll::Ready => break 'sel Some($idx),
                            $crate::select::Poll::Pending => any_pending = true,
                            $crate::select::Poll::Closed => {}
                        },
                    )+
                    _ => unreachable!(),
                }
            }
            if $wait {
                if !any_pending {
                    panic!("select! on all-closed channels");
                }
                match selector.as_ref() {
                    ::core::option::Option::Some(s) => s.wait(generation_before),
                    ::core::option::Option::None => {
                        // Register, then loop to poll again before sleeping.
                        let s = $crate::selector::Selector::new();
                        $( $crate::select::Arm::watch(&arms.$idx, &s); )+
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
                    let $v = outs.$idx.take().expect("select arm value");
                    $body
                }
            )+
            Some(_) => unreachable!(),
            None => $idle,
        }
    }};

    ($($t:tt)+) => {
        $crate::select!(@parse () (0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15) $($t)+)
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
    pub use crate::waitgroup::WaitGroup;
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
