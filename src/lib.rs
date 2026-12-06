//! rustine — Go-style concurrency for Rust.

pub mod chan;
pub mod runtime;
pub mod select;
pub mod selector;

#[macro_export]
macro_rules! go {
    ($body:expr) => {{
        $crate::runtime::spawn($body)
    }};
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

#[macro_export]
macro_rules! select {
    ($($v:ident = $rx:expr => $body:block),+ $(,)? _ => $default:block $(,)?) => {{
        $crate::select!(@impl
            arms: [$(($v, $rx, $body))+] ;
            wait_on_empty: false ;
            on_idle: { $default }
        )
    }};
    ($($v:ident = $rx:expr => $body:block),+ $(,)?) => {{
        $crate::select!(@impl
            arms: [$(($v, $rx, $body))+] ;
            wait_on_empty: true ;
            on_idle: {}
        )
    }};
    (@impl arms: [$(($v:ident, $rx:expr, $body:block))+ $(,)?] ;
            wait_on_empty: $wait:literal ;
            on_idle: $on_idle:block) => {{
        let selector = $crate::selector::Selector::new();
        $(
            $rx.watch_selector(&selector);
        )+
        let mut arms: Vec<$crate::select::Arm<'_>> = Vec::new();
        $(
            arms.push(Box::new(|sel: &$crate::selector::Selector| {
                let _ = sel;
                match $rx.try_recv() {
                    Ok($v) => { $body; $crate::select::ArmResult::Handled }
                    Err($crate::chan::TryRecvError::Empty) => $crate::select::ArmResult::Empty,
                    Err($crate::chan::TryRecvError::Closed) => $crate::select::ArmResult::Closed,
                }
            }));
        )+
        loop {
            let generation_before = selector.generation();
            match $crate::select::try_arms(&mut arms, &selector) {
                $crate::select::SelectOutcome::Handled => break,
                $crate::select::SelectOutcome::AllClosed => {
                    panic!("select! on all-closed channels");
                }
                $crate::select::SelectOutcome::AllEmpty => {
                    if $wait {
                        selector.wait(generation_before);
                    } else {
                        $on_idle
                        break;
                    }
                }
            }
        }
    }};
}

/// Run a block when the enclosing scope exits. Statement-only.
#[macro_export]
macro_rules! defer {
    ($body:expr) => {
        let _guard = $crate::runtime::defer(|| { $body });
    };
}

pub mod prelude {
    pub use crate::chan::{channel, RecvError, Receiver, SendError, Sender, TryRecvError};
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
