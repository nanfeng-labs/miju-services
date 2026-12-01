//! Keeps panics in user code and user destructors from unwinding into the lifecycle.
#![forbid(unsafe_code)]

use std::{
    any::Any,
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};

/// How many payloads of one release are dropped before the rest is leaked.
const PAYLOAD_DROPS: usize = 8;

/// Drop a user value. Returns whether its destructor panicked.
pub(crate) fn drop_contained<T>(value: T) -> bool {
    release_contained(|| drop(value))
}

/// Run user destructors. Returns whether one of them panicked.
///
/// The payload of that panic is user data too, and its destructor may panic
/// with yet another payload. Each is dropped contained, up to
/// [`PAYLOAD_DROPS`]. A chain that is longer, perhaps endless, is cut off by
/// leaking what is left, which then never releases what it owns.
pub(crate) fn release_contained(release: impl FnOnce()) -> bool {
    let Err(mut payload) = catch_unwind(AssertUnwindSafe(release)) else {
        return false;
    };
    for _ in 0..PAYLOAD_DROPS {
        match catch_unwind(AssertUnwindSafe(|| drop(payload))) {
            Ok(()) => return true,
            Err(thrown) => payload = thrown,
        }
    }
    std::mem::forget(payload);
    true
}

/// Extract a panic message, then drop the payload, which may panic as well.
pub(crate) fn panic_message(payload: Box<dyn Any + Send>) -> Arc<str> {
    let message: Arc<str> = if let Some(message) = payload.downcast_ref::<String>() {
        Arc::from(message.as_str())
    } else if let Some(message) = payload.downcast_ref::<&str>() {
        Arc::from(*message)
    } else {
        Arc::from("non-string panic payload")
    };
    drop_contained(payload);
    message
}

pin_project_lite::pin_project! {
    /// Maps a future's error without dropping the future when it completes.
    /// Whoever owns it drops it afterwards, under its own containment, so a
    /// destructor panic is reported next to the result instead of replacing it.
    pub(crate) struct KeepUntilDropped<F> {
        #[pin]
        pub(crate) inner: F,
    }
}

impl<F, E> std::future::Future for KeepUntilDropped<F>
where
    F: std::future::Future<Output = Result<(), E>>,
    E: Into<crate::BoxError>,
{
    type Output = Result<(), crate::BoxError>;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.project()
            .inner
            .poll(cx)
            .map(|result| result.map_err(Into::into))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        panic::panic_any,
        sync::atomic::{AtomicUsize, Ordering::SeqCst},
    };

    /// Counts its drops. While any are left, each panics with a successor.
    struct Payload(u8, Arc<AtomicUsize>);

    impl Drop for Payload {
        fn drop(&mut self) {
            self.1.fetch_add(1, SeqCst);
            if self.0 > 0 && !std::thread::panicking() {
                panic_any(Payload(self.0 - 1, self.1.clone()));
            }
        }
    }

    /// Drop a value whose destructor panics with `Payload(left)`. Returns how
    /// many payloads were dropped.
    fn payload_drops(left: u8) -> usize {
        struct Value(Option<Payload>);
        impl Drop for Value {
            fn drop(&mut self) {
                panic_any(self.0.take().expect("dropped once"));
            }
        }
        let drops = Arc::new(AtomicUsize::new(0));
        let value = Value(Some(Payload(left, drops.clone())));
        match catch_unwind(AssertUnwindSafe(|| drop_contained(value))) {
            Ok(panicked) => assert!(panicked),
            Err(payload) => {
                std::mem::forget(payload);
                panic!("a payload's destructor escaped");
            }
        }
        drops.load(SeqCst)
    }

    #[test]
    fn every_payload_of_a_short_chain_is_dropped() {
        assert_eq!(payload_drops(0), 1);
        assert_eq!(payload_drops(1), 2);
        assert_eq!(payload_drops(3), 4);
    }

    #[test]
    fn a_chain_that_does_not_end_is_cut_off() {
        assert_eq!(payload_drops(u8::MAX), PAYLOAD_DROPS);
    }
}
