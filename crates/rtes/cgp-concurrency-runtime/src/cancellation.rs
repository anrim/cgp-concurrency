use alloc::sync::Arc;
use core::sync::atomic::{AtomicBool, Ordering};

use event_listener::Event;

/// A sticky cancellation request. Clones observe the same request.
#[derive(Clone, Debug, Default)]
pub struct CancellationToken(Arc<Signal>);

#[derive(Debug, Default)]
struct Signal {
    requested: AtomicBool,
    event: Event,
}

impl CancellationToken {
    /// Creates a token with no outstanding request.
    pub fn new() -> Self {
        Self::default()
    }

    /// Wakes all waiters. Repeated requests have the same effect as one.
    pub fn request_cancel(&self) {
        if !self.0.requested.swap(true, Ordering::AcqRel) {
            self.0.event.notify(usize::MAX);
        }
    }

    /// Returns whether anyone has requested cancellation.
    pub fn is_cancelled(&self) -> bool {
        self.0.requested.load(Ordering::Acquire)
    }

    /// Waits for a request and returns the marker a task can use to acknowledge it.
    pub async fn cancelled(&self) -> Cancelled {
        if !self.is_cancelled() {
            event_listener::listener!(self.0.event => listener);
            // A request between the initial check and registration must also be observed.
            if !self.is_cancelled() {
                listener.await;
            }
        }
        Cancelled
    }
}

/// A task returned from its cancellation path after performing any cleanup.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Cancelled;

#[cfg(test)]
mod tests {
    use alloc::sync::Arc;
    use alloc::task::Wake;
    use core::pin::pin;
    use core::sync::atomic::{AtomicBool, Ordering};
    use core::task::{Context, Waker};

    use super::CancellationToken;

    #[derive(Default)]
    struct WakeFlag(AtomicBool);

    impl Wake for WakeFlag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    #[test]
    fn one_request_wakes_two_registered_waiters() {
        let token = CancellationToken::new();
        let mut first = pin!(token.cancelled());
        let mut second = pin!(token.cancelled());
        let first_wake = Arc::<WakeFlag>::default();
        let second_wake = Arc::<WakeFlag>::default();
        let first_waker = Waker::from(first_wake.clone());
        let second_waker = Waker::from(second_wake.clone());
        let mut first_cx = Context::from_waker(&first_waker);
        let mut second_cx = Context::from_waker(&second_waker);
        assert!(first.as_mut().poll(&mut first_cx).is_pending());
        assert!(second.as_mut().poll(&mut second_cx).is_pending());

        token.request_cancel();
        assert!(first_wake.0.load(Ordering::Relaxed));
        assert!(second_wake.0.load(Ordering::Relaxed));
        assert!(first.poll(&mut first_cx).is_ready());
        assert!(second.poll(&mut second_cx).is_ready());
    }
}
