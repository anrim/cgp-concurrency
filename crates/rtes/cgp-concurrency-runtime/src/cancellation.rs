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
