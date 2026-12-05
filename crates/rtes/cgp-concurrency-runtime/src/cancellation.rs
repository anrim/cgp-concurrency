use alloc::sync::Arc;
use core::fmt;
use core::sync::atomic::{AtomicBool, Ordering};

use event_listener::Event;

/// A sticky cancellation request. Clones observe the same request.
#[derive(Clone, Default)]
pub struct CancellationToken(Arc<Signal>);

impl fmt::Debug for CancellationToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancellationToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

#[derive(Default)]
struct Signal {
    requested: AtomicBool,
    source: Source,
}

enum Source {
    Root(Event),
    Parent(CancellationToken),
}

impl Default for Source {
    fn default() -> Self {
        Self::Root(Event::new())
    }
}

impl Drop for Signal {
    fn drop(&mut self) {
        // Unlink each uniquely owned ancestor before dropping it. A shared ancestor
        // remains linked for its other children and token holders.
        let mut source = core::mem::take(&mut self.source);
        while let Source::Parent(parent) = source {
            let Some(mut ancestor) = Arc::into_inner(parent.0) else {
                break;
            };
            source = core::mem::take(&mut ancestor.source);
        }
    }
}

impl CancellationToken {
    /// Creates a token with no outstanding request.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a token that observes requests on itself or any ancestor. Requesting
    /// cancellation on the child leaves its parent and siblings running.
    pub fn child_token(&self) -> Self {
        Self(Arc::new(Signal {
            requested: AtomicBool::new(false),
            source: Source::Parent(self.clone()),
        }))
    }

    // The tree shares one event. Each waiter checks only its own ancestors on wake.
    fn event(&self) -> &Event {
        let mut token = self;
        loop {
            match &token.0.source {
                Source::Root(event) => return event,
                Source::Parent(parent) => token = parent,
            }
        }
    }

    /// Wakes all waiters observing this request. Repeated requests have the same effect as one.
    pub fn request_cancel(&self) {
        if !self.0.requested.swap(true, Ordering::AcqRel) {
            self.event().notify(usize::MAX);
        }
    }

    /// Returns whether this token or any ancestor has received a request.
    pub fn is_cancelled(&self) -> bool {
        let mut token = self;
        loop {
            if token.0.requested.load(Ordering::Acquire) {
                return true;
            }
            match &token.0.source {
                Source::Parent(parent) => token = parent,
                Source::Root(_) => return false,
            }
        }
    }

    /// Waits for a request and returns the marker a task can use to acknowledge it.
    pub async fn cancelled(&self) -> Cancelled {
        while !self.is_cancelled() {
            event_listener::listener!(self.event() => listener);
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
    fn dropping_a_deep_branch_releases_its_ancestors_up_to_the_shared_parent() {
        let root = CancellationToken::new();
        let shared = root.child_token();
        let sibling = shared.child_token();
        let mut leaf = shared.child_token();
        let branch = Arc::downgrade(&leaf.0);
        for _ in 0..65_536 {
            leaf = leaf.child_token();
        }
        assert_eq!(
            alloc::format!("{leaf:?}"),
            "CancellationToken { cancelled: false }"
        );
        drop(leaf);

        assert!(branch.upgrade().is_none());
        assert_eq!(Arc::strong_count(&shared.0), 2);
        assert!(!sibling.is_cancelled());
        root.request_cancel();
        assert!(sibling.is_cancelled());
    }

    #[test]
    fn a_waiter_ignores_sibling_requests_and_wakes_for_its_ancestor() {
        let root = CancellationToken::new();
        let branch = root.child_token();
        let leaf = branch.child_token();
        let sibling = root.child_token();
        let flag = Arc::<WakeFlag>::default();
        let waker = Waker::from(flag.clone());
        let mut cx = Context::from_waker(&waker);
        let mut wait = pin!(leaf.cancelled());

        assert!(wait.as_mut().poll(&mut cx).is_pending());
        sibling.request_cancel();
        assert!(wait.as_mut().poll(&mut cx).is_pending());
        flag.0.store(false, Ordering::Relaxed);
        root.request_cancel();
        assert!(flag.0.load(Ordering::Relaxed));
        assert!(leaf.is_cancelled());
        assert!(wait.poll(&mut cx).is_ready());
        assert!(branch.child_token().is_cancelled());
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
