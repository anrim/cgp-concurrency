use core::pin::Pin;
use core::task::{Context, Poll};

use pin_project_lite::pin_project;

use crate::runtime::CancellationToken;

pin_project! {
    /// Owns one group. Both `tasks.await` and `tasks.join().await` yield all outcomes
    /// in declaration order. Handler errors stay inside [`TaskOutcome::Completed`](crate::runtime::TaskOutcome::Completed).
    ///
    /// Groups created with [`Fork::fork_cancellable`](super::Fork::fork_cancellable), [`Fork::fork_cancellable_with`](super::Fork::fork_cancellable_with)
    /// or [`CanSpawnCancellableHandlerTasks::spawn_cancellable`](super::CanSpawnCancellableHandlerTasks::spawn_cancellable) also support
    /// [`cancel`](Self::cancel) to request cooperative cancellation and drain every child.
    ///
    /// Dropping the group or a pending join releases retained outcomes and requests abort
    /// for unfinished children. The executor must run to reclaim them.
    #[must_use = "dropping the group requests abortion of its pending children"]
    pub struct HandlerTasks<F, C = ()> {
        #[pin]
        join: F,
        cancellation: C,
    }
}

impl<F: Future> HandlerTasks<F> {
    /// Wraps a join future that owns the already-submitted tasks.
    pub fn new(join: F) -> Self {
        Self {
            join,
            cancellation: (),
        }
    }
}

impl<F: Future, C> HandlerTasks<F, C> {
    /// Returns a future that waits for every child and yields their outcomes in declaration order.
    pub fn join(self) -> F {
        self.join
    }
}

impl<F> HandlerTasks<F, CancellationToken> {
    pub(super) fn submit_cancellable(
        token: CancellationToken,
        submit: impl FnOnce(CancellationToken) -> HandlerTasks<F>,
    ) -> Self {
        let tasks = submit(token.clone());
        Self {
            join: tasks.join,
            cancellation: token,
        }
    }
}

impl<F: Future> HandlerTasks<F, CancellationToken> {
    /// Signals the group immediately. Await the join for every outcome, including those
    /// from children that finish normally after the request.
    /// Dropping the pending future releases retained outcomes and requests abort for unfinished children.
    pub fn cancel(self) -> F {
        self.cancellation.request_cancel();
        self.join
    }
}

impl<F: Future, C> Future for HandlerTasks<F, C> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().join.poll(cx)
    }
}
