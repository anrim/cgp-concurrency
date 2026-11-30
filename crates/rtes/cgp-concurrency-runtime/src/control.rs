use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

use cgp::prelude::*;
use futures_util::future::{AbortHandle, Abortable};
use pin_project_lite::pin_project;

use crate::{CancellationToken, Cancelled, SpawnError, TaskOutcome};

/// The signals shared by a provider's task owner and its scheduled future.
pub struct TaskControl {
    cooperative: CancellationToken,
    abort: AbortHandle,
}

pin_project! {
    struct MapOutput<F, M> {
        #[pin]
        work: F,
        map: M,
    }
}

impl<F, M, T> Future for MapOutput<F, M>
where
    F: Future,
    M: Fn(F::Output) -> T,
{
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        let this = self.project();
        this.work.poll(cx).map(this.map)
    }
}

impl TaskControl {
    /// Adapts ordinary work to the cancellation-aware spawn signature. Every output
    /// becomes `Ok(value)`, including application errors.
    pub fn returning_value<F: Future>(
        work: F,
    ) -> impl Future<Output = Result<F::Output, Cancelled>> {
        MapOutput { work, map: Ok }
    }

    /// Checks admission and wraps work so an abort wakes it even when it ignores cancellation.
    pub fn prepare<F, T>(
        token: &CancellationToken,
        work: F,
    ) -> Result<(Self, impl Future<Output = TaskOutcome<T>> + use<F, T>), SpawnError>
    where
        F: Future<Output = Result<T, Cancelled>>,
    {
        if token.is_cancelled() {
            // Preserve the refusal even if dropping the rejected future panics.
            crate::discard(work);
            return Err(SpawnError::Cancelled);
        }
        let (abort, registration) = AbortHandle::new_pair();
        let control = Self {
            cooperative: token.clone(),
            abort,
        };
        // Retain the submitted future until the executor destroys its wrapper, even
        // if polling unwinds. The adapter guards polling and destruction separately.
        let run = MapOutput {
            work: Abortable::new(work, registration),
            map: |result| match result {
                Ok(Ok(value)) => TaskOutcome::Completed(value),
                Ok(Err(Cancelled)) | Err(_) => TaskOutcome::Cancelled,
            },
        };
        Ok((control, run))
    }
}

/// Signals the cooperative cancellation token associated with an owned task.
#[cgp_component(TaskCancellationRequester)]
pub trait CanRequestTaskCancellation {
    /// Requests cancellation. Work may acknowledge the request or finish normally.
    fn request_task_cancellation(&self);
}

/// Requests abort independently of cooperative cancellation.
#[cgp_component(TaskAborter)]
pub trait CanAbortTask {
    /// Stops a pending spawned future at a poll boundary. Abort can prevent a queued closure from starting.
    /// A running blocking closure keeps its slot through exit.
    fn abort_task(&self);
}

/// Uses the signals created by [`TaskControl::prepare`] for either owner operation.
pub struct UseTaskControl;

#[cgp_impl(UseTaskControl)]
impl TaskCancellationRequester
where
    Self: AsRef<TaskControl>,
{
    fn request_task_cancellation(&self) {
        self.as_ref().cooperative.request_cancel();
    }
}

#[cgp_impl(UseTaskControl)]
impl TaskAborter
where
    Self: AsRef<TaskControl>,
{
    fn abort_task(&self) {
        self.as_ref().abort.abort();
    }
}

/// An owned task. A pending drain borrows the owner and may be interrupted and retried.
/// After one terminal outcome has been consumed, the owner must not be polled again.
#[cgp::macros::blanket_trait]
pub trait TaskHandle<T>:
    Future<Output = TaskOutcome<T>> + Unpin + CanRequestTaskCancellation + CanAbortTask
{
    /// Requests cooperative cancellation. Work may acknowledge it or finish normally.
    fn request_cancel(&self) {
        self.request_task_cancellation();
    }

    /// Requests cancellation immediately and borrows the owner to drain it.
    /// If the wait is interrupted, the owner can still be drained.
    fn cancel(&mut self) -> &mut Self {
        self.request_cancel();
        self.drain()
    }

    /// Requests abort. Spawned futures stop at a poll boundary. Running blocking closures
    /// run to exit. A completed outcome survives a later abort.
    fn abort(&self) {
        self.abort_task();
    }

    /// Borrows the owner to await its terminal outcome after cleanup.
    fn drain(&mut self) -> &mut Self {
        self
    }
}
