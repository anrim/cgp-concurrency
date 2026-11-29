use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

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
            // No owner will receive an outcome for rejected work. Preserve the refusal
            // even if destroying the submitted future unwinds on a native adapter.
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

/// An owned task. A pending drain borrows the owner and may be interrupted and retried.
/// After one terminal outcome has been consumed, the owner must not be polled again.
pub trait TaskHandle<T>: Future<Output = TaskOutcome<T>> + Unpin {
    /// Provides the signals associated with this task.
    fn control(&self) -> &TaskControl;

    /// Requests cooperative cancellation. Work may acknowledge it or finish normally.
    fn request_cancel(&self) {
        self.control().cooperative.request_cancel();
    }

    /// Wakes the task and forces pending work to stop at a poll boundary.
    /// A result already produced by the executor wins over a later abort.
    fn abort(&self) {
        self.control().abort.abort();
    }

    /// Waits for the terminal outcome and the destruction of the task future.
    fn drain(&mut self) -> &mut Self {
        self
    }
}
