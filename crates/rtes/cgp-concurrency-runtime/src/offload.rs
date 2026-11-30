use alloc::boxed::Box;
use alloc::sync::Arc;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use core::task::{Context, Poll};
use std::panic::{AssertUnwindSafe, catch_unwind};

use async_channel::{Receiver, Sender};
use async_lock::Semaphore;
use cgp::component::UseFields;
use cgp::prelude::*;
use futures_util::Stream;
use futures_util::future::{Either, select};

use crate::{
    BlockOnComponent, CanAbortTask, CanRequestTaskCancellation, CancellationToken,
    RuntimeGetterComponent, RuntimeTypeProviderComponent, TaskOutcome, UnblockComponent,
    UnclaimedOutput,
};

/// A selected runtime and a shared offload limit. Use the adapter's `Blocking` alias.
#[derive(Clone, HasField)]
pub struct BlockingRuntime<R, Provider> {
    runtime: R,
    blocking_limit: BlockingLimit,
    provider: PhantomData<Provider>,
}

impl<R, Provider> BlockingRuntime<R, Provider> {
    /// Use this runtime to drive futures and allow up to `slots` native blocking jobs.
    pub fn new(runtime: R, slots: NonZeroUsize) -> Self {
        Self {
            runtime,
            blocking_limit: BlockingLimit::new(slots),
            provider: PhantomData,
        }
    }
}

delegate_components! {
    <R, Provider> BlockingRuntime<R, Provider> {
        RuntimeTypeProviderComponent: UseType<R>,
        RuntimeGetterComponent: UseFields,
        [BlockOnComponent, UnblockComponent]: Provider,
    }
}

/// Limits queued and running native closures across all clones.
#[derive(Clone)]
pub struct BlockingLimit(Arc<Semaphore>);

impl BlockingLimit {
    /// Creates a pool limit with `slots` permits.
    pub fn new(slots: NonZeroUsize) -> Self {
        Self(Arc::new(Semaphore::new(slots.get())))
    }

    /// Schedule asynchronous admission and retain its driver in the returned owner.
    pub fn submit<F, T, Driver>(
        &self,
        work: F,
        schedule: impl FnOnce(BlockingSubmission<F, T>) -> Driver,
    ) -> BlockingTask<T, Driver>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
        Driver: Send + Unpin + 'static,
    {
        let token = CancellationToken::new();
        let (done, result) = async_channel::bounded(1);
        let driver = schedule(BlockingSubmission {
            slots: self.0.clone(),
            token: token.clone(),
            work,
            done,
        });
        BlockingTask {
            token,
            result: Box::pin(result),
            _driver: driver,
        }
    }
}

/// The adapter waits for admission before passing the returned closure to its native pool.
pub struct BlockingSubmission<F, T> {
    slots: Arc<Semaphore>,
    token: CancellationToken,
    work: F,
    done: Sender<UnclaimedOutput<T>>,
}

impl<F, T> BlockingSubmission<F, T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    /// Reserve a slot and transfer it to the worker, or publish cancellation while waiting.
    pub async fn admit(self) -> Option<impl FnOnce() + Send + 'static> {
        let Self {
            slots,
            token,
            work,
            done,
        } = self;
        let permit = match select(pin!(token.cancelled()), pin!(slots.acquire_arc())).await {
            Either::Right((permit, _)) => Some(permit),
            Either::Left(_) => None,
        };
        let Some(permit) = permit.filter(|_| !token.is_cancelled()) else {
            let outcome = catch_unwind(AssertUnwindSafe(|| drop(work)))
                .map(|()| TaskOutcome::Cancelled)
                .unwrap_or_else(TaskOutcome::from_panic);
            let _ = done.try_send(UnclaimedOutput::new(outcome));
            return None;
        };
        Some(move || {
            let outcome = catch_unwind(AssertUnwindSafe(|| {
                if token.is_cancelled() {
                    drop(work);
                    TaskOutcome::Cancelled
                } else {
                    TaskOutcome::Completed(work())
                }
            }))
            .unwrap_or_else(TaskOutcome::from_panic);
            drop(permit);
            let _ = done.try_send(UnclaimedOutput::new(outcome));
        })
    }
}

/// Owns one blocking submission. The native closure publishes its outcome after releasing its slot.
pub struct BlockingTask<T, Driver> {
    token: CancellationToken,
    result: Pin<Box<Receiver<UnclaimedOutput<T>>>>,
    _driver: Driver,
}

impl<T, Driver> CanRequestTaskCancellation for BlockingTask<T, Driver> {
    fn request_task_cancellation(&self) {
        self.token.request_cancel();
    }
}

impl<T, Driver> CanAbortTask for BlockingTask<T, Driver> {
    fn abort_task(&self) {
        self.token.request_cancel();
    }
}

impl<T, Driver> Drop for BlockingTask<T, Driver> {
    fn drop(&mut self) {
        self.token.request_cancel();
    }
}

impl<T, Driver: Unpin> Future for BlockingTask<T, Driver> {
    type Output = TaskOutcome<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.result
            .as_mut()
            .poll_next(cx)
            .map(|output| output.map_or(TaskOutcome::RuntimeFailure, UnclaimedOutput::claim))
    }
}

#[cfg(test)]
mod tests {
    use futures_lite::future::{block_on, poll_once};

    use super::*;

    #[test]
    fn native_submission_waits_for_a_permit_even_before_queued_closures_start() {
        block_on(async {
            let limit = BlockingLimit::new(NonZeroUsize::new(2).unwrap());
            let (send, queue) = async_channel::unbounded();
            let submit = |limit: &BlockingLimit| {
                limit.submit(|| 7, |submission| send.try_send(submission).unwrap())
            };
            let first = submit(&limit);
            let _second = submit(&limit);
            let _third = submit(&limit.clone());

            let first_job = queue.try_recv().unwrap().admit().await.unwrap();
            let _second_job = queue.try_recv().unwrap().admit().await.unwrap();
            let mut third_admission = pin!(queue.try_recv().unwrap().admit());
            assert!(poll_once(third_admission.as_mut()).await.is_none());
            first_job();
            assert!(third_admission.await.is_some());
            assert_eq!(first.await, TaskOutcome::Completed(7));
        });
    }
}
