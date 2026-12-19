use alloc::sync::Arc;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use core::task::{Context, Poll};
use std::panic::{AssertUnwindSafe, catch_unwind};

use async_lock::{Semaphore, SemaphoreGuardArc};
use cgp::component::UseFields;
use cgp::prelude::*;
use futures_channel::oneshot;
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
        let (done, result) = oneshot::channel();
        let driver = schedule(BlockingSubmission {
            slots: self.0.clone(),
            token: token.clone(),
            job: BlockingJob {
                pending: Some((work, done)),
                permit: None,
            },
        });
        BlockingTask {
            token,
            result,
            _driver: driver,
        }
    }
}

/// The adapter waits for admission before passing the returned closure to its native pool.
pub struct BlockingSubmission<F, T> {
    slots: Arc<Semaphore>,
    token: CancellationToken,
    job: BlockingJob<F, T>,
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
            mut job,
        } = self;
        job.permit = match select(pin!(token.cancelled()), pin!(slots.acquire_arc())).await {
            Either::Right((permit, _)) => Some(permit),
            Either::Left(_) => None,
        };
        if job.permit.is_none() || token.is_cancelled() {
            job.finish(|_| TaskOutcome::Cancelled);
            return None;
        }
        Some(move || {
            job.finish(|work| {
                if token.is_cancelled() {
                    TaskOutcome::Cancelled
                } else {
                    TaskOutcome::Completed(work())
                }
            });
        })
    }
}

// The driver or native pool can discard a job before its closure is called.
struct BlockingJob<F, T> {
    pending: Option<(F, oneshot::Sender<UnclaimedOutput<T>>)>,
    permit: Option<SemaphoreGuardArc>,
}

impl<F, T> BlockingJob<F, T> {
    fn finish(&mut self, complete: impl FnOnce(F) -> TaskOutcome<T>) {
        if let Some((work, done)) = self.pending.take() {
            let outcome = catch_unwind(AssertUnwindSafe(|| complete(work)))
                .unwrap_or_else(TaskOutcome::from_panic);
            drop(self.permit.take());
            let _ = done.send(UnclaimedOutput::new(outcome));
        }
    }
}

impl<F, T> Drop for BlockingJob<F, T> {
    fn drop(&mut self) {
        self.finish(|_| TaskOutcome::RuntimeFailure);
    }
}

/// Owns one blocking submission. The native closure publishes its outcome after releasing its slot.
pub struct BlockingTask<T, Driver> {
    token: CancellationToken,
    result: oneshot::Receiver<UnclaimedOutput<T>>,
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
        Pin::new(&mut self.result)
            .poll(cx)
            .map(|output| output.map_or(TaskOutcome::RuntimeFailure, UnclaimedOutput::claim))
    }
}

#[cfg(test)]
mod tests {
    use core::future::poll_fn;

    use futures_lite::future::{block_on, poll_once};

    use super::*;
    use crate::TaskHandle;

    #[cfg(panic = "unwind")]
    #[test]
    fn dropping_the_owner_before_or_after_publication_reclaims_the_result_once() {
        use core::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::mpsc;

        struct Output(Arc<AtomicUsize>);
        impl Drop for Output {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Relaxed);
                panic!("unread blocking output");
            }
        }

        let limit = BlockingLimit::new(NonZeroUsize::MIN);
        for already_published in [false, true] {
            let drops = Arc::new(AtomicUsize::new(0));
            let count = drops.clone();
            let (entered, started) = mpsc::channel();
            let (release, gate) = mpsc::channel::<()>();
            let mut queued = None;
            let owner = limit.submit(
                move || {
                    entered.send(()).unwrap();
                    gate.recv().unwrap();
                    Output(count)
                },
                |job| queued = Some(job),
            );
            let worker = std::thread::spawn(block_on(queued.unwrap().admit()).unwrap());
            started.recv().unwrap();
            if already_published {
                release.send(()).unwrap();
                worker.join().unwrap();
                assert_eq!(drops.load(Ordering::Relaxed), 0);
                drop(owner);
            } else {
                drop(owner);
                release.send(()).unwrap();
                worker.join().unwrap();
            }
            assert_eq!(drops.load(Ordering::Relaxed), 1);
        }
    }

    #[test]
    fn cancellation_wakes_admission_while_the_slot_is_occupied() {
        block_on(async {
            let limit = BlockingLimit::new(NonZeroUsize::MIN);
            let _occupied = limit.0.try_acquire().unwrap();
            let mut admission = None;
            let owner = limit.submit(|| 7, |job| admission = Some(job.admit()));
            let mut admission = pin!(admission.unwrap());

            let job = poll_fn(|cx| {
                let result = admission.as_mut().poll(cx);
                if result.is_pending() {
                    // Request cancellation only after admission registers its waker.
                    owner.request_cancel();
                }
                result
            })
            .await;
            assert!(job.is_none());
            assert_eq!(owner.await, TaskOutcome::Cancelled);
        });
    }

    #[test]
    fn cancelled_waiter_skips_submission_when_capacity_returns() {
        block_on(async {
            let limit = BlockingLimit::new(NonZeroUsize::MIN);
            let occupied = limit.0.try_acquire().unwrap();
            let mut pending = None;
            let owner = limit.submit(|| 7, |job| pending = Some(job));
            let mut admission = pin!(pending.unwrap().admit());
            assert!(poll_once(admission.as_mut()).await.is_none());

            // Both cancellation and capacity are ready on the next admission poll.
            owner.request_cancel();
            drop(occupied);
            assert!(admission.await.is_none());
            assert_eq!(owner.await, TaskOutcome::Cancelled);
            assert!(limit.0.try_acquire().is_some());
        });
    }

    #[test]
    fn cancellation_before_and_after_admission_skips_native_work() {
        block_on(async {
            let limit = BlockingLimit::new(NonZeroUsize::MIN);
            for admitted in [false, true] {
                let mut submission = None;
                let mut owner = limit.submit(
                    || panic!("cancelled closure ran"),
                    |job| submission = Some(job),
                );
                let job = submission.unwrap();
                if admitted {
                    // Hold the actual closure that would be handed to the native pool.
                    let queued = job.admit().await.unwrap();
                    assert!(poll_once(owner.cancel()).await.is_none());
                    assert!(limit.0.try_acquire().is_none());
                    queued();
                } else {
                    owner.request_cancel();
                    assert!(job.admit().await.is_none());
                }
                assert_eq!(poll_once(owner).await, Some(TaskOutcome::Cancelled));
                assert!(limit.0.try_acquire().is_some());
            }
        });
    }

    #[test]
    fn native_submission_waits_for_a_permit_even_before_queued_closures_start() {
        block_on(async {
            let limit = BlockingLimit::new(NonZeroUsize::new(2).unwrap());
            let (send, queue) = std::sync::mpsc::channel();
            let submit = |limit: &BlockingLimit| {
                limit.submit(|| 7, |submission| send.send(submission).unwrap())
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
