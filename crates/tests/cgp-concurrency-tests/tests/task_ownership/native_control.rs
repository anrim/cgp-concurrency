use core::pin::Pin;
use core::task::{Context, Poll};

use async_channel::bounded;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::future;
use tokio::runtime::Builder;
use tokio::task::{AbortHandle, JoinHandle};

struct NativeOwner {
    token: CancellationToken,
    abort: AbortHandle,
    join: JoinHandle<u32>,
}

impl NativeOwner {
    fn spawn(token: &CancellationToken, work: impl Future<Output = u32> + Send + 'static) -> Self {
        let join = tokio::spawn(work);
        Self {
            token: token.clone(),
            abort: join.abort_handle(),
            join,
        }
    }
}

delegate_and_check_components! {
    NativeOwner {
        TaskCancellationRequesterComponent: SignalToken,
        TaskAborterComponent: AbortNativeTask,
    }
}

#[cgp_impl(new SignalToken)]
impl TaskCancellationRequester for NativeOwner {
    fn request_task_cancellation(&self) {
        self.token.request_cancel();
    }
}

#[cgp_impl(new AbortNativeTask)]
impl TaskAborter for NativeOwner {
    fn abort_task(&self) {
        self.abort.abort();
    }
}

impl Future for NativeOwner {
    type Output = TaskOutcome<u32>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.join)
            .poll(cx)
            .map(|result| match result {
                Ok(value) => TaskOutcome::Completed(value),
                Err(error) if error.is_panic() => TaskOutcome::from_panic(error.into_panic()),
                // Both scenarios keep the executor alive through drain.
                Err(_) => TaskOutcome::Cancelled,
            })
    }
}

impl Drop for NativeOwner {
    fn drop(&mut self) {
        self.abort();
    }
}

#[test]
fn cooperative_request_allows_work_to_finish() {
    Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            let token = CancellationToken::new();
            let work_token = token.clone();
            let (start, started) = bounded(1);
            let mut owner = NativeOwner::spawn(&token, async move {
                start.try_send(()).unwrap();
                work_token.cancelled().await;
                42
            });
            started.recv().await.unwrap();
            assert!(future::poll_once(owner.drain()).await.is_none());
            owner.request_cancel();
            assert!(token.is_cancelled());
            assert_eq!(owner.drain().await, TaskOutcome::Completed(42));
        });
}

#[test]
fn native_abort_drains_pending_work_with_or_without_a_prior_request() {
    Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            for request_first in [false, true] {
                let token = CancellationToken::new();
                let work_token = token.clone();
                let (waiting, parked) = bounded(1);
                let (release, gate) = bounded(1);
                let mut owner = NativeOwner::spawn(&token, async move {
                    if request_first {
                        work_token.cancelled().await;
                    }
                    waiting.try_send(()).unwrap();
                    gate.recv().await.unwrap();
                    42
                });
                if request_first {
                    owner.request_cancel();
                }
                parked.recv().await.unwrap();
                // On the current-thread runtime, work is now pending on the unopened gate.
                assert!(future::poll_once(owner.drain()).await.is_none());
                owner.abort();
                // If abort was ignored, the task can finish and expose the wrong outcome.
                let _ = release.try_send(());
                assert_eq!(owner.drain().await, TaskOutcome::Cancelled);
                assert_eq!(token.is_cancelled(), request_first);
                assert!(
                    release.is_closed(),
                    "drain returned before task destruction"
                );
            }
        });
}
