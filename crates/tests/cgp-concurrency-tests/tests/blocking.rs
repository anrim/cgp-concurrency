extern crate cgp_core as cgp;

#[cfg(any(feature = "tokio", feature = "smol"))]
#[path = "support/requests.rs"]
mod requests;
#[cfg(any(feature = "tokio", feature = "smol"))]
use requests::first_response;

#[cfg(any(feature = "tokio", feature = "smol"))]
#[path = "blocking/configuration.rs"]
mod configuration;

#[cfg(any(feature = "tokio", feature = "smol"))]
#[path = "../examples/file_service.rs"]
mod file_service;

use core::pin::Pin;
use core::task::{Context, Poll};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;

use async_channel::{Receiver, Sender};
use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::{Stream, future};

#[cfg(any(feature = "tokio", feature = "smol"))]
#[path = "blocking/lifecycle.rs"]
mod lifecycle;
#[cfg(any(feature = "tokio", feature = "smol"))]
#[path = "blocking/native.rs"]
mod native;
#[cfg(any(feature = "tokio", feature = "smol"))]
#[path = "blocking/offload.rs"]
mod offload;
#[cfg(any(feature = "tokio", feature = "smol"))]
#[path = "support/blocking.rs"]
mod support;

// Smol reads its process-wide blocking pool size on first use.
#[cfg(feature = "smol")]
fn smol_blocking_test(name: &str, workers: usize, run: impl FnOnce()) {
    if std::env::var("CGP_SMOL_BLOCKING_TEST").as_deref() == Ok(name) {
        run();
        return;
    }
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name])
        .env("CGP_SMOL_BLOCKING_TEST", name)
        .env("BLOCKING_MAX_THREADS", workers.to_string())
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&result.stdout);
    assert!(
        result.status.success() && stdout.contains("1 passed"),
        "{name}: {stdout}\n{}",
        String::from_utf8_lossy(&result.stderr)
    );
}

#[derive(HasField)]
struct App<R> {
    runtime: R,
}

delegate_components! {
    <R> App<R> {
        RuntimeTypeProviderComponent: UseType<R>,
        RuntimeGetterComponent: UseFields,
        [BlockOnComponent, UnblockComponent]: UseRuntime,
    }
}

struct SyncApp;

delegate_and_check_components! {
    SyncApp {
        BlockOnComponent: DriveFuture,
    }
}

#[cgp_impl(new DriveFuture)]
impl BlockOn {
    fn block_on<F: Future>(&self, future: F) -> F::Output {
        future::block_on(future)
    }
}

#[test]
fn block_on_returns_a_borrow_from_a_local_future() {
    let app = App { runtime: SyncApp };
    let text = Rc::new(String::from("local"));
    let borrowed = app.block_on(async {
        future::yield_now().await;
        text.as_str()
    });
    assert_eq!(borrowed, "local");
}

struct OffloadApp(Sender<Box<dyn FnOnce() + Send>>);

delegate_and_check_components! {
    OffloadApp {
        UnblockComponent: QueueClosure,
    }
}

struct TestOwner<T> {
    token: CancellationToken,
    outcome: Pin<Box<Receiver<TaskOutcome<T>>>>,
}

impl<T> CanRequestTaskCancellation for TestOwner<T> {
    fn request_task_cancellation(&self) {
        self.token.request_cancel();
    }
}

impl<T> CanAbortTask for TestOwner<T> {
    fn abort_task(&self) {
        self.token.request_cancel();
    }
}

impl<T> Drop for TestOwner<T> {
    fn drop(&mut self) {
        self.token.request_cancel();
    }
}

impl<T> Future for TestOwner<T> {
    type Output = TaskOutcome<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.outcome
            .as_mut()
            .poll_next(cx)
            .map(|outcome| outcome.unwrap_or(TaskOutcome::RuntimeFailure))
    }
}

#[cgp_impl(new QueueClosure)]
impl Unblock for OffloadApp {
    type BlockingHandle<T: Send + 'static> = TestOwner<T>;

    fn unblock<F, T>(&self, work: F) -> TestOwner<T>
    where
        F: FnOnce() -> T + Send + 'static,
        T: Send + 'static,
    {
        let token = CancellationToken::new();
        let worker_token = token.clone();
        let (done, outcome) = async_channel::bounded(1);
        self.0
            .try_send(Box::new(move || {
                let result = if worker_token.is_cancelled() {
                    drop(work);
                    TaskOutcome::Cancelled
                } else {
                    match catch_unwind(AssertUnwindSafe(work)) {
                        Ok(value) => TaskOutcome::Completed(value),
                        Err(_) => TaskOutcome::Panicked(None),
                    }
                };
                let _ = done.try_send(result);
            }))
            .unwrap();
        TestOwner {
            token,
            outcome: Box::pin(outcome),
        }
    }
}

#[test]
fn unblock_transfers_an_owned_closure_and_preserves_its_result() {
    let (queue, worker) = async_channel::unbounded();
    let app = App {
        runtime: OffloadApp(queue),
    };
    let bytes = b"owned".to_vec();
    use futures_lite::StreamExt;
    let mut owner: TestOwner<_> = {
        let mut requests = cgp_concurrency::stream::once(bytes)
            .map(|bytes| app.unblock(move || String::from_utf8(bytes)));
        future::block_on(requests.next()).expect("one conversion")
    };
    drop(app);

    assert!(future::block_on(future::poll_once(owner.drain())).is_none());
    let job = worker.try_recv().unwrap();
    std::thread::spawn(job).join().unwrap();
    assert_eq!(
        future::block_on(owner.drain()),
        TaskOutcome::Completed(Ok(String::from("owned")))
    );
}
