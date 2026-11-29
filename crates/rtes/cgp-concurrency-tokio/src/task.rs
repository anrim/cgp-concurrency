use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

use tokio::task::JoinHandle;

use crate::runtime::{TaskCompletion, TaskControl, TaskHandle, TaskOutcome, UnclaimedOutput};

/// Owns a Tokio task and requests abortion on drop.
pub struct TokioTask<T> {
    pub(super) control: TaskControl,
    pub(super) completion: TaskCompletion,
    pub(super) join: JoinHandle<UnclaimedOutput<T>>,
}

/// The owner returned by [`TokioLocalSpawner`](crate::TokioLocalSpawner).
pub type TokioLocalTask<T> = TokioTask<T>;

impl<T> Drop for TokioTask<T> {
    fn drop(&mut self) {
        // Tokio's native handle detaches on drop.
        self.join.abort();
    }
}

impl<T> TaskHandle<T> for TokioTask<T> {
    fn control(&self) -> &TaskControl {
        &self.control
    }
}

impl<T> Future for TokioTask<T> {
    type Output = TaskOutcome<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.join)
            .poll(cx)
            .map(|result| match result {
                Ok(output) => self.completion.finish(Some(output)),
                Err(error) if error.is_panic() => TaskOutcome::from_panic(error.into_panic()),
                Err(_) => self.completion.finish(None),
            })
    }
}
