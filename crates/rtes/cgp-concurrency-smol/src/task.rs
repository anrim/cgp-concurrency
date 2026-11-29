use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

use async_executor::FallibleTask;

use crate::runtime::{TaskCompletion, TaskControl, TaskHandle, TaskOutcome, UnclaimedOutput};

/// Owns a Smol task. Native task drop requests cancellation.
pub struct SmolTask<T> {
    pub(super) control: TaskControl,
    pub(super) join: FallibleTask<UnclaimedOutput<T>>,
    pub(super) completion: TaskCompletion,
}

/// The owner returned by [`SmolLocalSpawner`](crate::SmolLocalSpawner).
pub type SmolLocalTask<T> = SmolTask<T>;

impl<T> TaskHandle<T> for SmolTask<T> {
    fn control(&self) -> &TaskControl {
        &self.control
    }
}

impl<T> Future for SmolTask<T> {
    type Output = TaskOutcome<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.join)
            .poll(cx)
            .map(|result| self.completion.finish(result))
    }
}
