use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

use async_executor::FallibleTask;
use cgp::prelude::*;

use crate::runtime::{
    TaskAborterComponent, TaskCancellationRequesterComponent, TaskCompletion, TaskControl,
    TaskOutcome, UnclaimedOutput, UseTaskControl,
};

/// Owns a Smol task. Native task drop requests cancellation.
pub struct SmolTask<T> {
    pub(super) control: TaskControl,
    pub(super) join: FallibleTask<UnclaimedOutput<T>>,
    pub(super) completion: TaskCompletion,
}

/// The owner returned by [`SmolLocalSpawner`](crate::SmolLocalSpawner).
pub type SmolLocalTask<T> = SmolTask<T>;

delegate_and_check_components! {
    <T> SmolTask<T> {
        [TaskCancellationRequesterComponent, TaskAborterComponent]: UseTaskControl,
    }
}

impl<T> AsRef<TaskControl> for SmolTask<T> {
    fn as_ref(&self) -> &TaskControl {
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

#[cfg(test)]
mod tests {
    use smol::LocalExecutor;

    use crate::SmolLocalSpawner;
    use crate::runtime::{CanSpawnLocalTask, TaskHandle, TaskOutcome};

    struct PanicOnDrop;

    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            panic!("cleanup panic");
        }
    }

    #[test]
    fn shutdown_reports_cleanup_panic_before_first_poll() {
        let executor = LocalExecutor::new();
        let guard = PanicOnDrop;
        use smol::stream::{self, StreamExt};
        let mut owner = {
            let mut requests = stream::once(guard).map(|guard| {
                SmolLocalSpawner(&executor).spawn_local_task(async move {
                    let _guard = guard;
                    core::future::pending::<()>().await;
                })
            });
            smol::block_on(requests.next()).unwrap()
        };
        drop(executor);
        assert_eq!(
            smol::block_on(owner.drain()),
            TaskOutcome::Panicked(Some("cleanup panic".into()))
        );
    }
}
