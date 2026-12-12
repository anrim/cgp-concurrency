use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};

use cgp::prelude::*;
use tokio::task::JoinHandle;

use crate::runtime::{
    TaskAborterComponent, TaskCancellationRequesterComponent, TaskCompletion, TaskControl,
    TaskOutcome, UnclaimedOutput, UseTaskControl,
};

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

delegate_and_check_components! {
    <T> TokioTask<T> {
        [TaskCancellationRequesterComponent, TaskAborterComponent]: UseTaskControl,
    }
}

impl<T> AsRef<TaskControl> for TokioTask<T> {
    fn as_ref(&self) -> &TaskControl {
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

#[cfg(test)]
mod tests {
    use core::cell::Cell;
    use std::rc::Rc;

    use tokio::runtime::Builder;
    use tokio::task::LocalSet;

    use crate::TokioLocalSpawner;
    use crate::runtime::CanSpawnLocalTask;

    #[test]
    fn dropping_owner_before_first_poll_aborts_the_queued_task() {
        let local = LocalSet::new();
        let entered = Rc::new(Cell::new(false));
        let flag = entered.clone();
        use futures_lite::{StreamExt, stream};
        let mut requests = stream::once(flag)
            .map(|flag| TokioLocalSpawner(&local).spawn_local_task(async move { flag.set(true) }));
        let owner = futures_lite::future::block_on(requests.next()).unwrap();
        drop(owner);

        Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(local);
        assert!(
            !entered.get(),
            "dropping the owner detached the queued task"
        );
        assert_eq!(Rc::strong_count(&entered), 1);
    }
}
