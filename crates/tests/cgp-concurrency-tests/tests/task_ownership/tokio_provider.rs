use cgp_concurrency::tokio::{TokioLocalSpawner, TokioSpawner};
use cgp_concurrency_tests::executors;
use futures_lite::future;
use tokio::task::LocalSet;

use crate::{executor_loss, scenarios};

#[test]
fn owned_executor_and_ambient_spawn_use_the_selected_runtime() {
    use cgp_concurrency::prelude::TaskOutcome;
    use cgp_concurrency::tokio;

    let runtime = executors::tokio_current_thread();
    let expected = runtime.handle().id();
    let executor = tokio::Executor::from(runtime);
    let task = executor.spawn(async { ::tokio::runtime::Handle::current().id() });
    executor.block_on(async {
        assert_eq!(task.await, TaskOutcome::Completed(expected));
        let task = tokio::spawn(async { ::tokio::runtime::Handle::current().id() });
        assert_eq!(task.await, TaskOutcome::Completed(expected));
        let (sender, receiver) = async_channel::bounded::<()>(1);
        let owned = tokio::spawn(async move {
            sender.send(()).await.unwrap();
        });
        drop(owned);
        // Aborting before the first poll drops the sender before it can deliver a value.
        assert!(receiver.recv().await.is_err());
    });
}

#[test]
fn local_set() {
    executors::tokio_local(async |runtime| scenarios::local(runtime).await);
}

#[test]
fn multithread() {
    executors::tokio_worker(async |runtime| scenarios::cross_thread(runtime).await);
}

#[test]
fn executor_loss() {
    let runtime = executors::tokio_current_thread();
    let local = LocalSet::new();
    let (started, drain) =
        executor_loss::queue(&TokioLocalSpawner(&local), &TokioSpawner(runtime.handle()));
    local.block_on(&runtime, started);
    drop(local);
    drop(runtime);
    future::block_on(drain);
}
