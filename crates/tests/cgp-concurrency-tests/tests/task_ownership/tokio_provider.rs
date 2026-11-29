use cgp_concurrency::tokio::{TokioLocalSpawner, TokioSpawner};
use cgp_concurrency_tests::executors;
use futures_lite::future;
use tokio::task::LocalSet;

use crate::{executor_loss, scenarios};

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
