//! Local executors run on the calling thread. Worker fixtures drive the caller and the
//! spawned tasks on separate threads.

use std::sync::Arc;

#[cfg(feature = "smol")]
use cgp_concurrency::smol::{SmolLocalSpawner, SmolSpawner};
#[cfg(feature = "tokio")]
use cgp_concurrency::tokio::{TokioLocalSpawner, TokioSpawner};

#[cfg(feature = "tokio")]
/// Builds a runtime that advances its tasks only when the calling thread drives it.
pub fn tokio_current_thread() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

#[cfg(feature = "tokio")]
/// Runs the caller on a local set backed by a current-thread runtime.
pub fn tokio_local<T>(run: impl AsyncFnOnce(TokioLocalSpawner<'_>) -> T) -> T {
    let runtime = tokio_current_thread();
    let tasks = tokio::task::LocalSet::new();
    tasks.block_on(&runtime, run(TokioLocalSpawner(&tasks)))
}

#[cfg(feature = "tokio")]
/// Runs spawned work on two Tokio workers.
pub fn tokio_worker<T>(run: impl AsyncFnOnce(TokioSpawner<'_>) -> T) -> T {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    futures_lite::future::block_on(run(TokioSpawner(runtime.handle())))
}

#[cfg(feature = "smol")]
/// Drives a local executor until the caller finishes.
pub fn smol_local<T>(run: impl AsyncFnOnce(SmolLocalSpawner<'_, '_>) -> T) -> T {
    let executor = smol::LocalExecutor::new();
    smol::block_on(executor.run(run(SmolLocalSpawner(&executor))))
}

#[cfg(feature = "smol")]
/// Runs spawned work on one Smol worker, as used by the benchmarks.
pub fn smol_worker<T>(run: impl AsyncFnOnce(SmolSpawner<'_, '_>) -> T) -> T {
    smol_workers(1, run)
}

#[cfg(feature = "smol")]
/// Drives the same executor on the requested number of worker threads until the caller finishes.
pub fn smol_workers<T>(workers: usize, run: impl AsyncFnOnce(SmolSpawner<'_, '_>) -> T) -> T {
    assert!(workers > 0, "the executor needs a worker");
    let executor = smol::Executor::new();
    std::thread::scope(|scope| {
        let (shutdown, stopped) = async_channel::bounded::<()>(1);
        let executor = &executor;
        for _ in 0..workers {
            let stopped = stopped.clone();
            scope.spawn(move || smol::block_on(executor.run(stopped.recv())));
        }
        let result = smol::block_on(run(SmolSpawner(executor)));
        drop(shutdown);
        result
    })
}

#[cfg(feature = "tokio")]
/// Creates the shared two-worker Tokio test pool.
pub fn tokio_pool() -> Arc<cgp_concurrency::tokio::Executor> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    Arc::new(runtime.into())
}

#[cfg(feature = "smol")]
/// Drives an owned Smol executor on two worker threads.
pub fn with_smol(run: impl FnOnce(Arc<cgp_concurrency::smol::Executor>)) {
    let executor = Arc::new(cgp_concurrency::smol::Executor::new());
    std::thread::scope(|scope| {
        let (stop, stopped) = async_channel::bounded::<()>(1);
        for _ in 0..2 {
            let stopped = stopped.clone();
            let executor = &executor;
            scope.spawn(move || executor.block_on(stopped.recv()));
        }
        run(executor.clone());
        drop(stop);
    });
}
