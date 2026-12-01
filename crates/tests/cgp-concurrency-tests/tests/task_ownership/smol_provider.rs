// Task ownership design adapted from hyperflow-smol (MIT OR Apache-2.0).
use cgp_concurrency::smol::{SmolLocalSpawner, SmolSpawner};
use cgp_concurrency_tests::executors;
use smol::{Executor, LocalExecutor};

use crate::{executor_loss, scenarios};

#[test]
fn owned_executor_drives_its_send_task_and_borrowing_caller() {
    use cgp_concurrency::prelude::TaskOutcome;

    let executor = cgp_concurrency::smol::Executor::new();
    let text = std::rc::Rc::new(String::from("ready"));
    let task = executor.spawn(async { 1 });
    let slice = executor.block_on(async {
        let TaskOutcome::Completed(start) = task.await else {
            panic!("worker failed")
        };
        &text[start..]
    });
    assert_eq!(slice, "eady");
}
#[test]
fn local_executor() {
    executors::smol_local(async |runtime| scenarios::local(runtime).await);
}

#[test]
fn multithread() {
    executors::smol_workers(2, async |runtime| scenarios::cross_thread(runtime).await);
}

#[test]
fn executor_loss() {
    let local = LocalExecutor::new();
    let executor = Executor::new();
    let (started, drain) = executor_loss::queue(&SmolLocalSpawner(&local), &SmolSpawner(&executor));
    smol::block_on(local.run(executor.run(started)));
    drop(local);
    drop(executor);
    smol::block_on(drain);
}
