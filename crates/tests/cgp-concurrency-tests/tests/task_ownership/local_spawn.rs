use std::rc::Rc;

use async_channel::{TryRecvError, bounded};
use cgp_concurrency::prelude::{CanSpawnLocalTask, TaskHandle, TaskOutcome};
use cgp_concurrency_tests::executors;
use futures_lite::future;

use crate::app::App;

async fn recovers_rc_after_suspension(runtime: &impl CanSpawnLocalTask) {
    let expected = Rc::<str>::from("local output");
    let value = Rc::clone(&expected);
    let (start, started) = bounded(1);
    let (release, gate) = bounded(1);
    let mut owner = runtime.spawn_local_task(async move {
        start.try_send(()).unwrap();
        gate.recv().await.unwrap();
        value
    });

    started.recv().await.unwrap();
    assert!(future::poll_once(&mut owner).await.is_none());
    release.try_send(()).unwrap();
    let outcome = (&mut owner).await;
    assert!(matches!(outcome, TaskOutcome::Completed(found) if Rc::ptr_eq(&found, &expected)));
}

async fn reclaims_pending_task(runtime: &impl CanSpawnLocalTask) {
    let (start, started) = bounded(1);
    let (release, gate) = bounded::<()>(1);
    let owner = runtime.spawn_local_task(async move {
        start.try_send(()).unwrap();
        gate.recv().await.unwrap();
    });
    started.recv().await.unwrap();
    drop(owner);
    // Only destroying the pending task can drop the sole receiver of this unopened gate.
    release.closed().await;
}

async fn abort_before_first_poll(runtime: &impl CanSpawnLocalTask) {
    let (entered, observed) = bounded(1);
    let owner = runtime.spawn_local_task(async move { entered.try_send(()).unwrap() });
    // The local executor cannot poll the child before we yield.
    owner.abort();
    assert_eq!(owner.await, TaskOutcome::Cancelled);
    assert_eq!(observed.try_recv(), Err(TryRecvError::Closed));
}

async fn local_spawn(runtime: impl CanSpawnLocalTask) {
    let app = App { runtime };
    recovers_rc_after_suspension(&app).await;
    reclaims_pending_task(&app).await;
    abort_before_first_poll(&app).await;
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_local_spawn() {
    executors::tokio_local(async |runtime| local_spawn(runtime).await);
}

#[cfg(feature = "smol")]
#[test]
fn smol_local_spawn() {
    executors::smol_local(async |runtime| local_spawn(runtime).await);
}

#[cfg(feature = "tokio")]
#[test]
fn owned_tokio_local_executor_drives_its_children() {
    let executor = cgp_concurrency::tokio::LocalExecutor::new().unwrap();
    executor.block_on(recovers_rc_after_suspension(&executor));
}

#[cfg(feature = "smol")]
#[test]
fn owned_smol_local_executor_drives_its_children() {
    let executor = cgp_concurrency::smol::LocalExecutor::new();
    executor.block_on(recovers_rc_after_suspension(&executor));
}
