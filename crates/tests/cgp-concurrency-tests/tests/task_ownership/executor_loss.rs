use async_channel::{Sender, bounded};
use cgp_concurrency::prelude::*;
use futures_lite::future;

use crate::scenarios::PanicOnDrop;

async fn signal_then_wait(start: Sender<()>, _cleanup: Option<PanicOnDrop>) {
    start.try_send(()).unwrap();
    future::pending::<()>().await;
}

/// Queue tasks on an idle executor. The driver waits for their starts,
/// destroys the native executor, and then drains the returned owners.
pub(super) fn queue<L: CanSpawnLocalTask, W: CanSpawnTask>(
    local: &L,
    worker: &W,
) -> (
    impl Future<Output = ()> + 'static,
    impl Future<Output = ()> + 'static,
) {
    let (start, started) = bounded(6);
    let mut local_tasks = [None, None, Some(PanicOnDrop)]
        .map(|cleanup| local.spawn_local_task(signal_then_wait(start.clone(), cleanup)));
    let mut workers = [None, None, Some(PanicOnDrop)]
        .map(|cleanup| worker.spawn_task(signal_then_wait(start.clone(), cleanup)));

    assert!(future::block_on(future::poll_once(local_tasks[0].drain())).is_none());
    assert!(future::block_on(future::poll_once(workers[0].drain())).is_none());
    assert!(started.is_empty(), "polling a join ran queued work");

    let count = local_tasks.len() + workers.len();
    let all_started = async move {
        for _ in 0..count {
            started.recv().await.unwrap();
        }
    };
    let drain = async move {
        assert_shutdown_outcomes(local_tasks).await;
        assert_shutdown_outcomes(workers).await;
    };
    (all_started, drain)
}

async fn assert_shutdown_outcomes([polled, unpolled, mut panicking]: [impl TaskHandle<()>; 3]) {
    for mut owner in [polled, unpolled] {
        assert_eq!(owner.drain().await, TaskOutcome::RuntimeFailure);
    }
    assert_eq!(
        panicking.drain().await,
        TaskOutcome::Panicked(Some("cleanup panic".into()))
    );
}
