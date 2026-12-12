use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_channel::{Receiver, bounded};
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::runtime::BlockingLimit;
use futures_lite::future;

use super::support::slot_is_occupied;

async fn check_shared_slots<P, H>(pool: P, spawn: impl FnOnce() -> H)
where
    P: CanUnblock + Clone + HasField<Symbol!("blocking_limit"), Value = BlockingLimit>,
    H: TaskHandle<()>,
{
    let limit = pool.get_field(PhantomData::<Symbol!("blocking_limit")>);
    let (entered, starts) = bounded(2);
    let last_exit = Arc::new(AtomicUsize::new(0));
    let gated = |pool: &P, id, gate: Receiver<()>| {
        let entered = entered.clone();
        let last_exit = last_exit.clone();
        pool.unblock(move || {
            entered.try_send(id).unwrap();
            gate.recv_blocking().unwrap();
            last_exit.store(id, Ordering::Release);
            id
        })
    };
    let (release_first, first_gate) = bounded(1);
    let (release_second, second_gate) = bounded(1);
    use futures_lite::StreamExt;
    let mut requests = cgp_concurrency::stream::iter([(1, first_gate), (2, second_gate)])
        .map(|(id, gate)| gated(&pool, id, gate));
    let first = requests.next().await.expect("first request");
    assert_eq!(starts.recv().await.unwrap(), 1);
    assert!(!slot_is_occupied(limit).await, "expected a second slot");
    let second = requests.next().await.expect("second request");
    assert_eq!(starts.recv().await.unwrap(), 2);
    assert!(slot_is_occupied(limit).await, "expected exactly two slots");

    let mut third = pool
        .clone()
        .unblock(move || last_exit.load(Ordering::Acquire));
    assert_eq!(spawn().await, TaskOutcome::Completed(()));
    assert!(future::poll_once(third.drain()).await.is_none());

    // The second closure stays gated and neither owner has been polled.
    release_first.try_send(()).unwrap();
    assert_eq!(third.await, TaskOutcome::Completed(1));
    release_second.try_send(()).unwrap();
    assert_eq!(first.await, TaskOutcome::Completed(1));
    assert_eq!(second.await, TaskOutcome::Completed(2));
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_shares_two_slots_while_async_tasks_progress() {
    use cgp_concurrency::tokio::{Executor, LocalExecutor};

    let worker = Executor::new().unwrap().with_blocking(2).unwrap();
    worker.block_on(check_shared_slots(worker.blocking_pool(), || {
        worker.spawn(async {})
    }));
    let local = LocalExecutor::new().unwrap().with_blocking(2).unwrap();
    local.block_on(check_shared_slots(local.blocking_pool(), || {
        local.spawn(async {})
    }));
}

#[cfg(feature = "smol")]
#[test]
fn smol_shares_two_slots_while_async_tasks_progress() {
    use cgp_concurrency::smol::{Executor, LocalExecutor};

    // Leave a third native worker free to exercise the facade's two-slot limit.
    super::smol_blocking_test(
        "offload::smol_shares_two_slots_while_async_tasks_progress",
        3,
        || {
            let worker = Executor::new().with_blocking(2).unwrap();
            worker.block_on(check_shared_slots(worker.blocking_pool(), || {
                worker.spawn(async {})
            }));
            let local = LocalExecutor::new().with_blocking(2).unwrap();
            local.block_on(check_shared_slots(local.blocking_pool(), || {
                local.spawn(async {})
            }));
        },
    );
}
