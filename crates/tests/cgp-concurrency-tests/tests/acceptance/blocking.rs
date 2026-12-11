use std::io;
use std::rc::Rc;

use async_channel::bounded;
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::runtime::{BlockingExecutor, BlockingLimit};
use cgp_concurrency::stream;
use futures_lite::future;

use crate::blocking_support::slot_is_occupied;

// Hold the executor's only slot and return the work its spawned child will drive.
fn bounded_work<E, P>(executor: &BlockingExecutor<E, P>) -> impl Future<Output = u32> + 'static
where
    E: CanBlockOn,
    P: CanUnblock + Clone + 'static + HasField<Symbol!("blocking_limit"), Value = BlockingLimit>,
{
    let (entered, started) = bounded(1);
    let (release, gate) = bounded::<()>(1);
    let (on_exit, exited) = bounded(1);
    let first = executor.unblock(move || {
        entered.try_send(()).unwrap();
        gate.recv_blocking().unwrap();
        on_exit.try_send(41).unwrap();
    });
    executor.block_on(started.recv()).unwrap();

    let pool = executor.blocking_pool();
    let limit = pool
        .get_field(PhantomData::<Symbol!("blocking_limit")>)
        .clone();
    async move {
        assert!(slot_is_occupied(&limit).await);
        let mut second = pool.unblock(move || exited.try_recv().unwrap() + 1);
        assert!(future::poll_once(second.drain()).await.is_none());
        release.try_send(()).unwrap();
        assert_eq!(first.await, TaskOutcome::Completed(()));
        second.await.into_result().unwrap()
    }
}

fn check_worker(
    executor: &(impl CanBlockOn + CanSpawnTask),
    work: impl Future<Output = u32> + Send + 'static,
) {
    let outcome = executor.block_on(crate::first_response(stream::once(work), |work| {
        executor.spawn_task(work)
    }));
    assert_eq!(outcome, TaskOutcome::Completed(42));
}

fn check_local(
    executor: &(impl CanBlockOn + CanSpawnLocalTask),
    work: impl Future<Output = u32> + 'static,
) {
    let value = Rc::new(String::from("local"));
    let local = value.clone();
    let outcome = executor.block_on(crate::first_response(
        stream::once((local, work)),
        |(local, work)| executor.spawn_local_task(async move { (local, work.await) }),
    ));
    let (local, result) = outcome.into_result().unwrap();
    assert!(Rc::ptr_eq(&local, &value));
    assert_eq!(result, 42);
}

fn rejects_zero<T>(result: io::Result<T>) {
    assert_eq!(result.err().unwrap().kind(), io::ErrorKind::InvalidInput);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_configured_executors() -> io::Result<()> {
    use cgp_concurrency::tokio::{Executor, LocalExecutor};

    rejects_zero(Executor::new()?.with_blocking(0));
    rejects_zero(LocalExecutor::new()?.with_blocking(0));
    let worker = Executor::new()?.with_blocking(1)?;
    let local = LocalExecutor::new()?.with_blocking(1)?;
    check_worker(&worker, bounded_work(&worker));
    check_local(&local, bounded_work(&local));
    Ok(())
}

#[cfg(feature = "smol")]
#[test]
fn smol_configured_executors() -> io::Result<()> {
    use cgp_concurrency::smol::{Executor, LocalExecutor};

    rejects_zero(Executor::new().with_blocking(0));
    rejects_zero(LocalExecutor::new().with_blocking(0));
    let worker = Executor::new().with_blocking(1)?;
    let local = LocalExecutor::new().with_blocking(1)?;
    check_worker(&worker, bounded_work(&worker));
    check_local(&local, bounded_work(&local));
    Ok(())
}
