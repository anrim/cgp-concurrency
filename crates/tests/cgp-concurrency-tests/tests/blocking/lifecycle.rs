use core::num::NonZeroUsize;

use async_channel::{Sender, bounded};
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::runtime::BlockingLimit;
use futures_lite::future;

use super::support::slot_is_occupied;

async fn gated_job<P: CanUnblock>(pool: &P) -> (P::BlockingHandle<usize>, Sender<()>) {
    let (entered, started) = bounded(1);
    let (release, gate) = bounded::<()>(1);
    use futures_lite::StreamExt;
    let mut jobs = cgp_concurrency::stream::once((entered, gate)).map(|(entered, gate)| {
        pool.unblock(move || {
            entered.try_send(()).unwrap();
            let _ = gate.recv_blocking();
            42
        })
    });
    let task = jobs.next().await.expect("one blocking request");
    started.recv().await.unwrap();
    (task, release)
}

#[cfg(panic = "unwind")]
fn panic_if_discarded() -> impl FnOnce() {
    struct Capture;
    impl Drop for Capture {
        fn drop(&mut self) {
            panic!("discarded blocking closure");
        }
    }
    let capture = Capture;
    move || core::mem::forget(capture)
}

#[cfg(panic = "unwind")]
#[test]
fn discarded_work_reports_cleanup_panics_before_and_after_admission() {
    future::block_on(async {
        let limit = BlockingLimit::new(NonZeroUsize::MIN);
        for admitted in [false, true] {
            let mut pending = None;
            let owner = limit.submit(panic_if_discarded(), |job| pending = Some(job));
            let job = pending.unwrap();
            if admitted {
                let queued = job.admit().await.unwrap();
                owner.request_cancel();
                drop(queued);
            } else {
                owner.request_cancel();
                drop(job);
            }
            assert_eq!(
                owner.await,
                TaskOutcome::Panicked(Some("discarded blocking closure".into()))
            );
            assert!(!slot_is_occupied(&limit).await);
        }
    });
}

#[cfg(all(feature = "tokio", panic = "unwind"))]
#[test]
fn tokio_shutdown_reports_a_blocking_cleanup_panic() {
    use cgp_concurrency::tokio::TokioBlockingPool;
    use cgp_concurrency_tests::executors::tokio_current_thread;

    let runtime = tokio_current_thread();
    let pool = TokioBlockingPool::new(runtime.handle().clone(), NonZeroUsize::MIN);
    let clean = pool.unblock(|| 7);
    let panicking = pool.unblock(panic_if_discarded());
    drop(runtime);
    assert_eq!(future::block_on(clean), TaskOutcome::RuntimeFailure);
    assert_eq!(
        future::block_on(panicking),
        TaskOutcome::Panicked(Some("discarded blocking closure".into()))
    );
}

async fn check_lifecycle<P>(pool: &P, other_pool: &P)
where
    P: CanUnblock + HasField<Symbol!("blocking_limit"), Value = BlockingLimit>,
{
    let directory = tempfile::tempdir().unwrap();
    let missing = directory.path().join("missing");
    let outcome = pool.unblock(move || std::fs::read(missing)).await;
    assert!(
        matches!(&outcome, TaskOutcome::Completed(Err(e)) if e.kind() == std::io::ErrorKind::NotFound),
        "expected the file read's NotFound error, got {outcome:?}"
    );

    let limit = pool.get_field(PhantomData::<Symbol!("blocking_limit")>);
    let (mut running, release) = gated_job(pool).await;
    let (ran, calls) = bounded(1);
    let waiting = pool.unblock(move || ran.try_send(()).unwrap());
    waiting.abort();
    assert_eq!(waiting.await, TaskOutcome::Cancelled);
    assert!(calls.recv().await.is_err());

    #[cfg(panic = "unwind")]
    {
        let unused = panic_if_discarded();
        let (ran, calls) = bounded(1);
        drop(pool.unblock(move || {
            unused();
            ran.try_send(()).unwrap();
        }));
        assert!(calls.recv().await.is_err());
    }

    // Cancel after entry, interrupt the drain, and recover the closure's value.
    assert!(future::poll_once(running.cancel()).await.is_none());
    assert!(slot_is_occupied(limit).await);
    drop(release);
    assert_eq!(running.drain().await, TaskOutcome::Completed(42));

    let (mut running, release) = gated_job(pool).await;
    running.abort();
    assert!(future::poll_once(running.drain()).await.is_none());
    assert!(slot_is_occupied(limit).await);
    drop(release);
    assert_eq!(running.drain().await, TaskOutcome::Completed(42));
    assert!(!slot_is_occupied(limit).await);

    // Occupy the sole native worker without taking this pool's admission slot.
    let (occupier, release) = gated_job(other_pool).await;
    let (ran, calls) = bounded(1);
    let mut queued = pool.unblock(move || ran.try_send(()).unwrap());
    while !slot_is_occupied(limit).await {
        future::yield_now().await;
    }
    assert!(future::poll_once(queued.cancel()).await.is_none());
    drop(release);
    assert_eq!(queued.await, TaskOutcome::Cancelled);
    assert!(calls.recv().await.is_err());
    assert_eq!(occupier.await, TaskOutcome::Completed(42));

    let (running, release) = gated_job(pool).await;
    drop(running);
    assert!(slot_is_occupied(limit).await);
    let next = pool.unblock(|| 7);
    drop(release);
    assert_eq!(next.await, TaskOutcome::Completed(7));

    #[cfg(panic = "unwind")]
    {
        let task = pool.unblock(|| panic!("blocking job"));
        assert_eq!(
            task.await,
            TaskOutcome::<()>::Panicked(Some("blocking job".into()))
        );
        assert_eq!(pool.unblock(|| 9).await, TaskOutcome::Completed(9));
    }
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_blocking_lifecycle() {
    use cgp_concurrency::tokio::TokioBlockingPool;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let pool = || TokioBlockingPool::new(runtime.handle().clone(), NonZeroUsize::MIN);
    runtime.block_on(check_lifecycle(&pool(), &pool()));
}

#[cfg(feature = "smol")]
#[test]
fn smol_blocking_lifecycle() {
    use cgp_concurrency::smol::SmolBlockingPool;

    super::smol_blocking_test("lifecycle::smol_blocking_lifecycle", 1, || {
        let pool = || SmolBlockingPool::new(NonZeroUsize::MIN);
        smol::block_on(check_lifecycle(&pool(), &pool()));
    });
}
