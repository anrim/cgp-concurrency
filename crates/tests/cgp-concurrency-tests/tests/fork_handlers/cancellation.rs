use core::pin::pin;

use async_channel::{Receiver, Sender, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::{executors, join_notification};
use cgp_handler::{Handler, HandlerComponent};
use futures_lite::future;

use super::{Parent, Rejected, join_after_pending};

#[derive(Clone, HasField)]
struct Child {
    cancel: CancellationToken,
    waiting: Sender<()>,
    cleaning: Sender<()>,
}

impl HasErrorType for Child {
    type Error = Rejected;
}

type Cleanup<T> = (Receiver<()>, Result<T, Rejected>);

#[cgp_impl(new FinishOnCancel)]
#[use_type(HasErrorType.Error = Rejected)]
impl<T> Handler<(), Cleanup<T>> {
    type Output = T;

    async fn handle(
        &self,
        _: PhantomData<()>,
        input: Cleanup<T>,
        #[implicit] cancel: &CancellationToken,
        #[implicit] waiting: &Sender<()>,
        #[implicit] cleaning: &Sender<()>,
    ) -> Result<T, Rejected> {
        let (finish, result) = input;
        let mut request = pin!(cancel.cancelled());
        assert!(future::poll_once(&mut request).await.is_none());
        waiting.try_send(()).unwrap();
        request.await;
        cleaning.try_send(()).unwrap();
        finish.recv().await.unwrap();
        result
    }
}

impl_send_handler!([T: Send] (Child, (), Cleanup<T>) for FinishOnCancel);

type Jobs = Product![FinishOnCancel, FinishOnCancel];
type Local = SpawnLocalTasks<Jobs>;
type Workers = SpawnWorkerTasks<Jobs>;
type Inputs<T> = Product![Cleanup<T>, Cleanup<T>];
type Outcome<T> = TaskOutcome<Result<T, Rejected>>;
type Outcomes<T> = Product![Outcome<T>, Outcome<T>];

async fn shared_groups_drain_independently<Spawner, R>(runtime: R)
where
    Parent<R, Spawner>: HasForkConfig<Jobs, Spawner = Spawner>,
    Spawner: HandlerTaskSpawner<Parent<R, Spawner>, (), Child, Inputs<u8>, Outcomes = Outcomes<u8>>,
{
    let parent = Parent {
        runtime,
        branches: PhantomData::<Spawner>,
    };
    let shared = CancellationToken::new();
    let (waiting, started) = bounded(4);
    let (cleaning, cleaning_up) = bounded(4);
    let start = |inputs| {
        Fork::<Jobs>::fork_cancellable_with(
            &parent,
            shared.clone(),
            PhantomData::<()>,
            |cancel| Child {
                cancel,
                waiting: waiting.clone(),
                cleaning: cleaning.clone(),
            },
            inputs,
        )
    };
    let (finish_first, first) = bounded(1);
    let (finish_second, second) = bounded(1);
    let (release_peer, peer_gate) = bounded(2);
    use futures_lite::StreamExt;
    let mut submissions = cgp_concurrency::stream::iter([
        product![(first, Ok(7)), (second, Err(Rejected(17)))],
        product![(peer_gate.clone(), Ok(8)), (peer_gate, Ok(9))],
    ])
    .map(start);
    let tasks = submissions.next().await.expect("first group");
    let peer = submissions.next().await.expect("peer group");
    drop(submissions);
    let mut peer = pin!(peer);
    drop(parent);
    drop(waiting);
    drop(cleaning);
    for _ in 0..4 {
        started.recv().await.unwrap();
    }

    // One request reaches both groups before either join is polled.
    let drain = tasks.join();
    shared.request_cancel();
    for _ in 0..4 {
        cleaning_up.recv().await.unwrap();
    }
    finish_second.try_send(()).unwrap();
    finish_second.closed().await;
    assert_eq!(
        join_after_pending(drain, &finish_first).await,
        product![
            TaskOutcome::Completed(Ok(7)),
            TaskOutcome::Completed(Err(Rejected(17)))
        ]
    );
    // The first group drained while both children in the other group were still gated.
    assert!(future::poll_once(peer.as_mut()).await.is_none());
    release_peer.try_send(()).unwrap();
    release_peer.try_send(()).unwrap();
    assert_eq!(
        peer.await,
        product![TaskOutcome::Completed(Ok(8)), TaskOutcome::Completed(Ok(9))]
    );
    assert!(cleaning_up.is_closed());
}

struct Retained(Sender<()>);

impl Drop for Retained {
    fn drop(&mut self) {
        self.0.try_send(()).unwrap();
        panic!("discarded group output");
    }
}

async fn drop_pending_wait<Spawner, R>(runtime: R)
where
    Parent<R, Spawner>: HasForkConfig<Jobs, Spawner = Spawner>,
    Spawner: HandlerTaskSpawner<
            Parent<R, Spawner>,
            (),
            Child,
            Inputs<Retained>,
            Outcomes = Outcomes<Retained>,
        >,
{
    let (finish_first, first) = bounded(1);
    let (finish_second, second) = bounded(1);
    let (value, released) = bounded(1);
    let inputs = product![(first, Ok(Retained(value))), (second, Err(Rejected(17)))];
    let parent = Parent {
        runtime,
        branches: PhantomData::<Spawner>,
    };
    let (waiting, started) = bounded(2);
    let (cleaning, cleaning_up) = bounded(2);
    let tasks = Fork::<Jobs>::fork_cancellable(
        &parent,
        |cancel| Child {
            cancel,
            waiting,
            cleaning,
        },
        inputs,
    );
    // The group owns its children and can outlive the application.
    drop(parent);
    for _ in 0..2 {
        started.recv().await.unwrap();
    }

    let drain = tasks.cancel();
    // Both children must enter cleanup before the first poll of the drain.
    for _ in 0..2 {
        cleaning_up.recv().await.unwrap();
    }
    {
        let mut drain = pin!(drain);
        // Only the first child can finish and wake this join. Repoll to retain its result.
        let published = join_notification(&mut drain);
        finish_first.try_send(()).unwrap();
        published.recv().await.unwrap();
        assert!(future::poll_once(&mut drain).await.is_none());
        assert!(!released.is_closed());
        assert!(!finish_second.is_closed());
    }
    // Dropping the wait releases the sole output sender and aborts the still-gated sibling.
    assert_eq!(released.try_recv(), Ok(()));
    assert!(released.is_closed());
    finish_second.closed().await;
    assert!(cleaning_up.recv().await.is_err());
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_local() {
    executors::tokio_local(async |runtime| {
        shared_groups_drain_independently::<Local, _>(runtime).await
    });
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_worker() {
    executors::tokio_worker(async |runtime| {
        shared_groups_drain_independently::<Workers, _>(runtime).await
    });
}

#[cfg(feature = "smol")]
#[test]
fn smol_local() {
    executors::smol_local(async |runtime| {
        shared_groups_drain_independently::<Local, _>(runtime).await
    });
}

#[cfg(feature = "smol")]
#[test]
fn smol_worker() {
    executors::smol_worker(async |runtime| {
        shared_groups_drain_independently::<Workers, _>(runtime).await
    });
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_local_drops_pending_wait() {
    executors::tokio_local(async |runtime| drop_pending_wait::<Local, _>(runtime).await);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_worker_drops_pending_wait() {
    executors::tokio_worker(async |runtime| drop_pending_wait::<Workers, _>(runtime).await);
}

#[cfg(feature = "smol")]
#[test]
fn smol_local_drops_pending_wait() {
    executors::smol_local(async |runtime| drop_pending_wait::<Local, _>(runtime).await);
}

#[cfg(feature = "smol")]
#[test]
fn smol_worker_drops_pending_wait() {
    executors::smol_worker(async |runtime| drop_pending_wait::<Workers, _>(runtime).await);
}
