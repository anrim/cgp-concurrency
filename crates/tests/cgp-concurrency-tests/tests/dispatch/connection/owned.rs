use core::cell::Cell;
use core::convert::Infallible;
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use std::rc::Rc;
use std::thread;

use async_channel::{Receiver, Sender, bounded, unbounded};
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{ConnectionOutcome, StageInput};
use cgp_concurrency_tests::executors;
use futures_lite::future::poll_once;
use futures_util::FutureExt;
use futures_util::stream::{BoxStream, StreamExt, empty, pending, select, unfold};

use crate::executor::App;

type Records = BoxStream<'static, u8>;
type Consumer = Box<dyn FnOnce(StageInput<u8>) -> Records>;
type Connect<'a, Owner> = dyn Fn(Records, Consumer) -> Owner + 'a;

async fn assert_exit(
    mut owner: Pin<&mut impl Connection<Error = Infallible>>,
    expected: ConnectionOutcome,
) {
    assert_eq!(owner.as_mut().wait().await, Some(expected));
    assert_eq!(owner.as_mut().wait().await, None);
    assert!(owner.next().await.is_none());
}

async fn idle_reader<Owner: Connection<Item = u8, Error = Infallible>>(
    connect: &Connect<'_, Owner>,
    worker: bool,
) {
    let caller = thread::current().id();
    let (feed, source) = bounded(4);
    let (reads, produced) = unbounded();
    let (release, start) = bounded(1);
    let (takes, consumed) = unbounded();
    let (entered, cleaning) = bounded(1);
    let (finish, cleanup) = bounded(1);
    let source = source.inspect(move |&id| {
        assert_eq!(thread::current().id() != caller, worker);
        reads.try_send(id).unwrap();
    });
    let owner = connect(
        source.boxed(),
        Box::new(move |input| {
            let stage = async move {
                start.recv().await.unwrap();
                input.inspect(move |&id| {
                    assert_eq!(thread::current().id() != caller, worker);
                    takes.try_send(id).unwrap();
                })
            };
            let exit = async move {
                entered.try_send(()).unwrap();
                cleanup.recv().await.unwrap();
                empty()
            };
            stage.flatten_stream().chain(exit.flatten_stream()).boxed()
        }),
    );
    let mut owner = pin!(owner);
    for id in b'A'..=b'D' {
        feed.try_send(id).unwrap();
    }
    feed.close();

    // No owner polls. Reading B proves A entered the only queue slot.
    assert_eq!(produced.recv().await, Ok(b'A'));
    assert_eq!(produced.recv().await, Ok(b'B'));
    assert_eq!(feed.len(), 2);
    release.try_send(()).unwrap();
    assert_eq!(consumed.recv().await, Ok(b'A'));
    assert_eq!(produced.recv().await, Ok(b'C'));
    assert_eq!(feed.len(), 1);
    assert!(consumed.is_empty());
    assert_eq!(owner.next().await, Some(b'A'));
    assert_eq!(owner.next().await, Some(b'B'));
    assert_eq!(owner.next().await, Some(b'C'));
    for id in b'B'..=b'D' {
        assert_eq!(consumed.recv().await, Ok(id));
    }
    assert_eq!(produced.recv().await, Ok(b'D'));
    // Waiting cannot release the unread D or skip the consumer's cleanup.
    for _ in 0..2 {
        assert!(poll_once(owner.as_mut().wait()).await.is_none());
    }
    assert!(cleaning.is_empty());
    assert_eq!(owner.next().await, Some(b'D'));
    cleaning.recv().await.unwrap();
    assert!(poll_once(owner.as_mut().wait()).await.is_none());
    finish.try_send(()).unwrap();
    assert_exit(owner.as_mut(), ConnectionOutcome::Drained).await;
    assert!(produced.is_closed() && consumed.is_closed() && finish.is_closed());
}

async fn interrupted_read<Owner: Connection<Item = u8, Error = Infallible>>(
    connect: &Connect<'_, Owner>,
) {
    let (feed, source) = bounded(3);
    let (reads, produced) = unbounded();
    let (resume, gate) = bounded(1);
    let source = source.inspect(move |&id| reads.try_send(id).unwrap());
    let owner = connect(
        source.boxed(),
        Box::new(move |input| {
            async move {
                gate.recv().await.unwrap();
                input
            }
            .flatten_stream()
            .boxed()
        }),
    );
    let mut owner = pin!(owner);
    for id in 1..=3 {
        feed.try_send(id).unwrap();
    }
    assert_eq!(produced.recv().await, Ok(1));
    assert_eq!(produced.recv().await, Ok(2));
    assert!(poll_once(owner.next()).await.is_none());
    assert_eq!(feed.len(), 1);
    resume.try_send(()).unwrap();
    for id in 1..=3 {
        assert_eq!(owner.next().await, Some(id));
    }
    assert!(poll_once(owner.next()).await.is_none());
    feed.try_send(4).unwrap();
    feed.close();
    assert_eq!(owner.next().await, Some(4));
    assert_eq!(owner.next().await, None);
    assert!(produced.is_closed());
    assert_exit(owner.as_mut(), ConnectionOutcome::Drained).await;
}

struct Feed {
    log: Sender<u8>,
    resume: Sender<()>,
    queued: Receiver<()>,
}

fn live_feed<Owner>(connect: &Connect<'_, Owner>, first: u8) -> (Feed, Owner) {
    let (log, source) = bounded(1);
    let (resume, permits) = bounded(1);
    let (signal, queued) = bounded(1);
    // Polling for a third record proves the second send completed.
    let producer = stream::once(first).chain(source.clone().take(1)).chain(
        async move {
            signal.try_send(()).unwrap();
            source
        }
        .flatten_stream(),
    );
    resume.try_send(()).unwrap();
    let owner = connect(
        producer.boxed(),
        Box::new(move |input| {
            unfold(
                (Box::pin(input), permits),
                |(mut input, permits)| async move {
                    let _ = permits.recv().await;
                    Some((input.next().await?, (input, permits)))
                },
            )
            .boxed()
        }),
    );
    (
        Feed {
            log,
            resume,
            queued,
        },
        owner,
    )
}

async fn two_feeds<Owner: Connection<Item = u8, Error = Infallible>>(connect: &Connect<'_, Owner>) {
    let (a, left) = live_feed(connect, 10);
    let (b, right) = live_feed(connect, 20);
    let mut left = pin!(left);
    let mut right = pin!(right);
    {
        // A marker lets the merged reader observe the left feed's EOF.
        let observed = left.as_mut().map(Some).chain(stream::once(None));
        let mut merged = select(observed, right.as_mut().map(Some));
        let mut first = [merged.next().await, merged.next().await];
        first.sort();
        assert_eq!(first, [Some(Some(10)), Some(Some(20))]);
        a.log.try_send(11).unwrap();
        b.log.try_send(21).unwrap();
        a.queued.recv().await.unwrap();
        b.queued.recv().await.unwrap();
        a.log.close();
        a.resume.close();
        assert_eq!(merged.next().await, Some(Some(11)));
        assert_eq!(merged.next().await, Some(None));
        b.resume.close();
        assert_eq!(merged.next().await, Some(Some(21)));
        let mut next = pin!(merged.next());
        assert!(poll_once(next.as_mut()).await.is_none());
        b.log.try_send(22).unwrap();
        assert_eq!(next.await, Some(Some(22)));
        b.log.close();
        assert_eq!(merged.next().await, None);
    }
    assert_exit(left.as_mut(), ConnectionOutcome::Drained).await;
    assert_exit(right.as_mut(), ConnectionOutcome::Drained).await;
}

async fn closed_stages<Owner: Connection<Item = u8, Error = Infallible>>(
    connect: &Connect<'_, Owner>,
) {
    let owner = connect(empty().boxed(), Box::new(|input| input.boxed()));
    let mut owner = pin!(owner);
    assert_exit(owner.as_mut(), ConnectionOutcome::Drained).await;

    // The producer has exited. Only the publisher's own wake can resume
    // delivery when its fold yields between receipts.
    let owner = connect(
        stream::once(0).boxed(),
        Box::new(|input| input.chain(stream::iter(1..=u8::MAX)).boxed()),
    );
    let mut owner = pin!(owner);
    for id in 0..=u8::MAX {
        assert_eq!(owner.next().await, Some(id));
    }
    assert_exit(owner.as_mut(), ConnectionOutcome::Drained).await;

    // The consumer can finish while the producer is waiting on an open feed.
    let (feed, source) = bounded(1);
    let owner = connect(source.boxed(), Box::new(|input| input.take(1).boxed()));
    let mut owner = pin!(owner);
    feed.try_send(1).unwrap();
    assert_eq!(owner.next().await, Some(1));
    assert_exit(owner.as_mut(), ConnectionOutcome::ConsumerEndedEarly).await;
    assert!(feed.is_closed());
}

async fn task_failure<Owner: Connection<Item = u8, Error = Infallible>>(
    connect: &Connect<'_, Owner>,
) {
    // A task panic must wake the owner and stop a peer blocked outside the queue.
    let broken = stream::once(1).map(|_| panic!("stage panic")).boxed();
    let owner = connect(broken, Box::new(|input| pending().chain(input).boxed()));
    let mut owner = pin!(owner);
    assert_eq!(owner.next().await, None);
    let failure =
        || ConnectionOutcome::TaskFailed(TaskFailure::Panicked(Some("stage panic".into())));
    assert_exit(owner.as_mut(), failure()).await;

    // Let the consumer yield an output before the producer panics. Waiting
    // for the failure must not leave a record readable after shutdown.
    let (yielded, ready) = bounded(1);
    let broken = stream::once(1).chain(
        async move {
            ready.recv().await.unwrap();
            panic!("stage panic")
        }
        .into_stream(),
    );
    let owner = connect(
        broken.boxed(),
        Box::new(move |input| {
            input
                .inspect(move |_| yielded.try_send(()).unwrap())
                .boxed()
        }),
    );
    let mut owner = pin!(owner);
    assert_exit(owner.as_mut(), failure()).await;

    // Closing the receiver can let the producer exit before the failed task
    // is joined. It must not turn the panic into a downstream closure.
    let (feed, source) = bounded(1);
    let owner = connect(
        source.boxed(),
        Box::new(|input| input.map(|_| panic!("stage panic")).boxed()),
    );
    let mut owner = pin!(owner);
    feed.try_send(1).unwrap();
    assert_exit(owner.as_mut(), failure()).await;
    assert!(feed.is_closed());
}

async fn drop_owner<Owner: Connection<Item = u8, Error = Infallible>>(
    connect: &Connect<'_, Owner>,
) {
    let (feed, source) = bounded::<u8>(4);
    let (release, gate) = bounded::<()>(1);
    let (ready, reached) = unbounded();
    let producer = ready.clone();
    let source = source.inspect(move |&id| producer.try_send(id).unwrap());
    let owner = connect(
        source.boxed(),
        Box::new(move |input| {
            async move {
                ready.try_send(0).unwrap();
                let _ = gate.recv().await;
                input
            }
            .flatten_stream()
            .boxed()
        }),
    );
    for id in 1..=4 {
        feed.try_send(id).unwrap();
    }
    // Two queued, one pending and one signal from the gated consumer.
    for _ in 0..4 {
        reached.recv().await.unwrap();
    }
    assert_eq!(feed.len(), 1);
    assert!(!feed.is_closed() && !release.is_closed());
    drop(owner);
    // Both external gates stay live. Only task cleanup drops the receivers.
    feed.closed().await;
    release.closed().await;
    assert!(reached.recv().await.is_err());
    assert_eq!(feed.len(), 1);
}

// An owned consumer can cancel its connection while its own poll is running.
// The inline owner is already exclusively borrowed for the duration of a poll.
macro_rules! cancel_in_filter {
    ($app:expr, $action:ty) => {{
        let (sent, queued) = bounded(1);
        let (cancel, action) = bounded::<$action>(1);
        let (return_owner, cancelled) = bounded(1);
        let (archive, records) = bounded(2);
        let mut owner = Box::pin(
            stream::connect_with(NonZeroUsize::new(2).unwrap(), |mut output| async move {
                output.send(b'A').await.unwrap();
                output.send(b'B').await.unwrap();
                sent.try_send(()).unwrap();
            })
            .start($app, |input| {
                input
                    .inspect(move |&id| archive.try_send(id).unwrap())
                    .filter_map(move |id| {
                        let action = action.clone();
                        async move {
                            if id == b'A' {
                                action.recv().await.unwrap()();
                            }
                            // Skipping A requests B before the executor can abort the task.
                            None::<Result<(), Infallible>>
                        }
                    })
            }),
        );
        queued.recv().await.unwrap();
        cancel
            .try_send(Box::new(move || {
                owner.as_mut().request_cancel();
                return_owner.try_send(owner).unwrap();
            }))
            .unwrap();
        let mut owner = cancelled.recv().await.unwrap();
        assert_eq!(
            owner.as_mut().wait().await,
            Some(ConnectionOutcome::Cancelled)
        );
        assert_eq!(records.try_recv(), Ok(b'A'));
        assert!(records.is_empty());
        assert_eq!(owner.as_mut().wait().await, None);
    }};
}

async fn local(runtime: impl CanSpawnLocalTask) {
    let app = App::new(Rc::new(runtime));
    cancel_in_filter!(&app, Box<dyn FnOnce()>);
    let shared = Rc::new(Cell::new(0));
    let stage = Rc::clone(&shared);
    let feed = stream::connect(NonZeroUsize::MIN, stream::once(stage));
    let owner = super::start(&app, feed, |input| {
        input.map(|value| {
            value.set(1);
            value
        })
    });
    let mut owner = pin!(owner);
    assert!(Rc::ptr_eq(&owner.next().await.unwrap(), &shared));
    assert_eq!(shared.get(), 1);
    assert_exit(owner.as_mut(), ConnectionOutcome::Drained).await;
    scenarios(
        |capacity, source, consume| stream::connect(capacity, source).start(&app, consume),
        false,
    )
    .await;
}

async fn worker(runtime: impl CanSpawnTask) {
    let app = App::new(std::sync::Arc::new(runtime));
    cancel_in_filter!(&app, Box<dyn FnOnce() + Send>);
    // Only the streams and items cross threads. The factory can borrow a
    // non-Sync counter and the source can move a non-Sync value.
    let builds = Cell::new(0);
    let feed = stream::connect(NonZeroUsize::MIN, stream::once(Cell::new(7)));
    let owner = super::start(&app, feed, |input| {
        builds.set(builds.get() + 1);
        input.map(Cell::into_inner)
    });
    fn transferable<T: Send + 'static>(_: &T) {}
    transferable(&owner);
    assert_eq!(builds.get(), 1);
    let mut owner = pin!(owner);
    assert_eq!(owner.next().await, Some(7));
    assert_exit(owner.as_mut(), ConnectionOutcome::Drained).await;

    scenarios(
        |capacity, source, consume| stream::connect(capacity, source).start(&app, consume),
        true,
    )
    .await;
}

async fn scenarios<Owner: Connection<Item = u8, Error = Infallible>>(
    start: impl Fn(NonZeroUsize, Records, Consumer) -> Owner,
    worker: bool,
) {
    let connect = &|source, consume| start(NonZeroUsize::MIN, source, consume);
    idle_reader(connect, worker).await;
    interrupted_read(connect).await;
    two_feeds(connect).await;
    closed_stages(connect).await;
    task_failure(connect).await;
    let two = NonZeroUsize::new(2).unwrap();
    drop_owner(&|source, consume| start(two, source, consume)).await;
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_local() {
    executors::tokio_local(async |runtime| local(runtime).await);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_worker() {
    executors::tokio_worker(async |runtime| worker(runtime).await);
}

#[cfg(feature = "smol")]
#[test]
fn smol_local() {
    executors::smol_local(async |runtime| local(runtime).await);
}

#[cfg(feature = "smol")]
#[test]
fn smol_worker() {
    executors::smol_worker(async |runtime| worker(runtime).await);
}
