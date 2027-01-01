//! Exercise the DAG through real local and worker executors with a gated job.
use core::pin::{Pin, pin};

use cgp_concurrency::stream::{Drain, Forwarded};
use cgp_graph::{DagHandlers, Graph};
use cgp_handler::Computer;
use futures_lite::future::{or, poll_once};
use futures_util::StreamExt;

use super::*;

type Single = DagHandlers<Graph![Product![Check], Product![]]>;
type Buffered = PipeHandlers<Product![Single, Map<ReturnInput>]>;
type Joined = DagHandlers<
    Graph![
        Product![Stamp, Check, Compare],
        Product![(Check, Compare), (Stamp, Compare)]
    ],
>;

const JOINED_JOBS: usize = 3;

pub(super) struct Stamped(CheckInput, ThreadId);

#[cgp_impl(new Stamp)]
impl<R> Handler<(), CheckInput> for App<R> {
    type Output = Stamped;

    async fn handle(&self, _: PhantomData<()>, input: CheckInput) -> Result<Stamped, String> {
        Ok(Stamped(input, thread::current().id()))
    }
}

#[cgp_impl(new Compare)]
impl<R> Handler<(), Product![char, Stamped]> for App<R> {
    type Output = char;

    async fn handle(
        &self,
        _: PhantomData<()>,
        input: Product![char, Stamped],
    ) -> Result<char, String> {
        let product![checked, Stamped((name, events), stamp)] = input;
        assert_eq!(checked, name);
        events
            .try_send(Event::Compared {
                stamp,
                compare: thread::current().id(),
            })
            .unwrap();
        Ok(checked)
    }
}

impl_send_handler!([R: Send + Sync] (Worker<R>, (), CheckInput) for Stamp);
impl_send_handler!([R: Send + Sync] (Worker<R>, (), Product![char, Stamped]) for Compare);

impl<R> CanRaiseError<Cancelled> for App<R> {
    fn raise_error(_: Cancelled) -> String {
        "cancelled".into()
    }
}

// Drive the read through any preceding jobs before dropping it at Check.
async fn until_check(read: impl Future, events: &Receiver<Event>, worker: bool) -> (char, Release) {
    or(
        async {
            read.await;
            panic!("Check must wait for its gate")
        },
        start(events, worker),
    )
    .await
}

async fn check<R: 'static, Stage>(app: &App<R>, worker: bool, bindings: usize)
where
    Stage: Handler<App<R>, (), CheckInput, Output = char>,
    for<'a> Stage: Computer<
            &'a App<R>,
            (),
            (),
            Output: AttachStream<
                Receiver<CheckInput>,
                Drain<String>,
                Forwarded,
                Item = Result<char, String>,
            >,
        >,
{
    let (notify, events) = unbounded();
    let settle = async |name, result| {
        let (started, release) = start(&events, worker).await;
        assert_eq!(started, name);
        release.try_send(result).unwrap();
        finish(&events, name).await;
    };

    // Check already reports its thread through start(). Require both other
    // jobs to run on the selected executor before delivering a joined value.
    let verify = |actual: Result<char, String>, expected: Result<char, String>| {
        assert_eq!(actual, expected);
        if bindings == JOINED_JOBS && expected.is_ok() {
            let Ok(Event::Compared { stamp, compare }) = events.try_recv() else {
                panic!("delivered a value before the join");
            };
            let caller = thread::current().id();
            assert_eq!(stamp != caller, worker, "Stamp placement");
            assert_eq!(compare != caller, worker, "Compare placement");
        }
        assert!(events.is_empty());
    };

    let (feed, input) = bounded(1);
    let mut results = pin!(Stage::stream(app, PhantomData, input));
    assert_eq!(app.clone_count(), 0);
    for n in 0..80 {
        let name = char::from(b'A' + n % 26);
        feed.try_send((name, notify.clone())).unwrap();
        let decision = if n == 1 {
            Err("rejected".into())
        } else {
            Ok(())
        };
        let (outcome, ()) = zip(results.next(), settle(name, decision.clone())).await;
        verify(outcome.unwrap(), decision.map(|()| name));
    }
    drop(feed);
    assert_eq!(results.next().await, None);
    assert_eq!(app.clone_count(), bindings, "one binding per job per feed");

    let single = Stage::handle(app, PhantomData, ('S', notify.clone()));
    verify(zip(single, settle('S', Ok(()))).await.0, Ok('S'));

    // A dropped read preserves the job. Dropping its owner aborts it.
    let release = {
        let (feed, input) = bounded(1);
        feed.try_send(('A', notify.clone())).unwrap();
        let mut results = pin!(Stage::stream(app, PhantomData, input));
        let (name, release) = until_check(results.next(), &events, worker).await;
        assert_eq!(name, 'A');
        assert!(!release.is_closed());
        release
    };
    release.closed().await;
    assert!(!app.cancel.is_cancelled());

    let (feed, input) = bounded(2);
    feed.try_send(('B', notify.clone())).unwrap();
    feed.try_send(('C', notify)).unwrap();
    let mut results = pin!(Stage::stream(app, PhantomData, input));
    let (name, release) = until_check(results.next(), &events, worker).await;
    assert_eq!(name, 'B');
    app.cancel.request_cancel();
    assert!(poll_once(results.next()).await.is_none());
    release.try_send(Err("late".into())).unwrap();
    // A spawned job can finish while the caller leaves the graph unpolled.
    finish(&events, 'B').await;
    assert_eq!(results.next().await, Some(Err("cancelled".into())));
    assert_eq!(results.next().await, None);
    assert_eq!(feed.len(), 1);
    assert!(events.is_empty());
}

type Input<'a> = Pin<&'a mut dyn stream::Stream<Item = CheckInput>>;

async fn cancel_buffered<'a, R, Prepared, Via>(app: &'a App<R>, worker: bool)
where
    Buffered: Computer<&'a App<R>, (), (), Output = Prepared>,
    Prepared: for<'s> AttachStream<
            Input<'s>,
            Drain<String>,
            Via,
            Item = Result<Result<char, String>, String>,
        >,
{
    let (notify, events) = unbounded();
    let mut source = stream::iter(['A', 'B', 'C'].map(|name| (name, notify.clone())));
    {
        let input: Input<'_> = pin!((&mut source).inspect(|(name, _)| {
            if *name == 'B' {
                app.cancel.request_cancel();
            }
        }));
        let mut results = pin!(Buffered::compute(&app, PhantomData, ()).attach(input));
        let (name, release) = until_check(results.next(), &events, worker).await;
        assert_eq!(name, 'A');
        release.try_send(Ok(())).unwrap();
        finish(&events, 'A').await;

        // Dispatching the queued success to ReturnInput would yield Ok(Ok('A')).
        assert_eq!(results.next().await, Some(Err("cancelled".into())));
        assert_eq!(results.next().await, Some(Err("cancelled".into())));
        assert_eq!(results.next().await, None);
        assert!(events.is_empty());
    }
    assert_eq!(source.next().await.unwrap().0, 'C');
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_local_and_worker_skip_queued_map_calls_on_cancellation() {
    local::on_tokio(async |app| cancel_buffered(app, false).await);
    block_on(cancel_buffered(&Worker::new(parallel::tokio_pool()), true));
}

#[cfg(feature = "smol")]
#[test]
fn smol_local_and_worker_skip_queued_map_calls_on_cancellation() {
    local::on_smol(async |app| cancel_buffered(app, false).await);
    parallel::with_smol(|pool| block_on(cancel_buffered(&Worker::new(pool), true)));
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_local_and_worker_bind_once_and_release_owned_work() {
    local::on_tokio(async |app| check::<_, Single>(app, false, 1).await);
    local::on_tokio(async |app| check::<_, Joined>(app, false, JOINED_JOBS).await);
    let pool = parallel::tokio_pool();
    block_on(check::<_, Single>(&Worker::new(pool.clone()), true, 1));
    block_on(check::<_, Joined>(&Worker::new(pool), true, JOINED_JOBS));
}

#[cfg(feature = "smol")]
#[test]
fn smol_local_and_worker_bind_once_and_release_owned_work() {
    local::on_smol(async |app| check::<_, Single>(app, false, 1).await);
    local::on_smol(async |app| check::<_, Joined>(app, false, JOINED_JOBS).await);
    parallel::with_smol(|pool| {
        block_on(check::<_, Single>(&Worker::new(pool.clone()), true, 1));
        block_on(check::<_, Joined>(&Worker::new(pool), true, JOINED_JOBS));
    });
}
