//! Exercise the same checked graph inline and through the real task providers.
use core::num::NonZeroUsize;
use core::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::{self, ThreadId};

use async_channel::{Receiver, Sender, bounded, unbounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_graph::Dag;
use futures_lite::future::{or, poll_once, zip};
use futures_util::{Stream, StreamExt};

struct Activity {
    active: AtomicUsize,
    peak: AtomicUsize,
    join: Sender<ThreadId>,
}

struct Running(Arc<Activity>);

impl Activity {
    fn enter(self: &Arc<Self>) -> Running {
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        Running(self.clone())
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Start {
    job: u8,
    thread: ThreadId,
    release: Sender<Result<(), String>>,
}

#[derive(Clone)]
struct Input {
    revision: u8,
    events: Sender<Start>,
    activity: Arc<Activity>,
}

struct Probe {
    starts: Receiver<Start>,
    joined: Receiver<ThreadId>,
    activity: Arc<Activity>,
}

fn request(revision: u8) -> (Input, Probe) {
    let (events, starts) = unbounded();
    let (join, joined) = bounded(1);
    let activity = Arc::new(Activity {
        active: AtomicUsize::new(0),
        peak: AtomicUsize::new(0),
        join,
    });
    (
        Input {
            revision,
            events,
            activity: activity.clone(),
        },
        Probe {
            starts,
            joined,
            activity,
        },
    )
}

struct Part<const N: u8>(u8, Arc<Activity>);
struct Root<const N: u8>;

#[cgp_impl(Root<N>)]
impl<const N: u8> Handler<(), Input>
where
    Self: HasErrorType<Error = String>,
{
    type Output = Part<N>;

    async fn handle(&self, _: PhantomData<()>, input: Input) -> Result<Self::Output, String> {
        let Input {
            revision,
            events,
            activity,
        } = input;
        let _running = activity.enter();
        let (release, gate) = bounded(1);
        events
            .try_send(Start {
                job: N,
                thread: thread::current().id(),
                release,
            })
            .unwrap();
        drop(events);
        gate.recv().await.unwrap()?;
        Ok(Part(revision, activity))
    }
}

type Pair = Product![Part<1>, Part<0>];

#[cgp_impl(new Merge)]
impl Handler<(), Pair>
where
    Self: HasErrorType<Error = String>,
{
    type Output = u8;
    async fn handle(&self, _: PhantomData<()>, input: Pair) -> Result<u8, String> {
        let product![a, b] = input;
        assert!(Arc::ptr_eq(&a.1, &b.1));
        let _running = a.1.enter();
        a.1.join.try_send(thread::current().id()).unwrap();
        Ok(a.0)
    }
}

type Checks<P = ()> = Dag<Product![Root<0>, Root<1>, Merge, Root<2>], P>;

#[cfg(any(feature = "tokio", feature = "smol"))]
mod worker {
    use super::*;
    use crate::executor::App;
    type Worker<R> = App<Arc<R>>;

    impl_send_handler!([R: Send + Sync, const N: u8] (Worker<R>, (), Input) for Root<N>);
    impl_send_handler!([R: Send + Sync] (Worker<R>, (), Pair) for Merge);

    // Keep the request coordinator on the caller. Only jobs cross threads.
    #[derive(HasField)]
    pub(super) struct Requests<'a, R> {
        pub(super) map_limit: NonZeroUsize,
        pub(super) jobs: &'a Worker<R>,
    }

    impl<R> HasErrorType for Requests<'_, R> {
        type Error = String;
    }

    delegate_components! {
        <'a, R> Requests<'a, R> { AsyncExecutorComponent: InlineExecution }
    }

    pub(super) struct Invoke<P>(PhantomData<P>);

    #[cgp_impl(Invoke<P>)]
    impl<'a, R, P> Handler<(), Input> for Requests<'a, R>
    where
        Checks<P>: Handler<Worker<R>, (), Input, Output = Part<2>>,
    {
        type Output = Part<2>;

        async fn handle(&self, tag: PhantomData<()>, input: Input) -> Result<Part<2>, String> {
            Checks::<P>::handle(self.jobs, tag, input).await
        }
    }
}

impl Start {
    fn finish(self, result: Result<(), &str>) {
        self.release.try_send(result.map_err(String::from)).unwrap();
    }
}

fn assert_placement(actual: ThreadId, worker: bool) {
    assert_eq!(actual != thread::current().id(), worker);
}

impl Probe {
    async fn start(&self, worker: bool) -> Start {
        let start = self.starts.recv().await.unwrap();
        assert_placement(start.thread, worker);
        start
    }

    fn assert_drained(&self, peak: usize) {
        assert_eq!(self.activity.active.load(Ordering::SeqCst), 0);
        assert_eq!(self.activity.peak.load(Ordering::SeqCst), peak);
        assert!(self.joined.is_empty());
        assert!(self.starts.is_empty());
        // All request clones, running guards and owned outputs have gone.
        assert_eq!(Arc::strong_count(&self.activity), 1);
    }
}

async fn during<T>(read: impl Future, event: impl Future<Output = T>) -> T {
    or(
        async {
            read.await;
            panic!("request settled while a job was gated");
        },
        event,
    )
    .await
}

async fn capacity(
    read: impl Future<Output = Result<Part<2>, String>>,
    probe: Probe,
    limit: usize,
    reverse: bool,
    worker: bool,
) {
    let mut read = pin!(read);
    let mut first = during(read.as_mut(), probe.start(worker)).await;
    let held = if limit == 2 {
        let mut second = during(read.as_mut(), probe.start(worker)).await;
        if (first.job > second.job) != reverse {
            core::mem::swap(&mut first, &mut second);
        }
        Some(second)
    } else {
        None
    };
    assert_eq!(probe.activity.active.load(Ordering::SeqCst), limit);
    first.finish(Ok(()));
    let mut next = during(read.as_mut(), probe.start(worker)).await;
    assert_eq!(probe.activity.active.load(Ordering::SeqCst), limit);
    if let Some(other) = held {
        assert!(!other.release.is_closed());
        other.finish(Ok(()));
    } else {
        next.finish(Ok(()));
        next = during(read.as_mut(), probe.start(worker)).await;
    }
    next.finish(Ok(()));
    assert_eq!(read.await.unwrap().0, 7);
    assert_placement(probe.joined.try_recv().unwrap(), worker);
    probe.assert_drained(limit);
}

enum CancelAt {
    BeforeFailure,
    DuringDrain,
    Never,
}

async fn first_cause(
    read: impl Future<Output = Result<Part<2>, String>>,
    probe: Probe,
    token: &CancellationToken,
    cancel: CancelAt,
    worker: bool,
) {
    let mut read = pin!(read);
    let a = during(read.as_mut(), probe.start(worker)).await;
    let b = during(read.as_mut(), probe.start(worker)).await;
    // Fail the later declaration first, regardless of worker start order.
    let (first, held) = if a.job > b.job { (a, b) } else { (b, a) };
    if matches!(cancel, CancelAt::BeforeFailure) {
        token.request_cancel();
    }
    first.finish(Err("first"));
    // Each root drops its sender on entry. The unscheduled root keeps
    // the last one until the coordinator observes the stop condition.
    assert!(during(read.as_mut(), probe.starts.recv()).await.is_err());
    if matches!(cancel, CancelAt::DuringDrain) {
        token.request_cancel();
    }
    assert!(poll_once(read.as_mut()).await.is_none());
    held.finish(Err("late"));
    assert_eq!(
        read.await.err().unwrap(),
        match cancel {
            CancelAt::BeforeFailure => "cancelled",
            CancelAt::DuringDrain | CancelAt::Never => "first",
        }
    );
    probe.assert_drained(2);
}

type Outcome = Result<Part<2>, String>;

impl Probe {
    async fn fill(
        &self,
        results: &mut (impl Stream<Item = Outcome> + Unpin),
        limit: usize,
        worker: bool,
    ) -> Vec<Start> {
        let mut jobs = Vec::new();
        for _ in 0..limit {
            jobs.push(during(results.next(), self.start(worker)).await);
        }
        jobs
    }

    async fn complete(
        &self,
        results: &mut (impl Stream<Item = Outcome> + Unpin),
        jobs: Vec<Start>,
        revision: u8,
        worker: bool,
    ) {
        let limit = jobs.len();
        for job in jobs {
            job.finish(Ok(()));
        }
        for _ in limit..3 {
            during(results.next(), self.start(worker))
                .await
                .finish(Ok(()));
        }
        assert_eq!(results.next().await.unwrap().unwrap().0, revision);
        assert_placement(self.joined.try_recv().unwrap(), worker);
        self.assert_drained(limit);
    }
}

fn enqueue(feed: &Sender<Input>, revision: u8) -> Probe {
    let (input, probe) = request(revision);
    feed.try_send(input).unwrap();
    probe
}

async fn isolation(
    results: impl Stream<Item = Outcome>,
    feed: Sender<Input>,
    limit: usize,
    worker: bool,
) {
    let mut results = pin!(results);
    let [a, b, c] = [1, 2, 3].map(|id| enqueue(&feed, id));
    let mut blocked = a.fill(&mut results, limit, worker).await;
    let ready = b.fill(&mut results, limit, worker).await;
    assert_eq!(feed.len(), 1);
    feed.close();
    b.complete(&mut results, ready, 2, worker).await;

    let admitted = c.fill(&mut results, limit, worker).await;
    blocked.pop().unwrap().finish(Err("A"));
    if let Some(held) = blocked.pop() {
        assert!(during(results.next(), a.starts.recv()).await.is_err());
        held.finish(Ok(()));
    }
    assert_eq!(results.next().await.unwrap().err().unwrap(), "A");
    a.assert_drained(limit);
    c.complete(&mut results, admitted, 3, worker).await;
    assert!(results.next().await.is_none());
}

async fn ready_join(read: impl Future<Output = Outcome>, probe: Probe, worker: bool) {
    let mut read = pin!(read);
    let mut roots = [
        during(read.as_mut(), probe.start(worker)).await,
        during(read.as_mut(), probe.start(worker)).await,
        during(read.as_mut(), probe.start(worker)).await,
    ];
    roots.sort_by_key(|start| start.job);
    let [a, b, unrelated] = roots;
    a.release.try_send(Ok(())).unwrap();
    during(read.as_mut(), a.release.closed()).await;
    assert!(probe.joined.is_empty());
    b.finish(Ok(()));
    let joined = during(read.as_mut(), probe.joined.recv()).await.unwrap();
    assert_placement(joined, worker);
    unrelated.finish(Ok(()));
    assert_eq!(read.await.unwrap().0, 7);
    probe.assert_drained(3);
}

macro_rules! mapped {
    (false, $app:ident, $source:ident, $results:ident) => {
        let $results = Map::<Checks<_>>::stream(&*$app, PhantomData::<()>, $source);
    };
    (true, $app:ident, $source:ident, $results:ident) => {
        let caller = worker::Requests {
            map_limit: $app.map_limit,
            jobs: &*$app,
        };
        let $results = Map::<worker::Invoke<_>>::stream(&caller, PhantomData::<()>, $source);
    };
}

macro_rules! cases {
    ($_spawned:literal, $worker:tt) => {
        #[test]
        fn the_join_starts_on_its_last_input_while_an_unrelated_root_is_pending() {
            run(1, async |app| {
                app.max_parallelism = NonZeroUsize::new(3).unwrap();
                let (input, probe) = request(7);
                ready_join(
                    Checks::handle(app, PhantomData::<()>, input),
                    probe,
                    $worker,
                )
                .await;
            });
        }

        #[test]
        fn outer_cutoff_accounts_for_a_racing_pull_and_preserves_the_next_revision() {
            for pull_wins in [false, true] {
                run(2, async |app| {
                    let (feed, source) = bounded(2);
                    let first = enqueue(&feed, 1);
                    let _next = enqueue(&feed, 2);
                    if !pull_wins {
                        app.cancel.request_cancel();
                    }
                    let mut source = pin!(source);
                    {
                        let intake = source
                            .as_mut()
                            .inspect(|_| {
                                app.cancel.request_cancel();
                            })
                            .take_until(app.cancel.cancelled());
                        mapped!($worker, app, intake, results);
                        let mut results = pin!(results);
                        if pull_wins {
                            assert_eq!(results.next().await.unwrap().err().unwrap(), "cancelled");
                        }
                        assert!(results.next().await.is_none());
                    }
                    assert!(first.starts.is_empty());
                    assert_eq!(
                        source.try_recv().unwrap().revision,
                        if pull_wins { 2 } else { 1 }
                    );
                });
            }
        }

        #[test]
        fn stopping_outer_intake_drains_both_accepted_requests() {
            run(2, async |app| {
                let (feed, source) = bounded(3);
                let [a, b, _c] = [1, 2, 3].map(|id| enqueue(&feed, id));
                let mut source = pin!(source);
                {
                    let intake = source.as_mut().take_until(app.cancel.cancelled());
                    mapped!($worker, app, intake, results);
                    let mut results = pin!(results);
                    let first = during(results.next(), a.start($worker)).await;
                    let second = during(results.next(), b.start($worker)).await;
                    app.cancel.request_cancel();
                    for job in [first, second] {
                        assert!(poll_once(results.next()).await.is_none());
                        job.finish(Ok(()));
                        assert_eq!(results.next().await.unwrap().err().unwrap(), "cancelled");
                    }
                    assert!(results.next().await.is_none());
                }
                assert_eq!(source.try_recv().unwrap().revision, 3);
                a.assert_drained(1);
                b.assert_drained(1);
            });
        }

        #[test]
        fn map_limits_requests_and_each_graph_limits_its_own_jobs() {
            run(2, async |app| {
                for limit in [1, 2] {
                    app.max_parallelism = NonZeroUsize::new(limit).unwrap();
                    let (feed, source) = bounded(3);
                    mapped!($worker, app, source, results);
                    isolation(results, feed, limit, $worker).await;
                }
            });
        }

        #[test]
        fn dropping_reads_keeps_both_jobs_but_dropping_the_stage_releases_them() {
            run(1, async |app| {
                app.max_parallelism = NonZeroUsize::new(2).unwrap();
                for draining in [false, true] {
                    let (input, probe) = request(7);
                    let (first, second) = {
                        let mut results =
                            pin!(Checks::stream(app, PhantomData::<()>, stream::once(input)));
                        let first = during(results.next(), probe.start($worker)).await;
                        let second = during(results.next(), probe.start($worker)).await;
                        assert!(!first.release.is_closed());
                        if draining {
                            first.release.try_send(Err("failed".into())).unwrap();
                            assert!(during(results.next(), probe.starts.recv()).await.is_err());
                        }
                        (first, second)
                    };
                    zip(first.release.closed(), second.release.closed()).await;
                    assert!(probe.starts.recv().await.is_err());
                    assert!(!app.cancel.is_cancelled());
                }
            });
        }

        #[test]
        fn a_free_slot_reaches_a_ready_root_past_a_waiting_join() {
            run(1, async |app| {
                for (limit, reverse) in [(1, false), (2, false), (2, true)] {
                    app.max_parallelism = NonZeroUsize::new(limit).unwrap();
                    let (input, probe) = request(7);
                    capacity(
                        Checks::handle(app, PhantomData::<()>, input),
                        probe,
                        limit,
                        reverse,
                        $worker,
                    )
                    .await;
                }
            });
        }

        #[test]
        fn first_error_or_cancellation_survives_drain_and_blocks_queued_jobs() {
            for cancel in [
                CancelAt::BeforeFailure,
                CancelAt::DuringDrain,
                CancelAt::Never,
            ] {
                run(1, async |app| {
                    app.max_parallelism = NonZeroUsize::new(2).unwrap();
                    let (input, probe) = request(7);
                    first_cause(
                        Checks::handle(app, PhantomData::<()>, input),
                        probe,
                        &app.cancel,
                        cancel,
                        $worker,
                    )
                    .await;
                });
            }
        }

        #[test]
        fn the_selected_value_waits_for_an_unconsumed_effect() {
            run(1, async |app| {
                type Two = Dag<Product![Root<0>, Root<1>]>;
                app.max_parallelism = NonZeroUsize::new(2).unwrap();
                let (input, probe) = request(7);
                let mut read = pin!(Two::handle(app, PhantomData::<()>, input));
                let a = during(read.as_mut(), probe.start($worker)).await;
                let b = during(read.as_mut(), probe.start($worker)).await;
                let (effect, selected) = if a.job == 0 { (a, b) } else { (b, a) };
                selected.release.try_send(Ok(())).unwrap();
                during(read.as_mut(), selected.release.closed()).await;
                assert!(poll_once(read.as_mut()).await.is_none());
                effect.finish(Err("audit"));
                assert_eq!(read.await.err().unwrap(), "audit");
                probe.assert_drained(2);
            });
        }
    };
}

crate::bindings::all_executors!(cases);
