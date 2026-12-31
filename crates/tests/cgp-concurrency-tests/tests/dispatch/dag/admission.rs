//! Exercise the same checked graph inline and through the real task providers.
use core::num::NonZeroUsize;
use core::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::{self, ThreadId};

use async_channel::{Receiver, Sender, bounded, unbounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_graph::{DagHandlers, Graph};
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

type Jobs = Product![Root<0>, Root<1>, Merge, Root<2>];
type Edges = Product![(Root<1>, Merge), (Root<0>, Merge)];
type Checks = DagHandlers<Graph![Jobs, Edges]>;

#[cfg(any(feature = "tokio", feature = "smol"))]
mod worker {
    use super::*;
    use crate::executor::App;
    type Worker<R> = App<Arc<R>>;

    impl_send_handler!([R: Send + Sync, const N: u8] (Worker<R>, (), Input) for Root<N>);
    impl_send_handler!([R: Send + Sync] (Worker<R>, (), Pair) for Merge);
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

async fn first_cause<T>(
    read: impl Future<Output = Result<T, String>>,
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

#[test]
fn cancelling_an_idle_outer_map_wakes_the_read_and_leaves_the_next_item_unread() {
    use super::{Preserve, ready, try_finish};

    crate::bindings::inline(2, async |app| {
        let (feed, source) = bounded(1);
        let mut source = pin!(source);
        {
            let results = Map::<Preserve>::stream(&*app, PhantomData::<()>, source.as_mut());
            let mut results = pin!(results);
            let mut read = pin!(results.next());
            let wake = try_finish(read.as_mut()).unwrap_err();
            wake.assert_triggered_by(|| app.cancel.request_cancel());
            feed.try_send(7).unwrap();
            assert_eq!(ready(read), None);
        }
        assert_eq!(source.try_recv(), Ok(7));
    });
}

#[test]
fn ordinary_maps_keep_reading_on_a_cancelled_graph_context() {
    // PipeHandlers delegates every key, including CancellationToken.
    type Echo = cgp_handler::PipeHandlers<Product![ReturnInput, ReturnInput]>;
    crate::bindings::inline(2, async |app| {
        app.cancel.request_cancel();
        let tag = PhantomData::<()>;
        let plain = Map::<ReturnInput>::stream(&*app, tag, stream::once(7));
        let piped = Map::<Echo>::stream(&*app, tag, stream::once(8));
        assert_eq!(super::ready(plain.collect::<Vec<_>>()), [Ok(7)]);
        assert_eq!(super::ready(piped.collect::<Vec<_>>()), [Ok(8)]);
    });
}

macro_rules! cases {
    ($_spawned:literal, $worker:tt) => {
        #[test]
        fn a_pipe_preserves_the_first_cause_while_the_upstream_graph_drains() {
            use cgp_handler::PipeHandlers;
            type Echo = DagHandlers<Graph![Product![ReturnInput], Product![]]>;
            type Forward =
                DagHandlers<Graph![Product![ReturnInput, Echo], Product![(ReturnInput, Echo)]]>;
            type Pipeline = PipeHandlers<Product![Checks, Forward, Echo]>;
            for cancel in [CancelAt::BeforeFailure, CancelAt::DuringDrain] {
                run(1, async |app| {
                    app.max_parallelism = NonZeroUsize::new(2).unwrap();
                    let (feed, input) = bounded(2);
                    let probe = enqueue(&feed, 1);
                    let _next = enqueue(&feed, 2);
                    let mut results = pin!(Pipeline::stream(app, PhantomData::<()>, input));
                    first_cause(
                        async { results.next().await.expect("admitted request") },
                        probe,
                        &app.cancel,
                        cancel,
                        $worker,
                    )
                    .await;
                    assert!(results.next().await.is_none());
                    assert_eq!(feed.len(), 1);
                });
            }
        }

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
                        let intake = source.as_mut().inspect(|_| {
                            app.cancel.request_cancel();
                        });
                        let results = Map::<Checks>::stream(&*app, PhantomData::<()>, intake);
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
        fn cancelling_a_mapped_graph_drains_both_accepted_requests() {
            run(2, async |app| {
                let (feed, source) = bounded(3);
                let [a, b, _c] = [1, 2, 3].map(|id| enqueue(&feed, id));
                let mut source = pin!(source);
                {
                    let results = Map::<Checks>::stream(&*app, PhantomData::<()>, source.as_mut());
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
                    let results = Map::<Checks>::stream(&*app, PhantomData::<()>, source);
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
                type Two = DagHandlers<Graph![Product![Root<0>, Root<1>], Product![]]>;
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

mod scores {
    use cgp_graph::cgp_index;
    use cgp_handler::{CanHandle, Computer};

    use super::*;
    use crate::dag::{ready, try_finish};

    struct Score<const N: u8>;

    #[cgp_impl(Score<N>)]
    impl<const N: u8> Handler<(), Input>
    where
        Self: HasErrorType<Error = String>,
    {
        type Output = u8;

        async fn handle(&self, tag: PhantomData<()>, input: Input) -> Result<u8, String> {
            let Part(revision, _) = Root::<N>::handle(self, tag, input).await?;
            Ok(revision + N)
        }
    }

    type Nodes = Product![Score<0>, Score<1>, ReturnInput];
    #[cgp_index]
    type Indexed = Product![Score<0>, Score<1>, ReturnInput];
    type Forward = Product![(Score<0>, ReturnInput), (Score<1>, ReturnInput)];
    type Reverse = Product![(Score<1>, ReturnInput), (Score<0>, ReturnInput)];

    type Scores = Product![u8, u8];

    #[derive(HasField)]
    struct App<G> {
        max_parallelism: NonZeroUsize,
        cancel: CancellationToken,
        graph: PhantomData<G>,
    }

    impl<G> HasErrorType for App<G> {
        type Error = String;
    }

    impl<G> CanRaiseError<Cancelled> for App<G> {
        fn raise_error(_: Cancelled) -> String {
            "cancelled".into()
        }
    }

    delegate_components! {
        <G> App<G> {
            AsyncExecutorComponent: InlineExecution,
            HandlerComponent: DagHandlers<G>,
        }
    }

    fn assert_scores(
        read: impl Future<Output = Result<Scores, String>>,
        probe: Probe,
        first: u8,
        expected: (u8, u8),
    ) {
        let mut read = pin!(read);
        let wake = try_finish(read.as_mut()).unwrap_err();
        let a = probe.starts.try_recv().expect("first score should start");
        let b = probe.starts.try_recv().expect("second score should start");
        let (early, late) = if a.job == first { (a, b) } else { (b, a) };
        wake.assert_triggered_by(|| early.finish(Ok(())));
        let wake = try_finish(read.as_mut()).unwrap_err();
        assert_eq!(probe.activity.active.load(Ordering::SeqCst), 1);
        wake.assert_triggered_by(|| late.finish(Ok(())));
        assert_eq!(ready(read).unwrap(), product![expected.0, expected.1]);
        probe.assert_drained(2);
    }

    fn check<G>(first: u8, expected: (u8, u8))
    where
        App<G>: HasErrorType<Error = String> + CanHandle<(), Input, Output = Scores>,
        for<'a> DagHandlers<G>: Computer<
                &'a App<G>,
                (),
                (),
                Output: AttachStream<
                    Receiver<Input>,
                    stream::Drain<String>,
                    stream::Forwarded,
                    Item = Result<Scores, String>,
                >,
            >,
    {
        let app = App::<G> {
            max_parallelism: NonZeroUsize::new(2).unwrap(),
            cancel: CancellationToken::new(),
            graph: PhantomData,
        };
        let tag = PhantomData::<()>;
        let (input, probe) = request(7);
        assert_scores(app.handle(tag, input), probe, first, expected);

        let (feed, source) = bounded(1);
        let probe = enqueue(&feed, 7);
        let mut results = pin!(DagHandlers::<G>::stream(&app, tag, source));
        assert_scores(
            async { results.next().await.unwrap() },
            probe,
            first,
            expected,
        );
        assert!(try_finish(pin!(results.next())).is_err());
    }

    #[test]
    fn edges_order_equal_types_independently_of_completion_and_lookup() {
        check::<Graph![Nodes, Forward]>(0, (7, 8));
        check::<Graph![Nodes, Reverse]>(0, (8, 7));
        check::<Graph![Nodes, Reverse]>(1, (8, 7));
        check::<Graph![Indexed, Reverse]>(1, (8, 7));
        check::<Graph![Nodes, Reverse; nodes = 3, edges = 2]>(1, (8, 7));
    }

    mod tasks {
        use cgp::component::UseContext;
        use cgp_handler::{ComputerComponent, PipeHandlers};

        use super::*;
        use crate::bindings::InlineApp;
        #[cfg(any(feature = "tokio", feature = "smol"))]
        use crate::executor::App as ExecutorApp;

        #[cfg(any(feature = "tokio", feature = "smol"))]
        impl_send_handler!([R: Send + Sync, const N: u8] (ExecutorApp<Arc<R>>, (), Input) for Score<N>);

        // Only the selected jobs implement SendHandler. Roles carry no executor bounds.
        struct Primary;
        struct Backup;
        struct Collect;

        delegate_components! {
            InlineApp {
                Primary: Score<0>,
                Backup: Score<1>,
                Collect: ReturnInput,
            }
        }

        #[cfg(any(feature = "tokio", feature = "smol"))]
        delegate_components! {
            <R> ExecutorApp<R> {
                Primary: Score<0>,
                Backup: Score<1>,
                Collect: ReturnInput,
            }
        }

        type Roles = Product![Primary, Backup, Collect];
        type Edges = Product![(Primary, Collect), (Backup, Collect)];
        type Echo =
            DagHandlers<Graph![Product![Collect], Product![]; name = Symbol!("echo")], UseContext>;
        type PrimaryFirst = DagHandlers<Graph![Roles, Edges; name = Symbol!("scores")], UseContext>;
        type BackupFirst = DagHandlers<Graph![Nodes, Reverse]>;
        type Pipe = PipeHandlers<Product![Echo, BackupFirst]>;
        type Both = ParallelHandlers<Product![Echo, PrimaryFirst]>;
        type Preview = PipeHandlers<Product![Both, Echo]>;
        type Ratings = ParallelHandlers<Product![Score<0>, Score<1>]>;

        check_components! {
            #[check_providers(Both, Ratings)]
            InlineApp { HandlerComponent: ((), Input) }
            #[check_trait(CheckParallelStreams)]
            #[check_providers(Both, Ratings, Preview)]
            <'a> &'a InlineApp { ComputerComponent: ((), ()) }
        }

        // Map sends the whole group to a worker. Direct streams send only its jobs.
        #[cfg(any(feature = "tokio", feature = "smol"))]
        impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (ExecutorApp<Arc<R>>, (), Input) for Ratings);

        async fn start_scores(read: impl Future, probe: &Probe, worker: bool) -> (Start, Start) {
            let mut read = pin!(read);
            let a = during(read.as_mut(), probe.start(worker)).await;
            let b = during(read.as_mut(), probe.start(worker)).await;
            match (a.job, b.job) {
                (0, 1) => (a, b),
                (1, 0) => (b, a),
                jobs => panic!("expected both score branches, got {jobs:?}"),
            }
        }

        async fn finish_scores<T>(read: impl Future<Output = T>, probe: Probe, worker: bool) -> T {
            let mut read = pin!(read);
            let (first, second) = start_scores(read.as_mut(), &probe, worker).await;
            // Finish in reverse order so a completion-ordered product would fail.
            second.release.try_send(Ok(())).unwrap();
            during(read.as_mut(), second.release.closed()).await;
            first.finish(Ok(()));
            let result = read.await;
            probe.assert_drained(2);
            result
        }

        macro_rules! compositions {
            ($spawned:literal, $worker:literal) => {
                #[test]
                fn a_group_resumes_after_a_dropped_read_and_continues_after_an_error() {
                    run(2, async |app| {
                        let (feed, source) = bounded(2);
                        let [a, b] = [7, 8].map(|id| enqueue(&feed, id));
                        let mut rows = pin!(Ratings::stream(app, PhantomData::<()>, source));
                        assert_eq!(feed.len(), 2);
                        let (left, right) = start_scores(rows.next(), &a, $worker).await;
                        assert_eq!(feed.len(), 1);
                        right.release.try_send(Err("right".into())).unwrap();
                        // Local tasks share the caller's thread but can finish without a read.
                        if $spawned {
                            right.release.closed().await;
                        } else {
                            assert!(!right.release.is_closed());
                        }
                        assert!(poll_once(rows.next()).await.is_none());
                        assert!(right.release.is_closed());
                        left.finish(Err("left"));
                        assert_eq!(rows.next().await, Some(Err("left".into())));
                        a.assert_drained(2);
                        assert_eq!(feed.len(), 1);
                        let result = finish_scores(rows.next(), b, $worker).await;
                        assert_eq!(result, Some(Ok(product![8, 9])));
                        drop(feed);
                        assert!(rows.next().await.is_none());
                    });
                }

                #[test]
                fn dropping_the_group_releases_both_branches_and_leaves_the_next_input() {
                    run(2, async |app| {
                        let (feed, source) = bounded(2);
                        let a = enqueue(&feed, 1);
                        let _b = enqueue(&feed, 2);
                        let mut source = pin!(source);
                        let (first, second) = {
                            let mut rows =
                                pin!(Ratings::stream(app, PhantomData::<()>, source.as_mut()));
                            start_scores(rows.next(), &a, $worker).await
                        };
                        zip(first.release.closed(), second.release.closed()).await;
                        assert_eq!(source.try_recv().unwrap().revision, 2);
                    });
                }

                #[test]
                fn two_map_slots_can_run_four_checks_and_deliver_the_second_group_first() {
                    run(2, async |app| {
                        let (feed, source) = bounded(3);
                        let [a, b, c] = [1, 2, 3].map(|id| enqueue(&feed, id));
                        let mut rows = pin!(Map::<Ratings>::stream(app, PhantomData::<()>, source));
                        let (first, second) = start_scores(rows.next(), &a, $worker).await;
                        let result = finish_scores(rows.next(), b, $worker).await;
                        assert_eq!(result, Some(Ok(product![2, 3])));
                        assert_eq!(feed.len(), 1);
                        drop(feed);
                        let result = finish_scores(rows.next(), c, $worker).await;
                        assert_eq!(result, Some(Ok(product![3, 4])));
                        first.finish(Ok(()));
                        second.finish(Ok(()));
                        assert_eq!(rows.next().await, Some(Ok(product![1, 2])));
                        a.assert_drained(2);
                        assert!(rows.next().await.is_none());
                    });
                }

                #[test]
                fn parallel_branches_receive_the_same_request() {
                    run(1, async |app| {
                        app.max_parallelism = NonZeroUsize::new(2).unwrap();
                        let (input, probe) = request(7);
                        let read = async {
                            let product![echo, scores] =
                                Both::handle(app, PhantomData::<()>, input).await.unwrap();
                            (echo.revision, scores)
                        };
                        assert_eq!(
                            finish_scores(read, probe, $worker).await,
                            (7, product![7, 8])
                        );

                        // The following graph receives the entire result of the group.
                        let (feed, source) = bounded(1);
                        let probe = enqueue(&feed, 9);
                        let mut rows = pin!(Preview::stream(app, PhantomData::<()>, source));
                        let read = async {
                            let group = rows.next().await.unwrap().unwrap();
                            let product![echo, scores] = group.unwrap();
                            (echo.revision, scores)
                        };
                        assert_eq!(
                            finish_scores(read, probe, $worker).await,
                            (9, product![9, 10])
                        );
                    });
                }

                #[test]
                fn a_pipe_and_an_open_feed_preserve_their_own_edge_order() {
                    run(1, async |app| {
                        app.max_parallelism = NonZeroUsize::new(2).unwrap();
                        let tag = PhantomData::<()>;
                        let (input, probe) = request(7);
                        let read = Pipe::handle(app, tag, input);
                        assert_eq!(
                            finish_scores(read, probe, $worker).await,
                            Ok(product![8, 7])
                        );

                        let (feed, source) = bounded(1);
                        let probe = enqueue(&feed, 7);
                        let mut results = pin!(PrimaryFirst::stream(app, tag, source));
                        let result = finish_scores(results.next(), probe, $worker).await;
                        assert_eq!(result, Some(Ok(product![7, 8])));
                    });
                }
            };
        }

        crate::bindings::all_executors!(compositions);
    }
}
