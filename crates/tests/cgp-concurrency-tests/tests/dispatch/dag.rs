//! Exercise the prepared DAG through the same tagged APIs a downstream caller uses.
mod admission;
mod borrowed_error;
mod cancellation;
mod direct;
mod owned;

use core::cell::Cell;
use core::num::NonZeroUsize;
use core::pin::pin;
use std::rc::Rc;

use async_channel::{Receiver, Sender, bounded};
use cgp::field::impls::UseField;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{FromStage, Inherit, StreamLifecycleComponent};
use cgp_concurrency_tests::try_finish;
use cgp_graph::{DagHandlers, Graph};
use cgp_handler::{Computer, ComputerComponent, PipeHandlers};
use futures_util::{Stream, StreamExt};

#[track_caller]
fn ready<F: Future>(future: F) -> F::Output {
    try_finish(pin!(future)).unwrap_or_else(|_| panic!("unexpected pending read"))
}

type Publish = Rc<()>;
const TAG: PhantomData<Publish> = PhantomData;
type Revision = Result<u16, &'static str>;
type Check = DagHandlers<Graph![Product![Validate], Product![]]>;
type Pipeline = PipeHandlers<Product![Decode, Check]>;
type Preserve = DagHandlers<Graph![Product![ReturnInput], Product![]]>;
type Both = PipeHandlers<Product![Check, Preserve]>;
type FusedChecks = PipeHandlers<Product![Check, Fuse]>;
type InspectResult = Map<ReturnInput, UseField<Symbol!("max_parallelism")>>;
type Recheck = Map<Validate, UseField<Symbol!("max_parallelism")>>;
type Buffered = PipeHandlers<Product![Check, Recheck, Preserve]>;
type MappedChecks = PipeHandlers<Product![Check, InspectResult]>;
type FusedMap = PipeHandlers<Product![Decode, MappedChecks, Fuse]>;
type MapAfterFuse = PipeHandlers<Product![FusedChecks, InspectResult]>;
type AfterMap = PipeHandlers<Product![Check, InspectResult, Fuse, Preserve]>;
type BeforeMap = PipeHandlers<Product![Check, Fuse, InspectResult, Preserve]>;
type MapAgain = PipeHandlers<
    Product![
        Check,
        Preserve,
        InspectResult,
        Fuse,
        Preserve,
        InspectResult
    ],
>;

#[derive(HasField)]
struct App {
    cancel: CancellationToken,
    max_parallelism: NonZeroUsize,
    setup: Cell<u16>,
    attachments: Cell<u16>,
    pulls: Cell<u16>,
    starts: Cell<u16>,
    gate: Receiver<()>,
}

fn app() -> (App, Sender<()>) {
    let (release, gate) = bounded(1);
    let app = App {
        gate,
        cancel: CancellationToken::new(),
        max_parallelism: NonZeroUsize::MIN,
        setup: Cell::new(0),
        attachments: Cell::new(0),
        pulls: Cell::new(0),
        starts: Cell::new(0),
    };
    (app, release)
}

impl HasErrorType for App {
    type Error = &'static str;
}

impl CanRaiseError<Cancelled> for App {
    fn raise_error(_: Cancelled) -> Self::Error {
        "cancelled"
    }
}

delegate_components! {
    App { AsyncExecutorComponent: InlineExecution }
}

delegate_components! { Validate { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Validate)]
impl Handler<Publish, Revision> for App {
    type Output = u16;

    async fn handle(&self, _: PhantomData<Publish>, input: Revision) -> Revision {
        self.starts.set(self.starts.get() + 1);
        match input {
            Ok(1) => {
                self.gate.recv().await.unwrap();
                Err("rejected")
            }
            Ok(n) => Ok(n + 1),
            Err(_) => Err("malformed"),
        }
    }
}

type AppRef<'a> = &'a App;
delegate_components! { <'a> Prepared<'a> { StreamLifecycleComponent: Inherit } }

struct Prepared<'a>(AppRef<'a>);

#[cgp_impl(new Decode)]
impl<'a> Computer<Publish, ()> for AppRef<'a> {
    type Output = Prepared<'a>;

    fn compute(&self, _: PhantomData<Publish>, _: ()) -> Self::Output {
        self.setup.set(self.setup.get() + 1);
        Prepared(self)
    }
}

delegate_components! {
    <'a> Prepared<'a> { stream::StreamCancellationComponent: stream::Interruptible }
}

impl<S: Stream<Item = u16>> AttachStream<S> for Prepared<'_> {
    type Item = Revision;

    fn attach(self, source: S) -> impl Stream<Item = Revision> {
        self.0.attachments.set(self.0.attachments.get() + 1);
        source.map(move |n| {
            self.0.pulls.set(self.0.pulls.get() + 1);
            if n == 3 { Err("decode") } else { Ok(n) }
        })
    }
}

// A custom stage using only the original, single-parameter contract.
struct Fuse;
delegate_components! { <P> Fused<P> { StreamLifecycleComponent: FromStage<P> } }

struct Fused<P>(P);

#[cgp_impl(Fuse)]
impl<P> Computer<Publish, P> {
    type Output = Fused<P>;

    fn compute(&self, _: PhantomData<Publish>, previous: P) -> Self::Output {
        Fused(previous)
    }
}

impl<S: Stream, P: AttachStream<S>> AttachStream<S> for Fused<P> {
    type Item = P::Item;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        self.0.attach(source).fuse()
    }
}

check_components! {
    #[check_providers(
        Pipeline, FusedChecks, MappedChecks, FusedMap, MapAfterFuse, AfterMap, BeforeMap, MapAgain,
        Buffered
    )]
    <'a> AppRef<'a> {
        ComputerComponent: (Publish, ()),
    }
}

#[test]
fn an_ordinary_forwarding_stage_can_follow_a_graph() {
    let (app, _release) = app();
    let source = pin!(stream::iter([Err("bad"), Ok(4)]));
    let results = FusedChecks::stream(&app, TAG, source);
    assert_eq!(
        ready(results.collect::<Vec<_>>()),
        [Err("malformed"), Ok(5)]
    );
}

#[test]
fn dropping_the_owner_releases_the_inline_job() {
    type Read = DagHandlers<Graph![Product![super::stream_map::ReadOnThread], Product![]]>;
    let (app, _release) = app();
    let (gate, inbox) = bounded::<u32>(1);
    let mut source = pin!(stream::once(inbox));
    {
        let mut results = pin!(Read::stream(&app, TAG, source.as_mut()));
        assert!(try_finish(pin!(results.next())).is_err());
        assert!(!gate.is_closed());
    }
    assert!(gate.is_closed());
    assert!(!app.cancel.is_cancelled());
}

#[test]
fn setup_is_eager_but_attachment_and_pulls_wait_for_demand() {
    let (app, _release) = app();
    let (sender, source) = bounded(1);
    sender.try_send(2).unwrap();
    let mut source = pin!(source);
    let pending = Pipeline::stream(&app, TAG, source.as_mut());
    assert_eq!(app.setup.get(), 1);
    drop(pending);
    assert_eq!(app.attachments.get(), 0);

    // Calling AttachStream directly skips StreamPipeline's lazy first poll.
    let prepared = Pipeline::compute(&&app, TAG, ());
    let attached = prepared.attach(source.as_mut());
    assert_eq!(app.attachments.get(), 1);
    drop(attached);
    assert_eq!(app.pulls.get(), 0);
    assert_eq!(source.try_recv(), Ok(2));

    drop(sender);
    let mut empty = pin!(Pipeline::stream(&app, TAG, source.as_mut()));
    assert_eq!(ready(empty.next()), None);
    assert_eq!(app.attachments.get(), 2);
    assert_eq!(app.starts.get(), 0);
}

#[test]
fn one_attachment_resumes_the_same_job_and_passes_predecessor_errors_as_data() {
    let (app, release) = app();
    let (sender, source) = bounded(80);
    for n in 0..80 {
        sender.try_send(n).unwrap();
    }
    let mut source = pin!(source);
    let mut results = pin!(Pipeline::stream(&app, TAG, source.as_mut()));
    for n in 0..80 {
        if n == 1 {
            let wake = try_finish(pin!(results.next())).unwrap_err();
            assert_eq!((app.pulls.get(), app.starts.get()), (2, 2));
            wake.assert_triggered_by(|| release.try_send(()).unwrap());
        }
        let expected = match n {
            1 => Err("rejected"),
            3 => Err("malformed"),
            _ => Ok(n + 1),
        };
        assert_eq!(ready(results.next()), Some(expected));
        assert_eq!((app.pulls.get(), app.starts.get()), (n + 1, n + 1));
    }
    assert_eq!((app.setup.get(), app.attachments.get()), (1, 1));
    drop(sender);
    assert_eq!(ready(results.next()), None);
}

#[test]
fn a_second_dag_receives_the_first_dags_entire_result() {
    let (app, _release) = app();
    let source = stream::iter([Err("bad"), Ok(5)]);
    let results = Both::stream(&app, TAG, source);
    assert_eq!(
        ready(results.collect::<Vec<_>>()),
        [Ok(Err("malformed")), Ok(Ok(6))]
    );
}

delegate_components! { KeepValid { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new KeepValid)]
impl Handler<Publish, Revision> for App {
    type Output = Option<u16>;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        input: Revision,
    ) -> Result<Self::Output, &'static str> {
        Ok(input.ok())
    }
}

#[test]
fn a_custom_stage_can_attach_directly_before_or_after_a_map() {
    let (app, _release) = app();
    let expected = [Ok(Err("malformed")), Ok(Ok(5))];
    let direct = FusedMap::compute(&&app, TAG, ()).attach(stream::iter([3, 4]));
    assert_eq!(ready(direct.collect::<Vec<_>>()), expected);

    let reversed =
        MapAfterFuse::compute(&&app, TAG, ()).attach(stream::iter([Err("decode"), Ok(4)]));
    assert_eq!(ready(reversed.collect::<Vec<_>>()), expected);
}

#[test]
fn a_second_graph_receives_the_whole_result_with_fuse_on_either_side_of_a_map() {
    let (app, _release) = app();
    let source = || stream::iter([Err("decode"), Ok(4)]);
    let expected = [Ok(Ok(Err("malformed"))), Ok(Ok(Ok(5)))];
    let after = AfterMap::compute(&&app, TAG, ()).attach(source());
    let before = BeforeMap::compute(&&app, TAG, ()).attach(source());
    assert_eq!(ready(after.collect::<Vec<_>>()), expected);
    assert_eq!(ready(before.collect::<Vec<_>>()), expected);
    assert_eq!(
        ready(AfterMap::stream(&app, TAG, source()).collect::<Vec<_>>()),
        expected
    );
    assert_eq!(
        ready(BeforeMap::stream(&app, TAG, source()).collect::<Vec<_>>()),
        expected
    );
}

#[test]
fn a_final_map_can_attach_after_a_forwarded_map_and_another_graph() {
    let (app, _release) = app();
    let source = || stream::once(Ok(4));
    let direct = MapAgain::compute(&&app, TAG, ()).attach(source());
    let lazy = MapAgain::stream(&app, TAG, source());
    let expected = [Ok(Ok(Ok(Ok(Ok(5)))))];
    assert_eq!(ready(direct.collect::<Vec<_>>()), expected);
    assert_eq!(ready(lazy.collect::<Vec<_>>()), expected);
}

#[test]
fn a_custom_stage_after_a_nested_map_receives_the_whole_result() {
    let (app, _release) = app();
    let expected = [Ok(Err("malformed")), Ok(Ok(5))];
    let forwarded = FusedMap::stream(&app, TAG, stream::iter([3, 4]));
    assert_eq!(app.setup.get(), 1);
    assert_eq!(app.attachments.get(), 0);
    assert_eq!(ready(forwarded.collect::<Vec<_>>()), expected);
    assert_eq!(app.attachments.get(), 1);
    assert_eq!(app.pulls.get(), 2);
}

#[test]
fn a_custom_source_feeds_a_graph_then_a_bounded_filter_map() {
    type Valid = FilterMap<KeepValid, UseField<Symbol!("max_parallelism")>>;
    type Feed = PipeHandlers<Product![Decode, Check, Valid]>;
    let (app, _release) = app();
    let results = Feed::stream(&app, TAG, stream::iter([3, 5]));
    assert_eq!(ready(results.collect::<Vec<_>>()), [Ok(6)]);
    assert_eq!(app.attachments.get(), 1);
}

#[test]
fn piped_graphs_can_forward_a_borrowed_value() {
    // ReturnInput passes the prepared graph itself through unchanged.
    type Echo = PipeHandlers<Product![Preserve, ReturnInput, Preserve]>;
    let (app, _release) = app();
    let text = String::from("revision");
    let results = Echo::stream(&app, TAG, stream::once(text.as_str()));
    assert_eq!(ready(results.collect::<Vec<_>>()), [Ok(Ok("revision"))]);
}

#[test]
fn direct_once_and_iterable_agree_for_a_local_command() {
    let (app, _release) = app();
    for (input, expected) in [(Ok(5), Ok(6)), (Err("bad"), Err("malformed"))] {
        assert_eq!(ready(Check::handle(&app, TAG, input)), expected);
        let once = Check::stream(&app, TAG, stream::once(input));
        let iter = Check::stream(&app, TAG, stream::iter([input]));
        assert_eq!(ready(once.collect::<Vec<_>>()), [expected]);
        assert_eq!(ready(iter.collect::<Vec<_>>()), [expected]);
    }
    assert_eq!(app.starts.get(), 6);
    app.cancel.request_cancel();
    assert_eq!(ready(Check::handle(&app, TAG, Ok(2))), Err("cancelled"));
    assert_eq!(
        ready(Check::stream(&app, TAG, stream::once(Ok(2))).count()),
        0
    );
    assert_eq!(
        ready(Check::stream(&app, TAG, stream::iter([Ok(2)])).count()),
        0
    );
    assert_eq!(app.starts.get(), 6);
}

#[test]
fn cancelling_an_idle_read_wakes_it_and_leaves_the_next_item_with_the_lender() {
    type Feed = PipeHandlers<Product![Decode, Check, Fuse, Preserve]>;
    let (app, _release) = app();
    let (sender, input) = bounded(1);
    let mut input = pin!(input);
    {
        let mut results = pin!(Feed::stream(&app, TAG, input.as_mut()));
        let mut read = pin!(results.next());
        let wake = try_finish(read.as_mut()).unwrap_err();
        wake.assert_triggered_by(|| app.cancel.request_cancel());
        sender.try_send(4).unwrap();
        assert_eq!(ready(read), None);
    }
    assert_eq!((app.pulls.get(), app.starts.get()), (0, 0));
    assert_eq!(input.try_recv(), Ok(4));
}

#[test]
fn cancellation_during_a_pull_accounts_for_the_item_without_starting_the_job() {
    let (app, _release) = app();
    // Revision 1 would block on its gate if it reached the handler.
    let mut input = pin!(stream::iter([Ok(1), Ok(6)]));
    {
        let source = input.as_mut().inspect(|_| app.cancel.request_cancel());
        let mut results = pin!(Check::stream(&app, TAG, source));
        assert_eq!(ready(results.next()), Some(Err("cancelled")));
        assert_eq!(app.starts.get(), 0);
        assert_eq!(ready(results.next()), None);
    }
    assert_eq!(ready(input.next()), Some(Ok(6)));
}

fn cancel_during_job<T: core::fmt::Debug + PartialEq>(
    app: &App,
    release: Sender<()>,
    results: impl Stream<Item = Result<T, &'static str>>,
) {
    let mut results = pin!(results);
    assert!(try_finish(pin!(results.next())).is_err());
    assert_eq!(app.starts.get(), 1);
    app.cancel.request_cancel();
    let wake = try_finish(pin!(results.next())).expect_err("the admitted handler is still running");
    wake.assert_triggered_by(|| release.try_send(()).unwrap());
    assert_eq!(ready(results.next()), Some(Err("cancelled")));
    assert_eq!(ready(results.next()), None);
}

#[test]
fn cancellation_drains_the_admitted_job_and_preserves_the_next_input() {
    let (app, release) = app();
    let mut source = pin!(stream::iter([Ok(1), Ok(2)]));
    cancel_during_job(&app, release, Check::stream(&app, TAG, source.as_mut()));
    assert_eq!(ready(source.next()), Some(Ok(2)));
}

#[test]
fn cancelling_while_filling_the_map_skips_queued_work_and_keeps_each_cause() {
    for (first, cause) in [(Ok(4), "cancelled"), (Err("bad"), "malformed")] {
        let (mut app, _release) = app();
        app.max_parallelism = NonZeroUsize::new(2).unwrap();
        let mut source = stream::iter([first, Ok(2), Ok(3)]);
        let input = (&mut source).inspect(|item| {
            if *item == Ok(2) {
                app.cancel.request_cancel();
            }
        });
        let mut results = ready(Buffered::stream(&app, TAG, input).collect::<Vec<_>>());
        assert_eq!(app.starts.get(), 1, "only the first graph job started");
        results.sort_unstable();
        assert_eq!(results, [Err("cancelled"), Err(cause)]);
        assert_eq!(ready(source.next()), Some(Ok(3)));
    }
}

#[test]
fn cancellation_drains_a_map_call_that_already_started() {
    let (mut app, release) = app();
    app.max_parallelism = NonZeroUsize::new(2).unwrap();
    let (sender, source) = bounded(1);
    sender.try_send(Ok(0)).unwrap();
    // The first graph returns Ok(1), so the map waits on the gate.
    let mut results = pin!(Buffered::stream(&app, TAG, source));
    assert!(try_finish(pin!(results.next())).is_err());
    assert_eq!(app.starts.get(), 2);
    app.cancel.request_cancel();
    assert!(try_finish(pin!(results.next())).is_err());
    release.try_send(()).unwrap();
    assert_eq!(ready(results.next()), Some(Err("rejected")));
    assert_eq!(ready(results.next()), None);
}

#[test]
fn cancelling_a_pipe_waits_for_the_first_graph_and_skips_the_second() {
    let (app, release) = app();
    let mut source = pin!(stream::iter([Ok(1), Ok(2)]));
    cancel_during_job(&app, release, Both::stream(&app, TAG, source.as_mut()));
    assert_eq!(ready(source.next()), Some(Ok(2)));
}
