//! A failure can borrow from the application even while a peer drains.
use cgp_concurrency::stream::{FromStage, Inherit, StreamLifecycleComponent};
use futures_lite::stream::Once;
use stream::AttachWithMode;

use super::*;

#[derive(HasField)]
struct Context<'a> {
    cancel: CancellationToken,
    max_parallelism: NonZeroUsize,
    map_limit: NonZeroUsize,
    message: &'a str,
    errors_seen: Cell<usize>,
    gate: Receiver<()>,
    reject: Receiver<()>,
}

impl<'a> HasErrorType for Context<'a> {
    type Error = &'a str;
}

impl CanRaiseError<Cancelled> for Context<'_> {
    fn raise_error(_: Cancelled) -> Self::Error {
        "cancelled"
    }
}

delegate_components! {
    <'a> Context<'a> { AsyncExecutorComponent: InlineExecution }
}

delegate_components! { Hold { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Hold)]
impl<'a> Handler<Publish, ()> for Context<'a> {
    type Output = ();

    async fn handle(&self, _: PhantomData<Publish>, (): ()) -> Result<(), &'a str> {
        self.gate.recv().await.unwrap();
        Ok(())
    }
}

delegate_components! { Reject { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Reject)]
impl<'a> Handler<Publish, ()> for Context<'a> {
    type Output = ();

    async fn handle(&self, _: PhantomData<Publish>, (): ()) -> Result<(), &'a str> {
        self.reject.recv().await.unwrap();
        Err(self.message)
    }
}

delegate_components! { RejectDispatch { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new RejectDispatch)]
impl<'a, T> Handler<Publish, Result<T, &'a str>> for Context<'a> {
    type Output = Option<T>;

    async fn handle(
        &self,
        _: PhantomData<Publish>,
        _: Result<T, &'a str>,
    ) -> Result<Option<T>, &'a str> {
        panic!("a terminal error must bypass dispatch")
    }
}

type Checks = DagHandlers<Graph![Product![Hold, Reject], Product![]]>;
type Reports = ParallelHandlers<Product![RejectDispatch, RejectDispatch]>;
type Report = PipeHandlers<Product![Checks, Reports, Fuse, Preserve]>;
type ReportResult<'a> = Result<Product![Option<()>, Option<()>], &'a str>;
type Review = PipeHandlers<Product![Checks, Fuse, Preserve]>;
type ForwardMap = PipeHandlers<Product![Checks, Map<ReturnInput>, Fuse]>;
type ForwardThenMap = PipeHandlers<Product![Checks, Fuse, Map<ReturnInput>, Preserve]>;
type RepeatMap = PipeHandlers<
    Product![
        Checks,
        Preserve,
        Map<ReturnInput>,
        Fuse,
        Preserve,
        Map<ReturnInput>
    ],
>;
type Mapped = PipeHandlers<Product![Checks, Map<ReturnInput>, Preserve]>;
type Selection = PipeHandlers<Product![FilterMap<RejectDispatch>, Fuse]>;
type Chain = PipeHandlers<
    Product![
        ParallelHandlers<Product![ReturnInput]>,
        Map<ReturnInput>,
        FilterMap<RejectDispatch>,
        Preserve
    ],
>;
type Selected = PipeHandlers<Product![Checks, Selection, Preserve]>;
type ContextRef<'a> = &'a Context<'a>;

// The adapter can clone items without knowing the graph's cancellation mode.
struct Snapshot;
struct Snapshots<P>(P);

#[cgp_impl(Snapshot)]
impl<P> Computer<Publish, P> {
    type Output = Snapshots<P>;

    fn compute(&self, _: PhantomData<Publish>, previous: P) -> Self::Output {
        Snapshots(previous)
    }
}

impl<S: Stream, P: AttachStream<S>> AttachStream<S> for Snapshots<P>
where
    P::Item: Clone,
{
    type Item = P::Item;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        self.0.attach(source).map(|item| item.clone())
    }
}

type SnapshotReview = PipeHandlers<Product![Checks, Snapshot, Preserve]>;

// Unlike Fuse, a logger needs to see a Result to inspect errors.
delegate_components! { <'a, P> LogErrors<'a, P> { StreamLifecycleComponent: FromStage<P> } }

struct LogErrors<'a, P>(&'a Cell<usize>, P);

#[cgp_impl(new Log)]
impl<'a, P> Computer<Publish, P> for ContextRef<'a> {
    type Output = LogErrors<'a, P>;

    fn compute(&self, _: PhantomData<Publish>, previous: P) -> Self::Output {
        LogErrors(&self.errors_seen, previous)
    }
}

impl<S: Stream, P, Mode, Via, T, E> AttachStream<S, Mode, Via> for LogErrors<'_, P>
where
    P: AttachWithMode<S, Mode, Via, Item = Result<T, E>>,
{
    type Item = Result<T, E>;

    fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
        self.attach_mode(source, None)
    }
}

impl<S: Stream, P, Mode, Via, T, E> AttachWithMode<S, Mode, Via> for LogErrors<'_, P>
where
    P: AttachWithMode<S, Mode, Via, Item = Result<T, E>>,
{
    fn attach_mode(self, source: S, mode: Option<Mode>) -> impl Stream<Item = Self::Item> {
        self.1.attach_mode(source, mode).inspect(move |item| {
            if item.is_err() {
                self.0.set(self.0.get() + 1);
            }
        })
    }
}

type LogFirst = PipeHandlers<Product![Checks, stream::Forwarded<Log>, Fuse, Preserve]>;
type FuseFirst = PipeHandlers<Product![Checks, Fuse, Log, Preserve]>;
type Outcome<'a> = Result<Result<(), &'a str>, &'a str>;

check_components! {
    #[check_providers(Checks)]
    <'a> Context<'a> {
        HandlerComponent: (Publish, ()),
    }
    #[check_trait(CheckReports)]
    #[check_providers(Reports)]
    <'a> Context<'a> {
        HandlerComponent: (Publish, Result<(), &'a str>),
    }
    #[check_trait(CheckMapped)]
    #[check_providers(Map<Checks>)]
    <'a> ContextRef<'a> {
        ComputerComponent: (Publish, ()),
    }
    #[check_providers(
        Report, Review, SnapshotReview, ForwardMap, ForwardThenMap, RepeatMap,
        Mapped, Selected, LogFirst, FuseFirst, Chain
    )]
    <'a> ContextRef<'a> {
        ComputerComponent: (Publish, ()),
    }
}

fn assert_first_error<'a, T>(
    app: ContextRef<'a>,
    release: Sender<()>,
    fail: Sender<()>,
    results: impl Stream<Item = Result<T, &'a str>>,
) {
    let mut results = pin!(results);
    assert!(try_finish(pin!(results.next())).is_err());
    fail.try_send(()).unwrap();
    assert!(try_finish(pin!(results.next())).is_err());
    assert!(fail.is_empty());
    app.cancel.request_cancel();
    assert!(try_finish(pin!(results.next())).is_err());
    release.try_send(()).unwrap();
    let Some(Err(error)) = ready(results.next()) else {
        panic!("expected the original error after cleanup");
    };
    assert!(core::ptr::eq(error, app.message));
    assert!(ready(results.next()).is_none());
}

fn context(message: &str) -> (Context<'_>, Sender<()>, Sender<()>) {
    let (release, gate) = bounded(1);
    let (fail, reject) = bounded(1);
    let app = Context {
        cancel: CancellationToken::new(),
        max_parallelism: NonZeroUsize::new(2).unwrap(),
        map_limit: NonZeroUsize::MIN,
        message,
        errors_seen: Cell::new(0),
        gate,
        reject,
    };
    (app, release, fail)
}

// Check the prepared output as well as the ComputerComponent binding.
fn attach<'a, Feed, Via>(app: ContextRef<'a>) -> impl Stream<Item = Outcome<'a>>
where
    Feed: Computer<
            ContextRef<'a>,
            Publish,
            (),
            Output: AttachStream<
                Once<()>,
                stream::Drain<&'a str, stream::Drain<&'a str>>,
                Via,
                Item = Outcome<'a>,
            >,
        >,
{
    Feed::compute(&app, TAG, ()).attach(stream::once(()))
}

#[test]
fn cancellation_after_graph_success_skips_both_branches_and_leaves_the_tail() {
    // Cancel after the graph has committed its result, before the group sees it.
    struct CancelAfterGraph<'a, P>(&'a CancellationToken, P);

    impl<S: Stream, P, Mode, Via, T, E> AttachStream<S, Mode, Via> for CancelAfterGraph<'_, P>
    where
        P: AttachStream<S, Mode, Via, Item = Result<T, E>>,
    {
        type Item = Result<T, E>;

        fn attach(self, source: S) -> impl Stream<Item = Self::Item> {
            self.1.attach(source).inspect(move |item| {
                assert!(item.is_ok());
                self.0.request_cancel();
            })
        }
    }

    let (app, _, _) = context("unused");
    let graph = Preserve::compute(&&app, TAG, ());
    let plan = Reports::compute(&&app, TAG, CancelAfterGraph(&app.cancel, graph));
    let mut source = stream::iter([1_u8, 2]);
    {
        let mut rows = pin!(plan.attach(&mut source));
        assert_eq!(ready(rows.next()), Some(Err("cancelled")));
        assert_eq!(ready(rows.next()), None);
    }
    assert_eq!(ready(source.next()), Some(2));
}

#[test]
fn a_cancelled_graph_bypasses_the_group_and_keeps_its_borrowed_error() {
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    let source = futures_util::stream::once(async {});
    let results = Report::compute(&&app, TAG, ()).attach(source);
    assert_first_error::<ReportResult<'_>>(&app, release, fail, results);

    let (app, release, fail) = context(&message);
    let results = Report::stream(&app, TAG, stream::once(()));
    assert_first_error::<ReportResult<'_>>(&app, release, fail, results);
}

#[test]
fn a_typed_live_input_preserves_the_original_error_across_attachments() {
    type Continue = PipeHandlers<Product![stream::DrainResults, Reports, Preserve]>;
    let message = String::from("invalid revision");
    for first in [true, false] {
        for second in [true, false] {
            let (app, release, fail) = context(&message);
            let mut requests = stream::iter([(), ()]);
            let rows = if first {
                Checks::compute(&&app, TAG, ())
                    .attach(&mut requests)
                    .left_stream()
            } else {
                Checks::stream(&app, TAG, &mut requests).right_stream()
            };
            if second {
                let results = Continue::compute(&&app, TAG, ()).attach(rows);
                assert_first_error(&app, release, fail, results);
            } else {
                assert_first_error(&app, release, fail, Continue::stream(&app, TAG, rows));
            }
            assert_eq!(ready(requests.count()), 1);
        }
    }
}

#[test]
fn a_mapped_graph_drains_the_first_error_and_leaves_the_next_request_unread() {
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    let mut requests = stream::iter([(), ()]);
    let results = Map::<Checks>::compute(&&app, TAG, ()).attach(&mut requests);
    assert_first_error(&app, release, fail, results);
    assert_eq!(ready(requests.count()), 1);

    let (app, release, fail) = context(&message);
    let mut requests = stream::iter([(), ()]);
    let results = Map::<Checks>::stream(&app, TAG, &mut requests);
    assert_first_error(&app, release, fail, results);
    assert_eq!(ready(requests.count()), 1);
}

#[test]
fn a_generic_adapter_can_clone_a_non_copy_graph_result() {
    type Names = PipeHandlers<Product![Preserve, Snapshot]>;
    let (app, _, _) = context("unused");
    let input = || stream::once(String::from("draft"));
    let lazy = Names::stream(&app, TAG, input());
    let direct = Names::compute(&&app, TAG, ()).attach(input());
    let expected = [Ok(String::from("draft"))];
    assert_eq!(ready(lazy.collect::<Vec<_>>()), expected);
    assert_eq!(ready(direct.collect::<Vec<_>>()), expected);
}

#[test]
fn cloning_a_graph_result_preserves_the_borrowed_error_on_both_paths() {
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    assert_first_error(&app, release, fail, attach::<SnapshotReview, _>(&app));

    let (app, release, fail) = context(&message);
    let results = SnapshotReview::stream(&app, TAG, stream::once(()));
    assert_first_error(&app, release, fail, results);
}

#[test]
fn result_and_generic_adapters_forward_the_borrowed_error_in_either_order() {
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    assert_first_error(&app, release, fail, attach::<LogFirst, _>(&app));
    assert_eq!(app.errors_seen.get(), 1);

    let (app, release, fail) = context(&message);
    assert_first_error(&app, release, fail, attach::<FuseFirst, _>(&app));
    assert_eq!(app.errors_seen.get(), 1);
}

#[test]
fn lazy_attachment_keeps_the_error_visible_to_the_logger_before_fuse() {
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    let results = LogFirst::stream(&app, TAG, stream::once(()));
    assert_first_error(&app, release, fail, results);
    assert_eq!(app.errors_seen.get(), 1);
}

#[test]
fn cancellation_during_cleanup_preserves_the_borrowed_error() {
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    let results = Review::stream(&app, TAG, stream::once(()));
    assert_first_error(&app, release, fail, results);
}

#[test]
fn direct_attachment_preserves_a_borrowed_error_through_a_map_and_custom_stage() {
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    let results = ForwardMap::compute(&&app, TAG, ()).attach(stream::once(()));
    assert_first_error(&app, release, fail, results);
}

#[test]
fn a_map_after_fuse_passes_the_first_error_to_the_next_graph() {
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    let results = ForwardThenMap::compute(&&app, TAG, ()).attach(stream::once(()));
    assert_first_error(&app, release, fail, results);
}

#[test]
fn a_final_map_keeps_the_first_error_after_another_graph() {
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    let results = RepeatMap::compute(&&app, TAG, ()).attach(stream::once(()));
    assert_first_error(&app, release, fail, results);
}

#[test]
fn a_map_cannot_nest_the_terminal_error_inside_a_success() {
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    let results = Mapped::stream(&app, TAG, stream::once(()));
    assert_first_error(&app, release, fail, results);
}

#[test]
fn a_filter_map_cannot_discard_the_terminal_error() {
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    let results = Selected::stream(&app, TAG, stream::once(()));
    assert_first_error(&app, release, fail, results);
}

#[test]
fn direct_attachment_drains_through_nested_maps_and_forwarders() {
    type Select = PipeHandlers<Product![FilterMap<RejectDispatch>, Fuse]>;
    type ReviewFeed = PipeHandlers<Product![Checks, Fuse, Select, Preserve, Map<ReturnInput>]>;
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    let plan = ReviewFeed::compute(&&app, TAG, ());
    assert_first_error(&app, release, fail, plan.attach(stream::once(())));
}

#[test]
fn the_first_graph_drains_a_borrowed_group_error_through_a_logger_and_map() {
    type Jobs = ParallelHandlers<Product![Hold, Reject]>;
    type Feed = PipeHandlers<Product![Jobs, Log, Map<RejectDispatch>, Preserve]>;
    let message = String::from("invalid revision");
    let (app, release, fail) = context(&message);
    let rows = Feed::stream(&app, TAG, stream::once(()));
    assert_first_error(&app, release, fail, rows);
    assert_eq!(app.errors_seen.get(), 1);
}

#[test]
fn the_first_graph_stops_queued_map_calls_without_losing_admitted_items() {
    type Jobs = ParallelHandlers<Product![ReturnInput]>;
    type Feed = PipeHandlers<Product![Jobs, Fuse, Map<RejectDispatch>, Preserve]>;
    let (mut app, _, _) = context("unused");
    app.map_limit = NonZeroUsize::new(2).unwrap();
    let mut input = stream::iter([1, 2, 3]);
    let source = (&mut input).inspect(|item| {
        if *item == 2 {
            app.cancel.request_cancel();
        }
    });
    let rows = Feed::compute(&&app, TAG, ()).attach(source);
    assert_eq!(
        ready(rows.collect::<Vec<_>>()),
        [Err("cancelled"), Err("cancelled")]
    );
    assert_eq!(ready(input.next()), Some(3));
}

#[test]
fn maps_and_filters_share_the_group_stop_signal_on_both_paths() {
    for direct in [true, false] {
        let (app, _, _) = context("unused");
        let mut input = stream::iter([1, 2]);
        let source = (&mut input).inspect(|_| app.cancel.request_cancel());
        let rows = if direct {
            ready(
                Chain::compute(&&app, TAG, ())
                    .attach(source)
                    .collect::<Vec<_>>(),
            )
        } else {
            ready(Chain::stream(&app, TAG, source).collect::<Vec<_>>())
        };
        assert_eq!(rows, [Err("cancelled")]);
        assert_eq!(ready(input.next()), Some(2));
    }
}
