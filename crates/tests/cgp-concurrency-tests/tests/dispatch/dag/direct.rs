//! Prepare the whole pipe before attaching a source.
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream::{Inherit, StreamLifecycleComponent};
use cgp_handler::{CanCompute, Computer, ComputerComponent, PipeHandlers};
use futures_lite::stream::Once;
use futures_util::StreamExt;

use super::{
    AppRef, Check, Decode, Fuse, InspectResult, MapAfterFuse, Preserve, Publish, TAG, app, ready,
};

type Inspect = PipeHandlers<Product![Check, Fuse, InspectResult]>;
type Between = PipeHandlers<Product![Decode, Inspect, Fuse, Preserve]>;
type Nested = PipeHandlers<Product![Decode, MapAfterFuse, Fuse, Preserve]>;
type EndWithMap = PipeHandlers<Product![Inspect, Preserve, InspectResult]>;
type EndWithFuse = PipeHandlers<Product![Inspect, Preserve, Fuse]>;
type FromOnce = PipeHandlers<Product![ReadOnce, InspectResult, Check]>;
type Copies = ParallelHandlers<Product![ReturnInput, ReturnInput]>;
type Reports = PipeHandlers<Product![Check, InspectResult, Copies, Fuse, Preserve]>;
type Repeated = PipeHandlers<Product![Check, Copies, Fuse, InspectResult, Copies]>;
type MappedCopies = PipeHandlers<Product![Check, Copies, InspectResult, Fuse, Preserve]>;

// This existing contract accepts only the caller's concrete source type.
struct ReadOnce;

delegate_components! { ReadOnce { StreamLifecycleComponent: Inherit } }

#[cgp_impl(ReadOnce)]
impl Computer<Publish, ()> {
    type Output = ReadOnce;

    fn compute(&self, _: PhantomData<Publish>, (): ()) -> ReadOnce {
        ReadOnce
    }
}

delegate_components! {
    ReadOnce { stream::StreamCancellationComponent: stream::Interruptible }
}

impl AttachStream<Once<u16>> for ReadOnce {
    type Item = u16;

    fn attach(self, source: Once<u16>) -> impl stream::Stream<Item = u16> {
        source
    }
}

delegate_components! {
    <'a> AppRef<'a> { ComputerComponent: Between }
}

check_components! {
    #[check_providers(Between, Nested, EndWithMap, EndWithFuse, FromOnce, Reports, Repeated, MappedCopies)]
    <'a> AppRef<'a> {
        ComputerComponent: (Publish, ()),
    }
    #[check_trait(CheckCopies)]
    #[check_providers(Copies)]
    super::App { HandlerComponent: (Publish, Result<super::Revision, &'static str>) }
}

#[test]
fn a_map_and_group_use_the_same_pipe_on_both_paths() {
    let (app, _release) = app();
    let direct = Reports::compute(&&app, TAG, ()).attach(stream::once(Ok(4)));
    let lazy = Reports::stream(&app, TAG, stream::once(Ok(4)));
    let expected = [Ok(Ok(product![Ok(Ok(5)), Ok(Ok(5))]))];
    assert_eq!(ready(direct.collect::<Vec<_>>()), expected);
    assert_eq!(ready(lazy.collect::<Vec<_>>()), expected);
}

#[test]
fn a_group_can_follow_a_map_between_two_groups() {
    let (app, _release) = app();
    let direct = Repeated::compute(&&app, TAG, ()).attach(stream::once(Ok(4)));
    let lazy = Repeated::stream(&app, TAG, stream::once(Ok(4)));
    let pair = Ok(Ok(product![Ok(5), Ok(5)]));
    let expected = [Ok(product![pair.clone(), pair])];
    assert_eq!(ready(direct.collect::<Vec<_>>()), expected);
    assert_eq!(ready(lazy.collect::<Vec<_>>()), expected);
}

#[test]
fn a_map_after_a_group_passes_its_result_through_a_generic_adapter() {
    let (app, _release) = app();
    let direct = MappedCopies::compute(&&app, TAG, ()).attach(stream::once(Ok(4)));
    let lazy = MappedCopies::stream(&app, TAG, stream::once(Ok(4)));
    let expected = [Ok(Ok(Ok(product![Ok(5), Ok(5)])))];
    assert_eq!(ready(direct.collect::<Vec<_>>()), expected);
    assert_eq!(ready(lazy.collect::<Vec<_>>()), expected);
}

#[test]
fn cancellation_during_intake_skips_checks_before_the_first_graph() {
    type Checks = ParallelHandlers<Product![super::Validate, super::Validate]>;
    type Feed = PipeHandlers<Product![Checks, Preserve]>;
    let (app, _release) = app();
    let mut input = stream::iter([Ok(4), Ok(5)]);
    let source = (&mut input).inspect(|_| app.cancel.request_cancel());
    let rows = Feed::stream(&app, TAG, source);
    assert_eq!(ready(rows.collect::<Vec<_>>()), [Err("cancelled")]);
    assert_eq!(app.starts.get(), 0);
    assert_eq!(ready(input.next()), Some(Ok(5)));
}

#[test]
fn a_map_before_a_graph_preserves_the_concrete_source_type() {
    let (app, _release) = app();
    let results = FromOnce::compute(&&app, TAG, ()).attach(stream::once(4));
    assert_eq!(ready(results.collect::<Vec<_>>()), [Ok(5)]);
}

#[test]
fn forwarding_stages_can_surround_a_map_across_a_nested_pipe() {
    let (app, _release) = app();
    let plan = (&app).compute(TAG, ());
    assert_eq!((app.setup.get(), app.attachments.get()), (1, 0));
    let results = plan.attach(stream::iter([3, 4]));
    assert_eq!((app.attachments.get(), app.pulls.get()), (1, 0));
    let expected = [Ok(Ok(Err("malformed"))), Ok(Ok(Ok(5)))];
    assert_eq!(ready(results.collect::<Vec<_>>()), expected);
    assert_eq!(
        (app.setup.get(), app.attachments.get(), app.pulls.get()),
        (1, 1, 2)
    );
}

#[test]
fn lazy_attachment_forwards_across_a_nested_pipe_and_leaves_the_next_input() {
    let (app, release) = app();
    let mut source = stream::iter([1, 2]);
    let results = Nested::stream(&app, TAG, &mut source);
    assert_eq!((app.setup.get(), app.attachments.get()), (1, 0));
    super::cancel_during_job(&app, release, results);
    assert_eq!(ready(source.next()), Some(2));
}

#[test]
fn the_next_graph_can_feed_a_map_or_an_ordinary_forwarder() {
    let (app, _release) = app();
    let mapped = EndWithMap::compute(&&app, TAG, ()).attach(stream::once(Ok(4)));
    let fused = EndWithFuse::compute(&&app, TAG, ()).attach(stream::once(Ok(4)));
    assert_eq!(ready(mapped.collect::<Vec<_>>()), [Ok(Ok(Ok(Ok(5))))]);
    assert_eq!(ready(fused.collect::<Vec<_>>()), [Ok(Ok(Ok(5)))]);
}

#[test]
fn a_plain_group_feeds_a_single_parameter_adapter_on_both_paths() {
    type Pair = ParallelHandlers<Product![ReturnInput, ReturnInput]>;
    type Feed = PipeHandlers<Product![Pair, Fuse]>;
    let (app, _release) = app();
    let direct = Feed::compute(&&app, TAG, ()).attach(stream::once(4));
    let lazy = Feed::stream(&app, TAG, stream::once(4));
    let expected = [Ok(product![4, 4])];
    assert_eq!(ready(direct.collect::<Vec<_>>()), expected);
    assert_eq!(ready(lazy.collect::<Vec<_>>()), expected);
}

#[test]
fn the_first_cause_wins_even_within_one_inline_poll() {
    delegate_components! { Cancel { StreamLifecycleComponent: Inherit } }

    #[cgp_impl(new Cancel)]
    impl Handler<Publish, super::Revision> for super::App {
        type Output = u16;

        async fn handle(&self, _: PhantomData<Publish>, _: super::Revision) -> super::Revision {
            self.cancel.request_cancel();
            Ok(0)
        }
    }

    type FailFirst = ParallelHandlers<Product![super::Validate, Cancel]>;
    type CancelFirst = ParallelHandlers<Product![Cancel, super::Validate]>;
    type Before = PipeHandlers<Product![FailFirst, Preserve]>;
    type After = PipeHandlers<Product![Check, FailFirst]>;
    type Reverse = PipeHandlers<Product![CancelFirst, Preserve]>;

    let (app, _release) = app();
    let mut input = stream::iter([Err("bad"), Ok(5)]);
    let direct = Before::compute(&&app, TAG, ()).attach(&mut input);
    assert_eq!(ready(direct.collect::<Vec<_>>()), [Err("malformed")]);
    assert!(app.cancel.is_cancelled());
    assert_eq!(ready(input.next()), Some(Ok(5)));

    let (app, _release) = super::app();
    let lazy = After::stream(&app, TAG, stream::once(Err("bad")));
    assert_eq!(ready(lazy.collect::<Vec<_>>()), [Err("malformed")]);
    assert!(app.cancel.is_cancelled());

    let (app, _release) = super::app();
    let reverse = Reverse::stream(&app, TAG, stream::once(Err("bad")));
    assert_eq!(ready(reverse.collect::<Vec<_>>()), [Err("cancelled")]);
    assert_eq!(app.starts.get(), 1);
}

#[test]
fn cancellation_reaches_the_group_through_adapters_before_the_first_graph() {
    type Checks = ParallelHandlers<Product![super::Validate]>;
    type Feed = PipeHandlers<Product![Checks, Fuse, InspectResult, Preserve]>;

    for direct in [false, true] {
        let (app, release) = app();
        let mut input = stream::iter([Ok(1), Ok(2)]);
        let rows = if direct {
            Feed::compute(&&app, TAG, ())
                .attach(&mut input)
                .left_stream()
        } else {
            Feed::stream(&app, TAG, &mut input).right_stream()
        };
        super::cancel_during_job(&app, release, rows);
        assert_eq!(ready(input.next()), Some(Ok(2)));
    }
}

#[test]
fn a_downstream_graph_wakes_an_idle_group_through_a_map_and_fuse() {
    type Feed = PipeHandlers<Product![Copies, Fuse, InspectResult, Preserve]>;
    let (app, _release) = app();
    let (sender, source) = async_channel::bounded(1);
    let mut source = core::pin::pin!(source);
    {
        let mut rows = core::pin::pin!(Feed::stream(&app, TAG, source.as_mut()));
        let mut read = core::pin::pin!(rows.next());
        let wake = super::try_finish(read.as_mut()).unwrap_err();
        wake.assert_triggered_by(|| app.cancel.request_cancel());
        sender.try_send(7_u8).unwrap();
        assert_eq!(ready(read), None);
    }
    assert_eq!(source.try_recv(), Ok(7));
}
