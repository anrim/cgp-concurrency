//! Prepare the whole pipe before attaching a source.
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::{CanCompute, Computer, ComputerComponent, PipeHandlers};
use futures_lite::stream::Once;
use futures_util::StreamExt;

use super::{
    AppRef, Check, Decode, Fuse, InspectResult, MapAfterFuse, Preserve, Publish, TAG, app, ready,
};

type Inspect = PipeHandlers<Product![Check, Fuse, stream::Forwarded<InspectResult>]>;
type Between = PipeHandlers<Product![Decode, Inspect, Fuse, Preserve]>;
type Inferred = PipeHandlers<Product![Decode, MapAfterFuse, Fuse, Preserve]>;
type EndWithMap = PipeHandlers<Product![Inspect, Preserve, InspectResult]>;
type EndWithFuse = PipeHandlers<Product![Inspect, Preserve, Fuse]>;
type FromOnce = PipeHandlers<Product![ReadOnce, InspectResult, Check]>;

// This existing contract accepts only the caller's concrete source type.
struct ReadOnce;

#[cgp_impl(ReadOnce)]
impl Computer<Publish, ()> {
    type Output = ReadOnce;

    fn compute(&self, _: PhantomData<Publish>, (): ()) -> ReadOnce {
        ReadOnce
    }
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
    #[check_providers(Between, Inferred, EndWithMap, EndWithFuse, FromOnce)]
    <'a> AppRef<'a> {
        ComputerComponent: (Publish, ()),
    }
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
fn lazy_attachment_infers_forwarding_and_leaves_the_next_input() {
    let (app, release) = app();
    let mut source = stream::iter([1, 2]);
    let results = Inferred::stream(&app, TAG, &mut source);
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
