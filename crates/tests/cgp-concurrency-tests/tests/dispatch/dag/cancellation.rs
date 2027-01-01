//! Exercise the same admission and drain boundaries in each pipe.
use cgp_concurrency::stream::{Inherit, StreamLifecycleComponent};
use cgp_handler::{HandlerRef, HandlerRefComponent};

use super::*;

delegate_components! { Hold { StreamLifecycleComponent: Inherit } }

#[cgp_impl(new Hold)]
impl<T> Handler<Publish, T> for App {
    type Output = Option<u16>;

    async fn handle(&self, _: PhantomData<Publish>, _: T) -> Result<Option<u16>, &'static str> {
        self.starts.set(self.starts.get() + 1);
        self.gate.recv().await.unwrap();
        Err("rejected")
    }
}

#[cgp_impl(Hold)]
impl<T> HandlerRef<Publish, T> for App {
    type Output = bool;

    async fn handle_ref(&self, tag: PhantomData<Publish>, input: &T) -> Result<bool, &'static str> {
        Hold::handle(self, tag, input)
            .await
            .map(|row| row.is_some())
    }
}

type Limit = UseField<Symbol!("max_parallelism")>;
type Work = Map<Hold, Limit>;
type Select = FilterMap<Hold, Limit>;
type Copies = ParallelHandlers<Product![ReturnInput, ReturnInput]>;

// These contracts exercise the selected policy with a concrete source and error.
check_components! {
    #[check_trait(MapPolicy)]
    <'a> stream::PreparedMap<'a, App, Publish, Hold, ()> {
        stream::StreamCancellationComponent: (futures_lite::stream::Once<u16>, &'static str, ()),
    }
    #[check_trait(GraphLifecycle)]
    #[check_providers(Check, ParallelHandlers<Product![ReturnInput,Check]>)]
    App { stream::StreamLifecycleComponent: () }
    #[check_trait(SourcePolicy)]
    () { stream::StreamCancellationComponent: (futures_lite::stream::Once<u16>, &'static str, ()) }
}

// Provider existence alone would allow an accidental downgrade to Inherit.
const _: () = {
    fn policy<Job, Lifecycle, Dispatch>()
    where
        Job: stream::StreamLifecycle<App, Lifecycle = Lifecycle, Dispatch = Dispatch>,
    {
    }
    let _ = policy::<
        Keep<cgp_handler::PromoteRef<Check>>,
        stream::WatchCancellation,
        stream::CallHandler,
    >;
    let _ = policy::<
        PipeHandlers<Product![ReturnInput, Copies]>,
        stream::Inherit,
        stream::RunPipe<ReturnInput, Copies>,
    >;
    let _ = policy::<Hold, stream::Inherit, stream::CallHandler>;
    let _ = policy::<Check, stream::WatchCancellation, stream::CallHandler>;
    let _ =
        policy::<Copies, stream::Inherit, stream::RunBranches<Product![ReturnInput, ReturnInput]>>;
    let _ = policy::<
        ParallelHandlers<Product![ReturnInput, Check]>,
        stream::WatchCancellation,
        stream::RunBranches<Product![ReturnInput, Check]>,
    >;
};

macro_rules! attach {
    ($feed:ty, $direct:expr, $app:expr, $input:expr) => {
        if $direct {
            <$feed>::compute(&&$app, TAG, ())
                .attach($input)
                .left_stream()
        } else {
            <$feed>::stream(&$app, TAG, $input).right_stream()
        }
    };
}

macro_rules! lifecycle {
    ($name:ident, $($stage:ty),+) => {
        mod $name {
            use super::*;
            type Feed = PipeHandlers<Product![$($stage),+]>;

            #[test]
            fn stop_during_a_pull_skips_all_queued_calls_and_leaves_the_tail() {
                for direct in [true, false] {
                    for cancel_at in [1, 2] {
                        let (mut app, _release) = app();
                        app.max_parallelism = NonZeroUsize::new(2).unwrap();
                        let mut source = stream::iter([1_u16, 2, 3]);
                        let input = (&mut source).inspect(|&n| {
                            if n == cancel_at {
                                app.cancel.request_cancel();
                            }
                        });
                        let rows = attach!(Feed, direct, app, input);
                        let expected = vec![Err("cancelled"); usize::from(cancel_at)];
                        assert_eq!(ready(rows.collect::<Vec<_>>()), expected);
                        assert_eq!(app.starts.get(), 0);
                        assert_eq!(ready(source.next()), Some(cancel_at + 1));
                    }
                }
            }

            #[test]
            fn stop_wakes_an_idle_read_without_pulling_again() {
                for direct in [true, false] {
                    let (app, _release) = app();
                    let (sender, source) = bounded::<u16>(1);
                    let mut source = pin!(source);
                    {
                        let mut rows = pin!(attach!(Feed, direct, app, source.as_mut()));
                        let mut read = pin!(rows.next());
                        let wake = try_finish(read.as_mut()).unwrap_err();
                        wake.assert_triggered_by(|| app.cancel.request_cancel());
                        sender.try_send(7_u16).unwrap();
                        assert_eq!(ready(read), None);
                    }
                    assert_eq!(source.try_recv(), Ok(7));
                    assert_eq!(app.starts.get(), 0);
                }
            }

            #[test]
            fn stop_during_a_call_drains_it_and_preserves_its_error() {
                for direct in [true, false] {
                    let (app, release) = app();
                    let mut source = stream::iter([1_u16, 2]);
                    {
                        let mut rows = pin!(attach!(Feed, direct, app, &mut source));
                        assert!(try_finish(pin!(rows.next())).is_err());
                        assert_eq!(app.starts.get(), 1);
                        app.cancel.request_cancel();
                        let wake = try_finish(pin!(rows.next())).expect_err("still draining");
                        wake.assert_triggered_by(|| release.try_send(()).unwrap());
                        assert_eq!(ready(rows.next()), Some(Err("rejected")));
                        assert_eq!(ready(rows.next()), None);
                    }
                    assert_eq!(ready(source.next()), Some(2));
                }
            }
        }
    };
}

lifecycle!(map_graph, Work, Preserve);
lifecycle!(map_group_graph, Work, Copies, Preserve);
lifecycle!(group_map_graph, Copies, Work, Preserve);
lifecycle!(graph_map_group, Preserve, Work, Copies);
lifecycle!(filter_map_graph, Select, Preserve);
lifecycle!(filter_group_graph, Filter<Hold, Limit>, Copies, Preserve);
lifecycle!(repeated_maps, Work, InspectResult, Preserve);
lifecycle!(graph_group_map, Preserve, Copies, Work);

type Buffered = Queue<Work, InspectResult, Limit>;
lifecycle!(queue_graph, Buffered, Preserve);
lifecycle!(queue_group_graph, Buffered, Copies, Preserve);
lifecycle!(queued_group_before_graph, Queue<Work, Copies, Limit>, Preserve);
lifecycle!(fused_map, Copies, Fuse, Work, Fuse, Preserve);
lifecycle!(fused_selection, Copies, Fuse, Select, Fuse, Preserve);
lifecycle!(fused_filter, Copies, Fuse, Filter<Hold, Limit>, Fuse, Preserve);

type Continue = PipeHandlers<Product![stream::DrainResults, Preserve]>;

#[test]
fn cancellation_inside_an_idle_pull_needs_no_further_source_wake() {
    for direct in [true, false] {
        let (app, _release) = app();
        let pulled = Cell::new(false);
        let input = futures_util::stream::poll_fn(|_| {
            assert!(!pulled.replace(true), "polled again after cancellation");
            app.cancel.request_cancel();
            core::task::Poll::<Option<u16>>::Pending
        });
        let mut rows = pin!(attach!(Preserve, direct, app, input));
        assert_eq!(ready(rows.next()), None);
        assert!(pulled.get());
    }
}

#[test]
fn consecutive_live_stages_stop_an_idle_read_without_pulling_again() {
    for direct in [true, false] {
        let (app, _release) = app();
        let (sender, source) = bounded(1);
        let mut source = pin!(source);
        {
            let first = attach!(Check, direct, app, source.as_mut());
            let mut rows = pin!(attach!(Continue, direct, app, first));
            let mut read = pin!(rows.next());
            let wake = try_finish(read.as_mut()).unwrap_err();
            wake.assert_triggered_by(|| app.cancel.request_cancel());
            sender.try_send(Ok(1)).unwrap();
            assert_eq!(ready(read), None);
        }
        assert_eq!(source.try_recv(), Ok(Ok(1)));
    }
}

#[test]
fn the_queue_passes_ordinary_errors_as_data_before_a_group() {
    type Buffered = Queue<super::Recheck, InspectResult, Limit>;
    type Feed = PipeHandlers<Product![Buffered, ParallelHandlers<Product![ReturnInput]>]>;
    for direct in [true, false] {
        let (app, _release) = app();
        let rows = attach!(Feed, direct, app, stream::iter([Err("decode"), Ok(2)]));
        assert_eq!(
            ready(rows.collect::<Vec<_>>()),
            [Ok(product![Ok(Err("malformed"))]), Ok(product![Ok(Ok(3))])]
        );
    }
}

#[test]
fn an_exhausted_graph_releases_intake_to_the_next_native_source() {
    for direct in [true, false] {
        let (app, _release) = app();
        let (send, tail) = bounded(1);
        let mut tail = pin!(tail);
        {
            let first = attach!(Preserve, direct, app, stream::once(1_u8));
            let mut rows = pin!(attach!(Preserve, direct, app, first.chain(tail.as_mut())));
            assert_eq!(ready(rows.next()), Some(Ok(Ok(1))));
            let mut read = pin!(rows.next());
            let wake = try_finish(read.as_mut()).unwrap_err();
            wake.assert_triggered_by(|| app.cancel.request_cancel());
            send.try_send(Ok(2)).unwrap();
            assert_eq!(ready(read), None);
        }
        assert_eq!(tail.try_recv(), Ok(Ok(2)));
    }
}

#[test]
fn a_graph_in_a_filter_map_wakes_an_idle_read_and_leaves_late_input() {
    type Feed = FilterMap<Preserve, Limit>;
    for direct in [true, false] {
        let (app, _release) = app();
        let (send, source) = bounded::<Option<u8>>(1);
        let mut source = pin!(source);
        {
            let mut rows = pin!(attach!(Feed, direct, app, source.as_mut()));
            let mut read = pin!(rows.next());
            let wake = try_finish(read.as_mut()).unwrap_err();
            wake.assert_triggered_by(|| app.cancel.request_cancel());
            send.try_send(Some(7)).unwrap();
            assert_eq!(ready(read), None);
        }
        assert_eq!(source.try_recv(), Ok(Some(7)));
    }
}

#[test]
fn a_live_graph_after_an_ordinary_item_keeps_its_active_job() {
    for direct in [true, false] {
        let (app, release) = app();
        let mut source = stream::iter([Ok(1), Ok(2)]);
        let graph = attach!(Check, direct, app, &mut source);
        let input = stream::once(Ok(0)).chain(graph);
        {
            let mut rows = pin!(attach!(Continue, direct, app, input));
            assert_eq!(ready(rows.next()), Some(Ok(Ok(0))));
            cancel_during_job(&app, release, rows);
        }
        assert_eq!(ready(source.next()), Some(Ok(2)));
    }
}

#[test]
fn an_inline_queue_accepts_a_group_on_either_side() {
    type Identity = Map<ReturnInput, Limit>;
    type Before = Queue<Copies, Identity, Limit>;
    type After = Queue<Identity, Copies, Limit>;
    type Both = Queue<Copies, Copies, Limit>;
    let (app, _release) = app();
    macro_rules! check {
        ($queue:ty, $expected:expr) => {{
            let mut connection = pin!(<$queue>::start(&app, TAG, stream::once(7_u8)));
            let expected = vec![$expected];
            assert_eq!(ready(connection.as_mut().collect::<Vec<_>>()), expected);
            assert_eq!(ready(connection.wait()), Some(ConnectionOutcome::Drained));
            for direct in [true, false] {
                let rows = attach!($queue, direct, app, stream::once(7_u8));
                assert_eq!(ready(rows.collect::<Vec<_>>()), expected);
            }
        }};
    }
    check!(Before, Ok(Ok(product![7, 7])));
    check!(After, Ok(product![Ok(7), Ok(7)]));
    check!(Both, Ok(product![Ok(product![7, 7]), Ok(product![7, 7])]));
}

#[test]
fn a_graph_predicate_stops_before_a_ready_item() {
    #[cgp_impl(new Accept)]
    impl Handler<Publish, &u8> for App {
        type Output = bool;
        async fn handle(&self, _: PhantomData<Publish>, _: &u8) -> Result<bool, &'static str> {
            Ok(true)
        }
    }
    type Predicate = DagHandlers<Graph![Product![Accept], Product![]]>;
    type Kept = Filter<cgp_handler::PromoteRef<Predicate>, Limit>;
    for direct in [true, false] {
        let (app, _release) = app();
        let mut source = stream::iter([1u8, 2]);
        {
            let mut rows = pin!(attach!(Kept, direct, app, &mut source));
            assert_eq!(ready(rows.next()), Some(Ok(1)));
            app.cancel.request_cancel();
            assert_eq!(ready(rows.next()), None);
        }
        assert_eq!(ready(source.next()), Some(2));
    }
}
