//! Exercise the same source boundaries on every executor.
use cgp_handler::{HandlerRef, HandlerRefComponent};

use super::*;

type Check = DagHandlers<Graph![Product![Score<0>], Product![]]>;
type Group = PipeHandlers<Product![Echo, ParallelHandlers<Product![Score<0>]>]>;
type Mapped = PipeHandlers<Product![Echo, Map<Score<0>>]>;
type Continue = PipeHandlers<Product![stream::DrainResults, Echo]>;
type ResumeMap = PipeHandlers<Product![stream::DrainResults, Map<Echo>]>;

delegate_components! { Inspect { StreamLifecycleComponent: stream::WatchCancellation } }

#[cgp_impl(new Inspect)]
impl HandlerRef<(), u8>
where
    Self: HasErrorType<Error = String>,
{
    type Output = bool;
    async fn handle_ref(&self, _: PhantomData<()>, _: &u8) -> Result<bool, String> {
        Ok(true)
    }
}

#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: Send + Sync] (ExecutorApp<Arc<R>>, (), u8) for Keep<Inspect>);

#[derive(Clone, Copy)]
enum Attachment {
    Owned,
    Direct,
    Lazy,
}
use Attachment::*;

macro_rules! graph_map {
    ($job:ty, $path:expr, $app:expr, $source:expr) => {{
        let app = &*$app;
        match $path {
            Owned => Map::<$job>::owned(app.clone(), PhantomData::<()>)
                .attach($source)
                .boxed_local(),
            Direct | Lazy => {
                attach!(Map<$job>, matches!($path, Direct), app, $source).boxed_local()
            }
        }
    }};
}

macro_rules! cases {
    ($spawned:literal, $worker:literal) => {
        #[test]
        fn a_filter_uses_its_predicates_stop_policy() {
            for direct in [true, false] {
                run(1, async |app| {
                    let app = &*app;
                    let (send, source) = bounded::<u8>(1);
                    let mut source = pin!(source);
                    {
                        let mut rows = pin!(attach!(Filter<Inspect>, direct, app, source.as_mut()));
                        let mut read = pin!(rows.next());
                        let wake = try_finish(read.as_mut()).unwrap_err();
                        wake.assert_triggered_by(|| app.cancel.request_cancel());
                        send.try_send(7).unwrap();
                        assert_eq!(ready(read), None);
                    }
                    assert_eq!(source.try_recv(), Ok(7));
                });
            }
        }

        #[test]
        fn a_graph_on_either_side_of_a_queue_stops_only_source_reads() {
            type First = Queue<Map<Check>, Map<ReturnInput>>;
            type Last = Queue<Map<Score<0>>, Map<Echo>>;
            for first in [true, false] {
                for path in [Owned, Direct, Lazy] {
                    run(1, async |app| {
                        let app = &*app;
                        let (feed, source) = bounded(2);
                        let active = enqueue(&feed, 1);
                        let tail = enqueue(&feed, 2);
                        macro_rules! rows {
                            ($queue:ty) => {
                                match path {
                                    Owned => <$queue>::start(app, PhantomData::<()>, source)
                                        .boxed_local(),
                                    Direct | Lazy => {
                                        attach!($queue, matches!(path, Direct), app, source)
                                            .boxed_local()
                                    }
                                }
                            };
                        }
                        let mut rows = if first { rows!(First) } else { rows!(Last) };
                        let job = during(rows.next(), active.start($worker)).await;
                        app.cancel.request_cancel();
                        assert!(poll_once(rows.next()).await.is_none());
                        job.finish(Err("late"));
                        let cause = if first { "cancelled" } else { "late" };
                        assert_eq!(rows.next().await, Some(Err(cause.into())));
                        assert_eq!(rows.next().await, None);
                        active.assert_drained(1);
                        assert!(tail.starts.is_empty());
                        assert_eq!(feed.len(), 1);
                    });
                }
            }
        }

        #[test]
        fn a_cancelled_graph_map_never_pulls() {
            for path in [Owned, Direct, Lazy] {
                run(2, async |app| {
                    let mut source = stream::iter([1_u8, 2]);
                    app.cancel.request_cancel();
                    let mut rows = graph_map!(Echo, path, app, &mut source);
                    assert_eq!(rows.next().await, None);
                    drop(rows);
                    assert_eq!(source.next().await, Some(1));
                });
            }
        }

        #[test]
        fn idle_graph_map_wakes_and_leaves_late_input() {
            for path in [Owned, Direct, Lazy] {
                run(2, async |app| {
                    let (send, source) = bounded::<u8>(1);
                    let mut source = pin!(source);
                    let mut rows = graph_map!(Echo, path, app, source.as_mut());
                    let mut read = pin!(rows.next());
                    let wake = try_finish(read.as_mut()).unwrap_err();
                    wake.assert_triggered_by(|| app.cancel.request_cancel());
                    send.try_send(7).unwrap();
                    assert_eq!(ready(read), None);
                    drop(rows);
                    assert_eq!(source.try_recv(), Ok(7));
                });
            }
        }

        #[test]
        fn a_graph_map_drains_its_job_and_skips_the_next_request() {
            for path in [Owned, Direct, Lazy] {
                run(1, async |app| {
                    let app = &*app;
                    let (feed, source) = bounded(2);
                    let active = enqueue(&feed, 1);
                    let tail = enqueue(&feed, 2);
                    let mut rows = graph_map!(Check, path, app, source);
                    let job = during(rows.next(), active.start($worker)).await;
                    app.cancel.request_cancel();
                    assert!(poll_once(rows.next()).await.is_none());
                    job.finish(Err("late"));
                    assert_eq!(rows.next().await, Some(Err("cancelled".into())));
                    assert_eq!(rows.next().await, None);
                    active.assert_drained(1);
                    assert!(tail.starts.is_empty());
                    assert_eq!(feed.len(), 1);
                });
            }
        }

        #[test]
        fn cancellation_between_reads_leaves_a_ready_native_tail() {
            for first in [true, false] {
                for second in [true, false] {
                    run(1, async |app| {
                        let app = &*app;
                        let mut tail = stream::iter([Ok(2_u8), Ok(3)]);
                        {
                            let one = attach!(Echo, first, app, stream::once(1_u8));
                            let mut rows = pin!(attach!(Echo, second, app, one.chain(&mut tail)));
                            assert_eq!(rows.next().await, Some(Ok(Ok(1))));
                            app.cancel.request_cancel();
                            assert_eq!(rows.next().await, None);
                        }
                        assert_eq!(tail.next().await, Some(Ok(2)));
                    });
                }
            }
        }

        #[test]
        fn a_queued_group_keeps_cancellation_ahead_of_late_errors() {
            type Buffered = Queue<Map<Ratings>, Map<ReturnInput>>;
            type Feed = PipeHandlers<Product![Buffered, Echo]>;
            for direct in [true, false] {
                run(1, async |app| {
                    let app = &*app;
                    let (feed, source) = bounded(2);
                    let active = enqueue(&feed, 1);
                    let tail = enqueue(&feed, 2);
                    let mut rows = pin!(attach!(Feed, direct, app, source));
                    let (left, right) = start_scores(rows.next(), &active, $worker).await;
                    app.cancel.request_cancel();
                    left.finish(Err("late"));
                    assert!(poll_once(rows.next()).await.is_none());
                    right.finish(Ok(()));
                    assert_eq!(rows.next().await, Some(Err("cancelled".into())));
                    assert_eq!(rows.next().await, None);
                    active.assert_drained(2);
                    assert!(tail.starts.is_empty());
                    assert_eq!(feed.len(), 1);
                });
            }
        }

        #[test]
        fn a_draining_input_keeps_the_producers_error() {
            type Buffered =
                PipeHandlers<Product![stream::DrainResults, Queue<Map<Echo>, Map<ReturnInput>>]>;
            for path in [Owned, Direct, Lazy] {
                run(1, async |app| {
                    let app = &*app;
                    app.cancel.request_cancel();
                    let accepted = stream::once(Err::<u8, String>("earlier".into()));
                    let mut rows = match path {
                        Owned => Map::<Echo>::owned(app.clone(), PhantomData::<()>)
                            .drain_results()
                            .attach(accepted)
                            .boxed_local(),
                        Direct | Lazy => {
                            attach!(ResumeMap, matches!(path, Direct), app, accepted).boxed_local()
                        }
                    };
                    assert_eq!(rows.next().await, Some(Err("earlier".into())));
                    assert_eq!(rows.next().await, None);
                    if !matches!(path, Owned) {
                        let accepted = stream::once(Err::<u8, String>("buffered".into()));
                        let rows = attach!(Buffered, matches!(path, Direct), app, accepted);
                        assert_eq!(rows.collect::<Vec<_>>().await, [Err("buffered".into())]);
                    }
                });
            }
        }

        #[test]
        fn attached_producer_drains_across_repolls_and_waker_changes() {
            enum Consumer {
                Graph(bool),
                Map(Attachment),
            }
            enum Producer {
                Graph,
                Select,
                Group,
                Map,
            }
            for producer in [
                Producer::Graph,
                Producer::Select,
                Producer::Group,
                Producer::Map,
            ] {
                for first in [true, false] {
                    for second in [
                        Consumer::Map(Direct),
                        Consumer::Map(Lazy),
                        Consumer::Map(Owned),
                        Consumer::Graph(true),
                        Consumer::Graph(false),
                    ] {
                        run(1, async |app| {
                            let app = &*app;
                            let (feed, source) = bounded(2);
                            let active = enqueue(&feed, 1);
                            let tail = enqueue(&feed, 2);
                            let upstream = match producer {
                                Producer::Graph => attach!(Check, first, app, source).boxed_local(),
                                Producer::Select => futures_util::stream::select_all([attach!(
                                    Check, first, app, source
                                )
                                .boxed_local()])
                                .boxed_local(),
                                Producer::Group => attach!(Group, first, app, source)
                                    .map(|r| r.map(|product![score]| score))
                                    .boxed_local(),
                                Producer::Map => attach!(Mapped, first, app, source).boxed_local(),
                            };
                            let mut rows = match second {
                                Consumer::Graph(direct) => {
                                    attach!(Continue, direct, app, upstream).boxed_local()
                                }
                                Consumer::Map(Owned) => {
                                    Map::<Echo>::owned(app.clone(), PhantomData::<()>)
                                        .drain_results()
                                        .attach(upstream)
                                        .boxed_local()
                                }
                                Consumer::Map(path) => {
                                    attach!(ResumeMap, matches!(path, Direct), app, upstream)
                                        .boxed_local()
                                }
                            };
                            let job = during(rows.next(), active.start($worker)).await;
                            assert!(poll_once(rows.next()).await.is_none());
                            app.cancel.request_cancel();
                            assert!(poll_once(rows.next()).await.is_none());
                            job.finish(Ok(()));
                            assert_eq!(rows.next().await, Some(Err("cancelled".into())));
                            assert_eq!(rows.next().await, None);
                            active.assert_drained(1);
                            assert!(tail.starts.is_empty());
                            assert_eq!(feed.len(), 1);
                        });
                    }
                }
            }
        }
    };
}

crate::bindings::all_executors!(cases);
