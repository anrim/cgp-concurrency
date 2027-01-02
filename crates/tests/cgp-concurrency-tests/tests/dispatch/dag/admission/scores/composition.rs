//! Compose score graphs and parallel checks on the same gated requests.
macro_rules! attach {
    ($stage:ty, $direct:expr, $app:expr, $source:expr) => {{
        let tag = PhantomData::<()>;
        if $direct {
            <$stage>::compute(&$app, tag, ())
                .attach($source)
                .left_stream()
        } else {
            <$stage>::stream($app, tag, $source).right_stream()
        }
    }};
}

mod lifecycle;

use cgp::component::UseContext;
use cgp_handler::{Computer, ComputerComponent, PipeHandlers};

use super::*;
use crate::bindings::InlineApp;
#[cfg(any(feature = "tokio", feature = "smol"))]
use crate::executor::App as ExecutorApp;

#[cgp_impl(Score<N>)]
impl<const N: u8> Handler<(), Result<Input, String>>
where
    Self: HasErrorType<Error = String>,
{
    type Output = u8;

    async fn handle(
        &self,
        tag: PhantomData<()>,
        item: Result<Input, String>,
    ) -> Result<u8, String> {
        Score::<N>::handle(self, tag, item?).await
    }
}

#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler! {
    [R: Send + Sync, const N: u8] ExecutorApp<Arc<R>> => Score<N> {
        ((), Input),
        ((), Result<Input, String>),
    }
}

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
type Echo = DagHandlers<Graph![Product![Collect], Product![]; name = Symbol!("echo")], UseContext>;
type PrimaryFirst = DagHandlers<Graph![Roles, Edges; name = Symbol!("scores")], UseContext>;
type BackupFirst = DagHandlers<Graph![Nodes, Reverse]>;
type Pipe = PipeHandlers<Product![Echo, BackupFirst]>;
type Both = ParallelHandlers<Product![Echo, PrimaryFirst]>;
type Preview = PipeHandlers<Product![Both, Echo]>;
type Ratings = ParallelHandlers<Product![Score<0>, Score<1>]>;
type EchoRatings = PipeHandlers<Product![Ratings, Echo]>;
type MappedRatings = PipeHandlers<Product![Ratings, Map<ReturnInput>, Echo]>;
type Overlap = PipeHandlers<Product![Map<Ratings>, Echo]>;
type Wrapped = PipeHandlers<Product![ReturnInput, Ratings]>;
type WrappedMap = PipeHandlers<Product![Map<Wrapped>, Echo]>;
type Nested = PipeHandlers<Product![ParallelHandlers<Product![Ratings]>, Echo]>;
type Rated = PipeHandlers<Product![Echo, Ratings, Echo]>;
type Evaluate = DagHandlers<Graph![Product![Score<0>, Score<1>, Score<2>], Product![]]>;
type Copies = ParallelHandlers<Product![ReturnInput, ReturnInput]>;
type Report = PipeHandlers<Product![Evaluate, Copies]>;

check_components! {
    #[check_providers(Both, Evaluate)]
    InlineApp { HandlerComponent: ((), Input) }
    #[check_trait(CheckRatingInput)]
    #[check_providers(Ratings)]
    InlineApp { HandlerComponent: [((), Input), ((), Result<Input, String>)] }
    #[check_trait(CheckParallelStreams)]
    #[check_providers(Both, Ratings, Preview, Report, Rated, MappedRatings, Overlap, WrappedMap, Nested)]
    <'a> &'a InlineApp { ComputerComponent: ((), ()) }
}

// An ordinary map can submit the entire group. A cancellable map observes the join itself.
#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (ExecutorApp<Arc<R>>, (), Input) for Ratings);

#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler! {
    [R: CanSpawnTask + Send + Sync + 'static] ExecutorApp<Arc<R>> => Wrapped {
        ((), Input),
        ((), Result<Input, String>),
    }
}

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
        fn queue_stops_at_the_source_and_drains_an_active_map() {
            type Buffered = stream::Queue<Map<Score<0>>, Map<ReturnInput>>;
            type Feed = PipeHandlers<Product![Buffered, Echo]>;
            for direct in [true, false] {
                run(1, async |app| {
                    let app = &*app;
                    let tag = PhantomData::<()>;
                    let (feed, source) = bounded(2);
                    let first = enqueue(&feed, 1);
                    let next = enqueue(&feed, 2);
                    let rows = if direct {
                        Feed::compute(&app, tag, ()).attach(source).left_stream()
                    } else {
                        Feed::stream(app, tag, source).right_stream()
                    };
                    let mut rows = pin!(rows);
                    let active = during(rows.next(), first.start($worker)).await;
                    app.cancel.request_cancel();
                    assert!(poll_once(rows.next()).await.is_none());
                    active.finish(Err("active"));
                    assert_eq!(rows.next().await, Some(Err("active".into())));
                    assert_eq!(rows.next().await, None);
                    first.assert_drained(1);
                    assert!(next.starts.is_empty());
                    assert_eq!(feed.len(), 1);
                });
            }
        }

        #[test]
        fn both_branches_receive_an_ordinary_graph_error() {
            run(1, async |app| {
                let (feed, source) = bounded(1);
                let probe = enqueue(&feed, 1);
                let mut rows = pin!(Report::stream(app, PhantomData::<()>, source));
                during(rows.next(), probe.start($worker))
                    .await
                    .finish(Err("draft"));
                let draft = Err(String::from("draft"));
                assert_eq!(rows.next().await, Some(Ok(product![draft.clone(), draft])));
                probe.assert_drained(1);
            });
        }

        #[test]
        fn cancellation_skips_the_group_and_keeps_the_first_graph_cause() {
            for cancel in [CancelAt::BeforeFailure, CancelAt::DuringDrain] {
                run(1, async |app| {
                    app.max_parallelism = NonZeroUsize::new(2).unwrap();
                    let (feed, source) = bounded(2);
                    let probe = enqueue(&feed, 1);
                    let _next = enqueue(&feed, 2);
                    let app = &*app;
                    let plan = Report::compute(&app, PhantomData::<()>, ());
                    let mut rows = pin!(plan.attach(source));
                    first_cause(
                        async { rows.next().await.unwrap() },
                        probe,
                        &app.cancel,
                        cancel,
                        $worker,
                    )
                    .await;
                    assert_eq!(rows.next().await, None);
                    assert_eq!(feed.len(), 1);
                });
            }
        }

        #[test]
        fn a_following_graph_waits_for_both_started_branches_on_cancel() {
            run(1, async |app| {
                let (feed, source) = bounded(2);
                let probe = enqueue(&feed, 1);
                let _next = enqueue(&feed, 2);
                let mut source = pin!(source);
                let mut rows = pin!(Rated::stream(app, PhantomData::<()>, source.as_mut()));
                let (left, right) = start_scores(rows.next(), &probe, $worker).await;
                app.cancel.request_cancel();
                right.release.try_send(Ok(())).unwrap();
                during(rows.next(), right.release.closed()).await;
                assert!(poll_once(rows.next()).await.is_none());
                left.finish(Ok(()));
                assert_eq!(rows.next().await, Some(Err("cancelled".into())));
                probe.assert_drained(2);
                assert_eq!(rows.next().await, None);
                assert_eq!(feed.len(), 1);
            });
        }

        #[test]
        fn a_running_group_keeps_the_first_cause_as_its_peer_drains() {
            enum Path {
                Before,
                BeforeMap,
                Between,
                Mapped,
                Wrapped,
                Owned,
                Nested,
            }
            for path in [
                Path::Before,
                Path::BeforeMap,
                Path::Between,
                Path::Mapped,
                Path::Wrapped,
                Path::Owned,
                Path::Nested,
            ] {
                for direct in [true, false] {
                    for cancel in [CancelAt::BeforeFailure, CancelAt::DuringDrain] {
                        run(1, async |app| {
                            let (feed, source) = bounded(2);
                            let probe = enqueue(&feed, 1);
                            let _next = enqueue(&feed, 2);
                            let app = &*app;
                            // Compare the terminal cause across different product shapes.
                            let mut rows = match path {
                                Path::Owned => {
                                    Map::<Wrapped>::owned(app.clone(), PhantomData::<()>)
                                        .drain_results()
                                        .attach(attach!(Echo, direct, app, source))
                                        .map(|row| row.map(|_| ()))
                                        .boxed_local()
                                }
                                Path::Wrapped => attach!(WrappedMap, direct, app, source)
                                    .map(|row| row.map(|_| ()))
                                    .boxed_local(),
                                Path::Nested => attach!(Nested, direct, app, source)
                                    .map(|row| row.map(|_| ()))
                                    .boxed_local(),
                                Path::Mapped => attach!(Overlap, direct, app, source)
                                    .map(|row| row.map(|_| ()))
                                    .boxed_local(),
                                Path::Before => attach!(EchoRatings, direct, app, source)
                                    .map(|row| row.map(|_| ()))
                                    .boxed_local(),
                                Path::Between => attach!(Rated, direct, app, source)
                                    .map(|row| row.map(|_| ()))
                                    .boxed_local(),
                                Path::BeforeMap => attach!(MappedRatings, direct, app, source)
                                    .map(|row| row.map(|_| ()))
                                    .boxed_local(),
                            };
                            let (left, right) = start_scores(rows.next(), &probe, $worker).await;
                            if matches!(cancel, CancelAt::BeforeFailure) {
                                app.cancel.request_cancel();
                                assert!(poll_once(rows.next()).await.is_none());
                            }
                            // A worker can close its gate before publishing the error to the join.
                            let wake = cgp_concurrency_tests::join_notification(&mut rows.next());
                            right.finish(Err("first"));
                            wake.recv().await.unwrap();
                            assert!(poll_once(rows.next()).await.is_none());
                            app.cancel.request_cancel();
                            left.finish(Err("late"));
                            let cause = if matches!(cancel, CancelAt::BeforeFailure) {
                                "cancelled"
                            } else {
                                "first"
                            };
                            assert_eq!(rows.next().await, Some(Err(cause.into())));
                            probe.assert_drained(2);
                            assert_eq!(rows.next().await, None);
                            assert_eq!(feed.len(), 1);
                        });
                    }
                }
            }
        }

        #[test]
        fn direct_attachment_passes_scores_between_graphs() {
            run(1, async |app| {
                let tag = PhantomData::<()>;
                let app = &*app;
                let (input, probe) = request(7);
                let mut rated = pin!(Rated::compute(&app, tag, ()).attach(stream::once(input)));
                assert_eq!(
                    finish_scores(rated.next(), probe, $worker).await,
                    Some(Ok(Ok(product![7, 8])))
                );
            });
        }

        #[test]
        fn a_graph_receives_a_group_error_then_the_next_product() {
            run(1, async |app| {
                let app = &*app;
                let (feed, source) = bounded(2);
                let [a, b] = [7, 8].map(|id| enqueue(&feed, id));
                let plan = EchoRatings::compute(&app, PhantomData::<()>, ());
                let mut rows = pin!(plan.attach(source));
                let (left, right) = start_scores(rows.next(), &a, $worker).await;
                left.finish(Err("draft"));
                right.finish(Ok(()));
                assert_eq!(rows.next().await, Some(Ok(Err("draft".into()))));
                a.assert_drained(2);
                assert_eq!(
                    finish_scores(rows.next(), b, $worker).await,
                    Some(Ok(Ok(product![8, 9])))
                );
            });
        }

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
                    let mut rows = pin!(Ratings::stream(app, PhantomData::<()>, source.as_mut()));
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
