//! The direct graph API under inline, local and worker execution.
mod lifecycle;
mod nested;
mod parallel;

use core::pin::{Pin, pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use async_channel::{Sender, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_util::future::{Either, select};

use crate::graph_executors::graph_executors;

#[cgp_impl(new CountStart)]
impl Handler<(), Arc<AtomicUsize>>
where
    Self: HasErrorType<Error = String>,
{
    type Output = ();
    async fn handle(&self, _: PhantomData<()>, starts: Arc<AtomicUsize>) -> Result<(), String> {
        starts.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: Send + Sync] (crate::executor::App<Arc<R>>, (), Arc<AtomicUsize>) for CountStart);

async fn invalid_graphs<App>(app: &App, runner_calls: &AtomicUsize)
where
    App: CanRunHandlerGraph<Error = String>,
    App::Executor: ExecuteGraph<App>,
    Supplied<Arc<AtomicUsize>>: RegisterNode<App, (), CountStart, Output = Arc<AtomicUsize>>,
{
    let starts = Arc::new(AtomicUsize::new(0));
    for cancelled in [false, true] {
        for invalid in [
            GraphError::ZeroLimit,
            GraphError::Cycle,
            GraphError::UnknownNode(1),
            GraphError::ForeignNode(0),
        ] {
            let mut graph = HandlerGraph::<App>::new();
            let root = graph.root::<CountStart, _>(starts.clone());
            let limit = usize::from(invalid != GraphError::ZeroLimit);
            let mut other = HandlerGraph::<App>::new();
            let requested = match invalid {
                GraphError::ForeignNode(_) => other.root::<CountStart, _>(starts.clone()),
                GraphError::Cycle => {
                    // This cycle is disconnected from the valid output being requested.
                    let cycle = graph.root::<CountStart, _>(starts.clone());
                    graph.order(cycle.id(), cycle.id());
                    root
                }
                GraphError::UnknownNode(i) => {
                    graph.order(root.id(), graph.node_id(i));
                    root
                }
                GraphError::ZeroLimit => root,
            };
            if cancelled {
                graph.cancellation_token().request_cancel();
            }
            assert_eq!(
                graph.run(app, limit, requested).await,
                Err(GraphRunError::Invalid(invalid))
            );
        }
    }
    let mut graph = HandlerGraph::<App>::new();
    let root = graph.root::<CountStart, _>(starts.clone());
    graph.cancellation_token().request_cancel();
    assert_eq!(graph.run(app, 1, root).await, Err(GraphRunError::Cancelled));
    assert_eq!(starts.load(Ordering::Relaxed), 0);
    assert_eq!(runner_calls.load(Ordering::Relaxed), 0);

    let mut valid = HandlerGraph::<App>::new();
    let output = valid.root::<CountStart, _>(starts.clone());
    valid.run(app, 1, output).await.unwrap();
    assert_eq!(starts.load(Ordering::Relaxed), 1);
}

// Keep polling the owner while a node or its destructor signals the observer.
async fn while_pending<F: Future, T>(run: Pin<&mut F>, receipt: impl Future<Output = T>) -> T {
    match select(run, pin!(receipt)).await {
        Either::Right((value, _)) => value,
        Either::Left(_) => panic!("graph returned before the expected receipt"),
    }
}

type Node = Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

#[cgp_impl(new AwaitNode)]
impl Handler<(), Node>
where
    Self: HasErrorType<Error = String>,
{
    type Output = ();
    async fn handle(&self, _: PhantomData<()>, work: Node) -> Result<(), String> {
        work.await
    }
}

#[cgp_impl(new RecordRead)]
impl Handler<(), Arc<Sender<()>>>
where
    Self: HasErrorType<Error = String>,
{
    type Output = Weak<Sender<()>>;
    async fn handle(
        &self,
        _: PhantomData<()>,
        value: Arc<Sender<()>>,
    ) -> Result<Self::Output, String> {
        value.try_send(()).unwrap();
        Ok(Arc::downgrade(&value))
    }
}

#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: Send + Sync] (crate::executor::App<Arc<R>>, (), Node) for AwaitNode);
#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: Send + Sync] (crate::executor::App<Arc<R>>, (), Arc<Sender<()>>) for RecordRead);

struct Parcel(u8);

async fn output_ownership<App>(app: &App)
where
    App: CanRunHandlerGraph<Error = String>,
    App::Executor: ExecuteGraph<App> + ShareOutput<Sender<()>>,
    Supplied<Parcel>: RegisterNode<App, (), ReturnInput, Output = Parcel>,
    OutputOf<App, Parcel>: RegisterNode<App, (), ReturnInput, Output = Parcel>,
    Supplied<Sender<()>>: RegisterNode<App, (), ReturnInput, Output = Sender<()>>,
    SharedOf<App, Sender<()>>: RegisterNode<App, (), RecordRead, Output = Arc<Sender<()>>>,
    Supplied<Node>: RegisterNode<App, (), AwaitNode, Output = Node>,
{
    let mut graph = HandlerGraph::<App>::new();
    let parcel = graph.root::<ReturnInput, _>(Parcel(42));
    let moved = graph.then::<ReturnInput, _>(parcel);

    let (observed, reads) = bounded(2);
    let output = graph.root::<ReturnInput, _>(observed);
    let spare = graph.share(output);
    let left = graph.then::<RecordRead, _>(spare.clone());
    let right = graph.then::<RecordRead, _>(spare.clone());

    // The caller is the last registered reader of this second sender.
    let (selected, selected_reads) = bounded(1);
    let producer = graph.root::<ReturnInput, _>(selected);
    let selected = graph.share(producer);
    let witness = graph.then::<RecordRead, _>(selected.clone());
    let (start, started) = bounded(1);
    let (finish, finished) = bounded(1);
    let (release, gate) = bounded(1);
    graph.root::<AwaitNode, Node>(Box::pin(async move {
        start.try_send(()).unwrap();
        gate.recv().await.unwrap();
        finish.try_send(()).unwrap();
        Ok(())
    }));

    let mut run = pin!(graph.run(app, 3, product![right, moved, left, selected, witness]));
    while_pending(run.as_mut(), async {
        started.recv().await.unwrap();
        reads.recv().await.unwrap();
        reads.recv().await.unwrap();
        assert!(
            reads.recv().await.is_err(),
            "last registered read retained the sender"
        );
        selected_reads.recv().await.unwrap();
        assert!(
            !selected_reads.is_closed(),
            "requested output was released early"
        );
    })
    .await;
    release.try_send(()).unwrap();
    let product![right, parcel, left, selected, witness] = run.await.unwrap();
    assert_eq!(
        finished.try_recv(),
        Ok(()),
        "unrequested node was still running"
    );
    assert_eq!(parcel.0, 42);
    assert!(Weak::ptr_eq(&left, &right));
    assert!(left.upgrade().is_none());
    assert!(Weak::ptr_eq(&witness, &Arc::downgrade(&selected)));
    drop(selected);
    assert!(selected_reads.recv().await.is_err());
    drop(spare);
}

macro_rules! spawned_failure_case {
    (false) => {};
    (true) => {
        #[test]
        fn node_panic_reaches_the_caller() {
            run(1, async |app| lifecycle::panicking_node(app).await);
        }
    };
}

macro_rules! cases {
    ($spawned:tt, $_worker:literal) => {
        spawned_failure_case!($spawned);

        #[test]
        fn a_parallel_node_reports_failure_only_after_its_branches_finish() {
            run(1, async |app| parallel::error_during_group(app).await);
        }

        #[test]
        fn cancelling_a_child_lets_its_sibling_finish() {
            run(1, async |app| nested::cancel_one_child(app).await);
        }

        #[test]
        fn child_entered_during_parent_drain_starts_no_nodes() {
            run(1, async |app| {
                nested::late_child(app).await;
                assert_eq!(app.runs.load(Ordering::Relaxed), 1, "only the parent ran");
            });
        }

        #[test]
        fn dropping_the_run_releases_each_value_once() {
            run(1, async |app| lifecycle::drop_owner(app, $spawned).await);
        }

        #[test]
        fn first_error_survives_cancellation_and_drain() {
            run(1, async |app| lifecycle::failure_then_cancel(app).await);
        }

        #[test]
        fn early_runner_success_reports_incomplete() {
            run(1, async |app| {
                app.return_early = true;
                lifecycle::incomplete(app).await;
                assert_eq!(app.runs.load(Ordering::Relaxed), 1);
            });
        }

        #[test]
        fn moves_owned_outputs_and_releases_last_shared_read() {
            run(1, async |app| output_ownership(app).await);
        }

        #[test]
        fn invalid_or_cancelled_graph_starts_no_work() {
            run(1, async |app| {
                invalid_graphs(app, &app.runs).await;
                assert_eq!(
                    app.runs.load(Ordering::Relaxed),
                    1,
                    "only the valid control should run"
                );
            });
        }
    };
}

graph_executors!(cases);
