use core::cell::{Cell, RefCell};
use core::future::ready;
use core::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;

use async_channel::{Receiver, Sender, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::try_finish;
use futures_lite::future::block_on;

mod properties;

#[derive(Default)]
struct App {
    scope_bindings: Cell<usize>,
    runner_calls: Cell<usize>,
    started: RefCell<Vec<usize>>,
    finished: RefCell<Vec<usize>>,
}

impl HasErrorType for App {
    type Error = ();
}

#[cgp_impl(new TraceRun)]
impl HandlerGraphRunner for App {
    type Scope = TraceRun;

    fn run_validated_graph(
        &self,
        graph: &mut ValidatedGraph<'_, ()>,
    ) -> impl Future<Output = Result<(), ()>> {
        self.runner_calls.set(self.runner_calls.get() + 1);
        RunDependencyGraph::run_validated_graph(self, graph)
    }
}

impl GraphScopeBinding<App> for TraceRun {
    fn bind<'a>(app: &'a App, _: &CancellationToken) -> impl core::borrow::Borrow<App> + 'a {
        app.scope_bindings.set(app.scope_bindings.get() + 1);
        app
    }
}

delegate_and_check_components! {
    App {
        AsyncExecutorComponent: InlineExecution,
        HandlerGraphRunnerComponent: TraceRun,
    }
}

#[cgp_impl(new CountStart)]
#[use_type(HasErrorType.Error)]
impl Handler<(), Rc<Cell<usize>>> {
    type Output = usize;

    // Detect even a call that constructs the future and never polls it.
    fn handle(
        &self,
        _: PhantomData<()>,
        calls: Rc<Cell<usize>>,
    ) -> impl Future<Output = Result<usize, Error>> {
        calls.set(calls.get() + 1);
        ready(Ok(calls.get()))
    }
}

#[test]
fn extend_an_owned_inline_graph_with_a_shorter_borrow() {
    fn base() -> HandlerGraph<'static, App> {
        let mut graph = HandlerGraph::new();
        graph.root::<ReturnInput, _>(42);
        graph
    }

    let text = String::from("borrowed");
    let mut graph = base();
    let output = graph.root::<ReturnInput, _>(text.as_str());
    assert_eq!(
        block_on(graph.run(&App::default(), 1, output)),
        Ok("borrowed")
    );
}

#[test]
fn registers_distinct_nodes_and_validates_without_starting_handlers() {
    let calls = Rc::new(Cell::new(0));
    let mut graph = HandlerGraph::<App>::new();
    let first = graph.root::<CountStart, _>(calls.clone());
    let second = graph.root::<CountStart, _>(calls.clone());
    assert_ne!(first.id(), second.id());

    // The third node waits for both roots, and gets its value from the first.
    graph.order(second.id(), graph.node_id(2));
    let dependent = graph.then::<ReturnInput, usize>(first);
    assert_eq!(dependent.id(), graph.node_id(2));
    assert_eq!(Rc::strong_count(&calls), 3);
    assert_eq!(calls.get(), 0);
    assert_eq!(graph.validate(2), Ok(()));
    assert_eq!(calls.get(), 0);
    drop(graph);
    assert_eq!(Rc::strong_count(&calls), 1);
}

fn rejects_before_root(
    build: impl FnOnce(&mut HandlerGraph<App>),
    limit: usize,
    error: GraphError,
) {
    let calls = Rc::new(Cell::new(0));
    let mut graph = HandlerGraph::<App>::new();
    graph.root::<CountStart, _>(calls.clone());
    build(&mut graph);
    assert_eq!(graph.validate(limit), Err(error));
    let app = App::default();
    assert_eq!(
        block_on(crate::first_response(
            cgp_concurrency::stream::once(graph),
            |graph| graph.run(&app, limit, product![])
        )),
        Err(GraphRunError::Invalid(error))
    );
    assert_eq!(app.runner_calls.get(), 0);
    assert_eq!(calls.get(), 0);
}

#[test]
fn rejects_unknown_ordering_endpoints_before_root() {
    for (from, to) in [(9, 1), (1, 9)] {
        rejects_before_root(
            |graph| {
                graph.root::<ReturnInput, _>(());
                graph.order(graph.node_id(from), graph.node_id(to));
            },
            1,
            GraphError::UnknownNode(9),
        );
    }
}

#[test]
fn rejects_foreign_ordering_and_value_edges_before_root() {
    // Index zero exists in both graphs. The foreign handle outlives its graph.
    let foreign = HandlerGraph::<App>::new().root::<ReturnInput, _>(42);
    for foreign_first in [true, false] {
        rejects_before_root(
            |graph| {
                let local = graph.root::<ReturnInput, _>(());
                if foreign_first {
                    graph.order(foreign.id(), local.id());
                } else {
                    graph.order(local.id(), foreign.id());
                }
            },
            1,
            GraphError::ForeignNode(0),
        );
    }
    rejects_before_root(
        |graph| {
            graph.then::<ReturnInput, _>(foreign);
        },
        1,
        GraphError::ForeignNode(0),
    );
}

#[test]
fn rejects_disconnected_cycle_before_root() {
    rejects_before_root(
        |graph| {
            let producer = graph.root::<ReturnInput, _>(7);
            let id = producer.id();
            let consumer = graph.then::<ReturnInput, _>(producer);
            graph.order(consumer.id(), id);
        },
        2,
        GraphError::Cycle,
    );
}

#[test]
fn rejects_zero_limit_before_root() {
    rejects_before_root(|_| {}, 0, GraphError::ZeroLimit);
}

#[test]
fn cancelling_before_first_poll_validates_before_binding_or_running() {
    for (limit, error) in [
        (1, GraphRunError::Cancelled),
        (0, GraphRunError::Invalid(GraphError::ZeroLimit)),
    ] {
        let app = App::default();
        let calls = Rc::new(Cell::new(0));
        let mut graph = HandlerGraph::new();
        let output = graph.root::<CountStart, _>(calls.clone());
        let mut run = graph.run(&app, limit, output);
        assert_eq!(block_on(run.cancel()), Err(error));
        assert_eq!(app.scope_bindings.get(), 0);
        assert_eq!(app.runner_calls.get(), 0);
        assert_eq!(calls.get(), 0);
    }
}

#[test]
fn validates_requested_outputs_before_calling_provider() {
    for cancel in [false, true] {
        let app = App::default();
        let mut graph = HandlerGraph::<App>::new();
        let local = graph.root::<ReturnInput, _>(1);
        let foreign = HandlerGraph::<App>::new().root::<ReturnInput, _>(2);
        let mut run = graph.run(&app, 1, product![local, foreign]);
        if cancel {
            run.cancel();
        }
        assert_eq!(
            block_on(run),
            Err(GraphRunError::Invalid(GraphError::ForeignNode(0)))
        );
        assert_eq!(app.scope_bindings.get(), 0);
        assert_eq!(app.runner_calls.get(), 0);
    }
}

#[test]
fn rejects_foreign_shared_inputs_and_requests_before_starting_work() {
    let foreign = HandlerGraph::<App>::new()
        .root::<ReturnInput, _>(42)
        .share();
    rejects_before_root(
        |graph| {
            graph.then::<ReturnInput, _>(foreign.clone());
        },
        1,
        GraphError::ForeignNode(0),
    );

    let app = App::default();
    let calls = Rc::new(Cell::new(0));
    let mut graph = HandlerGraph::new();
    let local = graph.root::<CountStart, _>(calls.clone());
    assert_eq!(
        block_on(graph.run(&app, 1, product![local, foreign])),
        Err(GraphRunError::Invalid(GraphError::ForeignNode(0)))
    );
    assert_eq!(app.runner_calls.get(), 0);
    assert_eq!(calls.get(), 0);
}

type Gate = (usize, Receiver<()>, Rc<str>);

#[cgp_impl(new WaitForGate)]
impl Handler<(), Gate> for App {
    type Output = Rc<str>;

    async fn handle(&self, _: PhantomData<()>, (id, gate, value): Gate) -> Result<Rc<str>, ()> {
        self.started.borrow_mut().push(id);
        gate.recv().await.map_err(|_| ())?;
        self.finished.borrow_mut().push(id);
        Ok(value)
    }
}

fn gated(
    graph: &mut HandlerGraph<App>,
    id: usize,
    value: &str,
) -> (NodeOutput<Rc<str>>, Sender<()>) {
    let (sender, gate) = bounded(1);
    (
        graph.root::<WaitForGate, _>((id, gate, Rc::from(value))),
        sender,
    )
}

#[test]
fn refills_at_two_and_waits_for_unrequested_root() {
    let app = App::default();
    let mut graph = HandlerGraph::new();
    let (a, first) = gated(&mut graph, 0, "a");
    let (b, second) = gated(&mut graph, 1, "b");
    let (c, third) = gated(&mut graph, 2, "c");
    let (_, last) = gated(&mut graph, 3, "unrequested");
    let mut run = pin!(graph.run(&app, 2, product![a, c, b]));
    assert_eq!(app.runner_calls.get(), 0);
    let wake = try_finish(run.as_mut()).expect_err("two gated roots");
    assert_eq!(*app.started.borrow(), [0, 1]);

    wake.assert_triggered_by(|| second.try_send(()).unwrap());
    let wake = try_finish(run.as_mut()).expect_err("first and third gated");
    assert_eq!(*app.started.borrow(), [0, 1, 2]);
    assert_eq!(*app.finished.borrow(), [1]);

    wake.assert_triggered_by(|| third.try_send(()).unwrap());
    let wake = try_finish(run.as_mut()).expect_err("first and last gated");
    wake.assert_triggered_by(|| first.try_send(()).unwrap());
    let wake = try_finish(run.as_mut()).expect_err("unrequested root still pending");
    assert_eq!(*app.started.borrow(), [0, 1, 2, 3]);
    assert_eq!(*app.finished.borrow(), [1, 2, 0]);
    wake.assert_triggered_by(|| last.try_send(()).unwrap());
    let product![a, c, b] = block_on(run).unwrap();
    assert_eq!([&*a, &*c, &*b], ["a", "c", "b"]);
    assert_eq!(*app.finished.borrow(), [1, 2, 0, 3]);
    assert_eq!(app.scope_bindings.get(), 1);
    assert_eq!(app.runner_calls.get(), 1);
}

struct DrainApp;

impl HasErrorType for DrainApp {
    type Error = &'static str;
}

delegate_and_check_components! { DrainApp { AsyncExecutorComponent: InlineExecution, HandlerGraphRunnerComponent: RunDependencyGraph } }

type Outcome = Result<(), &'static str>;

#[cgp_impl(new AwaitOutcome)]
impl Handler<(), Receiver<Outcome>> for DrainApp {
    type Output = ();

    async fn handle(&self, _: PhantomData<()>, gate: Receiver<Outcome>) -> Outcome {
        gate.recv().await.expect("outcome sender is held by test")
    }
}

#[test]
fn drains_active_handlers_without_refilling_and_returns_first_observed_error() {
    let mut graph = HandlerGraph::new();
    let mut gated_root = || {
        let (sender, receiver) = bounded(1);
        (graph.root::<AwaitOutcome, _>(receiver), sender)
    };
    let (_, later_error) = gated_root();
    let (producer, success) = gated_root();
    let (_, first_error) = gated_root();
    let (_, finish) = gated_root();

    let skipped = Rc::new(Cell::new(0));
    graph.root::<CountStart, _>(skipped.clone());
    let dependent = graph.root::<CountStart, _>(skipped.clone());
    graph.order(producer.id(), dependent.id());

    let mut run = pin!(graph.run(&DrainApp, 4, dependent));
    let wake = try_finish(run.as_mut()).expect_err("four active handlers await outcomes");
    wake.assert_triggered_by(|| first_error.try_send(Err("first")).unwrap());
    let wake = try_finish(run.as_mut()).expect_err("three active siblings still need to finish");
    wake.assert_triggered_by(|| success.try_send(Ok(())).unwrap());
    let wake = try_finish(run.as_mut()).expect_err("two active siblings still need to finish");
    assert_eq!(
        skipped.get(),
        0,
        "a success during drain must not refill slots"
    );
    wake.assert_triggered_by(|| later_error.try_send(Err("later")).unwrap());
    let wake = try_finish(run.as_mut()).expect_err("one sibling still needs to finish");
    wake.assert_triggered_by(|| finish.try_send(Ok(())).unwrap());
    let Ok(result) = try_finish(run.as_mut()) else {
        panic!("all admitted handlers have finished");
    };
    assert_eq!(result, Err(GraphRunError::Handler("first")));
    assert_eq!(skipped.get(), 0, "queued root and dependent must stay idle");
}

#[test]
fn cancelling_during_an_error_drain_preserves_the_first_error() {
    let mut graph = HandlerGraph::new();
    let (first, a) = bounded(1);
    let (last, b) = bounded(1);
    graph.root::<AwaitOutcome, _>(a);
    graph.root::<AwaitOutcome, _>(b);
    let mut run = graph.run(&DrainApp, 2, product![]);
    let wake = try_finish(Pin::new(&mut run)).expect_err("both handlers are pending");
    wake.assert_triggered_by(|| first.try_send(Err("first")).unwrap());
    assert!(try_finish(Pin::new(&mut run)).is_err());
    let wake = try_finish(Pin::new(run.cancel())).expect_err("last handler is pending");
    wake.assert_triggered_by(|| last.try_send(Err("later")).unwrap());
    assert_eq!(block_on(run), Err(GraphRunError::Handler("first")));
}

#[test]
fn cancellation_wakes_a_parked_provider_and_drains_only_its_admitted_node() {
    struct Park;
    impl HasErrorType for Park {
        type Error = ();
    }
    impl HasAsyncExecutor for Park {
        type Executor = InlineExecution;
    }
    impl CanRunHandlerGraph for Park {
        type Scope = ();

        async fn run_validated_graph(&self, graph: &mut ValidatedGraph<'_, ()>) -> Result<(), ()> {
            assert!(graph.start_next());
            core::future::pending().await
        }
    }
    let admitted = Rc::new(Cell::new(0));
    let queued = Rc::new(Cell::new(0));
    let mut graph = HandlerGraph::new();
    let stop = graph.cancellation_token();
    graph.root::<CountStart, _>(admitted.clone());
    graph.root::<CountStart, _>(queued.clone());
    let mut run = graph.run(&Park, 1, product![]);
    let wake = try_finish(Pin::new(&mut run)).expect_err("provider is parked");
    assert_eq!(admitted.get(), 0);
    wake.assert_triggered_by(|| stop.request_cancel());
    assert_eq!(block_on(run), Err(GraphRunError::Cancelled));
    assert_eq!((admitted.get(), queued.get()), (1, 0));
}
#[cgp_impl(new Pair)]
impl Handler<(), Product![Rc<str>, Rc<str>]> for App {
    type Output = [Rc<str>; 2];

    async fn handle(
        &self,
        _: PhantomData<()>,
        product![left, right]: Product![Rc<str>, Rc<str>],
    ) -> Result<Self::Output, ()> {
        self.started.borrow_mut().push(2);
        Ok([left, right])
    }
}

#[test]
fn diamond_waits_for_both_branches_and_preserves_edge_order() {
    for [first, second] in [[0, 1], [1, 0]] {
        let app = App::default();
        let mut graph = HandlerGraph::new();
        let (seed, seed_gate) = gated(&mut graph, 3, "seed");
        let (right, right_gate) = gated(&mut graph, 0, "right");
        let (left, left_gate) = gated(&mut graph, 1, "left");
        let gates = [right_gate, left_gate];
        graph.order(seed.id(), right.id());
        graph.order(seed.id(), left.id());
        let pair = graph.then::<Pair, _>(product![left, right]);
        let mut run = pin!(graph.run(&app, 2, pair));
        let wake = try_finish(run.as_mut()).expect_err("seed gated");
        assert_eq!(*app.started.borrow(), [3]);
        wake.assert_triggered_by(|| seed_gate.try_send(()).unwrap());
        let wake = try_finish(run.as_mut()).expect_err("both branches gated");
        wake.assert_triggered_by(|| gates[first].try_send(()).unwrap());
        let wake = try_finish(run.as_mut()).expect_err("dependent waits for the remaining branch");
        assert_eq!(*app.started.borrow(), [3, 0, 1]);
        assert_eq!(*app.finished.borrow(), [3, first]);
        wake.assert_triggered_by(|| gates[second].try_send(()).unwrap());
        let [left, right] = block_on(run).unwrap();
        assert_eq!([&*left, &*right], ["left", "right"]);
        assert_eq!(*app.started.borrow(), [3, 0, 1, 2]);
    }
}

#[test]
fn then_moves_a_non_clone_value_into_a_single_consumer() {
    struct Ticket(u32);

    let mut graph = HandlerGraph::<App>::new();
    let producer = graph.root::<ReturnInput, _>(Ticket(42));
    let consumer = graph.then::<ReturnInput, Ticket>(producer);
    let ticket = block_on(graph.run(&App::default(), 1, consumer)).unwrap();
    assert_eq!(ticket.0, 42);
}

#[test]
fn one_producer_supplies_the_same_arc_to_two_handlers_and_the_caller() {
    let app = App::default();
    let mut graph = HandlerGraph::new();
    let (producer, release) = gated(&mut graph, 0, "artifact");
    let id = producer.id();
    let shared = producer.share();
    assert_eq!(shared.id(), id);

    let left = graph.then::<ReturnInput, Arc<Rc<str>>>(shared.clone());
    let right = graph.then::<ReturnInput, _>(product![shared.clone(), shared.clone()]);
    let mut run = pin!(graph.run(&app, 2, product![left, right, shared.clone(), shared]));
    let wake = try_finish(run.as_mut()).expect_err("producer is pending");
    assert_eq!(*app.started.borrow(), [0]);
    wake.assert_triggered_by(|| release.try_send(()).unwrap());
    let Ok(result) = try_finish(run.as_mut()) else {
        panic!("both dependents should finish after the producer succeeds");
    };
    let product![left, product![a, b], requested, repeated] = result.unwrap();
    for value in [left, a, b, repeated] {
        assert!(Arc::ptr_eq(&value, &requested));
    }
    assert_eq!(&**requested, "artifact");
    assert_eq!(*app.finished.borrow(), [0]);
}

#[test]
fn shared_handles_do_not_keep_a_completed_graphs_value_alive() {
    struct Ticket(Rc<()>);

    let lifetime = Rc::new(());
    let mut graph = HandlerGraph::<App>::new();
    let shared = graph
        .root::<ReturnInput, _>(Ticket(lifetime.clone()))
        .share();
    let output = graph.then::<ReturnInput, _>(shared.clone());
    let ticket = block_on(graph.run(&App::default(), 1, output)).unwrap();
    assert!(Rc::ptr_eq(&ticket.0, &lifetime));
    drop(ticket);
    assert_eq!(Rc::strong_count(&lifetime), 1);
    drop(shared);
}

#[cgp_impl(new SendMessage)]
impl Handler<(), Arc<Sender<()>>> for App {
    type Output = ();

    async fn handle(&self, _: PhantomData<()>, sender: Arc<Sender<()>>) -> Result<(), ()> {
        sender.send(()).await.map_err(|_| ())
    }
}

#[cgp_impl(new CountUntilClosed)]
impl Handler<(), Receiver<()>> for App {
    type Output = usize;

    async fn handle(&self, _: PhantomData<()>, receiver: Receiver<()>) -> Result<usize, ()> {
        let mut count = 0;
        while receiver.recv().await.is_ok() {
            count += 1;
        }
        Ok(count)
    }
}

#[test]
fn spare_shared_handle_allows_channel_to_close_after_registered_reads() {
    for readers in [0, 2] {
        let app = App::default();
        let (sender, receiver) = bounded(2);
        let mut graph = HandlerGraph::<App>::new();
        let spare = graph.root::<ReturnInput, _>(sender).share();
        let mut previous = spare.id();
        for _ in 0..readers {
            let reader = graph.then::<SendMessage, _>(spare.clone());
            graph.order(previous, reader.id());
            previous = reader.id();
        }
        let count = graph.root::<CountUntilClosed, _>(receiver);
        graph.order(previous, count.id());
        assert_eq!(graph.validate(1), Ok(()));

        let mut run = pin!(graph.run(&app, 1, count));
        let Ok(result) = try_finish(run.as_mut()) else {
            panic!("the channel stayed open after {readers} registered reads");
        };
        assert_eq!(result, Ok(readers));
        drop(spare);
    }
}

#[test]
fn draining_releases_skipped_inputs_and_unclaimed_outputs() {
    let app = App::default();
    let (sender, receiver) = bounded(1);
    let (closed_sender, closed_receiver) = bounded(1);
    drop(closed_receiver);
    let mut graph = HandlerGraph::<App>::new();
    let requested = graph.root::<ReturnInput, _>(sender.clone());
    let closed = graph.root::<ReturnInput, _>(closed_sender).share();
    graph.root::<CountUntilClosed, _>(receiver);
    // Both senders are admitted together. One still needs its typed input after the other fails.
    let failing = graph.then::<SendMessage, _>(closed.clone());
    graph.then::<SendMessage, _>(closed);
    let skipped = graph.root::<ReturnInput, _>(sender);
    graph.order(failing.id(), skipped.id());

    let mut run = pin!(graph.run(&app, 4, requested));
    let Ok(result) = try_finish(run.as_mut()) else {
        panic!("graph-owned senders kept an admitted receiver waiting");
    };
    assert!(matches!(result, Err(GraphRunError::Handler(()))));
}

#[test]
fn an_empty_request_still_runs_every_node() {
    let app = App::default();
    let calls = Rc::new(Cell::new(0));
    let mut graph = HandlerGraph::new();
    graph.root::<CountStart, _>(calls.clone());
    assert_eq!(block_on(graph.run(&app, 1, product![])), Ok(product![]));
    assert_eq!(calls.get(), 1);
    let empty = HandlerGraph::<App>::new();
    assert_eq!(block_on(empty.run(&app, 1, product![])), Ok(product![]));
}

#[test]
fn early_provider_success_is_reported_before_reading_outputs() {
    struct EarlyReturn;
    impl HasErrorType for EarlyReturn {
        type Error = ();
    }
    impl HasAsyncExecutor for EarlyReturn {
        type Executor = InlineExecution;
    }
    impl CanRunHandlerGraph for EarlyReturn {
        type Scope = ();

        async fn run_validated_graph(&self, graph: &mut ValidatedGraph<'_, ()>) -> Result<(), ()> {
            assert!(graph.start_next());
            Ok(())
        }
    }
    let calls = Rc::new(Cell::new(0));
    let mut graph = HandlerGraph::<EarlyReturn>::new();
    let output = graph.root::<CountStart, _>(calls.clone());
    assert_eq!(
        block_on(graph.run(&EarlyReturn, 1, output)),
        Err(GraphRunError::Incomplete)
    );
    assert_eq!(calls.get(), 0);
}
