use core::cell::{Cell, RefCell};
use core::convert::Infallible;
use core::num::NonZeroUsize;
use core::pin::{Pin, pin};
use std::rc::Rc;

use async_channel::{Receiver, RecvError, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency_tests::try_finish;
use cgp_handler::PipeHandlers;
use futures_lite::StreamExt;
use futures_lite::future::block_on;

type AppError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone, HasField)]
struct App {
    graph_scope: GraphScope,
    map_limit: NonZeroUsize,
    state: Rc<State>,
    return_early: bool,
}

impl Default for App {
    fn default() -> Self {
        Self {
            graph_scope: GraphScope::default(),
            map_limit: NonZeroUsize::MIN,
            state: Rc::default(),
            return_early: false,
        }
    }
}

#[derive(Default)]
struct State {
    limits: RefCell<Vec<usize>>,
    graph_tokens: RefCell<Vec<CancellationToken>>,
    started: Cell<usize>,
}

impl HasErrorType for App {
    type Error = AppError;
}

impl CanRaiseError<GraphRunError<Infallible>> for App {
    fn raise_error(error: GraphRunError<Infallible>) -> AppError {
        error.into()
    }
}

#[cgp_impl(new TraceLimits)]
impl HandlerGraphRunner for App {
    type Scope = ();

    async fn run_validated_graph(
        &self,
        graph: &mut ValidatedGraph<'_, AppError>,
    ) -> Result<(), AppError> {
        self.state.limits.borrow_mut().push(graph.limit().get());
        if self.return_early {
            return Ok(());
        }
        RunDependencyGraph::run_validated_graph(self, graph).await
    }
}

delegate_and_check_components! { App { AsyncExecutorComponent: InlineExecution, HandlerGraphRunnerComponent: WithGraphScope<TraceLimits> } }

#[cgp_impl(new Receive)]
impl<T> Handler<(), Receiver<T>> for App {
    type Output = T;

    async fn handle(&self, _: PhantomData<()>, inbox: Receiver<T>) -> Result<T, AppError> {
        self.state.started.set(self.state.started.get() + 1);
        Ok(inbox.recv().await?)
    }
}

struct ReadPair;
type Inboxes<T> = (usize, [Receiver<T>; 2]);

impl<T> DefineGraph<App, (), Inboxes<T>> for ReadPair {
    type Requests = Product![NodeOutput<T>, NodeOutput<T>];

    fn register<'g>(
        app: &'g App,
        graph: &mut HandlerGraph<'g, App>,
        (limit, [a, b]): Inboxes<T>,
    ) -> (usize, Self::Requests)
    where
        Inboxes<T>: 'g,
    {
        app.state
            .graph_tokens
            .borrow_mut()
            .push(graph.cancellation_token());
        let a = graph.root::<Receive, _>(a);
        let b = graph.root::<Receive, _>(b);
        (limit, product![a, b])
    }
}

#[test]
fn mapped_graphs_bound_requests_and_nodes_independently() {
    for (request_limit, node_limit, expected_starts) in
        [(1, 2, [2, 0, 0]), (2, 2, [2, 2, 0]), (2, 1, [1, 1, 0])]
    {
        let app = App {
            map_limit: NonZeroUsize::new(request_limit).unwrap(),
            ..App::default()
        };
        let (submit, requests) = bounded(3);
        let mut results = pin!(Map::<GraphHandlers<ReadPair>>::stream(
            &app,
            PhantomData::<()>,
            requests,
        ));
        let mut next = pin!(results.next());
        let gates = [(); 3].map(|_| [bounded::<()>(1), bounded(1)]);

        // Submit A, B, then C. Drive each to a stall with every gate still held,
        // so any additional starts belong to the request just submitted.
        for (roots, expected) in gates.iter().zip(expected_starts) {
            let before = app.state.started.get();
            let inboxes = roots.each_ref().map(|(_, inbox)| inbox.clone());
            submit.try_send((node_limit, inboxes)).unwrap();
            try_finish(next.as_mut()).expect_err("all root gates are held");
            assert_eq!(
                app.state.started.get() - before,
                expected,
                "request limit {request_limit}, node limit {node_limit}"
            );
        }
        assert_eq!(
            submit.len(),
            3 - request_limit,
            "excess requests stay unread"
        );
    }
}

#[test]
fn nested_dag_holds_one_outer_slot_while_both_children_run() {
    let app = App::default();
    let (a, first) = bounded(1);
    let (b, second) = bounded(1);
    let (c, sibling) = bounded(1);
    let mut outer = HandlerGraph::new();
    let pair = outer.root::<GraphHandlers<ReadPair>, _>((2, [first, second]));
    let last = outer.root::<Receive, _>(sibling);
    let mut run = pin!(outer.run(&app, 1, product![pair, last]));

    let wake = try_finish(run.as_mut()).expect_err("both children pending");
    assert_eq!(*app.state.limits.borrow(), [1, 2]);
    assert_eq!(app.state.started.get(), 2);
    wake.assert_triggered_by(|| b.try_send(20).unwrap());
    let wake = try_finish(run.as_mut()).expect_err("first child pending");
    assert_eq!(app.state.started.get(), 2);
    wake.assert_triggered_by(|| a.try_send(10).unwrap());
    let wake = try_finish(run.as_mut()).expect_err("outer sibling pending");
    assert_eq!(app.state.started.get(), 3);
    wake.assert_triggered_by(|| c.try_send(30).unwrap());
    let Ok(result) = try_finish(run.as_mut()) else {
        panic!("all three inboxes have delivered their values");
    };
    assert_eq!(result.unwrap(), product![product![10, 20], 30]);
}

#[test]
fn cancelling_a_parent_closes_inner_admission_and_drains_the_active_child() {
    let app = App::default();
    let (a, first) = bounded(1);
    let (b, second) = bounded(1);
    let (unused, queued) = bounded::<u8>(1);
    let mut outer = HandlerGraph::new();
    let source = outer.root::<ReturnInput, _>((1, [first, second]));
    let pair = outer.then::<GraphHandlers<ReadPair>, _>(source);
    let after = outer.root::<Receive, _>(queued);
    outer.order(pair.id(), after.id());
    let mut run = outer.run(&app, 1, pair);
    assert!(try_finish(Pin::new(&mut run)).is_err());
    run.cancel();
    assert!(app.state.graph_tokens.borrow()[0].is_cancelled());
    let wake = try_finish(Pin::new(&mut run)).expect_err("first child still needs to finish");
    assert!(
        b.is_closed(),
        "queued inner input is released at cancellation"
    );
    assert!(unused.is_closed());
    wake.assert_triggered_by(|| a.try_send(1).unwrap());
    assert!(matches!(
        try_finish(Pin::new(&mut run)),
        Ok(Err(GraphRunError::Cancelled))
    ));
    assert_eq!(app.state.started.get(), 1);
}

#[test]
fn a_dag_entered_while_its_parent_drains_inherits_cancellation() {
    type Stage = PipeHandlers<Product![Receive, GraphHandlers<ReadPair>]>;
    let app = App::default();
    let (send_inputs, inputs) = bounded::<Inboxes<u8>>(1);
    let mut graph = HandlerGraph::new();
    let pair = graph.root::<Stage, _>(inputs);
    let mut run = graph.run(&app, 1, pair);

    assert!(try_finish(Pin::new(&mut run)).is_err());
    let wake = try_finish(Pin::new(run.cancel()))
        .expect_err("the admitted pipeline is waiting for its input");
    assert!(app.state.graph_tokens.borrow().is_empty());
    let (_sender, inbox) = bounded(1);
    wake.assert_triggered_by(|| send_inputs.try_send((2, [inbox.clone(), inbox])).unwrap());
    assert!(matches!(
        try_finish(Pin::new(&mut run)),
        Ok(Err(GraphRunError::Cancelled))
    ));
    let tokens = app.state.graph_tokens.borrow();
    assert_eq!(tokens.len(), 1);
    assert!(tokens[0].is_cancelled());
    assert_eq!(
        *app.state.limits.borrow(),
        [1],
        "only the outer runner was invoked"
    );
    assert_eq!(
        app.state.started.get(),
        1,
        "only the pipeline's first stage ran a receive"
    );
}

#[test]
fn cancelling_a_child_leaves_parent_and_sibling_tokens_unsignalled() {
    let app = App::default();
    let (left, left_active) = bounded(1);
    let (skipped, left_queued) = bounded(1);
    let (right, right_active) = bounded(1);
    let (last, right_queued) = bounded(1);
    let mut outer = HandlerGraph::new();
    let parent = outer.cancellation_token();
    outer.root::<GraphHandlers<ReadPair>, _>((1, [left_active, left_queued]));
    outer.root::<GraphHandlers<ReadPair>, _>((1, [right_active, right_queued]));
    let mut run = outer.run(&app, 2, product![]);

    let wake = try_finish(Pin::new(&mut run)).expect_err("both DAGs have an active child");
    let children = app.state.graph_tokens.borrow().clone();
    assert_eq!(children.len(), 2);
    wake.assert_triggered_by(|| children[0].request_cancel());
    let wake = try_finish(Pin::new(&mut run)).expect_err("left child is draining");
    assert!(skipped.is_closed());
    wake.assert_triggered_by(|| left.try_send(1).unwrap());
    let wake = try_finish(Pin::new(&mut run)).expect_err("right DAG still running");
    wake.assert_triggered_by(|| right.try_send(2).unwrap());
    let wake = try_finish(Pin::new(&mut run)).expect_err("right DAG admitted its second child");
    wake.assert_triggered_by(|| last.try_send(3).unwrap());
    let Ok(Err(GraphRunError::Handler(error))) = try_finish(Pin::new(&mut run)) else {
        panic!("parent should return its child's cancellation as a handler error");
    };
    assert_eq!(
        error.downcast_ref::<GraphRunError<Infallible>>(),
        Some(&GraphRunError::Cancelled)
    );
    assert!(!parent.is_cancelled());
    assert!(!children[1].is_cancelled());
}

#[test]
fn concurrent_roots_on_one_app_isolate_their_nested_pipeline_stages() {
    type ReadStage = PipeHandlers<Product![ReturnInput, GraphHandlers<ReadPair>]>;
    let app = App::default();
    let start = |inboxes: [Receiver<u8>; 2]| {
        let mut graph = HandlerGraph::new();
        let pair = graph.root::<ReadStage, _>((1, inboxes));
        graph.run(&app, 1, pair)
    };
    let (active, first) = bounded(1);
    let (skipped, second) = bounded(1);
    let (submit, requests) = bounded(1);
    let mut runs = core::pin::pin!(requests.map(start));
    submit.try_send([first, second]).unwrap();
    let mut cancelled = block_on(runs.next()).unwrap();
    let (a, first) = bounded(1);
    let (b, second) = bounded(1);
    submit.try_send([first, second]).unwrap();
    let mut independent = block_on(runs.next()).unwrap();

    assert!(try_finish(Pin::new(&mut cancelled)).is_err());
    assert!(try_finish(Pin::new(&mut independent)).is_err());
    assert!(try_finish(Pin::new(cancelled.cancel())).is_err());
    assert!(skipped.is_closed());
    let tokens = app.state.graph_tokens.borrow();
    assert!(tokens[0].is_cancelled());
    assert!(!tokens[1].is_cancelled());
    a.try_send(1).unwrap();
    b.try_send(2).unwrap();
    assert_eq!(block_on(independent).unwrap(), product![1, 2]);
    drop(submit);
    assert!(block_on(runs.next()).is_none());
    active.try_send(3).unwrap();
    assert!(matches!(block_on(cancelled), Err(GraphRunError::Cancelled)));
}

#[test]
fn a_custom_scope_binding_links_the_dag_to_its_invocation() {
    struct Session(Option<CancellationToken>);
    struct SessionScope;

    impl GraphScopeBinding<Session> for SessionScope {
        fn bind<'a>(
            _: &'a Session,
            token: &CancellationToken,
        ) -> impl core::borrow::Borrow<Session> + 'a {
            Session(Some(token.clone()))
        }
    }
    impl NestedGraphScope<Session> for SessionScope {
        fn current_token(app: &Session) -> Option<&CancellationToken> {
            app.0.as_ref()
        }
    }
    impl HasErrorType for Session {
        type Error = GraphRunError<Infallible>;
    }
    impl CanRaiseError<GraphRunError<Infallible>> for Session {
        fn raise_error(error: GraphRunError<Infallible>) -> Self::Error {
            error
        }
    }
    delegate_and_check_components! {
        Session {
            AsyncExecutorComponent: InlineExecution,
            HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph, SessionScope>,
        }
    }

    struct CaptureToken;
    impl DefineGraph<Session, (), ()> for CaptureToken {
        type Requests = NodeOutput<CancellationToken>;

        fn register<'g>(
            _: &'g Session,
            graph: &mut HandlerGraph<'g, Session>,
            _: (),
        ) -> (usize, Self::Requests)
        where
            (): 'g,
        {
            let token = graph.root::<ReturnInput, _>(graph.cancellation_token());
            (1, token)
        }
    }

    let mut outer = HandlerGraph::new();
    let parent = outer.cancellation_token();
    let child = outer.root::<GraphHandlers<CaptureToken>, _>(());
    let child = block_on(outer.run(&Session(None), 1, child)).unwrap();
    assert!(!child.is_cancelled());
    parent.request_cancel();
    assert!(child.is_cancelled());
}

fn read_closed_pair(app: &App, limit: usize) -> AppError {
    let (_, closed) = bounded::<u8>(1);
    block_on(GraphHandlers::<ReadPair>::handle(
        app,
        PhantomData,
        (limit, [closed.clone(), closed]),
    ))
    .expect_err("closed inboxes cannot deliver a pair")
}

#[test]
fn a_signalled_parent_still_validates_before_skipping_admission() {
    let parent = CancellationToken::new();
    parent.request_cancel();
    let app = App {
        graph_scope: GraphScope::from_token(parent),
        ..App::default()
    };
    for (limit, expected) in [
        (0, GraphRunError::Invalid(GraphError::ZeroLimit)),
        (1, GraphRunError::Cancelled),
    ] {
        let error = read_closed_pair(&app, limit);
        assert_eq!(
            error.downcast_ref::<GraphRunError<Infallible>>(),
            Some(&expected)
        );
    }
    assert!(app.state.limits.borrow().is_empty());
    assert_eq!(app.state.started.get(), 0);
}

#[test]
fn dag_raises_validation_error_before_invoking_runner() {
    let app = App::default();
    let error = read_closed_pair(&app, 0);
    assert_eq!(
        error.downcast_ref::<GraphRunError<Infallible>>(),
        Some(&GraphRunError::Invalid(GraphError::ZeroLimit))
    );
    assert!(app.state.limits.borrow().is_empty());
    assert_eq!(app.state.started.get(), 0);
}

#[test]
fn dag_preserves_the_concrete_child_error() {
    let app = App::default();
    let error = read_closed_pair(&app, 1);
    assert!(error.is::<RecvError>(), "unexpected error: {error:?}");
    assert_eq!(*app.state.limits.borrow(), [1]);
    assert_eq!(app.state.started.get(), 1);
}

#[test]
fn dag_raises_incomplete_when_runner_returns_early() {
    let app = App {
        return_early: true,
        ..Default::default()
    };
    let error = read_closed_pair(&app, 1);
    assert_eq!(
        error.downcast_ref::<GraphRunError<Infallible>>(),
        Some(&GraphRunError::Incomplete)
    );
    assert_eq!(*app.state.limits.borrow(), [1]);
    assert_eq!(app.state.started.get(), 0);
}
