use core::cell::{Cell, RefCell};
use core::convert::Infallible;
use core::pin::pin;

use async_channel::{Receiver, RecvError, bounded};
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::future::block_on;

use crate::fixture::try_finish;

type AppError = Box<dyn std::error::Error + Send + Sync>;

#[derive(Default)]
struct App {
    limits: RefCell<Vec<usize>>,
    started: Cell<usize>,
    return_early: bool,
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
impl GraphRunner for App {
    async fn run_validated_graph(
        &self,
        graph: &mut ValidatedGraph<'_, AppError>,
    ) -> Result<(), AppError> {
        self.limits.borrow_mut().push(graph.limit().get());
        if self.return_early {
            return Ok(());
        }
        RunReadyNodes::run_validated_graph(self, graph).await
    }
}

delegate_and_check_components! { App { GraphRunnerComponent: TraceLimits } }

#[cgp_impl(new Receive)]
impl<T> Handler<(), Receiver<T>> for App {
    type Output = T;

    async fn handle(&self, _: PhantomData<()>, inbox: Receiver<T>) -> Result<T, AppError> {
        self.started.set(self.started.get() + 1);
        Ok(inbox.recv().await?)
    }
}

struct ReadPair;
type Inboxes<T> = (usize, [Receiver<T>; 2]);

impl<T> DefineGraph<App, (), Inboxes<T>> for ReadPair {
    type Requests = Product![NodeOutput<T>, NodeOutput<T>];

    fn register<'g>(
        _: &'g App,
        graph: &mut HandlerGraph<'g, App>,
        (limit, [a, b]): Inboxes<T>,
    ) -> (usize, Self::Requests)
    where
        Inboxes<T>: 'g,
    {
        let a = graph.root::<Receive, _>(a);
        let b = graph.root::<Receive, _>(b);
        (limit, product![a, b])
    }
}

#[test]
fn nested_dag_holds_one_outer_slot_while_both_children_run() {
    let app = App::default();
    let (a, first) = bounded(1);
    let (b, second) = bounded(1);
    let (c, sibling) = bounded(1);
    let mut outer = HandlerGraph::new();
    let pair = outer.root::<Dag<ReadPair>, _>((2, [first, second]));
    let last = outer.root::<Receive, _>(sibling);
    let mut run = pin!(outer.run(&app, 1, product![pair, last]));

    let wake = try_finish(run.as_mut()).expect_err("both children pending");
    assert_eq!(*app.limits.borrow(), [1, 2]);
    assert_eq!(app.started.get(), 2);
    wake.assert_triggered_by(|| b.try_send(20).unwrap());
    let wake = try_finish(run.as_mut()).expect_err("first child pending");
    assert_eq!(app.started.get(), 2);
    wake.assert_triggered_by(|| a.try_send(10).unwrap());
    let wake = try_finish(run.as_mut()).expect_err("outer sibling pending");
    assert_eq!(app.started.get(), 3);
    wake.assert_triggered_by(|| c.try_send(30).unwrap());
    let Ok(result) = try_finish(run.as_mut()) else {
        panic!("all three inboxes have delivered their values");
    };
    assert_eq!(result.unwrap(), product![product![10, 20], 30]);
}

fn read_closed_pair(app: &App, limit: usize) -> AppError {
    let (_, closed) = bounded::<u8>(1);
    block_on(Dag::<ReadPair>::handle(
        app,
        PhantomData,
        (limit, [closed.clone(), closed]),
    ))
    .expect_err("closed inboxes cannot deliver a pair")
}

#[test]
fn dag_raises_validation_error_before_invoking_runner() {
    let app = App::default();
    let error = read_closed_pair(&app, 0);
    assert_eq!(
        error.downcast_ref::<GraphRunError<Infallible>>(),
        Some(&GraphRunError::Invalid(GraphError::ZeroLimit))
    );
    assert!(app.limits.borrow().is_empty());
    assert_eq!(app.started.get(), 0);
}

#[test]
fn dag_preserves_the_concrete_child_error() {
    let app = App::default();
    let error = read_closed_pair(&app, 1);
    assert!(error.is::<RecvError>(), "unexpected error: {error:?}");
    assert_eq!(*app.limits.borrow(), [1]);
    assert_eq!(app.started.get(), 1);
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
    assert_eq!(*app.limits.borrow(), [1]);
    assert_eq!(app.started.get(), 0);
}
