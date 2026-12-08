use core::cell::Cell;
use core::convert::Infallible;
use core::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::Arc;

use async_channel::{Receiver, bounded};
use cgp::component::UseContext;
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::hypershell::{Apply, At, Inputs, Shared, graph, hypershell};
use cgp_concurrency::prelude::*;
use cgp_handler::CanHandle;
use futures_lite::future::{block_on, poll_once};

#[derive(Clone, Default, HasField)]
struct App {
    graph_scope: GraphScope,
    roots: Rc<Cell<usize>>,
    admission: Option<Admission>,
}

#[derive(Clone)]
struct Admission {
    limit: NonZeroUsize,
    reads: Rc<Cell<usize>>,
    gate: Receiver<()>,
}

impl HasErrorType for App {
    type Error = GraphRunError<Infallible>;
}

impl CanRaiseError<GraphRunError<Infallible>> for App {
    fn raise_error(error: Self::Error) -> Self::Error {
        error
    }
}

struct Number<const N: u8>;
struct Relay;
struct Pair;

#[cgp_impl(new ReadNumber)]
impl<const N: u8> Handler<Number<N>, ()> for App {
    type Output = u8;

    async fn handle(
        &self,
        _: PhantomData<Number<N>>,
        _: (),
    ) -> Result<u8, GraphRunError<Infallible>> {
        self.roots.set(self.roots.get() + 1);
        if let Some(admission) = &self.admission {
            admission.gate.recv().await.unwrap();
        }
        Ok(N)
    }
}

#[graph(limit = 2)]
type FanOut = hypershell! {
    Graph[
        Shared<Number<7>>,
        Number<3>,
        Apply<Pair, Inputs[Number<7>, Number<3>]>,
        Apply<Relay, Inputs[Number<7>]>,
    ]
};

#[graph(limit = 1)]
type Repeat = hypershell! {
    Graph[
        Number<7>, Number<3>,
        Apply<Relay, Inputs[Number<7>]>,
        Apply<Relay, Inputs[Number<3>]>,
        Apply<Pair, Inputs[At<3>, At<2>]>,
    ]
};

#[graph(limit = 0)]
type ZeroLimit = hypershell! { Graph[Number<7>] };

#[graph(limit_from = UseContext)]
type Configured = hypershell! { Graph[Number<7>, Number<3>] };

impl HasField<Configured> for App {
    type Value = NonZeroUsize;

    fn get_field(&self, _: PhantomData<Configured>) -> &NonZeroUsize {
        let admission = self.admission.as_ref().unwrap();
        admission.reads.set(admission.reads.get() + 1);
        &admission.limit
    }
}

delegate_components! {
    App {
        AsyncExecutorComponent:InlineExecution,
        HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph>,
        HandlerComponent: UseDelegate<new Commands {
            <const N: u8> Number<N>: ReadNumber,
            [Relay, Pair]: ReturnInput,
            FanOut: FanOut,
            Repeat: Repeat,
            ZeroLimit: ZeroLimit,
        }>,
    }
}

#[test]
fn the_same_graph_reads_its_limit_once_per_call_and_bounds_ready_roots() {
    let mut app = App::default();
    let reads = Rc::new(Cell::new(0));
    for limit in [1, 2] {
        let (release, gate) = bounded(2);
        app.roots.set(0);
        app.admission = Some(Admission {
            limit: NonZeroUsize::new(limit).unwrap(),
            reads: reads.clone(),
            gate,
        });
        let mut run = std::pin::pin!(Configured::handle(&app, PhantomData::<()>, ()));
        assert!(block_on(poll_once(&mut run)).is_none());
        assert_eq!(app.roots.get(), limit);
        release.try_send(()).unwrap();
        release.try_send(()).unwrap();
        assert_eq!(block_on(run).unwrap(), product![7, 3]);
        assert_eq!(reads.replace(0), 1);
    }
}

#[test]
fn generated_names_leave_command_and_limit_paths_in_scope() {
    type GraphValue0 = Number<7>;
    fn graph() -> usize {
        1
    }

    #[graph(limit = graph())]
    type Single = hypershell! { Graph[Shared<GraphValue0>] };

    let app = App::default();
    let value = block_on(Single::handle(&app, PhantomData::<()>, ())).unwrap();
    assert_eq!(*value, 7);
}

#[test]
fn composite_validation_rejects_zero_before_a_command_starts() {
    let app = App::default();
    assert!(matches!(
        block_on(app.handle(PhantomData::<ZeroLimit>, ())),
        Err(GraphRunError::Invalid(GraphError::ZeroLimit))
    ));
    assert_eq!(app.roots.get(), 0);
}

#[test]
fn shared_fan_out_matches_the_rust_builder() {
    let app = App::default();
    let mut graph = HandlerGraph::<App>::new();
    let first = graph.root::<ReturnInput, _>(7u8).share();
    let other = graph.root::<ReturnInput, _>(3u8);
    let pair = graph.then::<ReturnInput, _>(product![first.clone(), other]);
    let relay = graph.then::<ReturnInput, _>(first);
    let expected = block_on(graph.run(&app, 2, product![pair, relay])).unwrap();
    let actual = block_on(app.handle(PhantomData::<FanOut>, ())).unwrap();
    assert_eq!(actual, expected);
    let product![product![a, _], b] = actual;
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(app.roots.get(), 2);
}

#[test]
fn repeated_command_edges_select_the_specified_registration() {
    let app = App::default();
    let mut graph = HandlerGraph::<App>::new();
    let seven = graph.root::<ReturnInput, _>(7u8);
    let three = graph.root::<ReturnInput, _>(3u8);
    let first = graph.then::<ReturnInput, _>(seven);
    let second = graph.then::<ReturnInput, _>(three);
    let reversed = graph.then::<ReturnInput, _>(product![second, first]);
    let expected = block_on(graph.run(&app, 1, reversed)).unwrap();
    assert_eq!(
        block_on(app.handle(PhantomData::<Repeat>, ())).unwrap(),
        expected
    );
    assert_eq!(expected, product![3, 7]);
}
