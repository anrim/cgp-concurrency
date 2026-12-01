use core::cell::Cell;
use core::future::ready;
use std::rc::Rc;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;

type App = ErrorOnly<()>;

#[cgp_impl(new CountStart)]
impl Handler<(), Rc<Cell<usize>>> for App {
    type Output = usize;

    // Detect even a call that constructs the future and never polls it.
    fn handle(
        &self,
        _: PhantomData<()>,
        calls: Rc<Cell<usize>>,
    ) -> impl Future<Output = Result<usize, ()>> {
        calls.set(calls.get() + 1);
        ready(Ok(calls.get()))
    }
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
