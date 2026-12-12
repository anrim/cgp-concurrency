use core::pin::pin;
use std::sync::Arc;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use proptest::collection::vec;
use proptest::prelude::{
    ProptestConfig, Strategy, any, prop_assert, prop_assert_eq, prop_oneof, proptest,
};
use proptest::test_runner::FileFailurePersistence;

use super::{App, gated, try_finish};

type Edge = (usize, usize);
const MAX_NODES: usize = u32::BITS as usize;

fn limits() -> impl Strategy<Value = usize> {
    prop_oneof![1usize..=4, 5..=MAX_NODES]
}

fn graphs() -> impl Strategy<Value = (Vec<Edge>, Vec<usize>)> {
    (1..=MAX_NODES).prop_flat_map(|n| {
        // Ranking nodes independently of registration allows backward edges in DAGs.
        // Without ranks, keep all edges, including self-loops.
        let ranks = proptest::option::of(vec(0..n, n));
        let edges = vec((0..n, 0..n), 0..=3 * n);
        let completions = vec(0..n, n);
        (ranks, edges, completions).prop_map(|(ranks, mut edges, completions)| {
            if let Some(rank) = ranks {
                edges.retain(|&(from, to)| rank[from] < rank[to]);
            }
            (edges, completions)
        })
    })
}

// Compute transitive closure independently of the runner's prerequisite counts.
// Bit j in row i means that i can reach j along at least one edge.
fn has_cycle(n: usize, edges: &[Edge]) -> bool {
    let mut reachable = vec![0u32; n];
    for &(from, to) in edges {
        reachable[from] |= 1 << to;
    }
    for via in 0..n {
        let successors = reachable[via];
        for row in &mut reachable {
            if *row & (1 << via) != 0 {
                *row |= successors;
            }
        }
    }
    reachable
        .iter()
        .enumerate()
        .any(|(i, row)| row & (1 << i) != 0)
}

// The runner may choose any ready nodes, but must fill every available slot.
fn check_admission(
    n: usize,
    edges: &[Edge],
    done: &[usize],
    started: &[usize],
    limit: usize,
) -> Vec<usize> {
    let mut ready = 0;
    let mut active = Vec::new();
    for id in 0..n {
        if done.contains(&id)
            || edges
                .iter()
                .any(|&(from, to)| to == id && !done.contains(&from))
        {
            continue;
        }
        ready += 1;
        if started.contains(&id) {
            active.push(id);
        }
    }
    assert_eq!(
        active.len(),
        limit.min(ready),
        "wrong number of active handlers"
    );
    // Every start must correspond to one distinct completed or eligible active node.
    assert_eq!(
        started.len(),
        done.len() + active.len(),
        "early or duplicate start"
    );
    active
}

type Values = Vec<Arc<bool>>;

#[cgp_impl(new Append)]
impl Handler<(), Product![Values, Arc<bool>]> for App {
    type Output = Values;

    async fn handle(
        &self,
        _: PhantomData<()>,
        product![values, next]: Product![Values, Arc<bool>],
    ) -> Result<Self::Output, ()> {
        let mut values = values;
        values.push(next);
        Ok(values)
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_failure_persistence(
        FileFailurePersistence::WithSource("proptest-regressions")
    ))]

    #[test]
    fn validation_and_execution_agree_with_reachability(
        (edges, completions) in graphs(),
        limit in limits(),
    ) {
        let n = completions.len();
        let app = App::default();
        let mut graph = HandlerGraph::new();
        let gates: Vec<_> = (0..n).map(|id| gated(&mut graph, id, "").1).collect();
        for &(from, to) in &edges {
            graph.order(graph.node_id(from), graph.node_id(to));
        }

        let validation = graph.validate(limit);
        let request = cgp_concurrency::stream::once((graph, limit));
        let mut run = pin!(crate::first_response(request, |(graph, limit)| graph.run(&app, limit, product![])));
        if has_cycle(n, &edges) {
            prop_assert_eq!(validation, Err(GraphError::Cycle));
            let result = try_finish(run.as_mut()).ok().expect("a cycle must fail immediately");
            prop_assert_eq!(result, Err(GraphRunError::Invalid(GraphError::Cycle)));
            prop_assert_eq!(app.runner_calls.get(), 0);
            prop_assert!(app.started.borrow().is_empty());
            return Ok(());
        }

        prop_assert_eq!(validation, Ok(()));
        let mut done = Vec::new();
        for choice in completions {
            let wake = try_finish(run.as_mut()).expect_err("unfinished nodes are gated");
            prop_assert_eq!(&*app.finished.borrow(), &done);

            let active = check_admission(n, &edges, &done, &app.started.borrow(), limit);
            let id = active[choice % active.len()];
            wake.assert_triggered_by(|| gates[id].try_send(()).unwrap());
            done.push(id);
        }
        let result = try_finish(run.as_mut()).ok().expect("all gates have opened");
        prop_assert_eq!(result, Ok(product![]));
        prop_assert_eq!(app.started.borrow().len(), n);
        prop_assert_eq!(&*app.finished.borrow(), &done);
    }

    #[test]
    fn owned_chain_preserves_shared_inputs(
        choices in vec(any::<bool>(), 0..=MAX_NODES - 3),
        limit in limits(),
    ) {
        let mut graph = HandlerGraph::<App>::new();
        let no = graph.root::<ReturnInput, _>(false).share();
        let yes = graph.root::<ReturnInput, _>(true).share();
        let mut values = graph.root::<ReturnInput, _>(Values::new());
        for &choice in &choices {
            let next = if choice { yes.clone() } else { no.clone() };
            values = graph.then::<Append, _>(product![values, next]);
        }

        // Request the producers in reverse order and check every read against its source.
        let app = App::default();
        let request = cgp_concurrency::stream::once((graph, product![values, yes, no]));
        let run = crate::first_response(request, |(graph, outputs)| graph.run(&app, limit, outputs));
        let result = try_finish(pin!(run)).ok().expect("all handlers are immediately ready");
        let product![values, yes, no] = result.unwrap();
        prop_assert!(*yes && !*no);
        prop_assert_eq!(values.len(), choices.len());
        for (value, choice) in values.iter().zip(choices) {
            let expected = if choice { &yes } else { &no };
            prop_assert!(Arc::ptr_eq(value, expected));
        }
    }
}
