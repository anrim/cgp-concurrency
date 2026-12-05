use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::future::{block_on, yield_now};
use proptest::collection::vec;
use proptest::prelude::{
    Just, ProptestConfig, Strategy, any, prop_assert, prop_assert_eq, prop_oneof, proptest,
};
use proptest::test_runner::FileFailurePersistence;

use super::App;

type Edge = (usize, usize);
const MAX_NODES: usize = u32::BITS as usize;

fn graphs() -> impl Strategy<Value = (usize, Vec<Edge>)> {
    (1..=MAX_NODES)
        .prop_flat_map(|n| (Just(n), vec((0..n, 0..n), 0..=3 * n), any::<bool>()))
        .prop_map(|(n, mut edges, forward_only)| {
            // Dense unrestricted graphs usually contain cycles. Keep plenty of valid cases.
            if forward_only {
                edges.retain(|(from, to)| from < to);
            }
            (n, edges)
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

struct Visit<'a> {
    id: usize,
    edges: &'a [Edge],
    limit: usize,
}

#[cgp_impl(new CheckAdmission)]
impl Handler<(), Visit<'_>> for App {
    type Output = ();

    async fn handle(&self, _: PhantomData<()>, node: Visit<'_>) -> Result<(), ()> {
        let id = node.id;
        assert!(!self.started.borrow().contains(&id), "node {id} ran twice");
        let active = self.started.borrow().len() - self.finished.borrow().len();
        assert!(
            active < node.limit,
            "node {id} exceeded the concurrency limit"
        );
        for &(from, to) in node.edges {
            if to == id {
                assert!(
                    self.finished.borrow().contains(&from),
                    "{id} started before {from} finished"
                );
            }
        }
        self.started.borrow_mut().push(id);
        yield_now().await;
        self.finished.borrow_mut().push(id);
        Ok(())
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_failure_persistence(
        FileFailurePersistence::WithSource("proptest-regressions")
    ))]

    #[test]
    fn validation_and_execution_agree_with_reachability(
        (n, edges) in graphs(),
        limit in prop_oneof![1usize..=4, 5..=MAX_NODES],
    ) {
        let app = App::default();
        let mut graph = HandlerGraph::new();
        for id in 0..n {
            graph.root::<CheckAdmission, _>(Visit { id, edges: &edges, limit });
        }
        for &(from, to) in &edges {
            graph.order(graph.node_id(from), graph.node_id(to));
        }

        let validation = graph.validate(limit);
        let result = block_on(graph.run(&app, limit, product![]));
        if has_cycle(n, &edges) {
            prop_assert_eq!(validation, Err(GraphError::Cycle));
            prop_assert_eq!(result, Err(GraphRunError::Invalid(GraphError::Cycle)));
            prop_assert_eq!(app.runner_calls.get(), 0);
            prop_assert!(app.started.borrow().is_empty());
        } else {
            prop_assert_eq!(validation, Ok(()));
            prop_assert_eq!(result, Ok(product![]));
            prop_assert_eq!(app.finished.borrow().len(), n);
        }
    }
}
