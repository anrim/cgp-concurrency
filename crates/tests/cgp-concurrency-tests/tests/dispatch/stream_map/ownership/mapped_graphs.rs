use core::convert::Infallible;
use core::num::NonZeroUsize;

use super::*;

pub(crate) struct GatedGraph;
type Request = [GatedItem; 2];

impl<App> DefineGraph<App, (), Request> for GatedGraph
where
    App: HasAsyncExecutor + HasErrorType,
    Supplied<GatedItem>: RegisterNode<App, (), ReturnInput, Output = GatedItem>
        + RegisterNode<App, (), WaitForRelease, Output = GatedItem>,
    OutputOf<App, GatedItem>: RegisterNode<App, (), WaitForRelease, Output = GatedItem>,
{
    type Requests = Product![];

    fn register<'g>(
        _: &'g App,
        graph: &mut HandlerGraph<'g, App>,
        [active, queued]: Request,
    ) -> (usize, Self::Requests)
    where
        Request: 'g,
    {
        // Once the active node starts, the graph holds the queued node's input.
        let stored = graph.root::<ReturnInput, _>(queued);
        let active = graph.root::<WaitForRelease, _>(active);
        graph.order(stored.id(), active.id());
        let dependent = graph.then::<WaitForRelease, _>(stored);
        graph.order(active.id(), dependent.id());
        (1, product![])
    }
}

pub(crate) async fn check_owner_drop<App>(app: &App, spawned: bool)
where
    for<'a> Map<GraphHandlers<GatedGraph>>: StreamPipeline<'a, App, (), Receiver<Request>>,
{
    let (submit, requests) = bounded(3);
    let [a, b, c] = [1, 2, 3].map(|id| {
        let (active, active_probe) = job(id);
        let (queued, queued_probe) = job(id);
        submit.try_send([active, queued]).unwrap();
        (active_probe, queued_probe)
    });
    let mut owner = Box::pin(Map::<GraphHandlers<GatedGraph>>::stream(
        app,
        PhantomData::<()>,
        requests.clone(),
    ));
    assert!(try_finish(pin!(owner.next())).is_err());
    assert_eq!(requests.len(), 1, "only A and B should be admitted");
    for (active, queued) in [&a, &b] {
        active.started.recv().await.unwrap();
        assert!(!active.gate.is_closed());
        assert!(!active.value.is_closed());
        assert!(!queued.value.is_closed());
    }

    drop(owner);
    for (active, queued) in [a, b] {
        active.assert_released(spawned).await;
        queued.assert_released(spawned).await;
        assert_eq!(queued.started.try_recv(), Err(TryRecvError::Closed));
    }
    assert_eq!(requests.len(), 1, "C must remain in the source");
    assert_eq!(c.0.started.try_recv(), Err(TryRecvError::Empty));
}

#[derive(Clone, HasField)]
struct InlineApp {
    graph_scope: GraphScope,
    map_limit: NonZeroUsize,
}

impl HasErrorType for InlineApp {
    type Error = String;
}

impl CanRaiseError<GraphRunError<Infallible>> for InlineApp {
    fn raise_error(error: GraphRunError<Infallible>) -> String {
        error.to_string()
    }
}

delegate_components! {
    InlineApp {
        AsyncExecutorComponent: InlineExecution,
        HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph>,
    }
}

#[test]
fn inline_mapped_graphs_release_nodes_on_owner_drop() {
    let app = InlineApp {
        graph_scope: GraphScope::default(),
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    block_on(check_owner_drop(&app, false));
}
