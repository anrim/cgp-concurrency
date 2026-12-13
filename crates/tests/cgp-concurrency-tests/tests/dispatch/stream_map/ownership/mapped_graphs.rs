use core::convert::Infallible;
use core::num::NonZeroUsize;

use cgp::field::traits::HasFieldMut;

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

struct GraphProbe {
    active: Probe,
    queued: Probe,
}

impl GraphProbe {
    fn submit(sender: &Sender<Request>, id: u8) -> Self {
        let (node, active) = job(id);
        let (dependent, queued) = job(id);
        sender.try_send([node, dependent]).unwrap();
        Self { active, queued }
    }

    async fn wait_for_start(&self) {
        self.active.started.recv().await.unwrap();
        assert!(!self.active.gate.is_closed());
        assert!(!self.active.value.is_closed());
        assert!(!self.queued.value.is_closed());
    }
}

pub(crate) async fn check_owner_drop<App>(app: &App, spawned: bool)
where
    for<'a> Map<GraphHandlers<GatedGraph>>: StreamPipeline<'a, App, (), Receiver<Request>>,
{
    let (submit, requests) = bounded(3);
    let [a, b, c] = [1, 2, 3].map(|id| GraphProbe::submit(&submit, id));
    let mut owner = Box::pin(Map::<GraphHandlers<GatedGraph>>::stream(
        app,
        PhantomData::<()>,
        requests.clone(),
    ));
    assert!(try_finish(pin!(owner.next())).is_err());
    assert_eq!(requests.len(), 1, "only A and B should be admitted");
    a.wait_for_start().await;
    b.wait_for_start().await;

    drop(owner);
    for graph in [a, b] {
        graph.active.assert_released(spawned).await;
        graph.queued.assert_released(spawned).await;
        assert_eq!(graph.queued.started.try_recv(), Err(TryRecvError::Closed));
    }
    assert_eq!(requests.len(), 1, "C must remain in the source");
    assert_eq!(c.active.started.try_recv(), Err(TryRecvError::Empty));
}

pub(crate) async fn check_cancellation<App>(mut app: App)
where
    App: HasFieldMut<Symbol!("graph_scope"), Value = GraphScope>,
    for<'a> Map<GraphHandlers<GatedGraph>>: Computer<
            &'a App,
            (),
            (),
            Output: AttachStream<Receiver<Request>, Item = Result<Product![], String>>,
        >,
{
    let parent = CancellationToken::new();
    *app.get_field_mut(PhantomData) = GraphScope::from_token(parent.clone());
    let (submit, requests) = bounded(2);
    let [a, b] = [1, 2].map(|id| GraphProbe::submit(&submit, id));
    let mut results = pin!(Map::<GraphHandlers<GatedGraph>>::stream(
        &app,
        PhantomData::<()>,
        requests
    ));
    assert!(try_finish(pin!(results.next())).is_err());
    a.wait_for_start().await;
    b.wait_for_start().await;
    drop(submit);
    parent.request_cancel();

    // Drive the inline coordinators into their drains. Spawned coordinators
    // can reach the same point while the caller waits for the stored inputs.
    assert!(try_finish(pin!(results.next())).is_err());
    for graph in [&a, &b] {
        assert!(
            graph.queued.started.recv().await.is_err(),
            "a dependent started during cancellation"
        );
        graph.queued.value.closed().await;
        assert!(!graph.active.gate.is_closed());
    }

    let cancelled = Some(Err(GraphRunError::<Infallible>::Cancelled.to_string()));
    for graph in [a, b] {
        let mut next = pin!(results.next());
        assert!(try_finish(next.as_mut()).is_err(), "cleanup is still gated");
        graph.active.gate.try_send(()).unwrap();
        assert_eq!(next.await, cancelled);
        assert!(graph.active.value.is_closed());
    }
    assert!(results.next().await.is_none());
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

#[test]
fn inline_mapped_graphs_drain_on_parent_cancellation() {
    let app = InlineApp {
        graph_scope: GraphScope::default(),
        map_limit: NonZeroUsize::new(2).unwrap(),
    };
    block_on(check_cancellation(app));
}
