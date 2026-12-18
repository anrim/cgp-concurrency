use core::convert::Infallible;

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

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Intake {
    Closed,
    FirstTwo,
    Open,
}

pub(crate) async fn check_cancellation<App>(mut app: App, intake: Intake)
where
    App: HasFieldMut<Symbol!("graph_scope"), Value = GraphScope>,
    for<'a> Map<GraphHandlers<GatedGraph>>: Computer<
            &'a App,
            (),
            (),
            Output: AttachStream<LocalBoxStream<'a, Request>, Item = Result<Product![], String>>,
        >,
{
    let parent = CancellationToken::new();
    *app.get_field_mut(PhantomData) = GraphScope::from_token(parent.clone());
    let (submit, requests) = bounded(3);
    let [a, b] = [1, 2].map(|id| GraphProbe::submit(&submit, id));
    let mut requests = pin!(requests);
    let input = match intake {
        Intake::FirstTwo => requests.as_mut().take(2).boxed_local(),
        Intake::Closed | Intake::Open => requests.as_mut().boxed_local(),
    };
    let mut results = Box::pin(Map::<GraphHandlers<GatedGraph>>::stream(
        &app,
        PhantomData::<()>,
        input,
    ));
    assert!(try_finish(pin!(results.next())).is_err());
    a.wait_for_start().await;
    b.wait_for_start().await;
    let c = match intake {
        Intake::Closed => {
            submit.close();
            None
        }
        Intake::FirstTwo | Intake::Open => Some(GraphProbe::submit(&submit, 3)),
    };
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
    for (index, graph) in [a, b].into_iter().enumerate() {
        if index == 1 && intake == Intake::Open {
            // A has freed a map slot. B is still gated, so only C can return.
            assert_eq!(submit.len(), 1, "C was read before the next poll");
            let mut next = pin!(results.next());
            let poll = try_finish(next.as_mut());
            assert!(submit.is_empty(), "scope cancellation stopped intake");
            let result = match poll {
                Ok(result) => result,
                Err(_) => next.await,
            };
            assert_eq!(result, cancelled);
            submit.close();
        }
        let mut next = pin!(results.next());
        assert!(try_finish(next.as_mut()).is_err(), "cleanup is still gated");
        graph.active.gate.try_send(()).unwrap();
        assert_eq!(next.await, cancelled);
        assert!(graph.active.value.is_closed());
    }
    assert!(results.next().await.is_none());
    drop(results);
    if let Some(c) = c {
        assert!(c.active.started.is_empty() && c.queued.started.is_empty());
    }
    if intake == Intake::FirstTwo {
        assert!(!submit.is_closed());
        assert_eq!(submit.len(), 1);
        let [active, _] = requests.next().await.unwrap();
        assert_eq!(active.value.try_recv(), Ok(3));
    }
}
