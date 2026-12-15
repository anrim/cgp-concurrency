use super::lifecycle::gated_node;
use super::*;

type Decision = Sender<Result<(), String>>;
type Checks = [Sender<Decision>; 2];
pub(super) struct Check<const I: usize>;

#[cgp_impl(Check<I>)]
impl<const I: usize> Handler<(), Checks>
where
    Self: HasErrorType<Error = String>,
{
    type Output = ();

    async fn handle(&self, _: PhantomData<()>, checks: Checks) -> Result<(), String> {
        let (decide, decision) = bounded(1);
        checks[I].try_send(decide).unwrap();
        decision.recv().await.unwrap()
    }
}

type Both = ParallelHandlers<Product![Check<0>, Check<1>]>;

#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: Send + Sync, const I: usize] (crate::executor::App<Arc<R>>, (), Checks) for Check<I>);
#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (crate::executor::App<Arc<R>>, (), Checks) for Both);

pub(super) async fn error_during_group<App>(app: &App)
where
    App: CanRunHandlerGraph<Error = String>,
    App::Executor: ExecuteGraph<App>,
    Both: Handler<App, (), Checks, Output = Product![(), ()]>,
    Supplied<Checks>: RegisterNode<App, (), Both, Output = Checks>,
    Supplied<Node>: RegisterNode<App, (), AwaitNode, Output = Node>,
{
    let [(left, left_started), (right, right_started)] = [(); 2].map(|()| bounded(1));
    let mut graph = HandlerGraph::<App>::new();
    let group = graph.root::<Both, _>([left, right]);
    let (work, sibling) = gated_node();
    let first = graph.root::<AwaitNode, _>(work);
    let (work, next) = gated_node();
    let second = graph.root::<AwaitNode, _>(work);
    graph.order(first.id(), second.id());
    let (work, dependent) = gated_node();
    let after_group = graph.root::<AwaitNode, _>(work);
    graph.order(group.id(), after_group.id());

    let mut run = pin!(graph.run(app, 2, group));
    let (left, right) = while_pending(run.as_mut(), async {
        sibling.started.recv().await.unwrap();
        (
            left_started.recv().await.unwrap(),
            right_started.recv().await.unwrap(),
        )
    })
    .await;
    right.try_send(Err("right branch".into())).unwrap();
    while_pending(run.as_mut(), right.closed()).await;

    // The group still holds one slot. Finishing its sibling must refill the other.
    sibling.release.try_send(Ok(())).unwrap();
    while_pending(run.as_mut(), next.started.recv())
        .await
        .unwrap();
    next.release.try_send(Err("other node".into())).unwrap();
    // The graph has recorded the independent error and discarded the dependent.
    assert!(
        while_pending(run.as_mut(), dependent.started.recv())
            .await
            .is_err()
    );
    left.try_send(Err("left branch".into())).unwrap();
    assert_eq!(run.await, Err(GraphRunError::Handler("other node".into())));
    assert!(left.is_closed());
}
