use async_channel::Receiver;
use cgp_handler::PipeHandlers;
use futures_lite::future::poll_once;

use super::lifecycle::{Gate, gated_node};
use super::*;

pub(super) struct Child;
pub(super) struct Request {
    token: Sender<CancellationToken>,
    first: Node,
    second: Node,
    finished: Sender<()>,
}

struct Probe {
    registered: Receiver<CancellationToken>,
    first: Gate,
    second: Gate,
    finished: Receiver<()>,
}

fn child() -> (Request, Probe) {
    let (token, registered) = bounded(1);
    let (finish, finished) = bounded(1);
    let (a, first) = gated_node();
    let (b, second) = gated_node();
    (
        Request {
            token,
            first: a,
            second: b,
            finished: finish,
        },
        Probe {
            registered,
            first,
            second,
            finished,
        },
    )
}

impl<App> DefineGraph<App, (), Request> for Child
where
    App: HasAsyncExecutor + HasErrorType<Error = String>,
    Supplied<Node>: RegisterNode<App, (), AwaitNode, Output = Node>,
{
    type Requests = Product![];

    fn register<'g>(
        _: &'g App,
        graph: &mut HandlerGraph<'g, App>,
        request: Request,
    ) -> (usize, Self::Requests)
    where
        Request: 'g,
    {
        request.token.try_send(graph.cancellation_token()).unwrap();
        let a = graph.root::<AwaitNode, _>(request.first);
        let b = graph.root::<AwaitNode, _>(request.second);
        let finish = graph.root::<AwaitNode, Node>(Box::pin(async move {
            request.finished.try_send(()).unwrap();
            Ok(())
        }));
        graph.order(a.id(), b.id());
        graph.order(b.id(), finish.id());
        (1, product![])
    }
}

#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (crate::executor::App<Arc<R>>, (), Request) for GraphHandlers<Child>);

pub(super) async fn cancel_one_child<App>(app: &App)
where
    App: CanRunHandlerGraph<Error = String>,
    App::Executor: ExecuteGraph<App>,
    GraphHandlers<Child>: Handler<App, (), Request, Output = Product![]>,
    Supplied<Request>: RegisterNode<App, (), GraphHandlers<Child>, Output = Request>,
    Supplied<Node>: RegisterNode<App, (), AwaitNode, Output = Node>,
{
    let mut outer = HandlerGraph::<App>::new();
    let parent = outer.cancellation_token();
    let [(left, a), (right, b)] = [(); 2].map(|()| child());
    let first = outer.root::<GraphHandlers<Child>, _>(left);
    outer.root::<GraphHandlers<Child>, _>(right);
    let (queued, skipped) = gated_node();
    let after = outer.root::<AwaitNode, _>(queued);
    outer.order(first.id(), after.id());

    let mut run = outer.run(app, 2, product![]);
    while_pending(Pin::new(&mut run), async {
        a.first.started.recv().await.unwrap();
        b.first.started.recv().await.unwrap();
    })
    .await;
    let left_token = a.registered.recv().await.unwrap();
    let right_token = b.registered.recv().await.unwrap();
    left_token.request_cancel();
    assert!(
        while_pending(Pin::new(&mut run), a.second.started.recv())
            .await
            .is_err()
    );
    a.first.release.try_send(Ok(())).unwrap();
    // The parent has observed the left child's error and discarded its dependent.
    assert!(
        while_pending(Pin::new(&mut run), skipped.started.recv())
            .await
            .is_err()
    );
    b.first.release.try_send(Ok(())).unwrap();
    while_pending(Pin::new(&mut run), b.second.started.recv())
        .await
        .unwrap();
    b.second.release.try_send(Ok(())).unwrap();
    let cancelled = GraphRunError::<core::convert::Infallible>::Cancelled.to_string();
    assert_eq!(run.await, Err(GraphRunError::Handler(cancelled)));
    assert!(!parent.is_cancelled() && !right_token.is_cancelled());
    assert_eq!(b.finished.try_recv(), Ok(()));
    assert!(a.finished.recv().await.is_err());
}

pub(super) type Inbox = (Sender<()>, Receiver<Request>);

#[cgp_impl(new ReceiveChild)]
impl Handler<(), Inbox>
where
    Self: HasErrorType<Error = String>,
{
    type Output = Request;
    async fn handle(&self, _: PhantomData<()>, (start, inbox): Inbox) -> Result<Request, String> {
        start.try_send(()).unwrap();
        Ok(inbox.recv().await.unwrap())
    }
}

pub(super) type LateChild = PipeHandlers<Product![ReceiveChild, GraphHandlers<Child>]>;

#[cfg(any(feature = "tokio", feature = "smol"))]
impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (crate::executor::App<Arc<R>>, (), Inbox) for LateChild);

pub(super) async fn late_child<App>(app: &App)
where
    App: CanRunHandlerGraph<Error = String>,
    App::Executor: ExecuteGraph<App>,
    LateChild: Handler<App, (), Inbox, Output = Product![]>,
    Supplied<Inbox>: RegisterNode<App, (), LateChild, Output = Inbox>,
{
    let mut outer = HandlerGraph::<App>::new();
    let (submit, inbox) = bounded(1);
    let (start, started) = bounded(1);
    let output = outer.root::<LateChild, _>((start, inbox));
    let mut run = outer.run(app, 1, output);
    while_pending(Pin::new(&mut run), started.recv())
        .await
        .unwrap();
    assert!(poll_once(run.cancel()).await.is_none());
    let (input, probe) = child();
    submit.try_send(input).unwrap();
    assert_eq!(run.await, Err(GraphRunError::Cancelled));
    assert!(probe.registered.recv().await.unwrap().is_cancelled());
    assert!(probe.first.started.recv().await.is_err());
    assert!(probe.second.started.recv().await.is_err());
}
