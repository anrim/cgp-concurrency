use async_channel::{Receiver, unbounded};
use futures_lite::future::poll_once;

use super::*;

pub(super) struct Tracked(Sender<()>);

impl Drop for Tracked {
    fn drop(&mut self) {
        let _ = self.0.try_send(());
    }
}

fn tracked() -> (Tracked, Receiver<()>) {
    let (notify, dropped) = unbounded();
    (Tracked(notify), dropped)
}

async fn released_once(dropped: &Receiver<()>, immediate: bool) {
    if immediate {
        assert!(dropped.is_closed(), "the value outlived its owner");
    }
    assert_eq!(dropped.recv().await, Ok(()));
    assert!(dropped.recv().await.is_err());
}

pub(super) struct Gate {
    pub(super) started: Receiver<()>,
    dropped: Receiver<()>,
    pub(super) release: Sender<Result<(), String>>,
    finished: Receiver<()>,
}

pub(super) fn gated_node() -> (Node, Gate) {
    let (start, started) = bounded(1);
    let (release, gate) = bounded(1);
    let (finish, finished) = bounded(1);
    let (guard, dropped) = tracked();
    let node = Box::pin(async move {
        let _guard = guard;
        start.try_send(()).unwrap();
        let result = gate.recv().await.unwrap();
        finish.try_send(()).unwrap();
        result
    });
    (
        node,
        Gate {
            started,
            release,
            finished,
            dropped,
        },
    )
}

struct Gates {
    first: Gate,
    sibling: Gate,
    queued: Gate,
}

fn gated_panic() -> (Node, Gate) {
    let (wait, gate) = gated_node();
    let node = Box::pin(async move {
        wait.await.unwrap();
        panic!("failed step")
    });
    (node, gate)
}

fn add_gates<App>(graph: &mut HandlerGraph<'_, App>, (a, first): (Node, Gate)) -> (Gates, NodeId)
where
    App: HasAsyncExecutor + HasErrorType<Error = String>,
    Supplied<Node>: RegisterNode<App, (), AwaitNode, Output = Node>,
{
    let (b, sibling) = gated_node();
    let (c, queued) = gated_node();
    let first_node = graph.root::<AwaitNode, _>(a);
    let active = graph.root::<AwaitNode, _>(b);
    let later = graph.root::<AwaitNode, _>(c);
    graph.order(active.id(), later.id());
    (
        Gates {
            first,
            sibling,
            queued,
        },
        first_node.id(),
    )
}

impl Gates {
    async fn both_started(&self) {
        self.first.started.recv().await.unwrap();
        self.sibling.started.recv().await.unwrap();
    }

    async fn fail_and_observe_drain<F: Future>(&self, run: Pin<&mut F>) {
        self.first.release.try_send(Err("first".into())).unwrap();
        self.observe_drain(run).await;
    }

    async fn observe_drain<F: Future>(&self, run: Pin<&mut F>) {
        // The runner discards the queued factory only after it records the error.
        assert!(
            while_pending(run, self.queued.started.recv())
                .await
                .is_err()
        );
        assert!(!self.sibling.release.is_closed());
    }
}

pub(super) async fn failure_then_cancel<App>(app: &App)
where
    App: CanRunHandlerGraph<Error = String>,
    App::Executor: ExecuteGraph<App>,
    Supplied<Node>: RegisterNode<App, (), AwaitNode, Output = Node>,
{
    let mut graph = HandlerGraph::<App>::new();
    let (gates, _) = add_gates(&mut graph, gated_node());
    let token = graph.cancellation_token();
    let mut run = graph.run(app, 2, product![]);
    while_pending(Pin::new(&mut run), gates.both_started()).await;
    gates.fail_and_observe_drain(Pin::new(&mut run)).await;
    assert!(
        !token.is_cancelled(),
        "a node failure must leave the token alone"
    );
    assert!(poll_once(run.cancel()).await.is_none());
    assert!(token.is_cancelled());
    gates.sibling.release.try_send(Err("later".into())).unwrap();
    assert_eq!(run.await, Err(GraphRunError::Handler("first".into())));
    assert_eq!(
        gates.sibling.finished.try_recv(),
        Ok(()),
        "the caller returned before the sibling finished"
    );
}

pub(super) async fn incomplete<App>(app: &App)
where
    App: CanRunHandlerGraph<Error = String>,
    App::Executor: ExecuteGraph<App>,
    Supplied<Node>: RegisterNode<App, (), AwaitNode, Output = Node>,
{
    let mut graph = HandlerGraph::<App>::new();
    let (node, gate) = gated_node();
    let requested = graph.root::<AwaitNode, _>(node);
    assert_eq!(
        graph.run(app, 1, requested).await,
        Err(GraphRunError::Incomplete)
    );
    assert!(gate.started.recv().await.is_err());
}

#[cfg(panic = "unwind")]
#[test]
fn inline_panic_reaches_the_caller_and_drop_releases_the_run() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    crate::graph_executors::inline(1, async |app| {
        let mut graph = HandlerGraph::<crate::graph_executors::InlineApp>::new();
        let (gates, first) = add_gates(&mut graph, gated_panic());
        let (payload, retained) = tracked();
        let output = graph.root::<ReturnInput, _>(payload);
        graph.order(output.id(), first);
        let mut run = graph.run(app, 2, output);
        while_pending(Pin::new(&mut run), gates.both_started()).await;
        assert!(!retained.is_closed());
        gates.first.release.try_send(Ok(())).unwrap();
        let panic = catch_unwind(AssertUnwindSafe(|| {
            let _ = cgp_concurrency_tests::try_finish(Pin::new(&mut run));
        }))
        .unwrap_err();
        assert_eq!(panic.downcast_ref::<&str>(), Some(&"failed step"));
        drop(run);
        for receipt in [
            &retained,
            &gates.first.dropped,
            &gates.sibling.dropped,
            &gates.queued.dropped,
        ] {
            released_once(receipt, true).await;
        }
        assert!(gates.queued.started.recv().await.is_err());
    });
}

#[cfg(any(feature = "tokio", feature = "smol"))]
pub(super) async fn panicking_node<App>(app: &App)
where
    App: CanRunHandlerGraph<Error = String>,
    App::Executor: ExecuteGraph<App>,
    Supplied<Node>: RegisterNode<App, (), AwaitNode, Output = Node>,
{
    let mut graph = HandlerGraph::<App>::new();
    let (gates, _) = add_gates(&mut graph, gated_panic());
    let mut run = graph.run(app, 2, product![]);
    while_pending(Pin::new(&mut run), gates.both_started()).await;
    gates.first.release.try_send(Ok(())).unwrap();
    gates.observe_drain(Pin::new(&mut run)).await;
    assert!(poll_once(&mut run).await.is_none());
    gates.sibling.release.try_send(Ok(())).unwrap();
    let error = TaskFailure::Panicked(Some("failed step".into())).to_string();
    assert_eq!(run.await, Err(GraphRunError::Handler(error)));
    assert_eq!(gates.sibling.finished.try_recv(), Ok(()));
    released_once(&gates.sibling.dropped, true).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum DropAt {
    BeforePoll,
    WhileRunning,
    DuringErrorDrain,
}

pub(super) async fn drop_owner<App>(app: &App, spawned: bool)
where
    App: CanRunHandlerGraph<Error = String>,
    App::Executor: ExecuteGraph<App> + ShareOutput<Tracked>,
    Supplied<Node>: RegisterNode<App, (), AwaitNode, Output = Node>,
    Supplied<Tracked>: RegisterNode<App, (), ReturnInput, Output = Tracked>,
{
    for when in [
        DropAt::BeforePoll,
        DropAt::WhileRunning,
        DropAt::DuringErrorDrain,
    ] {
        let mut graph = HandlerGraph::<App>::new();
        let (gates, first) = add_gates(&mut graph, gated_node());
        let (payload, dropped) = tracked();
        let retained = graph.root::<ReturnInput, _>(payload);
        let (payload, shared_dropped) = tracked();
        let output = graph.root::<ReturnInput, _>(payload);
        let spare = graph.share(output);
        graph.order(retained.id(), first.clone());
        graph.order(spare.id(), first);
        let mut run = graph.run(app, 2, product![retained, spare.clone()]);
        if when != DropAt::BeforePoll {
            while_pending(Pin::new(&mut run), gates.both_started()).await;
            assert!(dropped.is_empty() && !dropped.is_closed());
            assert!(shared_dropped.is_empty() && !shared_dropped.is_closed());
        }
        // Before the first poll every configuration owns only local registrations.
        // Once spawned, a node releases its captures when its executor processes abort.
        let immediate = !spawned || when == DropAt::BeforePoll;
        let outputs_released = async {
            released_once(&dropped, immediate).await;
            released_once(&shared_dropped, immediate).await;
        };
        if when == DropAt::DuringErrorDrain {
            gates.fail_and_observe_drain(Pin::new(&mut run)).await;
            while_pending(Pin::new(&mut run), outputs_released).await;
            assert!(
                !gates.sibling.release.is_closed(),
                "the sibling must still be draining"
            );
            drop(run);
        } else {
            drop(run);
            outputs_released.await;
        }
        for receipt in [
            &gates.first.dropped,
            &gates.sibling.dropped,
            &gates.queued.dropped,
        ] {
            released_once(receipt, immediate).await;
        }
        assert!(gates.queued.started.recv().await.is_err());
        if when == DropAt::BeforePoll {
            assert!(gates.first.started.recv().await.is_err());
            assert!(gates.sibling.started.recv().await.is_err());
        }
        drop(spare);
    }
}
