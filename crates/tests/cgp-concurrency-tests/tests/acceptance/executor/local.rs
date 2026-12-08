//! A local task can make progress while its coordinator is unpolled.
use core::num::NonZeroUsize;
use std::rc::Rc;

use cgp::field::traits::HasField;
use futures_lite::future::{poll_once, yield_now};

use super::*;

type Local<R> = App<Rc<R>>;

impl<R> HasRuntime for Local<R> {
    fn runtime(&self) -> &R {
        &self.runtime
    }
}

delegate_components! {
    <R> Local<R> {
        RuntimeTypeProviderComponent: UseType<R>,
        LocalTaskSpawnerComponent: UseRuntime,
        AsyncExecutorComponent: LocalExecution,
        HandlerGraphRunnerComponent: WithGraphScope<CountRuns>,
        HandlerComponent: UseDelegate<Commands>,
    }
}

#[cgp_impl(new Read)]
impl<R> Handler<(), Rc<u8>> for Local<R> {
    type Output = Rc<u8>;

    async fn handle(&self, _: PhantomData<()>, value: Rc<u8>) -> Result<Rc<u8>, String> {
        yield_now().await;
        assert!(*value != 0, "bad item");
        Ok(value)
    }
}

type Batch = Map<Read, UseContext>;
impl<R> HasField<Batch> for Local<R> {
    type Value = NonZeroUsize;

    fn get_field(&self, _: PhantomData<Batch>) -> &NonZeroUsize {
        &NonZeroUsize::MIN
    }
}

async fn groups<R: CanSpawnLocalTask + 'static>(app: &Local<R>) {
    type Pair = ParallelHandlers<Product![Read, Read]>;
    let item = Rc::new(3);
    let product![a, b] = Pair::handle(app, PhantomData, item.clone()).await.unwrap();
    assert!(Rc::ptr_eq(&a, &b));

    let error = TaskFailure::Panicked(Some("bad item".into())).to_string();
    let results = Batch::map(app, [Rc::new(0), item.clone()]).await;
    assert_eq!(results, [Err(error), Ok(item.clone())]);

    let mut graph = HandlerGraph::<Local<R>>::new();
    let root = graph.root::<Read, _>(item.clone());
    let shared = graph.share(root);
    let copy = shared.clone();
    let product![a, b] = graph.run(app, 1, product![shared, copy]).await.unwrap();
    assert!(Arc::ptr_eq(&a, &b));
    assert!(Rc::ptr_eq(&a, &item));

    // Poll each owner once to admit work. Both children must start on this thread
    // without another poll of the owner. Dropping it must abort the gated tasks.
    combinators::abort(app.clone(), false).await;
}

async fn nested<R: CanSpawnLocalTask + 'static>(app: &Local<R>, cancel: bool) {
    let (send, events) = unbounded();
    let mut graph = HandlerGraph::<Local<R>>::new();
    let inner = graph.root::<GraphHandlers<Checks>, _>((1, send));
    let mut run = graph.run(app, 1, inner);
    assert!(poll_once(&mut run).await.is_none());
    // No local task has run during the coordinator's first poll. The nested
    // graph now starts independently while this test waits for its first node.
    assert!(events.is_empty());
    let (name, gate) = start(&events, false).await;
    if cancel {
        // Drain the admitted inner node and skip its queued siblings.
        run.cancel();
        assert!(poll_once(&mut run).await.is_none());
        gate.try_send(Ok(())).unwrap();
        finish(&events, name).await;
        assert_eq!(run.await, Err(GraphRunError::Cancelled));
    } else {
        drop(run);
        gate.closed().await;
    }
    assert!(events.recv().await.is_err());
}

fn local_app<R>(runtime: Rc<R>) -> Local<R> {
    Local {
        runtime,
        graph_scope: GraphScope::default(),
        runs: Arc::default(),
        arrivals: None,
    }
}

#[cfg(feature = "tokio")]
fn on_tokio(run: impl AsyncFnOnce(&Local<cgp_concurrency::tokio::LocalExecutor>)) {
    let runtime = Rc::new(cgp_concurrency::tokio::LocalExecutor::new().unwrap());
    runtime.block_on(run(&local_app(runtime.clone())));
}

#[cfg(feature = "smol")]
fn on_smol(run: impl AsyncFnOnce(&Local<cgp_concurrency::smol::LocalExecutor>)) {
    let runtime = Rc::new(cgp_concurrency::smol::LocalExecutor::new());
    runtime.block_on(run(&local_app(runtime.clone())));
}

#[test]
fn filters_keep_owned_rc_inputs_in_local_tasks() {
    #[cfg(feature = "tokio")]
    on_tokio(combinators::local_filter);
    #[cfg(feature = "smol")]
    on_smol(combinators::local_filter);
}

#[test]
fn filter_allows_a_local_predicate_to_hold_rc_across_await() {
    #[cfg(feature = "tokio")]
    on_tokio(combinators::local_predicate);
    #[cfg(feature = "smol")]
    on_smol(combinators::local_predicate);
}

#[test]
fn dropping_local_filters_aborts_pending_work_and_stops_intake() {
    #[cfg(feature = "tokio")]
    on_tokio(combinators::drop_local_filters);
    #[cfg(feature = "smol")]
    on_smol(combinators::drop_local_filters);
}

async fn check<R: CanSpawnLocalTask + 'static>(app: &Local<R>) {
    for (limit, fail) in CASES {
        let (send, events) = unbounded();
        let run = Pipeline::handle(app, PhantomData, (limit, send));
        let (result, ()) = zip(run, drive(events, false, limit, fail)).await;
        assert_eq!(result, expected_result(limit, fail));
    }
    assert_eq!(
        app.runs.load(Ordering::Relaxed),
        CASES.iter().filter(|(limit, _)| *limit > 0).count()
    );
    groups(app).await;
    // An unrequested result must be released by the producer, even while the
    // coordinator is unpolled and a spare handle is still in scope.
    let (mark, released) = bounded::<()>(1);
    let mut graph = HandlerGraph::<Local<R>>::new();
    let spare = graph.root::<ReturnInput, _>(Rc::new(mark));
    let mut run = graph.run(app, 1, product![]);
    assert!(poll_once(&mut run).await.is_none());
    assert!(released.recv().await.is_err());
    run.await.unwrap();
    drop(spare);
    nested(app, true).await;
    nested(app, false).await;
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_runs_owned_local_branches() {
    on_tokio(check);
}

#[cfg(feature = "smol")]
#[test]
fn smol_runs_owned_local_branches() {
    on_smol(check);
}
