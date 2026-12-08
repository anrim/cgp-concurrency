use std::sync::mpsc;
use std::time::Duration;

use cgp_concurrency::hypershell::{Apply, Inputs, Shared, graph, hypershell};
use futures_lite::future::poll_once;

use super::*;

// These commands stay inside a single poll until the observer releases them.
// A timeout only bounds a broken implementation. No timing measurement proves overlap.
pub(super) type Arrival = (ThreadId, mpsc::Sender<()>);

pub(super) struct Seed;
pub(super) struct Branch<const N: u8>;

pub(super) struct Meet;

impl<R> App<R> {
    pub(super) fn meet(&self) {
        if let Some(arrivals) = &self.arrivals {
            let (release, wait) = mpsc::channel();
            arrivals.send((thread::current().id(), release)).unwrap();
            wait.recv_timeout(Duration::from_secs(10))
                .expect("siblings must overlap");
        }
    }
}

#[cgp_impl(Meet)]
impl<R> Handler<Seed, ()> for App<R> {
    type Output = u8;

    async fn handle(&self, _: PhantomData<Seed>, (): ()) -> Result<u8, String> {
        Ok(40)
    }
}

impl_send_handler!([R: Send + Sync] (Worker<R>, Seed, ()) for UseContext);

#[graph(limit = 2)]
type Siblings = hypershell! {
    Graph[
        Shared<Seed>,
        Apply<Branch<1>, Inputs[Seed]>,
        Apply<Branch<2>, Inputs[Seed]>,
    ]
};

#[cgp_impl(Meet)]
impl<R, const N: u8> Handler<Branch<N>, Arc<u8>> for App<R> {
    type Output = std::cell::Cell<u8>;

    async fn handle(
        &self,
        _: PhantomData<Branch<N>>,
        seed: Arc<u8>,
    ) -> Result<Self::Output, String> {
        assert!(N != 0, "branch failed");
        self.meet();
        Ok(std::cell::Cell::new(*seed + N))
    }
}

impl_send_handler!([R: Send + Sync, const N: u8] (Worker<R>, Branch<N>, Arc<u8>) for UseContext);

fn siblings<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
    let inline = App::<()>::default();
    let expected = block_on(Siblings::handle(&inline, PhantomData::<Siblings>, ())).unwrap();
    assert_eq!(inline.runs.load(Ordering::Relaxed), 1);
    overlap(runtime, |app| {
        assert_eq!(
            block_on(Siblings::handle(app, PhantomData::<Siblings>, ())).unwrap(),
            expected
        );
        assert_eq!(app.runs.load(Ordering::Relaxed), 1);
    });
}

pub(super) fn overlap<R>(runtime: Arc<R>, run: impl FnOnce(&Worker<R>)) {
    let (arrivals, observed) = mpsc::channel();
    let mut app = Worker::new(runtime);
    app.arrivals = Some(arrivals);
    let caller = thread::current().id();
    thread::scope(|scope| {
        scope.spawn(move || {
            let (a, release_a) = observed.recv_timeout(Duration::from_secs(10)).unwrap();
            let (b, release_b) = observed.recv_timeout(Duration::from_secs(10)).unwrap();
            assert_ne!(a, caller);
            assert_ne!(b, caller);
            assert_ne!(a, b);
            release_a.send(()).unwrap();
            release_b.send(()).unwrap();
        });
        run(&app);
    });
}

async fn panic_outcome<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
    let app = Worker::new(runtime);
    // A panicking command returns no handler result. Its task failure is raised on the app.
    #[graph(limit = 1)]
    type PanickingGraph = hypershell! { Graph[Shared<Seed>, Apply<Branch<0>, Inputs[Seed]>] };
    let error = PanickingGraph::handle(&app, PhantomData::<PanickingGraph>, ())
        .await
        .unwrap_err();
    assert_eq!(
        error,
        TaskFailure::Panicked(Some("branch failed".into())).to_string()
    );
}

async fn dependencies<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
    let app = Worker::new(runtime);
    for limit in [1, 2] {
        let (send, events) = unbounded();
        let mut graph = HandlerGraph::<Worker<R>>::new();
        let (limit, requests) = Checks::register(&app, &mut graph, (limit, send));
        let run = graph.run(&app, limit, requests);
        let (result, ()) = zip(run, drive(events, true, limit, false)).await;
        assert_eq!(result.unwrap(), product!['d', 'a', 'c']);
    }
}

// share() allocates a cache in the receiving graph. Even if the producer
// belongs to the graph being run, a cache allocated elsewhere is invalid.
async fn foreign_cache<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
    let app = Worker::new(runtime);
    let mut source = HandlerGraph::<Worker<R>>::new();
    let mut other = HandlerGraph::<Worker<R>>::new();
    let output = source.root::<ReturnInput, _>(42);
    let misplaced = other.share(output);
    drop(other);
    assert_eq!(
        source.run(&app, 1, misplaced).await,
        Err(GraphRunError::Invalid(GraphError::ForeignNode(0)))
    );
    assert_eq!(app.runs.load(Ordering::Relaxed), 0);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_rejects_foreign_shared_output() {
    block_on(foreign_cache(tokio_pool()));
}

#[cfg(feature = "smol")]
#[test]
fn smol_rejects_foreign_shared_output() {
    with_smol(|pool| block_on(foreign_cache(pool)));
}

// A completed task with no registered readers must release its result even
// while the caller is elsewhere and cannot poll the coordinator.
struct Unread;
type Payload = (Receiver<()>, mpsc::Sender<()>);

#[cgp_impl(new Wait)]
impl<R> Handler<(), Payload> for Worker<R> {
    type Output = mpsc::Sender<()>;

    async fn handle(
        &self,
        _: PhantomData<()>,
        (gate, value): Payload,
    ) -> Result<Self::Output, String> {
        gate.recv().await.unwrap();
        Ok(value)
    }
}

impl_send_handler!([R: Send + Sync] (Worker<R>, (), Payload) for Wait);

impl<R: CanSpawnTask + Send + Sync + 'static> DefineGraph<Worker<R>, (), Payload> for Unread {
    type Requests = Product![];

    fn register<'g>(
        _: &'g Worker<R>,
        graph: &mut HandlerGraph<'g, Worker<R>, ()>,
        input: Payload,
    ) -> (usize, Self::Requests)
    where
        Payload: 'g,
    {
        graph.root::<Wait, _>(input);
        (1, product![])
    }
}

fn unread<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
    let app = Worker::new(runtime);
    let (release, gate) = bounded(1);
    let (value, dropped) = mpsc::channel();
    let mut run = std::pin::pin!(GraphHandlers::<Unread>::handle(
        &app,
        PhantomData,
        (gate, value),
    ));
    assert!(block_on(poll_once(run.as_mut())).is_none());
    release.try_send(()).unwrap();
    assert_eq!(
        dropped.recv_timeout(Duration::from_secs(5)),
        Err(mpsc::RecvTimeoutError::Disconnected)
    );
    block_on(run).unwrap();
}

#[cfg(feature = "tokio")]
pub(crate) fn tokio_pool() -> Arc<cgp_concurrency::tokio::Executor> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    Arc::new(runtime.into())
}

#[cfg(feature = "smol")]
pub(crate) fn with_smol(run: impl FnOnce(Arc<cgp_concurrency::smol::Executor>)) {
    let executor = Arc::new(cgp_concurrency::smol::Executor::new());
    thread::scope(|scope| {
        let (stop, stopped) = bounded::<()>(1);
        for _ in 0..2 {
            let stopped = stopped.clone();
            let executor = &executor;
            scope.spawn(move || executor.block_on(stopped.recv()));
        }
        run(executor.clone());
        drop(stop);
    });
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_releases_unread_results_before_join() {
    unread(tokio_pool());
}

#[cfg(feature = "smol")]
#[test]
fn smol_releases_unread_results_before_join() {
    with_smol(unread);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_respects_limits_and_releases_dependents() {
    block_on(dependencies(tokio_pool()));
}

#[cfg(feature = "smol")]
#[test]
fn smol_respects_limits_and_releases_dependents() {
    with_smol(|pool| block_on(dependencies(pool)));
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_runs_siblings_on_distinct_workers() {
    siblings(tokio_pool());
}

#[cfg(feature = "smol")]
#[test]
fn smol_runs_siblings_on_distinct_workers() {
    with_smol(siblings);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_raises_node_panics() {
    block_on(panic_outcome(tokio_pool()));
}

#[cfg(feature = "smol")]
#[test]
fn smol_raises_node_panics() {
    with_smol(|pool| block_on(panic_outcome(pool)));
}
