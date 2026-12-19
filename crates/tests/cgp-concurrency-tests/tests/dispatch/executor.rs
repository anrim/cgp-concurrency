mod branch_errors;
mod combinators;
mod lifecycle;
pub(super) mod local;
mod nested_limit;
mod ordered_batches;
pub(super) mod parallel;
mod stream_map;

use core::convert::Infallible;
use core::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::{self, ThreadId};

use async_channel::{Receiver, Sender, bounded, unbounded};
use cgp::component::UseContext;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::PipeHandlers;
use futures_lite::future::{block_on, zip};
use parallel::{Branch, Meet, Seed};

#[derive(Clone, HasField)]
pub(super) struct App<R = ()> {
    runtime: R,
    pub(super) map_limit: NonZeroUsize,
    pub(super) queue_capacity: NonZeroUsize,
    graph_scope: GraphScope,
    pub(super) runs: Arc<AtomicUsize>,
    pub(super) return_early: bool,
    clones: CloneCount,
    arrivals: Option<std::sync::mpsc::Sender<parallel::Arrival>>,
}

// Count application clones independently of the executor's Rc or Arc handles.
#[derive(Default)]
pub(super) struct CloneCount(Arc<AtomicUsize>);

impl Clone for CloneCount {
    fn clone(&self) -> Self {
        self.0.fetch_add(1, Ordering::Relaxed);
        Self(self.0.clone())
    }
}

type Worker<R> = App<Arc<R>>;

impl<R> App<R> {
    pub(super) fn clone_count(&self) -> usize {
        self.clones.0.load(Ordering::Relaxed)
    }

    pub(super) fn new(runtime: R) -> Self {
        Self {
            runtime,
            map_limit: NonZeroUsize::new(2).unwrap(),
            queue_capacity: NonZeroUsize::MIN,
            graph_scope: GraphScope::default(),
            runs: Arc::default(),
            return_early: false,
            clones: CloneCount::default(),
            arrivals: None,
        }
    }
}

impl<R: Default> Default for App<R> {
    fn default() -> Self {
        Self::new(R::default())
    }
}

impl<R> HasRuntime for Worker<R> {
    fn runtime(&self) -> &R {
        &self.runtime
    }
}

impl<R> CanRaiseError<TaskFailure> for App<R> {
    fn raise_error(error: TaskFailure) -> String {
        error.to_string()
    }
}

impl<R> HasErrorType for App<R> {
    type Error = String;
}

impl<R> CanRaiseError<GraphRunError<Infallible>> for App<R> {
    fn raise_error(error: GraphRunError<Infallible>) -> String {
        error.to_string()
    }
}

// All executors must consult the same scheduling provider, including nested runs.
#[cgp_impl(new CountRuns)]
impl<R> HandlerGraphRunner for App<R>
where
    App<R>: HasAsyncExecutor,
{
    type Scope = ();

    async fn run_validated_graph(
        &self,
        graph: &mut ValidatedGraph<'_, String, <App<R> as HasAsyncExecutor>::Executor>,
    ) -> Result<(), String> {
        self.runs.fetch_add(1, Ordering::Relaxed);
        if self.return_early {
            return Ok(());
        }
        RunDependencyGraph::run_validated_graph(self, graph).await
    }
}

delegate_components! {
    App {
        HandlerComponent: UseDelegate<Commands>,
        AsyncExecutorComponent: InlineExecution,
        HandlerGraphRunnerComponent: WithGraphScope<CountRuns>,
    }
}

delegate_components! {
    <R> Worker<R> {
        RuntimeTypeProviderComponent: UseType<R>,
        AsyncExecutorComponent: WorkerExecution,
        HandlerGraphRunnerComponent: WithGraphScope<CountRuns>,
        TaskSpawnerComponent: UseRuntime,
        HandlerComponent: UseDelegate<new Commands {
            (): GraphHandlers<Checks>,
            Seed: Meet,
            <const N: u8> Branch<N>: Meet,
        }>,
    }
}

type Release = Sender<Result<(), String>>;

enum Event {
    Started(char, ThreadId, Release),
    Finished(char),
}

type Node = (char, Sender<Event>);
type Input = (usize, Sender<Event>);

#[cgp_impl(new Check)]
impl<R> Handler<(), Node> for App<R> {
    type Output = char;

    async fn handle(&self, _: PhantomData<()>, (name, events): Node) -> Result<char, String> {
        let (release, gate) = bounded(1);
        events
            .try_send(Event::Started(name, thread::current().id(), release))
            .unwrap();
        let result = gate.recv().await.unwrap();
        events.try_send(Event::Finished(name)).unwrap();
        result.map(|()| name)
    }
}

impl_send_handler!([R: Send + Sync] (Worker<R>, (), Node) for Check);

pub struct Checks;

impl<R> DefineGraph<App<R>, (), Input> for Checks
where
    App<R>: HasAsyncExecutor,
    Supplied<Node>: RegisterNode<App<R>, (), Check, Output = Node>,
{
    type Requests = Product![
        OutputOf<App<R>, char>,
        OutputOf<App<R>, char>,
        OutputOf<App<R>, char>
    ];

    fn register<'g>(
        _: &'g App<R>,
        graph: &mut HandlerGraph<'g, App<R>, ()>,
        (limit, events): Input,
    ) -> (usize, Self::Requests)
    where
        Input: 'g,
    {
        let slow = graph.root::<Check, _>(('a', events.clone()));
        let prerequisite = graph.root::<Check, _>(('b', events.clone()));
        let first = graph.root::<Check, _>(('c', events.clone()));
        let second = graph.root::<Check, _>(('d', events));
        graph.order(prerequisite.id(), first.id());
        graph.order(prerequisite.id(), second.id());
        (limit, product![second, slow, first])
    }
}

#[cgp_impl(new Report)]
impl<R> Handler<(), Product![char, char, char]> for App<R> {
    type Output = String;

    async fn handle(
        &self,
        _: PhantomData<()>,
        product![x, y, z]: Product![char, char, char],
    ) -> Result<String, String> {
        Ok([x, y, z].into_iter().collect())
    }
}

type Pipeline = PipeHandlers<Product![UseContext, Report]>;
impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, (), Input) for Pipeline);

const CASES: [(usize, bool); 4] = [(1, false), (2, false), (2, true), (0, false)];

async fn start(events: &Receiver<Event>, worker: bool) -> (char, Release) {
    let Event::Started(name, thread, release) = events.recv().await.unwrap() else {
        panic!("expected a node to start");
    };
    assert_eq!(thread != thread::current().id(), worker);
    (name, release)
}

async fn finish(events: &Receiver<Event>, expected: char) {
    let Event::Finished(name) = events.recv().await.unwrap() else {
        panic!("another node started before {expected} finished");
    };
    assert_eq!(name, expected);
}

async fn drive(events: Receiver<Event>, worker: bool, limit: usize, fail: bool) {
    if limit == 1 {
        let mut finished = String::new();
        for _ in 0..4 {
            let (name, release) = start(&events, worker).await;
            if matches!(name, 'c' | 'd') {
                assert!(finished.contains('b'));
            }
            release.try_send(Ok(())).unwrap();
            finish(&events, name).await;
            finished.push(name);
        }
    } else if limit == 2 {
        // Hold A while B releases C and D. Either root can start first.
        let roots = (start(&events, worker).await, start(&events, worker).await);
        let (slow, prerequisite) = match roots {
            (('a', a), ('b', b)) | (('b', b), ('a', a)) => (a, b),
            _ => panic!("only the two roots are ready"),
        };
        if fail {
            prerequisite.try_send(Err("check failed".into())).unwrap();
            finish(&events, 'b').await;
            // Only one failure here. The lifecycle test gates a second error on the drain.
            slow.try_send(Ok(())).unwrap();
        } else {
            prerequisite.try_send(Ok(())).unwrap();
            finish(&events, 'b').await;
            // Only one slot is free. Each successor must finish before the next starts.
            for _ in 0..2 {
                let (name, release) = start(&events, worker).await;
                assert!(matches!(name, 'c' | 'd'));
                release.try_send(Ok(())).unwrap();
                finish(&events, name).await;
            }
            slow.try_send(Ok(())).unwrap();
        }
        finish(&events, 'a').await;
    }
    // A zero limit rejects the graph before the first event.
    assert!(events.recv().await.is_err());
}

fn expected_result(limit: usize, fail: bool) -> Result<String, String> {
    match (limit, fail) {
        (0, _) => Err(GraphError::ZeroLimit.to_string()),
        (_, true) => Err("check failed".into()),
        _ => Ok("dac".into()),
    }
}

async fn compare<R: CanSpawnTask + Send + Sync + 'static>(
    runtime: Arc<R>,
    limit: usize,
    fail: bool,
) {
    let inline = App::<()>::default();
    let (send, events) = unbounded();
    let run = crate::first_response(cgp_concurrency::stream::once((limit, send)), |request| {
        Pipeline::handle(&inline, PhantomData, request)
    });
    let (expected, ()) = zip(run, drive(events, false, limit, fail)).await;
    assert_eq!(expected, expected_result(limit, fail));

    let (send, events) = unbounded();
    let worker = Worker::new(runtime);
    let runs = worker.runs.clone();
    let parent = SpawnWorkerTasks::<Product![Pipeline]>::on(worker.clone());
    let tasks = parent.spawn(PhantomData::<()>, worker, product![(limit, send)]);
    drop(parent);
    drive(events, true, limit, fail).await;
    let product![outcome] = tasks.await;
    assert_eq!(outcome, TaskOutcome::Completed(expected));
    // Invalid graphs never enter the runner.
    let expected_runs = usize::from(limit != 0);
    assert_eq!(inline.runs.load(Ordering::Relaxed), expected_runs);
    assert_eq!(runs.load(Ordering::Relaxed), expected_runs);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_matches_inline_execution() {
    let pool = parallel::tokio_pool();
    for (limit, fail) in CASES {
        block_on(compare(pool.clone(), limit, fail));
    }
}

#[cfg(feature = "smol")]
#[test]
fn smol_matches_inline_execution() {
    parallel::with_smol(|pool| {
        for (limit, fail) in CASES {
            block_on(compare(pool.clone(), limit, fail));
        }
    });
}
