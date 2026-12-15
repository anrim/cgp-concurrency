use core::cell::Cell;
use core::convert::Infallible;
use core::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_channel::{Receiver, Sender, bounded};
use cgp::component::UseContext;
use cgp::field::traits::HasField;
use cgp::prelude::*;
use cgp_concurrency::hypershell::{Apply, At, Inputs, Shared, graph, hypershell};
use cgp_concurrency::prelude::*;
use cgp_handler::CanHandle;
use futures_lite::future::{block_on, zip};

#[derive(Clone, Default, HasField)]
struct Context<R = ()> {
    runtime: R,
    graph_scope: GraphScope,
    roots: Arc<AtomicUsize>,
    admission: Option<Admission>,
}

#[derive(Clone)]
struct Admission {
    limit: NonZeroUsize,
    reads: Arc<AtomicUsize>,
    started: Sender<u8>,
    gate: Receiver<bool>,
}

type App = Context<()>;

impl<R> HasErrorType for Context<R> {
    type Error = String;
}

impl<R> CanRaiseError<GraphRunError<Infallible>> for Context<R> {
    fn raise_error(error: GraphRunError<Infallible>) -> Self::Error {
        error.to_string()
    }
}

struct Number<const N: u8>;
struct Relay;
struct Pair;
struct Pack;

#[cgp_impl(new ReadNumber)]
impl<R, const N: u8> Handler<Number<N>, ()> for Context<R> {
    type Output = u8;

    async fn handle(&self, _: PhantomData<Number<N>>, _: ()) -> Result<u8, String> {
        self.roots.fetch_add(1, Ordering::Relaxed);
        if let Some(admission) = &self.admission {
            admission.started.try_send(N).unwrap();
            if !admission.gate.recv().await.unwrap() {
                return Err(format!("rejected root {N}"));
            }
        }
        Ok(N)
    }
}

#[graph(limit = 2)]
type FanOut = hypershell! {
    Graph[
        Shared<Number<7>>,
        Number<3>,
        Apply<Pair, Inputs[Number<7>, Number<3>]>,
        Apply<Relay, Inputs[Number<7>]>,
    ]
};

#[graph(limit = 1)]
type Repeat = hypershell! {
    Graph[
        Number<7>, Number<3>,
        Apply<Relay, Inputs[Number<7>]>,
        Apply<Relay, Inputs[Number<3>]>,
        Apply<Pair, Inputs[At<3>, At<2>]>,
    ]
};

#[graph(limit = 1)]
type Nested = hypershell! { Graph[Repeat, Apply<Pack, Inputs[Repeat]>] };

type Digits = Product![u8, u8];

// Both the inline and the local task applications keep Rc across an await.
trait LocalState {}
impl LocalState for () {}
impl<R> LocalState for Rc<R> {}

#[cgp_impl(new PackDigits)]
impl<R> Handler<Pack, Digits> for Context<R>
where
    R: LocalState,
{
    type Output = Rc<Cell<u8>>;

    async fn handle(
        &self,
        _: PhantomData<Pack>,
        product![a, b]: Digits,
    ) -> Result<Self::Output, String> {
        let value = Rc::new(Cell::new(10 * a + b));
        futures_lite::future::yield_now().await;
        Ok(value)
    }
}

#[graph(limit = 0)]
type ZeroLimit = hypershell! { Graph[Number<7>] };

#[graph(limit_from = UseContext)]
type Configured = hypershell! { Graph[Number<7>, Number<3>] };

impl<R> HasField<Configured> for Context<R> {
    type Value = NonZeroUsize;

    fn get_field(&self, _: PhantomData<Configured>) -> &NonZeroUsize {
        let admission = self.admission.as_ref().unwrap();
        admission.reads.fetch_add(1, Ordering::Relaxed);
        &admission.limit
    }
}

delegate_components! {
    App {
        AsyncExecutorComponent: InlineExecution,
        HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph>,
        HandlerComponent: UseDelegate<new Commands {
            <const N: u8> Number<N>: ReadNumber,
            [Relay, Pair]: ReturnInput,
            FanOut: FanOut,
            Repeat: Repeat,
            Pack: PackDigits,
            Nested: Nested,
            ZeroLimit: ZeroLimit,
            Configured: Configured,
        }>,
    }
}

async fn check_limits<R>(app: &mut Context<R>)
where
    Context<R>: HasErrorType<Error = String> + CanHandle<Configured, (), Output = Digits>,
{
    let reads = Arc::new(AtomicUsize::new(0));
    for (limit, reject) in [(1, false), (2, false), (1, true)] {
        let (release, gate) = bounded(2);
        let (started, roots) = bounded(2);
        app.admission = Some(Admission {
            limit: NonZeroUsize::new(limit).unwrap(),
            reads: reads.clone(),
            started,
            gate,
        });
        let run = crate::first_response(cgp_concurrency::stream::once(()), |request| {
            app.handle(PhantomData::<Configured>, request)
        });
        let (result, first) = zip(run, async {
            let first = roots.recv().await.unwrap();
            if reject {
                // With one slot the error must drain without a second gate release.
                release.try_send(false).unwrap();
            } else {
                if limit == 1 {
                    release.try_send(true).unwrap();
                }
                assert_ne!(roots.recv().await.unwrap(), first);
                if limit == 2 {
                    release.try_send(true).unwrap();
                }
                release.try_send(true).unwrap();
            }
            first
        })
        .await;
        if reject {
            assert_eq!(result, Err(format!("rejected root {first}")));
            assert!(roots.is_empty());
        } else {
            assert_eq!(result.unwrap(), product![7, 3]);
        }
        assert_eq!(reads.swap(0, Ordering::Relaxed), 1);
    }
    app.admission = None;
}

#[test]
fn the_same_graph_reads_its_limit_once_per_call_and_bounds_ready_roots() {
    block_on(check_limits(&mut App::default()));
}

#[test]
fn generated_names_leave_command_and_limit_paths_in_scope() {
    type GraphValue0 = Number<7>;
    fn graph() -> usize {
        1
    }

    #[graph(limit = graph())]
    type Single = hypershell! { Graph[Shared<GraphValue0>] };

    let app = App::default();
    let value = block_on(Single::handle(&app, PhantomData::<()>, ())).unwrap();
    assert_eq!(*value, 7);
}

#[graph(limit = 2)]
type SharedPair = hypershell! { Graph[Shared<Number<7>>, Shared<Number<3>>] };

type SharedDigits = Product![Arc<u8>, Arc<u8>];
type FanOutResult = Product![Product![Arc<u8>, u8], Arc<u8>];

async fn shared_terminals<R>(app: &Context<R>)
where
    SharedPair: Handler<Context<R>, (), (), Output = SharedDigits>,
{
    let mut graph = HandlerGraph::<App>::new();
    let a = graph.root::<ReturnInput, _>(7u8).share();
    let b = graph.root::<ReturnInput, _>(3u8).share();
    let expected = graph.run(&App::default(), 2, product![a, b]).await.unwrap();
    let actual = SharedPair::handle(app, PhantomData::<()>, ())
        .await
        .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(actual, product![Arc::new(7), Arc::new(3)]);
}

#[test]
fn shared_terminals_keep_their_declaration_order() {
    block_on(shared_terminals(&App::default()));
}

async fn zero_before_start<R>(app: &Context<R>)
where
    Context<R>: HasErrorType<Error = String> + CanHandle<ZeroLimit, (), Output = u8>,
{
    let before = app.roots.load(Ordering::Relaxed);
    let result = crate::first_response(cgp_concurrency::stream::once(()), |request| {
        app.handle(PhantomData::<ZeroLimit>, request)
    })
    .await;
    assert_eq!(result, Err(GraphError::ZeroLimit.to_string()));
    assert_eq!(app.roots.load(Ordering::Relaxed), before);
}

#[test]
fn composite_validation_rejects_zero_before_a_command_starts() {
    block_on(zero_before_start(&App::default()));
}

async fn fan_out<R>(app: &Context<R>)
where
    Context<R>: CanHandle<FanOut, (), Output = FanOutResult>,
{
    let mut graph = HandlerGraph::<App>::new();
    let first = graph.root::<ReturnInput, _>(7u8).share();
    let other = graph.root::<ReturnInput, _>(3u8);
    let pair = graph.then::<ReturnInput, _>(product![first.clone(), other]);
    let relay = graph.then::<ReturnInput, _>(first);
    let expected = graph
        .run(&App::default(), 2, product![pair, relay])
        .await
        .unwrap();
    let before = app.roots.load(Ordering::Relaxed);
    let actual = crate::first_response(cgp_concurrency::stream::once(()), |request| {
        app.handle(PhantomData::<FanOut>, request)
    })
    .await
    .unwrap();
    assert_eq!(actual, expected);
    let product![product![a, _], b] = actual;
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(app.roots.load(Ordering::Relaxed), before + 2);
}

#[test]
fn shared_fan_out_matches_the_rust_builder() {
    block_on(fan_out(&App::default()));
}

async fn repeated_edges<R>(app: &Context<R>)
where
    Context<R>: CanHandle<Repeat, (), Output = Digits>,
{
    let mut graph = HandlerGraph::<App>::new();
    let seven = graph.root::<ReturnInput, _>(7u8);
    let three = graph.root::<ReturnInput, _>(3u8);
    let first = graph.then::<ReturnInput, _>(seven);
    let second = graph.then::<ReturnInput, _>(three);
    let reversed = graph.then::<ReturnInput, _>(product![second, first]);
    let expected = graph.run(&App::default(), 1, reversed).await.unwrap();
    let actual = crate::first_response(cgp_concurrency::stream::once(()), |request| {
        app.handle(PhantomData::<Repeat>, request)
    })
    .await
    .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(expected, product![3, 7]);
}

#[test]
fn repeated_command_edges_select_the_specified_registration() {
    block_on(repeated_edges(&App::default()));
}

#[test]
fn nested_commands_follow_the_context_binding() {
    let inline = block_on(App::default().handle(PhantomData::<Nested>, ())).unwrap();
    assert_eq!(inline.get(), 37);
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod spawned {
    use cgp_concurrency_tests::executors;

    use super::*;

    type Local<R> = Context<Rc<R>>;
    type Worker<R> = Context<Arc<R>>;

    impl<R> HasRuntime for Local<R> {
        fn runtime(&self) -> &R {
            &self.runtime
        }
    }

    delegate_components! {
        <R> Local<R> {
            RuntimeTypeProviderComponent: UseType<R>,
            AsyncExecutorComponent: LocalExecution,
            HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph>,
            LocalTaskSpawnerComponent: UseRuntime,
            HandlerComponent: UseDelegate<Commands>,
        }
    }

    async fn check_commands<R>(app: &mut Context<R>)
    where
        Context<R>: HasErrorType<Error = String>
            + CanHandle<Configured, (), Output = Digits>
            + CanHandle<ZeroLimit, (), Output = u8>
            + CanHandle<FanOut, (), Output = FanOutResult>
            + CanHandle<Repeat, (), Output = Digits>,
        SharedPair: Handler<Context<R>, (), (), Output = SharedDigits>,
    {
        zero_before_start(app).await;
        fan_out(app).await;
        repeated_edges(app).await;
        shared_terminals(app).await;
        check_limits(app).await;
    }

    fn local<R: CanBlockOn + CanSpawnLocalTask + 'static>(runtime: R) {
        let runtime = Rc::new(runtime);
        let mut app = Local {
            runtime: runtime.clone(),
            graph_scope: GraphScope::default(),
            roots: Arc::default(),
            admission: None,
        };
        runtime.block_on(async {
            check_commands(&mut app).await;
            let parent = SpawnLocalTasks::<Product![Nested]>::on(app.clone());
            let product![outcome] = parent
                .spawn(PhantomData::<()>, app.clone(), product![()])
                .await;
            assert_eq!(outcome.into_result().unwrap().unwrap().get(), 37);
        });
    }

    impl<R> HasRuntime for Worker<R> {
        fn runtime(&self) -> &R {
            &self.runtime
        }
    }

    impl<R> CanRaiseError<TaskFailure> for Context<R> {
        fn raise_error(error: TaskFailure) -> String {
            error.to_string()
        }
    }

    #[cgp_impl(PackDigits)]
    impl<R> Handler<Pack, Digits> for Worker<R> {
        type Output = Cell<u8>;

        async fn handle(
            &self,
            _: PhantomData<Pack>,
            product![a, b]: Digits,
        ) -> Result<Self::Output, String> {
            Ok(Cell::new(10 * a + b))
        }
    }

    delegate_components! {
        <R> Worker<R> {
            RuntimeTypeProviderComponent: UseType<R>,
            AsyncExecutorComponent: WorkerExecution,
            HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph>,
            TaskSpawnerComponent: UseRuntime,
            HandlerComponent: UseDelegate<Commands>,
        }
    }

    impl_send_handler!([R: Send + Sync, const N: u8] (Worker<R>, Number<N>, ()) for UseContext);
    impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, (), ()) for Nested);
    impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, Repeat, ()) for UseContext);
    impl_send_handler! {
        [R: Send + Sync] Worker<R> => UseContext {
            (Relay, Arc<u8>),
            (Relay, u8),
            (Pair, Product![Arc<u8>, u8]),
            (Pair, Digits),
            (Pack, Digits),
        }
    }

    async fn compare<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>) {
        let mut worker = Worker {
            runtime,
            graph_scope: GraphScope::default(),
            roots: Arc::default(),
            admission: None,
        };
        check_commands(&mut worker).await;
        let parent = SpawnWorkerTasks::<Product![Nested]>::on(worker.clone());
        let tasks = parent.spawn(PhantomData::<()>, worker, product![()]);
        drop(parent);
        let product![outcome] = tasks.await;
        assert_eq!(outcome, TaskOutcome::Completed(Ok(Cell::new(37))));
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn tokio_runs_local_and_worker_commands() {
        local(cgp_concurrency::tokio::LocalExecutor::new().unwrap());
        let pool = executors::tokio_pool();
        block_on(compare(pool.clone()));
    }

    #[cfg(feature = "smol")]
    #[test]
    fn smol_runs_local_and_worker_commands() {
        local(cgp_concurrency::smol::LocalExecutor::new());
        executors::with_smol(|pool| block_on(compare(pool.clone())));
    }
}
