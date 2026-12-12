extern crate cgp_core as cgp;

use core::cell::Cell;
use core::convert::Infallible;
use core::fmt::Display;
use core::ops::Deref;
use core::pin::pin;
use std::rc::Rc;
use std::sync::Arc;

use cgp::component::UseContext;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use cgp_handler::PipeHandlers;
use futures_lite::StreamExt;
use futures_lite::future::block_on;

#[derive(Clone, HasField)]
struct App<Label, R = ()> {
    runtime: R,
    label: Label,
    graph_scope: GraphScope,
}

type Inline = App<Rc<str>>;
type Local<R> = App<Rc<str>, Rc<R>>;
type Worker<R> = App<String, Arc<R>>;

impl<Label, R> HasErrorType for App<Label, R> {
    type Error = String;
}

impl<Label, R> CanRaiseError<GraphRunError<Infallible>> for App<Label, R> {
    fn raise_error(error: GraphRunError<Infallible>) -> String {
        error.to_string()
    }
}

delegate_components! {
    Inline {
        HandlerComponent: GraphHandlers<Report>,
        AsyncExecutorComponent: InlineExecution,
        HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph>,
    }
}

delegate_components! {
    <R> Local<R> {
        HandlerComponent: GraphHandlers<Report>,
        RuntimeTypeProviderComponent: UseType<R>,
        AsyncExecutorComponent: LocalExecution,
        HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph>,
        LocalTaskSpawnerComponent: UseRuntime,
    }
}

impl<R> HasRuntime for Local<R> {
    fn runtime(&self) -> &R {
        &self.runtime
    }
}

delegate_components! {
    <R> Worker<R> {
        HandlerComponent: GraphHandlers<Report>,
        RuntimeTypeProviderComponent: UseType<R>,
        AsyncExecutorComponent: WorkerExecution,
        HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph>,
        TaskSpawnerComponent: UseRuntime,
    }
}

impl<R> HasRuntime for Worker<R> {
    fn runtime(&self) -> &R {
        &self.runtime
    }
}

impl<Label, R> CanRaiseError<TaskFailure> for App<Label, R> {
    fn raise_error(error: TaskFailure) -> String {
        error.to_string()
    }
}

#[cgp_impl(new CountBytes)]
impl<Label, R, T: Deref<Target: AsRef<str>>> Handler<(), Arc<T>> for App<Label, R> {
    type Output = Cell<usize>;

    async fn handle(&self, _: PhantomData<()>, text: Arc<T>) -> Result<Cell<usize>, String> {
        futures_lite::future::yield_now().await;
        Ok(Cell::new((**text).as_ref().len()))
    }
}

impl_send_handler!([R: Send + Sync, T: Deref<Target: AsRef<str>> + Send + Sync] (Worker<R>, (), Arc<T>) for CountBytes);

struct Count;

impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static, T: Deref<Target: AsRef<str>> + Send + Sync + 'static] (Worker<R>, (), Arc<T>) for GraphHandlers<Count>);

impl<Label, R, T: Deref<Target: AsRef<str>>> DefineGraph<App<Label, R>, (), Arc<T>> for Count
where
    App<Label, R>: HasAsyncExecutor,
    Supplied<Arc<T>>: RegisterNode<App<Label, R>, (), CountBytes, Output = Arc<T>>,
{
    type Requests = OutputOf<App<Label, R>, Cell<usize>>;

    fn register<'g>(
        _: &'g App<Label, R>,
        graph: &mut HandlerGraph<'g, App<Label, R>, ()>,
        text: Arc<T>,
    ) -> (usize, Self::Requests)
    where
        Arc<T>: 'g,
    {
        (1, graph.root::<CountBytes, _>(text))
    }
}

struct Report;

impl<App: HasErrorType, T> DefineGraph<App, (), T> for Report
where
    App: HasAsyncExecutor,
    App::Executor: ShareOutput<T>,
    Supplied<T>: RegisterNode<App, (), ReturnInput, Output = T>,
    SharedOf<App, T>: RegisterNode<App, (), GraphHandlers<Count>>,
    GraphHandlers<Count>: Handler<App, (), Arc<T>, Output = Cell<usize>>,
{
    type Requests = Product![OutputOf<App,Cell<usize>>, SharedOf<App,T>];

    fn register<'g>(
        _: &'g App,
        graph: &mut HandlerGraph<'g, App, ()>,
        text: T,
    ) -> (usize, Self::Requests)
    where
        T: 'g,
    {
        let root = graph.root::<ReturnInput, _>(text);
        let shared = graph.share(root);
        let count = graph.then::<GraphHandlers<Count>, _>(shared.clone());
        (2, product![count, shared])
    }
}

#[cgp_impl(new FormatReport)]
impl<Label: Display, R, T: Display> Handler<(), Product![Cell<usize>, Arc<T>]> for App<Label, R> {
    type Output = String;

    async fn handle(
        &self,
        _: PhantomData<()>,
        product![count, text]: Product![Cell<usize>, Arc<T>],
    ) -> Result<String, String> {
        Ok(format!("{} {text} ({} bytes)", self.label, count.get()))
    }
}

// UseContext asks each application for the graph stage. Check the entire worker pipe.
type Pipeline = PipeHandlers<Product![UseContext, FormatReport]>;
impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, (), String) for Pipeline);

type Jobs = Product![Pipeline];

impl<R> HasForkConfig<Jobs> for Worker<R> {
    type Spawner = SpawnWorkerTasks<Jobs>;
    type Child = Self;

    fn fork_child(&self) -> Self {
        self.clone()
    }
}

#[cfg(any(feature = "tokio", feature = "smol"))]
async fn submit<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>, text: String) -> String {
    let parent = Worker {
        runtime,
        label: "Message".into(),
        graph_scope: GraphScope::default(),
    };
    // Fork owns the coordinator. Each graph still submits its nodes separately.
    let tasks = Fork::<Jobs>::fork_cancellable(
        &parent,
        |token| Worker {
            graph_scope: GraphScope::from_token(token),
            ..parent.clone()
        },
        product![text],
    );
    drop(parent);

    // Use tasks.cancel().await to stop admission and drain both graphs.
    let product![outcome] = tasks.await;
    outcome.into_result().unwrap().unwrap()
}

#[cfg(any(feature = "tokio", feature = "smol"))]
fn run_local<R: CanBlockOn + CanSpawnLocalTask + 'static>(runtime: R, text: Rc<str>) -> String {
    let local = Local {
        runtime: Rc::new(runtime),
        label: Rc::from("Message"),
        graph_scope: GraphScope::default(),
    };
    let reports = stream::once(text).then(|input| Pipeline::handle(&local, PhantomData, input));
    local
        .runtime
        .block_on(pin!(reports).next())
        .expect("one message")
        .unwrap()
}

fn main() {
    let inline = Inline {
        runtime: (),
        label: Rc::from("Message"),
        graph_scope: GraphScope::default(),
    };
    let text = String::from("hello");
    let reports = stream::once(Rc::new(text.as_str()))
        .then(|input| Pipeline::handle(&inline, PhantomData, input));
    let report = block_on(pin!(reports).next())
        .expect("one message")
        .unwrap();
    assert_eq!(report, "Message hello (5 bytes)");
    println!("Inline {report}");

    #[cfg(feature = "tokio")]
    {
        use cgp_concurrency::tokio::{Executor, LocalExecutor};
        let local = run_local(LocalExecutor::new().unwrap(), Rc::from(text.as_str()));
        assert_eq!(local, report);
        println!("Tokio local {local}");
        let executor = Arc::new(Executor::new().unwrap());
        let reports = stream::once(text.clone()).then(|input| submit(executor.clone(), input));
        let result = executor
            .block_on(pin!(reports).next())
            .expect("one message");
        assert_eq!(result, report);
        println!("Tokio worker {result}");
    }

    #[cfg(feature = "smol")]
    {
        use cgp_concurrency::smol::{Executor, LocalExecutor};
        let local = run_local(LocalExecutor::new(), Rc::from(text.as_str()));
        assert_eq!(local, report);
        println!("Smol local {local}");
        let executor = Arc::new(Executor::new());
        let reports = stream::once(text).then(|input| submit(executor.clone(), input));
        let result = executor
            .block_on(pin!(reports).next())
            .expect("one message");
        assert_eq!(result, report);
        println!("Smol worker {result}");
    }
}
