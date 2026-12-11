//! Validate a port once before either a parallel group or a dependency graph.

use core::convert::Infallible;
use core::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::{Computer, ComputerComponent, PipeHandlers, Promote, PromoteAsync, PromoteRef};
use cgp_handler_extra::Validate;
use futures_lite::future::block_on;

// Every provider accepts only this tag, including both branches and graph nodes.
struct Configure;
type Check = Validate<PromoteRef<Promote<PromoteAsync<Present>>>, RejectEmpty>;
type Parallel = PipeHandlers<Product![Check, ParallelHandlers<Product![Spelling, Parse]>]>;
type Graph = PipeHandlers<Product![Check, GraphHandlers<PortGraph>]>;

#[derive(Default)]
struct Calls {
    registrations: AtomicUsize,
    handlers: AtomicUsize,
    used_runtime: AtomicBool,
}

impl Calls {
    // Each pipe has finished before we inspect its counts. Branch order is irrelevant.
    #[track_caller]
    fn assert_and_reset(&self, registrations: usize, handlers: usize, used_runtime: bool) {
        assert_eq!(self.registrations.swap(0, Ordering::Relaxed), registrations);
        assert_eq!(self.handlers.swap(0, Ordering::Relaxed), handlers);
        assert_eq!(
            self.used_runtime.swap(false, Ordering::Relaxed),
            used_runtime
        );
    }
}

#[derive(Clone, HasField)]
struct App<R> {
    runtime: R,
    graph_scope: GraphScope,
    limit: usize,
    calls: Arc<Calls>,
}

delegate_components! {
    <R> App<R> {
        HandlerGraphRunnerComponent: WithGraphScope<RunDependencyGraph>,
    }
}

delegate_components! { App<()> { AsyncExecutorComponent: InlineExecution } }

#[derive(Debug, PartialEq, Eq)]
enum Error {
    Missing,
    InvalidPort,
    Graph(GraphRunError<Infallible>),
    Task(TaskFailure),
}

impl<R> HasErrorType for App<R> {
    type Error = Error;
}

impl<R> CanRaiseError<GraphRunError<Infallible>> for App<R> {
    fn raise_error(error: GraphRunError<Infallible>) -> Error {
        Error::Graph(error)
    }
}

impl<R> CanRaiseError<TaskFailure> for App<R> {
    fn raise_error(error: TaskFailure) -> Error {
        Error::Task(error)
    }
}

#[cgp_impl(new Present)]
impl<R, T: AsRef<str>> Computer<Configure, &T> for App<R> {
    type Output = bool;

    fn compute(&self, _: PhantomData<Configure>, text: &T) -> bool {
        !text.as_ref().is_empty()
    }
}

struct MissingPort;

#[cgp_impl(new RejectEmpty)]
impl<R, T> Computer<Configure, T> for App<R> {
    type Output = MissingPort;

    fn compute(&self, _: PhantomData<Configure>, _: T) -> MissingPort {
        MissingPort
    }
}

impl<R> CanRaiseError<MissingPort> for App<R> {
    fn raise_error(_: MissingPort) -> Error {
        Error::Missing
    }
}

#[cgp_impl(new Spelling)]
impl<R, T> Handler<Configure, T> for App<R> {
    type Output = T;

    async fn handle(&self, _: PhantomData<Configure>, text: T) -> Result<T, Error> {
        self.calls.handlers.fetch_add(1, Ordering::Relaxed);
        Ok(text)
    }
}

#[cgp_impl(new Parse)]
impl<R, T: AsRef<str>> Handler<Configure, T> for App<R> {
    type Output = (T, u16);

    async fn handle(&self, _: PhantomData<Configure>, text: T) -> Result<(T, u16), Error> {
        self.calls.handlers.fetch_add(1, Ordering::Relaxed);
        let port = text.as_ref().parse().map_err(|_| Error::InvalidPort)?;
        Ok((text, port))
    }
}

struct PortGraph;

impl<R, T: AsRef<str>> DefineGraph<App<R>, Configure, T> for PortGraph
where
    App<R>: HasAsyncExecutor,
    Supplied<T>: RegisterNode<App<R>, Configure, Spelling, Output = T>,
    OutputOf<App<R>, T>: RegisterNode<App<R>, Configure, Parse, Output = T>,
{
    type Requests = OutputOf<App<R>, (T, u16)>;

    fn register<'g>(
        app: &'g App<R>,
        graph: &mut HandlerGraph<'g, App<R>, Configure>,
        text: T,
    ) -> (usize, Self::Requests)
    where
        T: 'g,
    {
        app.calls.registrations.fetch_add(1, Ordering::Relaxed);
        let spelling = graph.root::<Spelling, _>(text);
        (app.limit, graph.then::<Parse, _>(spelling))
    }
}

async fn check<R, T>(runtime: R, [empty, valid, invalid]: [T; 3], expect_spawn: bool)
where
    T: AsRef<str> + Clone + Debug + PartialEq,
    Parallel: Handler<App<R>, Configure, T, Output = Product![T, (T, u16)]>,
    Graph: Handler<App<R>, Configure, T, Output = (T, u16)>,
{
    let mut app = App {
        runtime,
        graph_scope: GraphScope::default(),
        limit: 1,
        calls: Arc::default(),
    };
    let tag = PhantomData::<Configure>;
    assert_eq!(
        crate::first_response(cgp_concurrency::stream::once(empty.clone()), |input| {
            Parallel::handle(&app, tag, input)
        })
        .await
        .unwrap_err(),
        Error::Missing
    );
    app.calls.assert_and_reset(0, 0, false);
    assert_eq!(
        crate::first_response(cgp_concurrency::stream::once(empty), |input| Graph::handle(
            &app, tag, input
        ))
        .await,
        Err(Error::Missing)
    );
    app.calls.assert_and_reset(0, 0, false);

    let product![original, (parsed, port)] =
        crate::first_response(cgp_concurrency::stream::once(valid.clone()), |input| {
            Parallel::handle(&app, tag, input)
        })
        .await
        .unwrap();
    assert!(core::ptr::eq(original.as_ref(), valid.as_ref()));
    assert!(core::ptr::eq(parsed.as_ref(), valid.as_ref()));
    assert_eq!(port, 443);
    app.calls.assert_and_reset(0, 2, expect_spawn);

    assert_eq!(
        crate::first_response(cgp_concurrency::stream::once(valid.clone()), |input| {
            Graph::handle(&app, tag, input)
        })
        .await,
        Ok((valid.clone(), 443))
    );
    app.calls.assert_and_reset(1, 2, expect_spawn);
    assert_eq!(
        crate::first_response(cgp_concurrency::stream::once(invalid), |input| {
            Graph::handle(&app, tag, input)
        })
        .await,
        Err(Error::InvalidPort)
    );
    app.calls.assert_and_reset(1, 2, expect_spawn);

    app.limit = 0;
    assert_eq!(
        crate::first_response(cgp_concurrency::stream::once(valid), |input| Graph::handle(
            &app, tag, input
        ))
        .await,
        Err(Error::Graph(GraphRunError::Invalid(GraphError::ZeroLimit)))
    );
    app.calls.assert_and_reset(1, 0, false);
}

#[test]
fn inline_borrows_the_configuration() {
    let text = String::from("0443");
    block_on(check((), ["", text.as_str(), "invalid"], false));
}

#[cfg(any(feature = "tokio", feature = "smol"))]
mod owned {
    use core::ops::Deref;
    use std::rc::Rc;

    use super::*;

    delegate_components! {
        <R> App<Rc<R>> {
            AsyncExecutorComponent: LocalExecution,
            RuntimeTypeProviderComponent: UseType<R>,
            LocalTaskSpawnerComponent: UseRuntime,
        }
    }

    delegate_components! {
        <R> App<Arc<R>> {
            AsyncExecutorComponent: WorkerExecution,
            RuntimeTypeProviderComponent: UseType<R>,
            TaskSpawnerComponent: UseRuntime,
        }
    }

    // UseRuntime looks up the executor before it can submit even an unpolled job.
    impl<Owner> HasRuntime for App<Owner>
    where
        Self: HasRuntimeType,
        Owner: Deref<Target = RuntimeOf<Self>>,
    {
        fn runtime(&self) -> &RuntimeOf<Self> {
            self.calls.used_runtime.store(true, Ordering::Relaxed);
            &self.runtime
        }
    }

    // The coordinator validates in the caller. Only these jobs cross threads.
    impl_send_handler!([R: Send + Sync] (App<Arc<R>>, Configure, Arc<str>) for Spelling);
    impl_send_handler!([R: Send + Sync] (App<Arc<R>>, Configure, Arc<str>) for Parse);

    fn local<R: CanBlockOn + CanSpawnLocalTask + 'static>(runtime: R) {
        let runtime = Rc::new(runtime);
        runtime.block_on(check(
            runtime.clone(),
            ["", "0443", "invalid"].map(Rc::<str>::from),
            true,
        ));
    }

    fn worker<R: CanBlockOn + CanSpawnTask + Send + Sync + 'static>(runtime: R) {
        let runtime = Arc::new(runtime);
        runtime.block_on(check(
            runtime.clone(),
            ["", "0443", "invalid"].map(Arc::<str>::from),
            true,
        ));
    }

    #[cfg(feature = "tokio")]
    #[test]
    fn tokio_local_and_worker() {
        local(cgp_concurrency::tokio::LocalExecutor::new().unwrap());
        worker(cgp_concurrency::tokio::Executor::new().unwrap());
    }

    #[cfg(feature = "smol")]
    #[test]
    fn smol_local_and_worker() {
        local(cgp_concurrency::smol::LocalExecutor::new());
        worker(cgp_concurrency::smol::Executor::new());
    }
}
