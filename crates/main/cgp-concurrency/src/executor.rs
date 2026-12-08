use alloc::sync::Arc;
use core::borrow::Borrow;

use cgp::prelude::*;
use cgp_handler::Handler;

use crate::runtime::{CanSpawnTask, TaskFailure};
use crate::{BranchExecutor, SendHandler};

/// Selects branch execution for joins, maps, default parallel groups and graphs.
/// Wire [`AsyncExecutorComponent`] to [`InlineExecution`] or [`WorkerExecution`].
#[cgp_component(AsyncExecutor)]
pub trait HasAsyncExecutor {
    /// Provider used to start each ready branch.
    type Executor: BranchExecutor;
}

impl<E> HasAsyncExecutor for cgp::error::ErrorOnly<E> {
    type Executor = InlineExecution;
}

#[cgp_impl(InlineExecution)]
impl AsyncExecutor {
    type Executor = InlineExecution;
}

#[cgp_impl(WorkerExecution)]
impl AsyncExecutor {
    type Executor = WorkerExecution;
}

/// Poll branches in the caller. Inputs can borrow and futures can hold non-`Send` state.
pub struct InlineExecution;

/// Submit each admitted branch as an owned task through the application's
/// [`CanSpawnTask`](crate::runtime::CanSpawnTask) binding. With multiple executor
/// threads, independent branches can execute simultaneously. Joins, maps and
/// graphs own the pending tasks and request abort when dropped.
///
/// Branches share a clone of the context. The context, inputs, results and errors
/// must be `Send + 'static`, and the context must also be `Sync`. Implement
/// `CanRaiseError<TaskFailure>` to report a task that terminates without a result.
/// Wire `AsyncExecutorComponent: WorkerExecution` and provide a cloneable
/// context. For graphs, wire the same scheduling provider as on a local application.
///
/// A handler holding an `Rc` across an await can register locally. Worker registration
/// requires [`SendHandler`](crate::SendHandler). The compiler also checks the future
/// when forwarding a handler with [`impl_send_handler!`](crate::impl_send_handler).
///
/// Registration requires a worker proof even when the input and output are transferable.
///
/// ```compile_fail,E0277
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_concurrency::prelude::*;
///
/// fn register<App, H>(graph: &mut HandlerGraph<'_, App>)
/// where
///     App: HasAsyncExecutor<Executor = WorkerExecution> + HasErrorType<Error = ()>
///         + CanSpawnTask + CanRaiseError<TaskFailure> + Send + Sync + 'static,
///     H: Handler<App, (), usize, Output = usize> + 'static,
/// {
///     graph.root::<H, _>(1);
/// }
/// ```
///
/// Here the forwarding declaration itself fails because the future holds an
/// `Rc` across an await. Replacing it with an `Arc` makes the registration compile.
///
/// ```compile_fail
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_concurrency::prelude::*;
/// use std::rc::Rc;
///
/// #[cgp_impl(new ReadLocal)]
/// impl<App: HasErrorType<Error = ()>> Handler<(), usize> for App {
///     type Output = usize;
///     async fn handle(&self, _: PhantomData<()>, input: usize) -> Result<usize, ()> {
///         let held = Rc::new(input);
///         futures_lite::future::yield_now().await;
///         Ok(*held)
///     }
/// }
///
/// impl_send_handler!([App: HasErrorType<Error = ()> + Sync] (App, (), usize) for ReadLocal);
///
/// fn register<App>(graph: &mut HandlerGraph<'_, App>)
/// where
///     App: HasAsyncExecutor<Executor = WorkerExecution> + HasErrorType<Error = ()>
///         + CanSpawnTask + CanRaiseError<TaskFailure> + Send + Sync + 'static,
/// {
///     graph.root::<ReadLocal, _>(1);
/// }
/// ```
#[cfg_attr(all(feature = "tokio", feature = "smol"), doc = concat!(
    "\n## Run two siblings on separate threads\n\n```rust\n",
    include_str!("../examples/parallel_graph.rs"),
    "```\n",
))]
#[cfg_attr(any(feature = "tokio", feature = "smol"), doc = concat!(
    "\n## Share a definition and fork the coordinator\n\n```rust\n",
    include_str!("../examples/graph_registration.rs"),
    "```\n",
))]
pub struct WorkerExecution;

// A group borrows the application locally or shares one owned clone across workers.
pub trait BranchContext {
    type Context<App>;
}

impl BranchContext for InlineExecution {
    type Context<App> = App;
}

impl BranchContext for WorkerExecution {
    type Context<App> = Arc<App>;
}

pub(crate) type BoundApp<App> =
    <<App as HasAsyncExecutor>::Executor as BranchContext>::Context<App>;

pub(crate) trait BindBranches<App>: BranchContext {
    fn bind(app: &App) -> impl Borrow<Self::Context<App>>;
}

impl<App> BindBranches<App> for InlineExecution {
    fn bind(app: &App) -> impl Borrow<App> {
        app
    }
}

impl<App: Clone> BindBranches<App> for WorkerExecution {
    fn bind(app: &App) -> impl Borrow<Arc<App>> {
        Arc::new(app.clone())
    }
}

pub(crate) trait StartBranch<App: HasErrorType, Code, H: Handler<App, Code, Input>, Input>:
    BranchContext
{
    fn start(
        app: &Self::Context<App>,
        input: Input,
    ) -> impl Future<Output = Result<H::Output, App::Error>>;
}

impl<App: HasErrorType, Code, H: Handler<App, Code, Input>, Input> StartBranch<App, Code, H, Input>
    for InlineExecution
{
    // Even constructing the handler future can do work. Wait for the first poll.
    async fn start(app: &App, input: Input) -> Result<H::Output, App::Error> {
        H::handle(app, PhantomData::<Code>, input).await
    }
}

impl<App, Code, H, Input> StartBranch<App, Code, H, Input> for WorkerExecution
where
    App: HasErrorType + CanSpawnTask + CanRaiseError<TaskFailure> + Send + Sync + 'static,
    App::Error: Send + 'static,
    H: SendHandler<App, Code, Input>,
    Input: Send + 'static,
    H::Output: Send + 'static,
{
    fn start(app: &Arc<App>, input: Input) -> impl Future<Output = Result<H::Output, App::Error>> {
        Self::submit::<App, Code, H, _, _>(app, input, core::convert::identity)
    }
}

impl WorkerExecution {
    // Submit at admission. A graph publishes into its slot before the task
    // completes. Fixed joins and maps keep the value in the task outcome.
    pub(crate) fn submit<App, Code, H, Input, T>(
        app: &Arc<App>,
        input: Input,
        publish: impl FnOnce(H::Output) -> T + Send + 'static,
    ) -> impl Future<Output = Result<T, App::Error>> + Send + 'static
    where
        App: HasErrorType + CanSpawnTask + CanRaiseError<TaskFailure> + Send + Sync + 'static,
        App::Error: Send + 'static,
        H: SendHandler<App, Code, Input>,
        Input: Send + 'static,
        T: Send + 'static,
    {
        let work = crate::fork::worker_handler_task::<H, Code, App, _>(app.clone(), input);
        let task = app.spawn_task(async move { work.await.map(publish) });
        async move {
            task.await
                .into_result()
                .unwrap_or_else(|error| Err(App::raise_error(error)))
        }
    }
}
