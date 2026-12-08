use alloc::sync::Arc;
use core::borrow::Borrow;

use cgp::prelude::*;
use cgp_handler::Handler;

use crate::SendHandler;
use crate::runtime::{CanSpawnTask, TaskFailure};

/// Selects branch execution for joins, maps, default parallel groups.
/// Wire [`AsyncExecutorComponent`] to [`InlineExecution`] or [`WorkerExecution`].
#[cgp_component(AsyncExecutor)]
pub trait HasAsyncExecutor {
    /// Provider used to start each ready branch.
    type Executor: BranchContext;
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
/// threads, independent branches can execute simultaneously. Joins and maps own the pending tasks and request abort when dropped.
///
/// Branches share a clone of the context. The context, inputs, results and errors
/// must be `Send + 'static`, and the context must also be `Sync`. Implement
/// `CanRaiseError<TaskFailure>` to report a task that terminates without a result.
/// Wire `AsyncExecutorComponent: WorkerExecution` and provide a cloneable
/// context.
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
