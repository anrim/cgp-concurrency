use alloc::rc::Rc;
use alloc::sync::Arc;
use core::borrow::Borrow;

use cgp::prelude::*;
use cgp_handler::Handler;

use crate::SendHandler;
use crate::runtime::{CanSpawnLocalTask, CanSpawnTask, TaskFailure, TaskOutcome};

mod context;
mod task;
#[cfg(test)]
mod tests;

pub(crate) use context::{BindBranches, BranchContext};
pub(crate) use task::{Guard, local_handler_task, worker_handler_task};

/// Choose where handlers run for joins, batches, streams and default parallel groups.
/// Wire [`AsyncExecutorComponent`] to [`InlineExecution`], [`LocalExecution`] or [`WorkerExecution`].
#[cgp_component(AsyncExecutor)]
pub trait HasAsyncExecutor {
    /// Provider used to start each admitted branch.
    type Executor: BranchContext + 'static;
}

impl<E> HasAsyncExecutor for cgp::error::ErrorOnly<E> {
    type Executor = InlineExecution;
}

#[cgp_impl(InlineExecution)]
impl AsyncExecutor {
    type Executor = InlineExecution;
}

#[cgp_impl(LocalExecution)]
impl AsyncExecutor {
    type Executor = LocalExecution;
}

#[cgp_impl(WorkerExecution)]
impl AsyncExecutor {
    type Executor = WorkerExecution;
}

/// Poll branches in the caller. Inputs can borrow and futures can hold non-`Send` state.
pub struct InlineExecution;

/// Spawn one owned task per admitted branch on the application's local executor.
///
/// Wire `LocalTaskSpawnerComponent` and drive its Tokio local set or Smol local
/// executor. Branches share one clone of a borrowed context or the context
/// moved into [`Map::owned`](crate::Map::owned). Inputs, results and errors
/// must be `'static` and may contain `Rc`. Handlers can hold local state across
/// awaits. Use [`InlineExecution`] when a branch borrows from its caller.
///
/// Dropping the operation requests abort. Keep driving the executor for cleanup.
/// The application raises task failures through `CanRaiseError<TaskFailure>`.
///
/// A reference into the caller's stack cannot escape into a local task.
///
/// ```compile_fail,E0521
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_concurrency::prelude::*;
///
/// fn run<App>(app: &App, text: &str)
/// where
///     App: HasAsyncExecutor<Executor = LocalExecution> + HasErrorType<Error = ()>
///         + CanSpawnLocalTask + CanRaiseError<TaskFailure> + Clone + 'static,
/// {
///     let _job = Join::<Product![ReturnInput]>::join(app, product![text]);
/// }
/// ```
pub struct LocalExecution;

/// Run each branch as an owned task through [`CanSpawnTask`](crate::runtime::CanSpawnTask).
/// Independent branches can run on different threads. Dropping a join or
/// batch requests abort of its pending tasks.
///
/// Branches share one clone of a borrowed context or the context moved into
/// [`Map::owned`](crate::Map::owned). The context, inputs, results and errors
/// must be `Send + 'static`, and the context must also be `Sync`. Implement
/// `CanRaiseError<TaskFailure>` to report a task that terminates without a result.
/// Wire `AsyncExecutorComponent: WorkerExecution`. Each job needs
/// [`SendHandler`](crate::SendHandler). Use [`impl_send_handler!`](crate::impl_send_handler)
/// to check that the handler's future can cross threads.
///
/// In this example both values are `usize`. The `Handler` bound on `H`
/// still leaves the future unchecked. Change it to `SendHandler` to compile.
///
/// ```compile_fail,E0277
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_concurrency::prelude::*;
///
/// fn run<App, H>(app: &App)
/// where
///     App: HasAsyncExecutor<Executor = WorkerExecution> + HasErrorType<Error = ()>
///         + CanSpawnTask + CanRaiseError<TaskFailure> + Clone + Send + Sync + 'static,
///     H: Handler<App, (), usize, Output = usize> + 'static,
/// {
///     let _job = Join::<Product![H]>::join(app, product![1_usize]);
/// }
/// ```
pub struct WorkerExecution;

// Seal BindHandler so callers cannot bypass the executor's transfer checks.
pub trait Executable<App, Code, Input> {}

impl<App, Code, Input, Job> Executable<App, Code, Input> for Job
where
    App: HasAsyncExecutor + HasErrorType,
    Job: Handler<App, Code, Input>,
    App::Executor: BindBranches<App> + StartBranch<App, Code, Job, Input>,
{
}

/// Bind a handler once and call it repeatedly on the selected executor.
///
/// Each call starts a job when you first poll its future. Dropping a pending
/// future releases inline work or requests abort of the spawned task.
/// You decide how many calls to start. For a bounded stream, use [`Map`](crate::Map).
///
/// Worker execution requires [`SendHandler`] on each job.
///
/// ```rust
/// extern crate cgp_core as cgp;
/// use core::marker::PhantomData;
/// use cgp::error::ErrorOnly;
/// use cgp_concurrency::BindHandler;
/// use cgp_handler::ReturnInput;
///
/// # futures_lite::future::block_on(async {
/// let app = ErrorOnly::<()>::default();
/// let echo = ReturnInput::bind_handler(&app, PhantomData::<()>);
/// assert_eq!(echo(1).await, Ok(1));
/// assert_eq!(echo(2).await, Ok(2));
/// # });
/// ```
pub trait BindHandler<App: HasErrorType, Code, Input>:
    Handler<App, Code, Input> + Executable<App, Code, Input>
{
    /// Borrow the inline application or share one clone across spawned calls.
    fn bind_handler(
        app: &App,
        tag: PhantomData<Code>,
    ) -> impl AsyncFn(Input) -> Result<Self::Output, App::Error>;
}

impl<App, Code, Input, Job> BindHandler<App, Code, Input> for Job
where
    App: HasAsyncExecutor + HasErrorType,
    Job: Handler<App, Code, Input>,
    App::Executor: BindBranches<App> + StartBranch<App, Code, Job, Input>,
{
    fn bind_handler(
        app: &App,
        _: PhantomData<Code>,
    ) -> impl AsyncFn(Input) -> Result<Self::Output, App::Error> {
        let bound = App::Executor::bind(app);
        async move |input| App::Executor::start(bound.clone(), input).await
    }
}

// Dispatch one item. The caller owns admission, ordering and delivery.
pub(crate) trait StartBranch<App: HasErrorType, Code, H: Handler<App, Code, Input>, Input>:
    BranchContext
{
    fn start(
        app: impl Borrow<Self::Context<App>>,
        input: Input,
    ) -> impl Future<Output = Result<H::Output, App::Error>>;
}

impl<App: HasErrorType, Code, H: Handler<App, Code, Input>, Input> StartBranch<App, Code, H, Input>
    for InlineExecution
{
    // Even constructing the handler future can do work. Wait for the first poll.
    async fn start(app: impl Borrow<App>, input: Input) -> Result<H::Output, App::Error> {
        H::handle(app.borrow(), PhantomData::<Code>, input).await
    }
}

impl<App, Code, H, Input> StartBranch<App, Code, H, Input> for LocalExecution
where
    App: HasErrorType + CanSpawnLocalTask + CanRaiseError<TaskFailure> + 'static,
    App::Error: 'static,
    H: Handler<App, Code, Input>,
    Input: 'static,
    H::Output: 'static,
{
    fn start(
        app: impl Borrow<Rc<App>>,
        input: Input,
    ) -> impl Future<Output = Result<H::Output, App::Error>> {
        let app = app.borrow();
        let work = local_handler_task::<H, Code, App, _>(app.clone(), input);
        branch_result::<App, _>(app.spawn_local_task(work))
    }
}

async fn branch_result<App: HasErrorType + CanRaiseError<TaskFailure>, T>(
    task: impl Future<Output = TaskOutcome<Result<T, App::Error>>>,
) -> Result<T, App::Error> {
    task.await
        .into_result()
        .unwrap_or_else(|error| Err(App::raise_error(error)))
}

// A worker queue moves its entire driver between threads. Keep the
// transfer proof for each pending submission available to that driver.
pub(crate) trait StartWorker<App: HasErrorType, Code, H: Handler<App, Code, Input>, Input>:
    BranchContext
{
    fn submit(
        app: impl Borrow<Self::Context<App>>,
        input: Input,
    ) -> impl Future<Output = Result<H::Output, App::Error>> + Send;
}

impl<App, Code, H, Input> StartWorker<App, Code, H, Input> for WorkerExecution
where
    App: HasErrorType + CanSpawnTask + CanRaiseError<TaskFailure> + Send + Sync + 'static,
    App::Error: Send + 'static,
    H: SendHandler<App, Code, Input>,
    Input: Send + 'static,
    H::Output: Send + 'static,
{
    fn submit(
        app: impl Borrow<Arc<App>>,
        input: Input,
    ) -> impl Future<Output = Result<H::Output, App::Error>> + Send {
        let app = app.borrow();
        let work = worker_handler_task::<H, Code, App, _>(app.clone(), input);
        branch_result::<App, _>(app.spawn_task(work))
    }
}

impl<App, Code, H, Input> StartBranch<App, Code, H, Input> for WorkerExecution
where
    App: HasErrorType,
    H: Handler<App, Code, Input>,
    Self: StartWorker<App, Code, H, Input>,
{
    fn start(
        app: impl Borrow<Arc<App>>,
        input: Input,
    ) -> impl Future<Output = Result<H::Output, App::Error>> {
        Self::submit(app, input)
    }
}
