use core::future::{Future, Ready};
use core::pin::Pin;
use core::task::{Context, Poll};

use cgp::base::types::{Cons, Nil};
use cgp::component::UseFields;
use cgp::prelude::*;
use cgp_handler::{Computer, Handler, ReturnInput};
use futures_util::future::{Either, FutureExt, join};
use pin_project_lite::pin_project;

use crate::ExecutesHandlers;
use crate::join::{BranchList, HandlerList, JoinBranches, TaskBranches, join_branches};
use crate::runtime::{
    BlockOnComponent, CanSpawnLocalTask, CanSpawnTask, CancellationToken, HasRuntime,
    HasRuntimeType, LocalTaskSpawnerComponent, RuntimeGetterComponent,
    RuntimeTypeProviderComponent, SpawnError, TaskControl, TaskHandle, TaskOutcome, TaskResult,
    TaskSpawnerComponent, UnblockComponent, UseRuntime, discard,
};

/// Spawns one owned task per configured handler and returns the group immediately.
///
/// Wire [`HandlerTaskSpawnerComponent`] to [`SpawnLocalTasks`] or [`SpawnWorkerTasks`].
/// Both submit in declaration order on the parent's runtime. Each child owns its input
/// and a context clone. An empty product starts no tasks. Siblings continue after a handler error.
#[cgp_component(HandlerTaskSpawner)]
pub trait CanSpawnHandlerTasks<Code, Child, Inputs> {
    /// Product of terminal task outcomes in handler declaration order.
    type Outcomes;

    /// The owned join future can outlive the parent and its runtime borrow.
    type Join: Future<Output = Self::Outcomes> + 'static;

    /// Submits every handler before returning the owned group.
    fn spawn(
        &self,
        code: PhantomData<Code>,
        child: Child,
        inputs: Inputs,
    ) -> HandlerTasks<Self::Join>;
}

/// Attempts to submit a group through the selected runtime's fallible spawner.
#[cgp_component(TryHandlerTaskSpawner)]
pub trait CanTrySpawnHandlerTasks<Code, Child, Inputs> {
    /// Product of terminal outcomes in handler declaration order.
    type Outcomes;

    /// An accepted group's join future can outlive its parent.
    type Join: Future<Output = Self::Outcomes> + 'static;

    /// On poll, admits children in declaration order using the supplied token.
    /// An empty group succeeds. On refusal, stops admission, aborts every accepted child,
    /// and waits for their termination before returning the admission error.
    /// Dropping that wait releases the handles so the executor can finish reclamation.
    fn try_spawn(
        &self,
        token: &CancellationToken,
        code: PhantomData<Code>,
        child: Child,
        inputs: Inputs,
    ) -> impl Future<Output = Result<HandlerTasks<Self::Join>, SpawnError>>;
}

/// Starts a group with its own cooperative cancellation token, using the configured spawner.
pub trait CanSpawnCancellableHandlerTasks<Code, Child, Inputs>:
    CanSpawnHandlerTasks<Code, Child, Inputs>
{
    /// Builds the child context with a fresh token and submits the tasks before returning.
    fn spawn_cancellable(
        &self,
        code: PhantomData<Code>,
        make_child: impl FnOnce(CancellationToken) -> Child,
        inputs: Inputs,
    ) -> HandlerTasks<Self::Join, CancellationToken> {
        HandlerTasks::submit_cancellable(CancellationToken::new(), |token| {
            self.spawn(code, make_child(token), inputs)
        })
    }
}

impl<App: ?Sized, Code, Child, Inputs> CanSpawnCancellableHandlerTasks<Code, Child, Inputs> for App where
    App: CanSpawnHandlerTasks<Code, Child, Inputs>
{
}

pin_project! {
    /// Owns one group. Both `tasks.await` and `tasks.join().await` yield all outcomes
    /// in declaration order. Handler errors stay inside [`TaskOutcome::Completed`](crate::runtime::TaskOutcome::Completed).
    ///
    /// Groups created with [`Fork::fork_cancellable`], [`Fork::fork_cancellable_with`]
    /// or [`CanSpawnCancellableHandlerTasks::spawn_cancellable`] also support
    /// [`cancel`](Self::cancel) to request cooperative cancellation and drain every child.
    ///
    /// Dropping the group or a pending join releases retained outcomes and requests abort
    /// for unfinished children. The executor must run to reclaim them.
    #[must_use = "dropping the group requests abortion of its pending children"]
    pub struct HandlerTasks<F, C = ()> {
        #[pin]
        join: F,
        cancellation: C,
    }
}

impl<F: Future> HandlerTasks<F> {
    /// Wraps a join future that owns the already-submitted tasks.
    pub fn new(join: F) -> Self {
        Self {
            join,
            cancellation: (),
        }
    }
}

impl<F: Future, C> HandlerTasks<F, C> {
    /// Returns a future that waits for every child and yields their outcomes in declaration order.
    pub fn join(self) -> F {
        self.join
    }
}

impl<F> HandlerTasks<F, CancellationToken> {
    fn submit_cancellable(
        token: CancellationToken,
        submit: impl FnOnce(CancellationToken) -> HandlerTasks<F>,
    ) -> Self {
        let tasks = submit(token.clone());
        Self {
            join: tasks.join,
            cancellation: token,
        }
    }
}

impl<F: Future> HandlerTasks<F, CancellationToken> {
    /// Signals the group immediately. Await the join for every outcome, including those
    /// from children that finish normally after the request.
    /// Dropping the pending future releases retained outcomes and requests abort for unfinished children.
    pub fn cancel(self) -> F {
        self.cancellation.request_cancel();
        self.join
    }
}

impl<F: Future, C> Future for HandlerTasks<F, C> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().join.poll(cx)
    }
}

mod sealed {
    // Only products with the expected handler and input types can implement ForkOutcomes.
    pub trait Sealed<Child, Code, Inputs> {}

    impl<Jobs, Child, Code, Inputs> Sealed<Child, Code, Inputs> for Jobs where
        Jobs: super::HandlerList<Child, Code, Inputs>
    {
    }
}

/// The ordered task outcomes for a product of handlers and their inputs.
///
/// The facade derives this sealed trait from the handlers. Each position
/// contains the handler result inside a [`TaskOutcome`]. Generic callers can
/// use `Jobs::Outcomes` to constrain a spawner and name the group's result.
///
/// ```rust
/// use cgp_concurrency::prelude::*;
///
/// async fn run<App, Jobs, Inputs>(app: &App, inputs: Inputs) -> Jobs::Outcomes
/// where
///     App: HasForkConfig<Jobs>,
///     Jobs: ForkOutcomes<App::Child, (), Inputs>,
///     App::Spawner: HandlerTaskSpawner<App, (), App::Child, Inputs, Outcomes = Jobs::Outcomes>,
/// {
///     Fork::<Jobs>::fork(app, inputs).await
/// }
/// ```
pub trait ForkOutcomes<Child, Code, Inputs>: sealed::Sealed<Child, Code, Inputs> {
    /// The product returned when the group finishes.
    type Outcomes;
}

impl<Jobs, Child, Code, Inputs, Outcomes> ForkOutcomes<Child, Code, Inputs> for Jobs
where
    Jobs: HandlerList<Child, Code, Inputs, TaskOutcomes = Outcomes>,
{
    type Outcomes = Outcomes;
}

/// Selects the group spawner and builds the child context for [`Fork::fork`].
///
/// Wire [`ForkConfigProviderComponent`] to a [`ForkConfigProvider`] generic over
/// `Jobs` to reuse the same setup across handler products. The parent need not be cloneable.
#[cgp_component(ForkConfigProvider)]
pub trait HasForkConfig<Jobs> {
    /// A spawner for this job list, typically `SpawnLocalTasks<Jobs>` or `SpawnWorkerTasks<Jobs>`.
    type Spawner: ExecutesHandlers<Jobs>;

    /// Owned context supplied to the group.
    type Child;

    /// Builds the context once per group, before submission.
    fn fork_child(&self) -> Self::Child;
}

/// Spawns every handler in a product on the local executor. Child state may be non-`Send`.
/// Select this provider in [`HasForkConfig`] or call `SpawnLocalTasks::<Jobs>::on(runtime)`.
pub type SpawnLocalTasks<Handlers> = Fork<Handlers, LocalTaskSpawnerComponent>;

/// Spawns every handler in a product on the worker executor using its [`SendHandler`] impl.
/// Select this provider in [`HasForkConfig`] or call `SpawnWorkerTasks::<Jobs>::on(runtime)`.
pub type SpawnWorkerTasks<Handlers> = Fork<Handlers, TaskSpawnerComponent>;

/// Starts a product of owned handler tasks through the application's spawner.
///
/// Use `Fork::<Jobs>::fork(&app, inputs)` with [`HasForkConfig`]. The application
/// selects a spawner for `Jobs`. Use [`Self::fork_with`] for an explicit code tag and
/// child context. Await the group for outcomes in declaration order.
/// Dropping the group requests abort for unfinished children.
///
/// [`Self::try_fork`] defers admission until the first poll and reports refusal.
/// [`Self::fork_cancellable`] starts immediately and gives the child constructor a
/// fresh token. Use [`Self::fork_cancellable_with`] to share a token across groups.
///
/// To bind an explicit runtime with `on(runtime)`, choose [`SpawnLocalTasks`] or
/// [`SpawnWorkerTasks`]. Both implement [`HandlerTaskSpawner`].
///
/// The spawner must declare the requested jobs and return their [`ForkOutcomes`].
/// Rust checks the product even when a custom spawner handles submission.
///
/// A different job list fails even when it has the same arity.
///
/// ```compile_fail,E0277
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_concurrency::prelude::*;
///
/// struct App;
/// type OtherJob = cgp_handler::PipeHandlers<Product![ReturnInput]>;
///
/// #[cgp_impl(new Configure)]
/// impl ForkConfigProvider<Product![ReturnInput]> for App {
///     type Spawner = SpawnLocalTasks<Product![OtherJob]>;
///     type Child = ();
///     fn fork_child(&self) {}
/// }
/// ```
///
/// ## Run a whole pipeline as one task
///
/// Each fork below submits a single pipe. Its child uses inline execution
/// for the parallel checks. Enable Tokio or Smol to run the spawned cases.
///
/// ```rust
#[doc = include_str!("../examples/fork_pipeline.rs")]
/// ```
#[cfg_attr(feature = "smol", doc = concat!(
    "\n## Join workers and stop two groups with a shared token\n\n```rust\n",
    include_str!("../examples/fork.rs"),
    "```",
))]
pub struct Fork<Handlers, Spawner = ()>(PhantomData<(Handlers, Spawner)>);

impl<Jobs, Mode> ExecutesHandlers<Jobs> for Fork<Jobs, Mode> {}

impl<Jobs> Fork<Jobs> {
    /// Fork with the unit code tag and the application's child context.
    ///
    /// A spawner returning only one outcome cannot run two jobs.
    ///
    /// ```compile_fail,E0271
    /// # extern crate cgp_core as cgp;
    /// # use cgp::prelude::*;
    /// # use cgp_concurrency::prelude::*;
    /// type Jobs = Product![ReturnInput, ReturnInput];
    /// type One = Product![TaskOutcome<Result<u8, ()>>];
    /// fn submit<A: HasForkConfig<Jobs, Child = ErrorOnly<()>>>(app: &A)
    /// where
    ///     A::Spawner: HandlerTaskSpawner<A, (), A::Child, Product![u8, u8], Outcomes = One>,
    /// {
    ///     let _tasks = Fork::<Jobs>::fork(app, product![1u8, 2u8]);
    /// }
    /// ```
    pub fn fork<App, Inputs, Join>(app: &App, inputs: Inputs) -> HandlerTasks<Join>
    where
        App: HasForkConfig<Jobs>,
        Jobs: ForkOutcomes<App::Child, (), Inputs>,
        App::Spawner:
            HandlerTaskSpawner<App, (), App::Child, Inputs, Outcomes = Jobs::Outcomes, Join = Join>,
    {
        Self::fork_with(app, PhantomData, app.fork_child(), inputs)
    }

    /// Use the application's spawner with an explicit code tag and owned child context.
    /// The application still selects the spawner through [`HasForkConfig`].
    /// Supplying the child skips [`HasForkConfig::fork_child`].
    pub fn fork_with<App, Code, Child, Inputs, Join>(
        app: &App,
        code: PhantomData<Code>,
        child: Child,
        inputs: Inputs,
    ) -> HandlerTasks<Join>
    where
        App: HasForkConfig<Jobs>,
        Jobs: ForkOutcomes<Child, Code, Inputs>,
        App::Spawner:
            HandlerTaskSpawner<App, Code, Child, Inputs, Outcomes = Jobs::Outcomes, Join = Join>,
    {
        App::Spawner::spawn(app, code, child, inputs)
    }

    /// Build the application's child now and submit on first poll using the unit code tag.
    /// The token controls admission. To let handlers observe it, also pass a clone in
    /// their context or inputs. Await admission to obtain the group, then await the
    /// group for outcomes. See [`Self::try_fork_with`] for refusal and cleanup.
    ///
    /// Even after fallible admission, each outcome must match its handler's position.
    ///
    /// ```compile_fail,E0271
    /// # extern crate cgp_core as cgp;
    /// # use cgp::prelude::*;
    /// # use cgp_concurrency::prelude::*;
    /// type Jobs = Product![ReturnInput, ReturnInput];
    /// type Reversed = Product![TaskOutcome<Result<bool, ()>>, TaskOutcome<Result<u8, ()>>];
    /// fn submit<A: HasForkConfig<Jobs, Child = ErrorOnly<()>>>(app: &A, token: &CancellationToken)
    /// where
    ///     A::Spawner: TryHandlerTaskSpawner<A, (), A::Child, Product![u8, bool], Outcomes = Reversed>,
    /// {
    ///     let _admission = Fork::<Jobs>::try_fork(app, token, product![1u8, true]);
    /// }
    /// ```
    pub fn try_fork<App, Inputs, Join>(
        app: &App,
        token: &CancellationToken,
        inputs: Inputs,
    ) -> impl Future<Output = Result<HandlerTasks<Join>, SpawnError>>
    where
        App: HasForkConfig<Jobs>,
        Jobs: ForkOutcomes<App::Child, (), Inputs>,
        App::Spawner: TryHandlerTaskSpawner<
                App,
                (),
                App::Child,
                Inputs,
                Outcomes = Jobs::Outcomes,
                Join = Join,
            >,
    {
        Self::try_fork_with(app, token, PhantomData, app.fork_child(), inputs)
    }

    /// Submit with an explicit code tag and child. On refusal the built-in spawners
    /// abort and drain all accepted children before returning the admission error.
    /// Dropping an unpolled submission starts no work.
    pub fn try_fork_with<App, Code, Child, Inputs, Join>(
        app: &App,
        token: &CancellationToken,
        code: PhantomData<Code>,
        child: Child,
        inputs: Inputs,
    ) -> impl Future<Output = Result<HandlerTasks<Join>, SpawnError>>
    where
        App: HasForkConfig<Jobs>,
        Jobs: ForkOutcomes<Child, Code, Inputs>,
        App::Spawner:
            TryHandlerTaskSpawner<App, Code, Child, Inputs, Outcomes = Jobs::Outcomes, Join = Join>,
    {
        App::Spawner::try_spawn(app, token, code, child, inputs)
    }

    /// Submit immediately with the unit code tag and a fresh cooperative cancellation
    /// token. The builder receives the token once to construct the group's child context.
    pub fn fork_cancellable<App, Child, Inputs, Join>(
        app: &App,
        make_child: impl FnOnce(CancellationToken) -> Child,
        inputs: Inputs,
    ) -> HandlerTasks<Join, CancellationToken>
    where
        App: HasForkConfig<Jobs>,
        Jobs: ForkOutcomes<Child, (), Inputs>,
        App::Spawner:
            HandlerTaskSpawner<App, (), Child, Inputs, Outcomes = Jobs::Outcomes, Join = Join>,
    {
        Self::fork_cancellable_with(
            app,
            CancellationToken::new(),
            PhantomData,
            make_child,
            inputs,
        )
    }

    /// Submit immediately with the supplied token and code tag. Even a previously
    /// signalled token allows submission. Use [`Self::try_fork_with`] for admission control.
    ///
    /// Calling [`HandlerTasks::cancel`] signals every group sharing this token immediately.
    /// The returned join waits only for this group's children.
    /// Dropping a group requests abort for its own children without signalling the token.
    pub fn fork_cancellable_with<App, Code, Child, Inputs, Join>(
        app: &App,
        token: CancellationToken,
        code: PhantomData<Code>,
        make_child: impl FnOnce(CancellationToken) -> Child,
        inputs: Inputs,
    ) -> HandlerTasks<Join, CancellationToken>
    where
        App: HasForkConfig<Jobs>,
        Jobs: ForkOutcomes<Child, Code, Inputs>,
        App::Spawner:
            HandlerTaskSpawner<App, Code, Child, Inputs, Outcomes = Jobs::Outcomes, Join = Join>,
    {
        HandlerTasks::submit_cancellable(token, |token| {
            Self::fork_with(app, code, make_child(token), inputs)
        })
    }
}

/// A runtime with its handler group already wired. Call `on(runtime)` on
/// [`SpawnLocalTasks`] or [`SpawnWorkerTasks`] to construct it.
#[derive(HasField)]
pub struct ForkContext<R, Provider> {
    runtime: R,
    provider: PhantomData<Provider>,
}

delegate_components! {
    <R, Provider> ForkContext<R, Provider> {
        RuntimeTypeProviderComponent: UseType<R>,
        RuntimeGetterComponent: UseFields,
        [BlockOnComponent, UnblockComponent]: UseRuntime,
        [HandlerTaskSpawnerComponent, TryHandlerTaskSpawnerComponent]: Provider,
    }
}

impl<R, Provider> ForkContext<R, Provider> {
    fn new(runtime: R) -> Self {
        Self {
            runtime,
            provider: PhantomData,
        }
    }
}

impl<Jobs> SpawnLocalTasks<Jobs> {
    /// Creates a context that submits this group to the runtime's local executor.
    pub fn on<R>(runtime: R) -> ForkContext<R, Self> {
        ForkContext::new(runtime)
    }
}

impl<Jobs> SpawnWorkerTasks<Jobs> {
    /// Creates a context that submits this group to the runtime's worker executor.
    pub fn on<R>(runtime: R) -> ForkContext<R, Self> {
        ForkContext::new(runtime)
    }
}

/// Recovers a [`Handler`]'s `Send` future for a worker branch.
///
/// [`ReturnInput`] supports workers directly. For a custom handler, use
/// [`impl_send_handler!`](crate::impl_send_handler) to forward to [`Handler::handle`].
/// The compiler checks that the forwarded future is `Send`.
/// The handler's existing output and application error types carry through to the join.
pub trait SendHandler<App: HasErrorType, Code, Input>: Handler<App, Code, Input> {
    /// Returns the handler future that the worker will drive.
    fn handle_send(
        app: &App,
        code: PhantomData<Code>,
        input: Input,
    ) -> impl Future<Output = Result<Self::Output, App::Error>> + Send;
}

impl<App: HasErrorType, Code, Input: Send> SendHandler<App, Code, Input> for ReturnInput {
    fn handle_send(
        app: &App,
        code: PhantomData<Code>,
        input: Input,
    ) -> impl Future<Output = Result<Input, App::Error>> + Send {
        // Use the synchronous identity operation so the future holds only the output.
        let output = Self::compute(app, code, input);
        async move { Ok(output) }
    }
}

/// Implements [`SendHandler`] by returning the provider's [`Handler::handle`] future directly.
///
/// Specify `(Child, Code, Input) for Provider`. Put impl parameters in brackets before
/// the tuple for a generic declaration. A trailing `where` clause can supply bounds.
///
/// When one provider handles several commands on the same application, list the
/// `(Code, Input)` pairs together. Each pair gets its own checked implementation.
/// Use `[]` for an application with no generic parameters.
///
/// ```rust
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_concurrency::prelude::*;
///
/// struct App;
/// impl HasErrorType for App { type Error = (); }
///
/// #[cgp_impl(new Echo)]
/// impl<T> Handler<(), T> for App {
///     type Output = T;
///
///     async fn handle(&self, _: PhantomData<()>, input: T) -> Result<T, ()> {
///         Ok(input)
///     }
/// }
///
/// impl_send_handler! {
///     [] App => Echo {
///         ((), u32),
///         ((), String),
///     }
/// }
/// ```
///
/// A worker handler can hold an `Arc` across an await and return the value it contains.
///
/// ```rust
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_concurrency::{SendHandler, impl_send_handler};
/// use cgp_handler::{Handler, HandlerComponent};
/// use std::sync::Arc;
///
/// struct Child;
/// impl HasErrorType for Child { type Error = (); }
///
/// #[cgp_impl(new ReadValue)]
/// impl Handler<(), u32> for Child {
///     type Output = u32;
///     async fn handle(&self, _: PhantomData<()>, input: u32) -> Result<u32, ()> {
///         let value = Arc::new(input);
///         futures_lite::future::yield_now().await;
///         Ok(*value)
///     }
/// }
///
/// impl_send_handler!((Child, (), u32) for ReadValue);
/// assert_eq!(futures_lite::future::block_on(ReadValue::handle_send(&Child, PhantomData, 7)), Ok(7));
/// ```
///
/// Even with a `u32` input and output, a handler holding an `Rc` across an await can
/// run inline or in a local task. Rust checks every entry in a group.
///
/// ```compile_fail
/// extern crate cgp_core as cgp;
/// use cgp::prelude::*;
/// use cgp_concurrency::impl_send_handler;
/// use cgp_handler::{Handler, HandlerComponent};
/// use std::rc::Rc;
///
/// struct Child;
/// impl HasErrorType for Child { type Error = (); }
///
/// #[cgp_impl(new ReadValue)]
/// impl Handler<(), u32> for Child {
///     type Output = u32;
///     async fn handle(&self, _: PhantomData<()>, input: u32) -> Result<u32, ()> {
///         let value = Rc::new(input);
///         futures_lite::future::yield_now().await;
///         Ok(*value)
///     }
/// }
///
/// impl_send_handler! { [] Child => ReadValue { ((), u32) } }
/// ```
#[macro_export]
macro_rules! impl_send_handler {
    (
        $([$($param:tt)*])?
        ($child:ty, $code:ty, $input:ty $(,)?) for $handler:ty
        $(where $($bounds:tt)+)?
    ) => {
        impl $(<$($param)*>)? $crate::SendHandler<$child, $code, $input> for $handler
        $(where $($bounds)+)?
        {
            fn handle_send(
                child: &$child,
                code: ::core::marker::PhantomData<$code>,
                input: $input,
            ) -> impl ::core::future::Future<Output = ::core::result::Result<
                Self::Output,
                <$child as $crate::__private::HasErrorType>::Error,
            >> + ::core::marker::Send {
                <Self as $crate::__private::Handler<$child, $code, $input>>::handle(child, code, input)
            }
        }
    };
    ($params:tt $child:ty => $handler:ty { $(($code:ty, $input:ty)),+ $(,)? }) => {
        $($crate::impl_send_handler!($params ($child, $code, $input) for $handler);)+
    };
}

#[cgp_impl(Fork<Handlers, Spawner>)]
#[uses(HasRuntime)]
#[use_type(HasRuntimeType.Runtime)]
impl<Handlers, Spawner, Child, Code, Inputs, Outcomes, Tasks>
    HandlerTaskSpawner<Code, Child, Inputs>
where
    Handlers: SpawnList<Spawner, Runtime, Child, Code, Inputs, Tasks = Tasks>,
    Tasks: BranchList<Output = Outcomes> + 'static,
{
    type Outcomes = Outcomes;
    type Join = JoinBranches<Tasks>;

    fn spawn(
        &self,
        code: PhantomData<Code>,
        child: Child,
        inputs: Inputs,
    ) -> HandlerTasks<Self::Join> {
        let tasks = Handlers::spawn(self.runtime(), child, code, inputs);
        HandlerTasks::new(join_branches(tasks))
    }
}

#[cgp_impl(Fork<Handlers, Spawner>)]
#[uses(HasRuntime)]
#[use_type(HasRuntimeType.Runtime)]
impl<Handlers, Spawner, Child, Code, Inputs, Outcomes, Tasks>
    TryHandlerTaskSpawner<Code, Child, Inputs>
where
    Handlers: SpawnList<Spawner, Runtime, Child, Code, Inputs, Tasks = Tasks>,
    Tasks: BranchList<Output = Outcomes> + 'static,
{
    type Outcomes = Outcomes;
    type Join = JoinBranches<Tasks>;

    fn try_spawn(
        &self,
        token: &CancellationToken,
        code: PhantomData<Code>,
        child: Child,
        inputs: Inputs,
    ) -> impl Future<Output = Result<HandlerTasks<Self::Join>, SpawnError>> {
        // Acquire ownership before creating the lazy submission. Dropping it without
        // polling must dispose of each capture independently, without touching the runtime.
        let child = Guard::new(child, discard);
        let inputs = Guard::new(inputs, Handlers::discard_inputs);
        async move {
            match Handlers::try_spawn(self.runtime(), token, child.take(), code, inputs.take()) {
                Ok(tasks) => Ok(HandlerTasks::new(join_branches(tasks))),
                Err(cleanup) => Err(cleanup.await),
            }
        }
    }
}

// An unclaimed value is released by its own cleanup operation, including before first poll.
struct Guard<T, D: FnOnce(T)>(Option<(T, D)>);

impl<T, D: FnOnce(T)> Guard<T, D> {
    fn new(value: T, dispose: D) -> Self {
        Self(Some((value, dispose)))
    }

    fn get(&self) -> &T {
        &self.0.as_ref().expect("guard owns its value").0
    }

    fn take(mut self) -> T {
        self.0.take().expect("guard owns its value").0
    }
}

impl<T, D: FnOnce(T)> Drop for Guard<T, D> {
    fn drop(&mut self) {
        if let Some((value, dispose)) = self.0.take() {
            dispose(value);
        }
    }
}

pub(crate) fn local_handler_task<H, Code, Child, Input>(
    child: impl core::borrow::Borrow<Child> + 'static,
    input: Input,
) -> impl Future<Output = Result<H::Output, Child::Error>> + 'static
where
    H: Handler<Child, Code, Input>,
    Child: HasErrorType + 'static,
    Input: 'static,
{
    let child = Guard::new(child, discard);
    let input = Guard::new(input, discard);
    async move {
        let work =
            TaskResult::capture(|| H::handle(child.get().borrow(), PhantomData, input.take()));
        work.run().await.finish(|| drop(child.take()))
    }
}

pub(crate) fn worker_handler_task<H, Code, Child, Input>(
    child: impl core::borrow::Borrow<Child> + 'static,
    input: Input,
) -> impl Future<Output = Result<H::Output, Child::Error>> + 'static
where
    H: SendHandler<Child, Code, Input>,
    Child: HasErrorType + 'static,
    Input: 'static,
{
    let child = Guard::new(child, discard);
    let input = Guard::new(input, discard);
    async move {
        // Construct the tag on the worker so only the child and input cross threads.
        let work =
            TaskResult::capture(|| H::handle_send(child.get().borrow(), PhantomData, input.take()));
        work.run().await.finish(|| drop(child.take()))
    }
}

trait SpawnBranch<R, Child, Code, H, Input> {
    type Value: 'static;
    type Handle: TaskHandle<Self::Value> + 'static;

    fn spawn(runtime: &R, child: Child, code: PhantomData<Code>, input: Input) -> Self::Handle;

    fn try_spawn(
        runtime: &R,
        token: &CancellationToken,
        child: Child,
        code: PhantomData<Code>,
        input: Input,
    ) -> Result<Self::Handle, SpawnError>;
}

impl<R, Child, Code, H, Input> SpawnBranch<R, Child, Code, H, Input> for LocalTaskSpawnerComponent
where
    R: CanSpawnLocalTask,
    Child: HasErrorType + 'static,
    H: Handler<Child, Code, Input>,
    Input: 'static,
    H::Output: 'static,
    Child::Error: 'static,
{
    type Value = Result<H::Output, Child::Error>;
    type Handle = R::LocalJoinHandle<Self::Value>;

    fn spawn(runtime: &R, child: Child, _: PhantomData<Code>, input: Input) -> Self::Handle {
        runtime.spawn_local_task(local_handler_task::<H, Code, Child, _>(child, input))
    }

    fn try_spawn(
        runtime: &R,
        token: &CancellationToken,
        child: Child,
        _: PhantomData<Code>,
        input: Input,
    ) -> Result<Self::Handle, SpawnError> {
        let work = local_handler_task::<H, Code, Child, _>(child, input);
        runtime.try_spawn_local_task(token, TaskControl::returning_value(work))
    }
}

impl<R, Child, Code, H, Input> SpawnBranch<R, Child, Code, H, Input> for TaskSpawnerComponent
where
    R: CanSpawnTask,
    Child: HasErrorType + Send + 'static,
    H: SendHandler<Child, Code, Input>,
    Input: Send + 'static,
    H::Output: Send + 'static,
    Child::Error: Send + 'static,
{
    type Value = Result<H::Output, Child::Error>;
    type Handle = R::JoinHandle<Self::Value>;

    fn spawn(runtime: &R, child: Child, _: PhantomData<Code>, input: Input) -> Self::Handle {
        runtime.spawn_task(worker_handler_task::<H, Code, Child, _>(child, input))
    }

    fn try_spawn(
        runtime: &R,
        token: &CancellationToken,
        child: Child,
        _: PhantomData<Code>,
        input: Input,
    ) -> Result<Self::Handle, SpawnError> {
        let work = worker_handler_task::<H, Code, Child, _>(child, input);
        runtime.try_spawn_task(token, TaskControl::returning_value(work))
    }
}

trait SpawnList<Spawner, R, Child, Code, Inputs> {
    type Tasks: BranchList + 'static;

    fn spawn(runtime: &R, child: Child, code: PhantomData<Code>, inputs: Inputs) -> Self::Tasks;

    fn discard_inputs(inputs: Inputs);

    // Admission and abort are synchronous. Only draining a refused group's accepted prefix can wait.
    fn try_spawn(
        runtime: &R,
        token: &CancellationToken,
        child: Child,
        code: PhantomData<Code>,
        inputs: Inputs,
    ) -> Result<Self::Tasks, impl Future<Output = SpawnError>>;
}

impl<Spawner, R, Child, Code> SpawnList<Spawner, R, Child, Code, Nil> for Nil {
    type Tasks = Nil;

    fn spawn(_: &R, child: Child, _: PhantomData<Code>, _: Nil) -> Self::Tasks {
        discard(child);
        Nil
    }

    fn discard_inputs(_: Nil) {}

    fn try_spawn(
        _: &R,
        _: &CancellationToken,
        child: Child,
        _: PhantomData<Code>,
        _: Nil,
    ) -> Result<Nil, impl Future<Output = SpawnError>> {
        discard(child);
        Ok::<_, Ready<SpawnError>>(Nil)
    }
}

impl<Spawner, R, Child, Code, Head, Tail, Input, Inputs>
    SpawnList<Spawner, R, Child, Code, Cons<Input, Inputs>> for Cons<Head, Tail>
where
    Child: Clone,
    Spawner: SpawnBranch<R, Child, Code, Head, Input>,
    Tail: SpawnList<Spawner, R, Child, Code, Inputs>,
{
    type Tasks = TaskBranches<Spawner::Handle, Tail::Tasks>;

    fn spawn(
        runtime: &R,
        child: Child,
        code: PhantomData<Code>,
        inputs: Cons<Input, Inputs>,
    ) -> Self::Tasks {
        let head = Spawner::spawn(runtime, child.clone(), code, inputs.0);
        TaskBranches::new(head, Tail::spawn(runtime, child, code, inputs.1))
    }

    fn discard_inputs(inputs: Cons<Input, Inputs>) {
        discard(inputs.0);
        Tail::discard_inputs(inputs.1);
    }

    fn try_spawn(
        runtime: &R,
        token: &CancellationToken,
        child: Child,
        code: PhantomData<Code>,
        inputs: Cons<Input, Inputs>,
    ) -> Result<Self::Tasks, impl Future<Output = SpawnError>> {
        let head = match Spawner::try_spawn(runtime, token, child.clone(), code, inputs.0) {
            Ok(head) => head,
            Err(error) => {
                // Let every enclosing branch signal abort before running user destructors.
                return Err(Either::Left(async move {
                    discard(child);
                    Tail::discard_inputs(inputs.1);
                    error
                }));
            }
        };
        match Tail::try_spawn(runtime, token, child, code, inputs.1) {
            Ok(tail) => Ok(TaskBranches::new(head, tail)),
            Err(cleanup) => {
                head.abort();
                let drains = join(cleanup, head.map(TaskOutcome::discard));
                Err(Either::Right(drains.map(|(error, ())| error)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use core::cell::{Cell, RefCell};

    use cgp::base::types::Nil;
    use cgp::component::UseFields;
    use cgp::prelude::*;
    use futures_lite::future::block_on;

    use super::{
        Fork, ForkConfigProvider, ForkConfigProviderComponent, SpawnLocalTasks,
        TryHandlerTaskSpawner,
    };
    use crate::runtime::{CancellationToken, RuntimeGetterComponent, RuntimeTypeProviderComponent};

    #[derive(Default, HasField)]
    struct Parent {
        runtime: (),
        children_built: Cell<usize>,
    }

    #[cgp_impl(new ConfigureFork)]
    impl ForkConfigProvider<Nil> for Parent {
        type Spawner = SpawnLocalTasks<Nil>;
        type Child = ();

        fn fork_child(&self) {
            self.children_built.set(self.children_built.get() + 1);
        }
    }

    delegate_and_check_components! {
        Parent {
            RuntimeTypeProviderComponent: UseType<()>,
            RuntimeGetterComponent: UseFields,
            #[check_params(Nil)]
            ForkConfigProviderComponent: ConfigureFork,
        }
    }

    #[test]
    fn empty_admission_builds_the_child_once_and_accepts_a_cancelled_token() {
        let parent = Parent::default();
        let token = CancellationToken::new();
        token.request_cancel();

        let admission = Fork::<Nil>::try_fork(&parent, &token, Nil);
        assert_eq!(parent.children_built.get(), 1);
        let group = block_on(admission).unwrap();
        assert_eq!(parent.children_built.get(), 1);
        assert_eq!(block_on(group), Nil);
    }

    #[test]
    fn cancelling_signals_only_this_groups_fresh_token_before_polling() {
        let parent = Parent::default();
        let mut tokens = alloc::vec::Vec::new();
        let mut start = || Fork::<Nil>::fork_cancellable(&parent, |t| tokens.push(t), Nil);
        let first = start();
        let second = start();

        let drain = first.cancel();
        assert!(tokens[0].is_cancelled());
        assert!(!tokens[1].is_cancelled());
        assert_eq!(block_on(second), Nil);
        assert_eq!(block_on(drain), Nil);
    }

    #[test]
    fn empty_fork_releases_the_child_at_submission_without_a_spawner() {
        type Empty = SpawnLocalTasks<Nil>;
        let parent = Parent::default();
        let child = RefCell::new(());
        let code = PhantomData::<()>;

        let defaults = Fork::<Nil>::fork(&parent, Nil);
        assert_eq!(parent.children_built.get(), 1);
        assert_eq!(block_on(defaults), Nil);

        let group = Fork::<Nil>::fork_with(&parent, code, child.borrow_mut(), Nil);
        assert_eq!(parent.children_built.get(), 1);
        assert!(child.try_borrow_mut().is_ok());
        assert_eq!(block_on(group.join()), Nil);

        let token = CancellationToken::new();
        token.request_cancel();
        let submission = Empty::try_spawn(&parent, &token, code, child.borrow_mut(), Nil);
        assert!(child.try_borrow_mut().is_err());
        let group = block_on(submission).unwrap();
        assert!(child.try_borrow_mut().is_ok());
        assert_eq!(block_on(group), Nil);
    }

    // Each native adapter enables unwind containment in the portable runtime.
    #[cfg(all(panic = "unwind", any(feature = "tokio", feature = "smol")))]
    #[test]
    fn empty_fork_remains_joinable_when_child_cleanup_panics() {
        use super::HandlerTaskSpawner;

        struct PanicOnDrop<'a>(&'a Cell<bool>);

        impl Drop for PanicOnDrop<'_> {
            fn drop(&mut self) {
                self.0.set(true);
                panic!("unused child context");
            }
        }

        type Empty = SpawnLocalTasks<Nil>;
        let parent = Parent::default();
        let dropped = Cell::new(false);
        let code = PhantomData::<()>;
        let group = Empty::spawn(&parent, code, PanicOnDrop(&dropped), Nil);
        assert!(dropped.replace(false));
        assert_eq!(block_on(group), Nil);

        let token = CancellationToken::new();
        token.request_cancel();
        let group = block_on(Empty::try_spawn(
            &parent,
            &token,
            code,
            PanicOnDrop(&dropped),
            Nil,
        ))
        .unwrap();
        assert!(dropped.get());
        assert_eq!(block_on(group), Nil);
    }
}
