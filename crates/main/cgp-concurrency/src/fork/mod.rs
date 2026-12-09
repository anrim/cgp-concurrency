use cgp::component::UseFields;
use cgp::prelude::*;

use crate::ExecutesHandlers;
use crate::group::HandlerList;
use crate::runtime::{
    BlockOnComponent, CancellationToken, LocalTaskSpawnerComponent, RuntimeGetterComponent,
    RuntimeTypeProviderComponent, SpawnError, TaskSpawnerComponent, UnblockComponent, UseRuntime,
};

mod spawn;
mod tasks;
#[cfg(test)]
mod tests;

pub use tasks::HandlerTasks;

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
/// contains the handler result inside a [`TaskOutcome`](crate::runtime::TaskOutcome). Generic callers can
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

/// Spawns every handler in a product on the worker executor using its [`SendHandler`](crate::SendHandler) impl.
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
#[doc = include_str!("../../examples/fork_pipeline.rs")]
/// ```
#[cfg_attr(feature = "smol", doc = concat!(
    "\n## Join workers and stop two groups with a shared token\n\n```rust\n",
    include_str!("../../examples/fork.rs"),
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
