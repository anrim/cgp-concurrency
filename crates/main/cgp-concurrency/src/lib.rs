#![no_std]
#![forbid(unsafe_code)]
// Rustdoc uses the first link definition. The README points to the same examples on disk.
#![doc = "
[join]: crate::Join
[filter]: crate::Filter
[filter_map]: crate::FilterMap
[map]: crate::Map
[map_limits]: crate::Map#select-limits-per-stage
[zip]: crate::Map#pair-inputs-with-zip
[flat_map]: crate::Map#flatten-successful-batches
[partition]: crate::Map#partition-by-a-borrowed-predicate
[for_each]: crate::Map#perform-an-effect-for-each-input
[parallel]: crate::ParallelHandlers#select-execution-on-the-context
[fork_pipeline]: crate::Fork#run-a-whole-pipeline-as-one-task
[provider_selection]: crate::Map#let-the-application-choose-the-provider
[forward_spawn]: crate::runtime#forward-spawn-to-the-selected-runtime
[validate_graph]: crate::HandlerGraph
[run_graph]: crate::RunDependencyGraph
[cancel_graph]: crate::GraphRun::cancel
[graph_stage]: crate::GraphHandlers
[graph_registration]: crate::WorkerExecution
[parallel_graph]: crate::WorkerExecution
[graph_checks]: crate::GraphHandlers#start-each-check-when-its-inputs-are-ready
[hypershell]: crate::hypershell

"]
#![doc = include_str!("../README.md")]

extern crate alloc;
extern crate cgp_core as cgp;

mod executor;
mod fork;
mod graph;
pub mod hypershell;
mod join;
mod map;
mod parallel;
mod send_handler;

pub use cgp_concurrency_runtime::{self as runtime, SpawnOnRuntime, UseRuntime};
#[cfg(feature = "smol")]
#[doc = concat!(
    "## Start, cancel, and drain one worker\n\n```rust\n",
    include_str!("../examples/spawn.rs"),
    "```\n\n## Read a file on a blocking worker\n\n```rust\n",
    include_str!("../examples/unblock.rs"),
    "```",
)]
pub use cgp_concurrency_smol as smol;
#[cfg(feature = "tokio")]
pub use cgp_concurrency_tokio as tokio;
/// See [`Filter`] for a batch example that registers `cgp_concurrency::Keep` for workers.
/// This is the same adapter exported by `cgp-handler-extra`.
///
#[doc(inline)]
pub use cgp_handler_extra::Keep;
pub use executor::{
    AsyncExecutor, AsyncExecutorComponent, HasAsyncExecutor, InlineExecution, LocalExecution,
    WorkerExecution,
};
pub use fork::{
    CanSpawnCancellableHandlerTasks, CanSpawnHandlerTasks, CanTrySpawnHandlerTasks, Fork,
    ForkConfigProvider, ForkConfigProviderComponent, ForkContext, ForkOutcomes, HandlerTaskSpawner,
    HandlerTaskSpawnerComponent, HandlerTasks, HasForkConfig, SpawnLocalTasks, SpawnWorkerTasks,
    TryHandlerTaskSpawner, TryHandlerTaskSpawnerComponent,
};
pub use graph::{
    BranchExecutor, CanRunHandlerGraph, DefineGraph, ExecuteGraph, GraphError, GraphHandlers,
    GraphNode, GraphOutputs, GraphRun, GraphRunError, GraphScope, GraphScopeBinding, HandlerGraph,
    HandlerGraphRunner, HandlerGraphRunnerComponent, NestedGraphScope, NodeId, NodeOutput,
    OutputOf, RegisterNode, RunDependencyGraph, ShareOutput, SharedNodeOutput, SharedOf, Supplied,
    ValidatedGraph, WithGraphScope,
};
pub use join::Join;
pub use map::{Filter, FilterMap, Map};
pub use parallel::ParallelHandlers;
pub use send_handler::SendHandler;

/// Identifies the ordered product of handlers an execution provider runs.
///
/// [`ParallelHandlers`] and [`HasForkConfig`] use this marker to check the job
/// list even when different handlers accept and return the same types.
/// [`Join`] and the built-in fork spawners implement it for their own product.
///
/// Implement this trait for each job list your custom provider supports.
/// The provider may schedule jobs in any order. It must run the declared
/// handlers and return each result in its declared position.
///
/// Both operations check the result types. Here the parallel job list matches,
/// but `ReturnInput` must return the original `u8`. A provider that substitutes
/// a `bool` cannot run this stage.
///
/// ```compile_fail,E0277
/// # extern crate cgp_core as cgp;
/// # use cgp::prelude::*;
/// # use cgp_concurrency::prelude::*;
/// type Jobs = Product![ReturnInput];
/// impl ExecutesHandlers<Jobs> for WrongOutput {}
///
/// #[cgp_impl(new WrongOutput)]
/// impl AsyncComputer<(), Product![u8]> for ErrorOnly<()> {
///     type Output = Product![Result<bool, ()>];
///
///     async fn compute_async(&self, _: PhantomData<()>, _: Product![u8]) -> Self::Output {
///         product![Ok(true)]
///     }
/// }
///
/// type Stage = ParallelHandlers<Jobs, UseType<WrongOutput>>;
/// fn require_stage<H: Handler<ErrorOnly<()>, (), u8>>() {}
/// require_stage::<Stage>();
/// ```
pub trait ExecutesHandlers<Jobs> {}

#[doc(hidden)]
pub mod __private {
    pub use alloc::sync::Arc;

    pub use cgp::field::traits::FieldGetter;
    pub use cgp::prelude::{HasErrorType, Product, product};
    pub use cgp_handler::{CanHandle, Handler};
}

/// Common imports for handler composition, task ownership, and provider wiring.
pub mod prelude {
    pub use cgp::error::ErrorOnly;
    pub use cgp_handler::{
        AsyncComputer, AsyncComputerComponent, CanComputeAsync, Handler, HandlerComponent,
        ReturnInput,
    };

    pub use crate::runtime::{
        BlockOn, BlockOnComponent, CanAbortTask, CanBlockOn, CanRequestTaskCancellation,
        CanSpawnLocalTask, CanSpawnTask, CanUnblock, CancellationToken, Cancelled, HasRuntime,
        HasRuntimeType, LocalTaskSpawner, LocalTaskSpawnerComponent, RuntimeGetter,
        RuntimeGetterComponent, RuntimeOf, RuntimeTypeProvider, RuntimeTypeProviderComponent,
        SpawnError, TaskAborter, TaskAborterComponent, TaskCancellationRequester,
        TaskCancellationRequesterComponent, TaskFailure, TaskHandle, TaskOutcome, TaskSpawner,
        TaskSpawnerComponent, Unblock, UnblockComponent, UseTaskControl,
    };
    pub use crate::{
        AsyncExecutor, AsyncExecutorComponent, BranchExecutor, CanRunHandlerGraph,
        CanSpawnCancellableHandlerTasks, CanSpawnHandlerTasks, CanTrySpawnHandlerTasks,
        DefineGraph, ExecuteGraph, ExecutesHandlers, Filter, FilterMap, Fork, ForkConfigProvider,
        ForkConfigProviderComponent, ForkOutcomes, GraphError, GraphHandlers, GraphNode,
        GraphOutputs, GraphRun, GraphRunError, GraphScope, GraphScopeBinding, HandlerGraph,
        HandlerGraphRunner, HandlerGraphRunnerComponent, HandlerTaskSpawner,
        HandlerTaskSpawnerComponent, HandlerTasks, HasAsyncExecutor, HasForkConfig,
        InlineExecution, Join, Keep, LocalExecution, Map, NestedGraphScope, NodeId, NodeOutput,
        OutputOf, ParallelHandlers, RegisterNode, RunDependencyGraph, SendHandler, ShareOutput,
        SharedNodeOutput, SharedOf, SpawnLocalTasks, SpawnOnRuntime, SpawnWorkerTasks, Supplied,
        TryHandlerTaskSpawner, TryHandlerTaskSpawnerComponent, UseRuntime, ValidatedGraph,
        WithGraphScope, WorkerExecution, impl_send_handler,
    };
}
