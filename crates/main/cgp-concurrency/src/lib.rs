#![no_std]
#![forbid(unsafe_code)]
// Rustdoc uses the first link definition. The README points to the same examples on disk.
#![doc = "
[join]: crate::Join
[map]: crate::BoundedParallel
[forward_spawn]: crate::runtime#forward-spawn-to-the-selected-runtime
[validate_graph]: crate::HandlerGraph
[run_graph]: crate::RunDependencyGraph
[cancel_graph]: crate::GraphRun::cancel
[graph_stage]: crate::GraphHandlers
[hypershell]: crate::hypershell

"]
#![doc = include_str!("../README.md")]

extern crate alloc;
extern crate cgp_core as cgp;

mod fork;
mod graph;
pub mod hypershell;
mod join;
mod map;
mod parallel;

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
pub use fork::{
    CanSpawnCancellableHandlerTasks, CanSpawnHandlerTasks, CanTrySpawnHandlerTasks, ForkContext,
    HandlerTaskSpawner, HandlerTaskSpawnerComponent, HandlerTasks, SendHandler, SpawnLocalTasks,
    SpawnWorkerTasks, TryHandlerTaskSpawner, TryHandlerTaskSpawnerComponent,
};
pub use graph::{
    CanRunHandlerGraph, DefineGraph, GraphError, GraphHandlers, GraphOutputs, GraphRun,
    GraphRunError, GraphScope, GraphScopeBinding, HandlerGraph, HandlerGraphRunner,
    HandlerGraphRunnerComponent, NestedGraphScope, NodeId, NodeOutput, RunDependencyGraph,
    SharedNodeOutput, ValidatedGraph, WithGraphScope,
};
pub use join::Join;
pub use map::BoundedParallel;
pub use parallel::ParallelHandlers;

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
        BoundedParallel, CanRunHandlerGraph, CanSpawnCancellableHandlerTasks, CanSpawnHandlerTasks,
        CanTrySpawnHandlerTasks, DefineGraph, GraphError, GraphHandlers, GraphOutputs, GraphRun,
        GraphRunError, GraphScope, GraphScopeBinding, HandlerGraph, HandlerGraphRunner,
        HandlerGraphRunnerComponent, HandlerTaskSpawner, HandlerTaskSpawnerComponent, HandlerTasks,
        Join, NestedGraphScope, NodeId, NodeOutput, ParallelHandlers, RunDependencyGraph,
        SendHandler, SharedNodeOutput, SpawnLocalTasks, SpawnOnRuntime, SpawnWorkerTasks,
        TryHandlerTaskSpawner, TryHandlerTaskSpawnerComponent, UseRuntime, ValidatedGraph,
        WithGraphScope, impl_send_handler,
    };
}
