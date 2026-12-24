//! Stream-native imports for handler composition, task ownership, and provider wiring.
//! The crate-root multi-item providers also support iterable compatibility calls.

pub use cgp::error::ErrorOnly;
pub use cgp_handler::{
    AsyncComputer, AsyncComputerComponent, CanComputeAsync, Handler, HandlerComponent, ReturnInput,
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
pub use crate::stream::{
    All, Any, AttachStream, ByKey, CollectMap, Connection, ConnectionOutcome, Filter, FilterMap,
    Find, Fold, Map, Partition, PartitionError, PartitionId, Queue, Reduce, Route, RouteOutcome,
    StableHash, StartRoute,
};
pub use crate::{
    AsyncExecutor, AsyncExecutorComponent, BranchExecutor, CanRunHandlerGraph,
    CanSpawnCancellableHandlerTasks, CanSpawnHandlerTasks, CanTrySpawnHandlerTasks, DefineGraph,
    ExecuteGraph, ExecutesHandlers, Fork, ForkConfigProvider, ForkConfigProviderComponent,
    ForkOutcomes, GraphError, GraphHandlers, GraphNode, GraphOutputs, GraphRun, GraphRunError,
    GraphScope, GraphScopeBinding, HandlerGraph, HandlerGraphRunner, HandlerGraphRunnerComponent,
    HandlerTaskSpawner, HandlerTaskSpawnerComponent, HandlerTasks, HasAsyncExecutor, HasForkConfig,
    InlineExecution, Join, Keep, LocalExecution, NestedGraphScope, NodeId, NodeOutput, OutputOf,
    ParallelHandlers, RegisterNode, RunDependencyGraph, SendHandler, ShareOutput, SharedNodeOutput,
    SharedOf, SpawnLocalTasks, SpawnOnRuntime, SpawnWorkerTasks, StreamInput, StreamPipeline,
    Supplied, TryHandlerTaskSpawner, TryHandlerTaskSpawnerComponent, UseRuntime, ValidatedGraph,
    WithGraphScope, WorkerExecution, impl_send_handler, stream,
};
