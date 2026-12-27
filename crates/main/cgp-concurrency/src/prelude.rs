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
    AsyncExecutor, AsyncExecutorComponent, CanSpawnCancellableHandlerTasks, CanSpawnHandlerTasks,
    CanTrySpawnHandlerTasks, ExecutesHandlers, Fork, ForkConfigProvider,
    ForkConfigProviderComponent, ForkOutcomes, HandlerTaskSpawner, HandlerTaskSpawnerComponent,
    HandlerTasks, HasAsyncExecutor, HasForkConfig, InlineExecution, Join, Keep, LocalExecution,
    ParallelHandlers, SendHandler, SpawnLocalTasks, SpawnOnRuntime, SpawnWorkerTasks, StreamInput,
    StreamPipeline, TryHandlerTaskSpawner, TryHandlerTaskSpawnerComponent, UseRuntime,
    WorkerExecution, impl_send_handler, stream,
};
