//! Graph-specific node storage and output handles for each execution mode.

use alloc::sync::Arc;
use alloc::vec::Vec;

use futures_util::future::{BoxFuture, LocalBoxFuture};

use super::worker::{SharedWorkerOutput, WorkerOutput};
use super::{GraphNode, GraphOutputs, NodeOutput, RegisteredNode, SharedNodeOutput};
use crate::executor::BranchContext;
use crate::{HasAsyncExecutor, InlineExecution, LocalExecution, WorkerExecution};

// Keep the erased registration types private to the branch providers.
pub trait Storage: Sized {
    type Node<'g, App, Code>: RegisteredNode<App, Code, Self> + ?Sized
    where
        Self: BranchExecutor;
    type SharedSlots<'g>: Default;
    type Job<'a, E>: Future<Output = (usize, Result<(), E>)>;
    type Factory<'a, E>: FnMut(usize) -> Self::Job<'a, E> + ?Sized;
}

/// An owned result handle for the application's executor.
pub type OutputOf<App, T> = <<App as HasAsyncExecutor>::Executor as BranchExecutor>::Output<T>;
/// A shared result handle for the application's executor.
pub type SharedOf<App, T> = <<App as HasAsyncExecutor>::Executor as BranchExecutor>::Shared<T>;

/// Storage and typed output handles for graph nodes on the selected executor.
pub trait BranchExecutor: BranchContext + Storage + 'static {
    /// A single move from a producer.
    type Output<T>: GraphNode + GraphOutputs<Output = T>;
    /// Each registered reader receives the same allocation.
    type Shared<T>: GraphNode + GraphOutputs<Output = Arc<T>> + Clone;
}

// Inline and local tasks keep registrations and result slots on the coordinator.
pub(super) trait RcStorage: BranchContext + Sized + 'static {}
impl RcStorage for InlineExecution {}
impl RcStorage for LocalExecution {}

impl<Exec: RcStorage> Storage for Exec {
    type Node<'g, App, Code> = dyn RegisteredNode<App, Code, Self> + 'g;
    type SharedSlots<'g> = ();
    type Job<'a, E> = LocalBoxFuture<'a, (usize, Result<(), E>)>;
    type Factory<'a, E> = dyn FnMut(usize) -> Self::Job<'a, E> + 'a;
}

impl<E: RcStorage> BranchExecutor for E {
    type Output<T> = NodeOutput<T>;
    type Shared<T> = SharedNodeOutput<T>;
}

impl Storage for WorkerExecution {
    type Node<'g, App, Code> = dyn RegisteredNode<App, Code, Self> + Send + 'g;
    type SharedSlots<'g> = Vec<Arc<dyn Send + Sync + 'g>>;
    type Job<'a, E> = BoxFuture<'a, (usize, Result<(), E>)>;
    type Factory<'a, E> = dyn FnMut(usize) -> Self::Job<'a, E> + Send + 'a;
}

impl BranchExecutor for WorkerExecution {
    type Output<T> = WorkerOutput<T>;
    type Shared<T> = SharedWorkerOutput<T>;
}
