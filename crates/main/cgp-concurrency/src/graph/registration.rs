use alloc::sync::Arc;
use alloc::vec::Vec;

use cgp::prelude::*;
use cgp_handler::Handler;
use futures_util::future::{BoxFuture, LocalBoxFuture};

use super::worker::{SharedWorkerOutput, WorkerOutput};
use super::{GraphOutputs, HandlerGraph, NodeId, NodeOutput, RegisteredNode, SharedNodeOutput};
use crate::{HasAsyncExecutor, InlineExecution, LocalExecution, WorkerExecution};

/// A typed handle with an identity for ordering edges.
pub trait GraphNode {
    /// Returns the producer's position in this graph.
    fn id(&self) -> NodeId;
}

impl<T> GraphNode for NodeOutput<T> {
    fn id(&self) -> NodeId {
        self.id()
    }
}

impl<T> GraphNode for SharedNodeOutput<T> {
    fn id(&self) -> NodeId {
        self.id()
    }
}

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

/// Storage and typed handles for branches admitted by the scheduler.
pub trait BranchExecutor: crate::executor::BranchContext + Storage + 'static {
    /// A single move from a producer.
    type Output<T>: GraphNode + GraphOutputs<Output = T>;
    /// Each registered reader receives the same allocation.
    type Shared<T>: GraphNode + GraphOutputs<Output = Arc<T>> + Clone;
}

// Inline and local tasks keep registrations and result slots on the coordinator.
pub(super) trait RcStorage: crate::executor::BranchContext + Sized + 'static {}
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

/// Checks one registration before the builder erases its handler and input types.
/// Bound [`Supplied<T>`](super::Supplied) for a root or the input handles for a dependent.
/// Local tasks require owned `'static` inputs and outputs.
/// Worker registrations require [`SendHandler`](crate::SendHandler) and `Send + 'static` node inputs and outputs.
pub trait RegisterNode<App, Code, H>: RegisterWith<App, Code, H, App::Executor>
where
    App: HasErrorType + HasAsyncExecutor,
    H: Handler<App, Code, Self::Output>,
{
}

impl<App, Code, H, Inputs> RegisterNode<App, Code, H> for Inputs
where
    App: HasErrorType + HasAsyncExecutor,
    H: Handler<App, Code, Inputs::Output>,
    Inputs: RegisterWith<App, Code, H, App::Executor>,
{
}

// Dispatch while the concrete input, handler and selected executor are still known.
pub trait RegisterWith<
    App: HasErrorType + HasAsyncExecutor<Executor = Exec>,
    Code,
    H: Handler<App, Code, Self::Output>,
    Exec: BranchExecutor,
>: GraphOutputs + Sized
{
    #[doc(hidden)]
    fn register_with<'g>(self, graph: &mut HandlerGraph<'g, App, Code>) -> Exec::Output<H::Output>
    where
        Self: 'g,
        H: 'g,
        H::Output: 'g;
}

/// A provider that can share a producer's value. Worker reads of `Arc<T>` require `T: Send + Sync`.
pub trait ShareOutput<T>: BranchExecutor {
    #[doc(hidden)]
    fn share<'g, App: HasAsyncExecutor<Executor = Self>, Code>(
        graph: &mut HandlerGraph<'g, App, Code>,
        output: Self::Output<T>,
    ) -> Self::Shared<T>
    where
        T: 'g,
        Self: Sized;
}

impl<T, E: RcStorage> ShareOutput<T> for E {
    #[doc(hidden)]
    fn share<'g, App: HasAsyncExecutor<Executor = Self>, Code>(
        _: &mut HandlerGraph<'g, App, Code>,
        output: NodeOutput<T>,
    ) -> SharedNodeOutput<T>
    where
        T: 'g,
    {
        output.share()
    }
}
