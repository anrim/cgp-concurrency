use cgp::prelude::*;
use cgp_handler::Handler;

use super::{
    BranchExecutor, GraphOutputs, HandlerGraph, NodeId, NodeOutput, RcStorage, SharedNodeOutput,
};
use crate::HasAsyncExecutor;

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
