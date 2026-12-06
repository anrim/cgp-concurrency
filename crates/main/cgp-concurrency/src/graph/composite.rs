use core::convert::Infallible;

use cgp::prelude::*;
use cgp_concurrency_runtime::CancellationToken;
use cgp_handler::{Handler, HandlerComponent};

use super::{CanRunHandlerGraph, GraphOutputs, GraphRunError, HandlerGraph, NestedGraphScope};

/// Registers the graph for one invocation of a [`GraphHandlers`] handler.
pub trait DefineGraph<App, Code, Input> {
    /// One output handle or a product of handles in the desired result order.
    type Requests: GraphOutputs;

    /// Register nodes and return their concurrency limit and the requested output handles.
    /// Nodes can borrow from the application and input for the lifetime of this graph.
    fn register<'g>(
        app: &'g App,
        graph: &mut HandlerGraph<'g, App, Code>,
        input: Input,
    ) -> (usize, Self::Requests)
    where
        Input: 'g;
}

/// Runs a fresh graph as a CGP [`Handler`] and returns its requested values.
/// Wire [`WithGraphScope`](super::WithGraphScope) on the application. A nested graph
/// inherits its parent's cancellation and occupies one parent slot until it returns.
/// The application raises validation, cancellation, and incomplete-run errors. Child errors pass through.
///
/// ```rust
#[doc = include_str!("../../examples/graph_stage.rs")]
/// ```
///
/// ## Start each check when its inputs are ready
///
/// The smoke test can start before the policy arrives. The scan can use that
/// policy while smoke is still pending. Approval needs both receipts.
///
/// ```rust
#[doc = include_str!("../../examples/graph_checks.rs")]
/// ```
pub struct GraphHandlers<Definition>(PhantomData<Definition>);

#[cgp_impl(GraphHandlers<Definition>)]
#[use_type(HasErrorType.Error)]
#[uses(CanRunHandlerGraph, CanRaiseError<GraphRunError<Infallible>>)]
impl<App, Code, Input, Definition> Handler<Code, Input> for App
where
    App::Scope: NestedGraphScope<App>,
    Definition: DefineGraph<App, Code, Input>,
{
    type Output = <Definition::Requests as GraphOutputs>::Output;

    async fn handle(&self, _: PhantomData<Code>, input: Input) -> Result<Self::Output, Error> {
        let token = App::Scope::current_token(self)
            .map(CancellationToken::child_token)
            .unwrap_or_default();
        let mut graph = HandlerGraph::with_token(token);
        let (limit, requests) = Definition::register(self, &mut graph, input);
        match graph.run(self, limit, requests).await {
            Ok(values) => Ok(values),
            Err(GraphRunError::Handler(error)) => Err(error),
            Err(GraphRunError::Invalid(error)) => {
                Err(App::raise_error(GraphRunError::Invalid(error)))
            }
            Err(GraphRunError::Incomplete) => Err(App::raise_error(GraphRunError::Incomplete)),
            Err(GraphRunError::Cancelled) => Err(App::raise_error(GraphRunError::Cancelled)),
        }
    }
}
