use core::convert::Infallible;

use cgp::prelude::*;
use cgp_concurrency_runtime::CancellationToken;
use cgp_handler::{Handler, HandlerComponent};

use super::{
    CanRunHandlerGraph, ExecuteGraph, GraphOutputs, GraphRunError, HandlerGraph, HasAsyncExecutor,
    NestedGraphScope,
};

/// Registers the graph for one invocation of a [`GraphHandlers`] handler.
/// The application selects how the scheduler starts each ready node.
pub trait DefineGraph<App: HasAsyncExecutor, Code, Input> {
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
/// Wire [`WithGraphScope`](super::WithGraphScope) around the scheduling provider with any executor.
/// When submitting this handler as a worker job, check the complete coordinator
/// with [`impl_send_handler!`](crate::impl_send_handler), including the selected runner.
/// A nested graph inherits its parent's cancellation and occupies one parent slot until it returns.
/// The application raises validation, cancellation, and incomplete-run errors. Child errors pass through.
///
/// ```rust
#[doc = include_str!("../../examples/graph_stage.rs")]
/// ```
///
/// ## Start each check when its inputs are ready
///
/// The smoke test can start before the policy arrives. The scan can use that
/// policy while smoke is still pending. Approval needs both receipts. A singleton
/// [`Map`](crate::Map) yields the same approval as a direct call. On an open feed,
/// a map with two request slots delivers the ready approval while its peer waits.
///
/// ```rust
#[doc = include_str!("../../examples/graph_checks.rs")]
/// ```
pub struct GraphHandlers<Definition>(PhantomData<Definition>);

#[cgp_impl(GraphHandlers<Definition>)]
#[use_type(HasErrorType.Error)]
#[uses(HasAsyncExecutor, CanRaiseError<GraphRunError<Infallible>>)]
impl<App, Code, Input, Definition> Handler<Code, Input> for App
where
    App: CanRunHandlerGraph<Scope: NestedGraphScope<App>>,
    App::Executor: ExecuteGraph<App>,
    Definition: DefineGraph<App, Code, Input>,
{
    type Output = <Definition::Requests as GraphOutputs>::Output;

    #[expect(
        clippy::manual_async_fn,
        reason = "An async fn captures the command tag and would require Code: Send"
    )]
    fn handle(
        &self,
        _: PhantomData<Code>,
        input: Input,
    ) -> impl Future<Output = Result<Self::Output, Error>> {
        async move {
            let token = child_token::<App, App::Scope>(self);
            let mut graph = HandlerGraph::with_token(token);
            let (limit, requests) = Definition::register(self, &mut graph, input);
            graph.run(self, limit, requests).await.map_err(raise::<App>)
        }
    }
}

fn child_token<App, Scope: NestedGraphScope<App>>(app: &App) -> CancellationToken {
    Scope::current_token(app)
        .map(CancellationToken::child_token)
        .unwrap_or_default()
}

fn raise<App: CanRaiseError<GraphRunError<Infallible>>>(
    error: GraphRunError<App::Error>,
) -> App::Error {
    App::raise_error(match error {
        GraphRunError::Handler(error) => return error,
        GraphRunError::Invalid(error) => GraphRunError::Invalid(error),
        GraphRunError::Incomplete => GraphRunError::Incomplete,
        GraphRunError::Cancelled => GraphRunError::Cancelled,
    })
}
