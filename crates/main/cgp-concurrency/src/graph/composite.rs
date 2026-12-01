use core::convert::Infallible;

use cgp::prelude::*;
use cgp_handler::{Handler, HandlerComponent};

use super::{CanRunGraph, GraphOutputs, GraphRunError, HandlerGraph};

/// Registers the graph for one invocation of a [`Dag`] handler.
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
/// A nested graph occupies one slot in its parent until it returns.
/// The application raises validation and incomplete-run errors. Child errors pass through.
///
/// ```rust
#[doc = include_str!("../../examples/graph_stage.rs")]
/// ```
pub struct Dag<Definition>(PhantomData<Definition>);

#[cgp_impl(Dag<Definition>)]
#[use_type(HasErrorType.Error)]
#[uses(CanRunGraph, CanRaiseError<GraphRunError<Infallible>>)]
impl<App, Code, Input, Definition> Handler<Code, Input> for App
where
    Definition: DefineGraph<App, Code, Input>,
{
    type Output = <Definition::Requests as GraphOutputs>::Output;

    async fn handle(&self, _: PhantomData<Code>, input: Input) -> Result<Self::Output, Error> {
        let mut graph = HandlerGraph::new();
        let (limit, requests) = Definition::register(self, &mut graph, input);
        match graph.run(self, limit, requests).await {
            Ok(values) => Ok(values),
            Err(GraphRunError::Handler(error)) => Err(error),
            Err(GraphRunError::Invalid(error)) => {
                Err(App::raise_error(GraphRunError::Invalid(error)))
            }
            Err(GraphRunError::Incomplete) => Err(App::raise_error(GraphRunError::Incomplete)),
        }
    }
}
