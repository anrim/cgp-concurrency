use core::borrow::Borrow;

use cgp::field::traits::HasFieldMut;
use cgp::prelude::*;
use cgp_concurrency_runtime::CancellationToken;

use super::{HandlerGraphRunner, HandlerGraphRunnerComponent, HasAsyncExecutor, ValidatedGraph};

/// The cancellation scope passed from an application to its graphs.
/// Use the empty default for independent runs or [`Self::from_token`] to supply a parent.
/// Each graph installs its own scope on the context passed to its handlers.
#[derive(Clone, Debug, Default)]
pub struct GraphScope(Option<CancellationToken>);

/// Selects how a graph supplies its context to node handlers. Flat graphs can use
/// `()` to borrow the application. [`GraphScope`] binds a clone to this invocation.
pub trait GraphScopeBinding<App> {
    /// Provides the application for the runner and its handlers for this invocation.
    fn bind<'a>(app: &'a App, token: &CancellationToken) -> impl Borrow<App> + 'a;

    /// Supply an owned context to spawned branches. Override to avoid cloning twice
    /// when binding already constructs an owned application.
    fn bind_owned(app: &App, token: &CancellationToken) -> App
    where
        App: Clone,
    {
        Self::bind(app, token).borrow().clone()
    }
}

/// A binding that lets [`GraphHandlers`](super::GraphHandlers) inherit cancellation from the parent graph.
/// Each bound context must retain its own token while other runs use the same application.
pub trait NestedGraphScope<App>: GraphScopeBinding<App> {
    /// Borrows the token installed by [`GraphScopeBinding::bind`], or returns `None`
    /// on the application's original top-level context.
    fn current_token(app: &App) -> Option<&CancellationToken>;
}

impl<App> GraphScopeBinding<App> for () {
    fn bind<'a>(app: &'a App, _: &CancellationToken) -> impl Borrow<App> + 'a {
        app
    }
}

impl<App> GraphScopeBinding<App> for GraphScope
where
    App: Clone + HasFieldMut<Symbol!("graph_scope"), Value = GraphScope>,
{
    fn bind<'a>(app: &'a App, token: &CancellationToken) -> impl Borrow<App> + 'a {
        Self::bind_owned(app, token)
    }

    fn bind_owned(app: &App, token: &CancellationToken) -> App {
        let mut bound = app.clone();
        *bound.get_field_mut(PhantomData) = Self::from_token(token.clone());
        bound
    }
}

impl GraphScope {
    /// Makes `token` the parent of each [`GraphHandlers`](super::GraphHandlers) invocation.
    ///
    /// In [`Fork::fork_cancellable`](crate::Fork::fork_cancellable), set the child context's
    /// `graph_scope` field to `GraphScope::from_token(token)`. Cancelling the group closes
    /// admission in its graphs and their descendants. Await the join to drain admitted nodes.
    /// Cancelling an individual graph signals only its own subtree.
    pub fn from_token(token: CancellationToken) -> Self {
        Self(Some(token))
    }
}

impl<App> NestedGraphScope<App> for GraphScope
where
    App: Clone + HasFieldMut<Symbol!("graph_scope"), Value = GraphScope>,
{
    fn current_token(app: &App) -> Option<&CancellationToken> {
        app.get_field(PhantomData).0.as_ref()
    }
}

/// Adds automatic parent-to-child cancellation to a graph runner. Derive `Clone` and
/// `HasField` on an application with a `graph_scope: GraphScope` field. Context clones
/// should share application services and mutable state. Supply a custom [`NestedGraphScope`]
/// as the second type argument when the application stores its scope differently.
pub struct WithGraphScope<Runner, Scope = GraphScope>(PhantomData<(Runner, Scope)>);

#[cgp_impl(WithGraphScope<Runner, Scope>)]
#[use_type(HasErrorType.Error)]
impl<App, Runner, Scope> HandlerGraphRunner for App
where
    App: HasAsyncExecutor,
    Scope: NestedGraphScope<App>,
    Runner: HandlerGraphRunner<App>,
{
    type Scope = Scope;

    fn run_validated_graph(
        &self,
        graph: &mut ValidatedGraph<'_, Error, App::Executor>,
    ) -> impl Future<Output = Result<(), Error>> {
        Runner::run_validated_graph(self, graph)
    }
}
