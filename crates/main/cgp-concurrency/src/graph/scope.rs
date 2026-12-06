use core::borrow::Borrow;

use cgp::field::traits::HasFieldMut;
use cgp::prelude::*;
use cgp_concurrency_runtime::CancellationToken;

use super::{HandlerGraphRunner, HandlerGraphRunnerComponent, ValidatedGraph};

/// The cancellation scope of one graph invocation. The application's initial scope is
/// empty. A scoped runner installs a fresh scope on the context passed to its handlers.
#[derive(Clone, Debug, Default)]
pub struct GraphScope(Option<CancellationToken>);

/// Selects how a graph supplies its context to node handlers. Flat graphs can use
/// `()` to borrow the application. [`GraphScope`] binds a clone to this invocation.
pub trait GraphScopeBinding<App> {
    /// Provides the application for the runner and its handlers for this invocation.
    fn bind<'a>(app: &'a App, token: &CancellationToken) -> impl Borrow<App> + 'a;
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
        let mut bound = app.clone();
        *bound.get_field_mut(PhantomData) = Self(Some(token.clone()));
        bound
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
    Scope: NestedGraphScope<App>,
    Runner: HandlerGraphRunner<App>,
{
    type Scope = Scope;

    fn run_validated_graph(
        &self,
        graph: &mut ValidatedGraph<'_, Error>,
    ) -> impl Future<Output = Result<(), Error>> {
        Runner::run_validated_graph(self, graph)
    }
}
