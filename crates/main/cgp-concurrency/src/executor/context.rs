use alloc::rc::Rc;
use alloc::sync::Arc;
use core::borrow::Borrow;

use super::{HasAsyncExecutor, InlineExecution, LocalExecution, WorkerExecution};

// Inline branches borrow the application. Spawned branches share one owned clone.
pub trait BranchContext {
    type Context<App>;
}

impl BranchContext for InlineExecution {
    type Context<App> = App;
}

impl BranchContext for LocalExecution {
    type Context<App> = Rc<App>;
}

impl BranchContext for WorkerExecution {
    type Context<App> = Arc<App>;
}

pub(crate) type BoundApp<App> =
    <<App as HasAsyncExecutor>::Executor as BranchContext>::Context<App>;

pub(crate) trait BindBranches<App>: BranchContext {
    fn bind(app: &App) -> impl Borrow<Self::Context<App>>;
}

impl<App> BindBranches<App> for InlineExecution {
    fn bind(app: &App) -> impl Borrow<App> {
        app
    }
}

impl<App: Clone> BindBranches<App> for LocalExecution {
    fn bind(app: &App) -> impl Borrow<Rc<App>> {
        Rc::new(app.clone())
    }
}

impl<App: Clone> BindBranches<App> for WorkerExecution {
    fn bind(app: &App) -> impl Borrow<Arc<App>> {
        Arc::new(app.clone())
    }
}
