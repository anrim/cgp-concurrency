use alloc::rc::Rc;
use alloc::sync::Arc;
use core::borrow::Borrow;

use super::{InlineExecution, LocalExecution, WorkerExecution};

// A borrowed inline operation needs no allocation. An owned stream shares
// one application between its calls, including when polling them inline.
pub trait BranchContext {
    type Context<App>;

    fn own<App>(app: App) -> impl Borrow<Self::Context<App>> + Clone;
}

impl BranchContext for InlineExecution {
    type Context<App> = App;

    fn own<App>(app: App) -> impl Borrow<App> + Clone {
        Arc::new(app)
    }
}

impl BranchContext for LocalExecution {
    type Context<App> = Rc<App>;

    fn own<App>(app: App) -> impl Borrow<Rc<App>> + Clone {
        Rc::new(app)
    }
}

impl BranchContext for WorkerExecution {
    type Context<App> = Arc<App>;

    fn own<App>(app: App) -> impl Borrow<Arc<App>> + Clone {
        Arc::new(app)
    }
}

pub(crate) trait BindBranches<App>: BranchContext {
    fn bind(app: &App) -> impl Borrow<Self::Context<App>> + Clone;
}

impl<App> BindBranches<App> for InlineExecution {
    fn bind(app: &App) -> impl Borrow<App> + Clone {
        app
    }
}

impl<App: Clone> BindBranches<App> for LocalExecution {
    fn bind(app: &App) -> impl Borrow<Rc<App>> + Clone {
        Self::own(app.clone())
    }
}

impl<App: Clone> BindBranches<App> for WorkerExecution {
    fn bind(app: &App) -> impl Borrow<Arc<App>> + Clone {
        Self::own(app.clone())
    }
}
