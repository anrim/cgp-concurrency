//! Runtime entry points shared by direct and stream-based graph cases.
use core::convert::Infallible;
use core::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::future::block_on;

#[derive(Clone, HasField)]
pub(super) struct InlineApp {
    graph_scope: GraphScope,
    map_limit: NonZeroUsize,
    pub(super) queue_capacity: NonZeroUsize,
    pub(super) runs: Arc<AtomicUsize>,
    pub(super) return_early: bool,
}

impl HasErrorType for InlineApp {
    type Error = String;
}

impl CanRaiseError<GraphRunError<Infallible>> for InlineApp {
    fn raise_error(error: GraphRunError<Infallible>) -> String {
        error.to_string()
    }
}

#[cgp_impl(new CountRuns)]
impl HandlerGraphRunner for InlineApp {
    type Scope = ();

    async fn run_validated_graph(
        &self,
        graph: &mut ValidatedGraph<'_, String>,
    ) -> Result<(), String> {
        self.runs.fetch_add(1, Ordering::Relaxed);
        if self.return_early {
            return Ok(());
        }
        RunDependencyGraph::run_validated_graph(self, graph).await
    }
}

delegate_components! {
    InlineApp {
        AsyncExecutorComponent: InlineExecution,
        HandlerGraphRunnerComponent: WithGraphScope<CountRuns>,
    }
}

pub(super) fn inline(limit: usize, case: impl AsyncFnOnce(&mut InlineApp)) {
    block_on(case(&mut InlineApp {
        graph_scope: GraphScope::default(),
        map_limit: NonZeroUsize::new(limit).unwrap(),
        queue_capacity: NonZeroUsize::MIN,
        runs: Arc::default(),
        return_early: false,
    }));
}

#[cfg(any(feature = "tokio", feature = "smol"))]
pub(super) mod spawned {
    use std::rc::Rc;

    use cgp_concurrency_tests::executors;

    use super::*;
    use crate::executor::{App, local};

    async fn run_case<R>(mut app: App<R>, limit: usize, case: impl AsyncFnOnce(&mut App<R>)) {
        app.map_limit = NonZeroUsize::new(limit).unwrap();
        case(&mut app).await;
    }

    #[cfg(feature = "tokio")]
    pub(crate) fn tokio_local(
        limit: usize,
        case: impl AsyncFnOnce(&mut App<Rc<cgp_concurrency::tokio::LocalExecutor>>),
    ) {
        local::on_tokio(async |app| run_case(app.clone(), limit, case).await);
    }

    #[cfg(feature = "tokio")]
    pub(crate) fn tokio_worker(
        limit: usize,
        case: impl AsyncFnOnce(&mut App<Arc<cgp_concurrency::tokio::Executor>>),
    ) {
        block_on(run_case(App::new(executors::tokio_pool()), limit, case));
    }

    #[cfg(feature = "smol")]
    pub(crate) fn smol_local(
        limit: usize,
        case: impl AsyncFnOnce(&mut App<Rc<cgp_concurrency::smol::LocalExecutor>>),
    ) {
        local::on_smol(async |app| run_case(app.clone(), limit, case).await);
    }

    #[cfg(feature = "smol")]
    pub(crate) fn smol_worker(
        limit: usize,
        case: impl AsyncFnOnce(&mut App<Arc<cgp_concurrency::smol::Executor>>),
    ) {
        executors::with_smol(|pool| block_on(run_case(App::new(pool), limit, case)));
    }
}

macro_rules! spawned_executors {
    ($cases:ident) => {
        #[cfg(any(feature = "tokio", feature = "smol"))]
        mod spawned {
            use super::*;
            #[cfg(feature = "tokio")]
            mod tokio_local {
                use super::*;
                use crate::graph_executors::spawned::tokio_local as run;
                $cases!(true, false);
            }
            #[cfg(feature = "tokio")]
            mod tokio_worker {
                use super::*;
                use crate::graph_executors::spawned::tokio_worker as run;
                $cases!(true, true);
            }
            #[cfg(feature = "smol")]
            mod smol_local {
                use super::*;
                use crate::graph_executors::spawned::smol_local as run;
                $cases!(true, false);
            }
            #[cfg(feature = "smol")]
            mod smol_worker {
                use super::*;
                use crate::graph_executors::spawned::smol_worker as run;
                $cases!(true, true);
            }
        }
    };
}

macro_rules! graph_executors {
    ($cases:ident) => {
        mod inline {
            use super::*;
            use crate::graph_executors::inline as run;
            $cases!(false, false);
        }
        $crate::graph_executors::spawned_executors!($cases);
    };
}

pub(crate) use graph_executors;
pub(crate) use spawned_executors;
