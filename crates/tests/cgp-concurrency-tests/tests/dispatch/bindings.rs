//! Run the same dispatch cases inline, locally and on workers.
use core::num::NonZeroUsize;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use futures_lite::future::block_on;

#[derive(Clone, HasField)]
pub(super) struct InlineApp {
    pub(super) max_parallelism: NonZeroUsize,
    pub(super) cancel: CancellationToken,
    map_limit: NonZeroUsize,
    pub(super) queue_capacity: NonZeroUsize,
}

impl CanRaiseError<Cancelled> for InlineApp {
    fn raise_error(_: Cancelled) -> String {
        "cancelled".into()
    }
}

impl HasErrorType for InlineApp {
    type Error = String;
}

delegate_components! {
    InlineApp {
        AsyncExecutorComponent: InlineExecution,
    }
}

pub(super) fn inline(limit: usize, case: impl AsyncFnOnce(&mut InlineApp)) {
    block_on(case(&mut InlineApp {
        max_parallelism: NonZeroUsize::MIN,
        cancel: CancellationToken::new(),
        map_limit: NonZeroUsize::new(limit).unwrap(),
        queue_capacity: NonZeroUsize::MIN,
    }));
}

#[cfg(any(feature = "tokio", feature = "smol"))]
pub(super) mod spawned {
    use std::rc::Rc;
    use std::sync::Arc;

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
                use crate::bindings::spawned::tokio_local as run;
                $cases!(true, false);
            }
            #[cfg(feature = "tokio")]
            mod tokio_worker {
                use super::*;
                use crate::bindings::spawned::tokio_worker as run;
                $cases!(true, true);
            }
            #[cfg(feature = "smol")]
            mod smol_local {
                use super::*;
                use crate::bindings::spawned::smol_local as run;
                $cases!(true, false);
            }
            #[cfg(feature = "smol")]
            mod smol_worker {
                use super::*;
                use crate::bindings::spawned::smol_worker as run;
                $cases!(true, true);
            }
        }
    };
}

macro_rules! all_executors {
    ($cases:ident) => {
        mod inline {
            use super::*;
            use crate::bindings::inline as run;
            $cases!(false, false);
        }
        $crate::bindings::spawned_executors!($cases);
    };
}

pub(crate) use all_executors;
pub(crate) use spawned_executors;
