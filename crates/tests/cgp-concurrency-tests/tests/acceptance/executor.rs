mod combinators;
pub(super) mod parallel;

use std::sync::Arc;
use std::thread::{self, ThreadId};

#[cfg(feature = "smol")]
use async_channel::bounded;
use cgp::component::UseContext;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::PipeHandlers;
use futures_lite::future::block_on;
use parallel::{Branch, Meet};

#[derive(Clone, Default, HasField)]
struct App<R = ()> {
    runtime: R,
    arrivals: Option<std::sync::mpsc::Sender<parallel::Arrival>>,
}

type Worker<R> = App<Arc<R>>;

impl<R> Worker<R> {
    fn new(runtime: Arc<R>) -> Self {
        Self {
            runtime,
            arrivals: None,
        }
    }
}

impl<R> HasRuntime for Worker<R> {
    fn runtime(&self) -> &R {
        &self.runtime
    }
}

impl<R> CanRaiseError<TaskFailure> for Worker<R> {
    fn raise_error(error: TaskFailure) -> String {
        error.to_string()
    }
}

impl<R> HasErrorType for App<R> {
    type Error = String;
}

delegate_components! {
    App {
        HandlerComponent: UseDelegate<Commands>,
        AsyncExecutorComponent: InlineExecution,
    }
}

delegate_components! {
    <R> Worker<R> {
        RuntimeTypeProviderComponent: UseType<R>,
        AsyncExecutorComponent: WorkerExecution,
        TaskSpawnerComponent: UseRuntime,
        HandlerComponent: UseDelegate<new Commands {
            <const N: u8> Branch<N>: Meet,
        }>,
    }
}
