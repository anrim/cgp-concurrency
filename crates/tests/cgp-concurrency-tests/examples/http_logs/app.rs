use core::num::NonZeroUsize;
use std::io;
use std::rc::Rc;
use std::sync::Arc;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::ComputerComponent;

#[path = "command.rs"]
pub mod command;
#[path = "report.rs"]
pub mod report;

use command::{Ingest, IngestLogs, OpenLog, Report};
use report::{Issue, Measure, ParseSample, Samples};

#[derive(Clone, HasField)]
pub struct App<R = ()> {
    pub runtime: R,
    pub map_limit: NonZeroUsize,
}

delegate_components! {
    <R> App<R> {
        ComputerComponent: OpenLog,
        HandlerComponent: UseDelegate<new Commands {
            Ingest: IngestLogs<Samples>,
            Measure: Report,
        }>,
    }
}

delegate_components! {
    App<()> { AsyncExecutorComponent: InlineExecution }
}

delegate_components! {
    <R> App<Rc<R>> {
        AsyncExecutorComponent: LocalExecution,
        RuntimeTypeProviderComponent: UseType<R>,
        LocalTaskSpawnerComponent: UseRuntime,
    }
}

delegate_components! {
    <R> App<Arc<R>> {
        AsyncExecutorComponent: WorkerExecution,
        RuntimeTypeProviderComponent: UseType<R>,
        TaskSpawnerComponent: UseRuntime,
    }
}

impl<R> HasRuntime for App<Rc<R>> {
    fn runtime(&self) -> &R {
        &self.runtime
    }
}

impl<R> HasRuntime for App<Arc<R>> {
    fn runtime(&self) -> &R {
        &self.runtime
    }
}

impl<R> HasErrorType for App<R> {
    type Error = Issue;
}

impl<R> CanRaiseError<TaskFailure> for App<R> {
    fn raise_error(error: TaskFailure) -> Issue {
        Issue::Task(error)
    }
}

// The map submits the whole read/parse/sample pipe as one job.
impl_send_handler!([R: Send + Sync, F: Future<Output = io::Result<&'static str>> + Send]
    (App<Arc<R>>, Measure, F) for ParseSample);
