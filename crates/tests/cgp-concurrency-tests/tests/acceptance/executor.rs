mod combinators;
pub(super) mod parallel;

use std::sync::Arc;
use std::thread::{self, ThreadId};

use async_channel::{Receiver, Sender, bounded, unbounded};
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

type Release = Sender<Result<(), String>>;

enum Event {
    Started(char, ThreadId, Release),
}

type Node = (char, Sender<Event>);

#[cgp_impl(new Check)]
impl<R> Handler<(), Node> for App<R> {
    type Output = char;

    async fn handle(&self, _: PhantomData<()>, (name, events): Node) -> Result<char, String> {
        let (release, gate) = bounded(1);
        events
            .try_send(Event::Started(name, thread::current().id(), release))
            .unwrap();
        let result = gate.recv().await.unwrap();
        result.map(|()| name)
    }
}

impl_send_handler!([R: Send + Sync] (Worker<R>, (), Node) for Check);

async fn start(events: &Receiver<Event>, worker: bool) -> (char, Release) {
    let Event::Started(name, thread, release) = events.recv().await.unwrap();
    assert_eq!(thread != thread::current().id(), worker);
    (name, release)
}
