mod branch_errors;
mod combinators;
mod dag;
pub(super) mod local;
mod ordered_batches;
pub(super) mod parallel;
mod stream_map;

use core::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::{self, ThreadId};

use async_channel::{Receiver, Sender, bounded, unbounded};
use cgp::component::UseContext;
use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_handler::PipeHandlers;
use futures_lite::future::{block_on, zip};
use parallel::{Branch, Meet};

#[derive(Clone, HasField)]
pub(super) struct App<R = ()> {
    runtime: R,
    pub(super) cancel: CancellationToken,
    pub(super) max_parallelism: NonZeroUsize,
    pub(super) map_limit: NonZeroUsize,
    pub(super) queue_capacity: NonZeroUsize,
    clones: CloneCount,
    peer: Option<parallel::Peer>,
}

// Count application clones independently of the executor's Rc or Arc handles.
#[derive(Default)]
pub(super) struct CloneCount(Arc<AtomicUsize>);

impl Clone for CloneCount {
    fn clone(&self) -> Self {
        self.0.fetch_add(1, Ordering::Relaxed);
        Self(self.0.clone())
    }
}

type Worker<R> = App<Arc<R>>;

impl<R> App<R> {
    pub(super) fn clone_count(&self) -> usize {
        self.clones.0.load(Ordering::Relaxed)
    }

    pub(super) fn new(runtime: R) -> Self {
        Self {
            runtime,
            cancel: CancellationToken::new(),
            max_parallelism: NonZeroUsize::MIN,
            map_limit: NonZeroUsize::new(2).unwrap(),
            queue_capacity: NonZeroUsize::MIN,
            clones: CloneCount::default(),
            peer: None,
        }
    }
}

impl<R: Default> Default for App<R> {
    fn default() -> Self {
        Self::new(R::default())
    }
}

impl<R> HasRuntime for Worker<R> {
    fn runtime(&self) -> &R {
        &self.runtime
    }
}

impl<R> CanRaiseError<TaskFailure> for App<R> {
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
        stream::StreamLifecycleComponent: stream::Inherit,
        TaskSpawnerComponent: UseRuntime,
        HandlerComponent: UseDelegate<new Commands {
            <const N: u8> Branch<N>: Meet,
        }>,
    }
}

type Release = Sender<Result<(), String>>;

enum Event {
    Started(char, ThreadId, Release),
    Finished(char),
    Compared { stamp: ThreadId, compare: ThreadId },
}

type CheckInput = (char, Sender<Event>);

#[cgp_impl(new Check)]
impl<R> Handler<(), CheckInput> for App<R> {
    type Output = char;

    async fn handle(&self, _: PhantomData<()>, (name, events): CheckInput) -> Result<char, String> {
        let (release, gate) = bounded(1);
        events
            .try_send(Event::Started(name, thread::current().id(), release))
            .unwrap();
        let result = gate.recv().await.unwrap();
        events.try_send(Event::Finished(name)).unwrap();
        result.map(|()| name)
    }
}

impl_send_handler!([R: Send + Sync] (Worker<R>, (), CheckInput) for Check);

async fn start(events: &Receiver<Event>, worker: bool) -> (char, Release) {
    let Event::Started(name, thread, release) = events.recv().await.unwrap() else {
        panic!("expected a branch to start");
    };
    assert_eq!(thread != thread::current().id(), worker);
    (name, release)
}

async fn finish(events: &Receiver<Event>, expected: char) {
    let Event::Finished(name) = events.recv().await.unwrap() else {
        panic!("another branch started before {expected} finished");
    };
    assert_eq!(name, expected);
}
