extern crate cgp_core as cgp;

use core::pin::pin;
use std::sync::{Arc, mpsc};
use std::thread::{self, ThreadId};
use std::time::Duration;

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use futures_lite::StreamExt;
use futures_lite::future::block_on;

#[derive(Clone)]
struct App<R> {
    executor: R,
}

impl<R> HasRuntime for App<Arc<R>> {
    fn runtime(&self) -> &R {
        &self.executor
    }
}

delegate_components! {
    <R> App<Arc<R>> {
        RuntimeTypeProviderComponent: UseType<R>,
        AsyncExecutorComponent: WorkerExecution,
        HandlerGraphRunnerComponent: RunDependencyGraph,
        TaskSpawnerComponent: UseRuntime,
    }
}

impl<R> HasErrorType for App<R> {
    type Error = String;
}

impl<R> CanRaiseError<TaskFailure> for App<R> {
    fn raise_error(error: TaskFailure) -> String {
        error.to_string()
    }
}

// A demonstration only. Each sibling must enter its poll before the other
// can return. In application code, keep blocking waits off executor threads.
type Peer = (mpsc::Sender<ThreadId>, mpsc::Receiver<ThreadId>);

#[cgp_impl(new Meet)]
impl<R> Handler<(), Peer> for App<R> {
    type Output = ThreadId;

    async fn handle(&self, _: PhantomData<()>, (send, receive): Peer) -> Result<ThreadId, String> {
        let here = thread::current().id();
        send.send(here).map_err(|e| e.to_string())?;
        let other = receive
            .recv_timeout(Duration::from_secs(10))
            .map_err(|e| e.to_string())?;
        assert_ne!(here, other);
        Ok(here)
    }
}

impl_send_handler!([R: Sync] (App<R>, (), Peer) for Meet);

fn run<R: CanSpawnTask + Send + Sync + 'static>(name: &str, executor: Arc<R>) {
    let app = App { executor };
    let (a, from_a) = mpsc::channel();
    let (b, from_b) = mpsc::channel();
    let requests = stream::once(((a, from_b), (b, from_a)));
    let runs = requests.then(|(first, second)| async {
        let mut graph = HandlerGraph::<App<Arc<R>>>::new();
        let left = graph.root::<Meet, _>(first);
        let right = graph.root::<Meet, _>(second);
        graph.run(&app, 2, product![left, right]).await
    });
    let product![left, right] = block_on(pin!(runs).next()).expect("one graph").unwrap();
    println!("{name} siblings ran on {left:?} and {right:?}");
}

fn main() {
    let pool = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .build()
        .unwrap();
    let tokio = Arc::new(cgp_concurrency::tokio::Executor::from(pool));
    run("Tokio", tokio);

    let smol = Arc::new(cgp_concurrency::smol::Executor::new());
    thread::scope(|scope| {
        let (stop, stopped) = async_channel::bounded::<()>(1);
        for _ in 0..2 {
            let stopped = stopped.clone();
            let executor = &smol;
            scope.spawn(move || executor.block_on(stopped.recv()));
        }
        run("Smol", smol.clone());
        drop(stop);
    });
}
