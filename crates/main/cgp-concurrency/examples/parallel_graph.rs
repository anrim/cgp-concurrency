extern crate cgp_core as cgp;

// Rustdoc also compiles this example from the WorkerExecution documentation.
mod overlap {
    include!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/examples/parallel_graph/overlap.rs"
    ));
}

use core::pin::pin;
use std::sync::Arc;
use std::thread::{self, ThreadId};

use cgp::prelude::*;
use cgp_concurrency::prelude::*;
use cgp_concurrency::stream;
use futures_lite::StreamExt;
use futures_lite::future::block_on;
use overlap::Peer;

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

#[cgp_impl(new Meet)]
impl<R> Handler<(), Peer> for App<R> {
    type Output = ThreadId;

    async fn handle(&self, _: PhantomData<()>, peer: Peer) -> Result<ThreadId, String> {
        Ok(peer.meet().await)
    }
}

impl_send_handler!([R: Sync] (App<R>, (), Peer) for Meet);

fn run<R: CanSpawnTask + Send + Sync + 'static>(name: &str, executor: Arc<R>) {
    let app = App { executor };
    let product![left, right] = overlap::check(|peer| {
        let requests = stream::once((peer.clone(), peer));
        let runs = requests.then(|(first, second)| async {
            let mut graph = HandlerGraph::<App<Arc<R>>>::new();
            let left = graph.root::<Meet, _>(first);
            let right = graph.root::<Meet, _>(second);
            graph.run(&app, 2, product![left, right]).await
        });
        block_on(pin!(runs).next()).expect("one graph").unwrap()
    });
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

#[test]
fn graph_siblings_overlap_on_tokio_and_smol() {
    main();
}

#[test]
fn one_thread_can_start_both_siblings() {
    use futures_lite::future::poll_once;

    let app = App { executor: () };
    overlap::check(|peer| {
        let mut first = pin!(Meet::handle(&app, PhantomData, peer.clone()));
        let mut second = pin!(Meet::handle(&app, PhantomData, peer));
        // Neither first poll may block the thread that must register the other.
        assert!(block_on(poll_once(first.as_mut())).is_none());
        assert!(block_on(poll_once(second.as_mut())).is_none());
        thread::scope(|scope| {
            let a = scope.spawn(|| block_on(first).unwrap());
            let b = scope.spawn(|| block_on(second).unwrap());
            assert_ne!(a.join().unwrap(), b.join().unwrap());
        });
    });
}
