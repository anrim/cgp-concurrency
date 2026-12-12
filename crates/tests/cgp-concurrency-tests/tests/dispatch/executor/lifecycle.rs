use std::sync::{Arc, OnceLock};

use cgp_concurrency::stream;
use futures_lite::StreamExt;
use futures_lite::future::poll_once;

use super::*;

type Mark = Arc<Sender<()>>;

#[cgp_impl(new Record)]
impl<R> Handler<(), Mark> for Worker<R> {
    type Output = Mark;

    async fn handle(&self, _: PhantomData<()>, mark: Mark) -> Result<Mark, String> {
        mark.try_send(()).unwrap();
        Ok(mark)
    }
}

impl_send_handler!([R: Send + Sync] (Worker<R>, (), Mark) for Record);

// The inner graph holds an owned value for a reader queued behind the active node.
struct Inner;

type InnerInput = (Sender<Event>, Sender<()>);

impl<R: CanSpawnTask + Send + Sync + 'static> DefineGraph<Worker<R>, (), InnerInput> for Inner {
    type Requests = Product![];

    fn register<'g>(
        _: &'g Worker<R>,
        graph: &mut HandlerGraph<'g, Worker<R>, ()>,
        (events, marks): InnerInput,
    ) -> (usize, Self::Requests)
    where
        InnerInput: 'g,
    {
        let value = graph.root::<ReturnInput, _>(Arc::new(marks));
        let active = graph.root::<Check, _>(('i', events));
        graph.order(value.id(), active.id());
        let queued = graph.then::<Record, _>(value);
        graph.order(active.id(), queued.id());
        (1, product![])
    }
}

struct Outer;

impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, (), InnerInput) for GraphHandlers<Inner>);
impl_send_handler!([R: CanSpawnTask + Send + Sync + 'static] (Worker<R>, (), Run<Worker<R>>) for GraphHandlers<Outer>);

type Spare<App> = (OutputOf<App, Mark>, SharedOf<App, Sender<()>>);

struct Run<App: HasAsyncExecutor> {
    events: Sender<Event>,
    outer: Sender<()>,
    inner: Sender<()>,
    spare: Arc<OnceLock<Spare<App>>>,
}

impl<R: CanSpawnTask + Send + Sync + 'static> DefineGraph<Worker<R>, (), Run<Worker<R>>> for Outer {
    type Requests = Product![];

    fn register<'g>(
        _: &'g Worker<R>,
        graph: &mut HandlerGraph<'g, Worker<R>, ()>,
        run: Run<Worker<R>>,
    ) -> (usize, Self::Requests)
    where
        Run<Worker<R>>: 'g,
    {
        let root = graph.root::<ReturnInput, _>(run.outer);
        let shared = graph.share(root);
        let first = graph.then::<Record, _>(shared.clone());
        let inner = graph.root::<GraphHandlers<Inner>, _>((run.events.clone(), run.inner));
        let sibling = graph.root::<Check, _>(('s', run.events));
        graph.order(first.id(), inner.id());
        graph.order(first.id(), sibling.id());

        // Keep a second read queued so the shared slot is occupied while both nodes wait.
        let last = graph.then::<Record, _>(shared.clone());
        graph.order(inner.id(), last.id());
        assert!(run.spare.set((first, shared)).is_ok());
        (2, product![])
    }
}

#[derive(Clone, Copy)]
enum Exit {
    Success,
    Cancel,
    FailThenCancel,
    DropRunning,
    DropDuringDrain,
    DropCancelledJoin,
}

async fn check<R: CanSpawnTask + Send + Sync + 'static>(runtime: Arc<R>, exit: Exit) {
    let (events, observed) = unbounded();
    let (outer, outer_reads) = unbounded();
    let (inner, inner_reads) = unbounded();
    let spare = Arc::new(OnceLock::new());
    let run = Run::<Worker<R>> {
        events,
        outer,
        inner,
        spare: spare.clone(),
    };
    let worker = Worker::new(runtime);
    let parent = SpawnWorkerTasks::<Product![GraphHandlers<Outer>]>::on(worker.clone());
    let tasks = stream::once((worker, run))
        .map(|(worker, run)| {
            parent.spawn_cancellable(
                PhantomData::<()>,
                |token| Worker {
                    graph_scope: GraphScope::from_token(token),
                    ..worker
                },
                product![run],
            )
        })
        .next()
        .await
        .unwrap();
    drop(parent);

    outer_reads.recv().await.unwrap();
    let starts = (start(&observed, true).await, start(&observed, true).await);
    let (active, sibling) = match starts {
        (('i', i), ('s', s)) | (('s', s), ('i', i)) => (i, s),
        _ => panic!("expected the inner node and its outer sibling"),
    };
    assert!(!outer_reads.is_closed() && !inner_reads.is_closed());

    if matches!(exit, Exit::FailThenCancel | Exit::DropDuringDrain) {
        sibling.try_send(Err("first failure".into())).unwrap();
        finish(&observed, 's').await;
        // The outer factory drops only once the scheduler records the failure.
        assert!(outer_reads.recv().await.is_err());
        assert!(!inner_reads.is_closed());
    }

    match exit {
        Exit::Success => {
            active.try_send(Ok(())).unwrap();
            finish(&observed, 'i').await;
            inner_reads.recv().await.unwrap();
            outer_reads.recv().await.unwrap();
            // Last reads release the values even while the sibling still holds a slot.
            assert!(inner_reads.recv().await.is_err());
            assert!(outer_reads.recv().await.is_err());
            sibling.try_send(Ok(())).unwrap();
            assert_eq!(
                tasks.await,
                product![TaskOutcome::Completed(Ok(product![]))]
            );
        }
        Exit::Cancel | Exit::FailThenCancel => {
            let mut drain = Box::pin(tasks.cancel());
            // Both graphs discard queued reads before either active node can finish.
            assert!(outer_reads.recv().await.is_err());
            assert!(inner_reads.recv().await.is_err());
            assert!(poll_once(drain.as_mut()).await.is_none());
            active.try_send(Ok(())).unwrap();
            finish(&observed, 'i').await;
            let error = if matches!(exit, Exit::Cancel) {
                sibling.try_send(Err("late failure".into())).unwrap();
                finish(&observed, 's').await;
                GraphRunError::<Infallible>::Cancelled.to_string()
            } else {
                "first failure".into()
            };
            assert_eq!(drain.await, product![TaskOutcome::Completed(Err(error))]);
        }
        Exit::DropRunning | Exit::DropDuringDrain | Exit::DropCancelledJoin => {
            if matches!(exit, Exit::DropCancelledJoin) {
                let drain = tasks.cancel();
                assert!(outer_reads.recv().await.is_err());
                assert!(inner_reads.recv().await.is_err());
                drop(drain);
            } else {
                drop(tasks);
            }
            // Abort is asynchronous. Wait for the executor to drop the gated futures.
            active.closed().await;
            sibling.closed().await;
            assert!(observed.recv().await.is_err());
        }
    }

    // Closed channels prove the graph released both payloads while the spare handles live.
    assert!(outer_reads.recv().await.is_err());
    assert!(inner_reads.recv().await.is_err());
    assert!(spare.get().is_some());
}

const EXITS: [Exit; 6] = [
    Exit::Success,
    Exit::Cancel,
    Exit::FailThenCancel,
    Exit::DropRunning,
    Exit::DropDuringDrain,
    Exit::DropCancelledJoin,
];

#[cfg(feature = "tokio")]
#[test]
fn tokio_drains_and_aborts_spawned_nodes() {
    let pool = parallel::tokio_pool();
    for exit in EXITS {
        futures_lite::future::block_on(check(pool.clone(), exit));
    }
}

#[cfg(feature = "smol")]
#[test]
fn smol_drains_and_aborts_spawned_nodes() {
    parallel::with_smol(|pool| {
        for exit in EXITS {
            futures_lite::future::block_on(check(pool.clone(), exit));
        }
    });
}
